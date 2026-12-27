import cors from "cors";
import express, { type Request, type Response } from "express";
import { cert, initializeApp } from "firebase-admin/app";
import { getAuth } from "firebase-admin/auth";
import { getMessaging } from "firebase-admin/messaging";
import {
  FieldValue,
  Timestamp,
  getFirestore,
  type DocumentData,
} from "firebase-admin/firestore";

function initAdmin() {
  const rawJson = process.env.FIREBASE_SERVICE_ACCOUNT_JSON?.trim();
  if (rawJson) {
    try {
      const parsed = JSON.parse(rawJson);
      initializeApp({ credential: cert(parsed) });
    } catch {
      console.error("Invalid FIREBASE_SERVICE_ACCOUNT_JSON format; expected valid JSON.");
      process.exit(1);
    }
  } else {
    // Supports GOOGLE_APPLICATION_CREDENTIALS or local dev fallback.
    initializeApp();
  }
}

initAdmin();
const db = getFirestore();
const messaging = getMessaging();

async function sendPushToUser(
  targetUid: string,
  title: string,
  body: string,
  bookingId?: string,
  channelId = "forpet_bookings",
): Promise<void> {
  if (!targetUid) return;
  try {
    const snap = await db.collection("users").doc(targetUid).collection("fcmTokens").get();
    if (snap.empty) return;
    const docs = snap.docs
      .map((d) => ({ ref: d.ref, token: d.get("token") }))
      .filter((x): x is { ref: FirebaseFirestore.DocumentReference; token: string } => typeof x.token === "string" && x.token.length >= 20);
    if (docs.length === 0) return;

    const response = await messaging.sendEachForMulticast({
      tokens: docs.map((d) => d.token),
      notification: { title, body },
      data: {
        title,
        body,
        channelId,
        ...(bookingId ? { bookingId } : {}),
      },
      android: {
        priority: "high",
        notification: {
          channelId,
          icon: "ic_stat_forpet",
        },
      },
    });

    const staleRefs: FirebaseFirestore.DocumentReference[] = [];
    response.responses.forEach((res, idx) => {
      const code = res.error?.code;
      if (
        code === "messaging/registration-token-not-registered" ||
        code === "messaging/invalid-registration-token"
      ) {
        staleRefs.push(docs[idx].ref);
      }
    });
    if (staleRefs.length > 0) {
      await commitInChunks(staleRefs.map((ref) => (batch) => batch.delete(ref)));
    }
  } catch (err) {
    console.warn("FCM push skipped:", err);
  }
}

const app = express();
// Trust Render's reverse proxy so req.ip reflects the real client IP for rate limiting.
app.set("trust proxy", 1);
const allowedOrigins = (process.env.ALLOWED_ORIGINS || "")
  .split(",")
  .map((o) => o.trim())
  .filter(Boolean);
app.use(
  cors({
    origin(origin, callback) {
      // Allow native mobile / curl requests that do not send an Origin header.
      if (!origin) return callback(null, true);
      if (allowedOrigins.includes(origin)) return callback(null, true);
      return callback(null, false);
    },
  }),
);
app.use(express.json({ limit: "64kb" }));

// Lightweight in-memory sliding-window rate limiter (per IP/UID, 60 req/min).
const RATE_LIMIT_WINDOW_MS = 60_000;
const RATE_LIMIT_MAX_REQUESTS = 60;
const rateBuckets = new Map<string, { count: number; resetAt: number }>();
function checkRateLimit(key: string) {
  const now = Date.now();
  const entry = rateBuckets.get(key);
  if (!entry || now >= entry.resetAt) {
    rateBuckets.set(key, { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS });
    if (rateBuckets.size > 5_000) {
      for (const [k, v] of rateBuckets) {
        if (now >= v.resetAt) rateBuckets.delete(k);
      }
    }
    return;
  }
  entry.count += 1;
  if (entry.count > RATE_LIMIT_MAX_REQUESTS) {
    throw new ApiError(429, "resource-exhausted", "Too many requests. Please slow down and try again.");
  }
}

const ALLOWED_SERVICE_TYPES = new Set([
  "grooming",
  "walking",
  "boarding",
  "vet",
  "training",
  "sitting",
]);

class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
  ) {
    super(message);
  }
}

async function requireAuthUid(req: Request): Promise<string> {
  const header = req.header("authorization") || req.header("Authorization") || "";
  if (!header.startsWith("Bearer ")) {
    throw new ApiError(401, "unauthenticated", "Please sign in to continue.");
  }
  const idToken = header.slice("Bearer ".length).trim();
  if (!idToken) {
    throw new ApiError(401, "unauthenticated", "Missing authentication token.");
  }
  let decodedUid: string | undefined;
  try {
    const decoded = await getAuth().verifyIdToken(idToken, true);
    decodedUid = decoded.uid;
  } catch {
    throw new ApiError(401, "unauthenticated", "Session expired. Please sign in again.");
  }
  if (!decodedUid) {
    throw new ApiError(401, "unauthenticated", "Invalid authentication token.");
  }
  return decodedUid;
}

function requireNonEmptyString(value: unknown, fieldName: string): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new ApiError(400, "invalid-argument", `Missing or invalid ${fieldName}.`);
  }
  return value.trim();
}

function wrap(
  handler: (uid: string, body: Record<string, unknown>) => Promise<unknown>,
) {
  return async (req: Request, res: Response) => {
    try {
      const ipKey = req.ip || "unknown";
      checkRateLimit(`ip:${ipKey}`);
      const uid = await requireAuthUid(req);
      checkRateLimit(`uid:${uid}`);
      const body = (req.body && typeof req.body === "object" ? req.body : {}) as Record<
        string,
        unknown
      >;
      const result = await handler(uid, body);
      res.status(200).json({ data: result });
    } catch (err) {
      if (err instanceof ApiError) {
        res.status(err.status).json({ error: { code: err.code, message: err.message } });
      } else {
        console.error("Unhandled API error:", err);
        res.status(500).json({
          error: { code: "internal", message: "Something went wrong. Please try again." },
        });
      }
    }
  };
}

app.get("/health", (_req, res) => {
  res.json({ ok: true, service: "forpet-api" });
});

app.get("/health/ready", async (_req, res) => {
  try {
    await db.collection("providers").limit(1).get();
    res.json({ ok: true, service: "forpet-api", firestore: "ready" });
  } catch (err) {
    console.error("Readiness check failed:", err);
    res.status(503).json({ ok: false, service: "forpet-api", firestore: "unavailable" });
  }
});

app.post(
  "/api/syncStartingPrice",
  wrap(async (providerUid) => {
    const providerRef = db.collection("providers").doc(providerUid);
    let minPrice: number | null = null;
    await db.runTransaction(async (tx) => {
      const providerSnap = await tx.get(providerRef);
      if (!providerSnap.exists) return;

      const servicesSnap = await tx.get(providerRef.collection("services"));
      let computedMin: number | null = null;
      for (const doc of servicesSnap.docs) {
        const price = doc.get("priceInr");
        if (typeof price === "number" && price > 0) {
          if (computedMin === null || price < computedMin) computedMin = price;
        }
      }
      minPrice = computedMin;
      tx.update(providerRef, {
        startingPriceInr: computedMin,
        updatedAt: FieldValue.serverTimestamp(),
      });
    });
    return { startingPriceInr: minPrice };
  }),
);

app.post(
  "/api/createBookingRequest",
  wrap(async (ownerUid, data) => {
    const providerUid = requireNonEmptyString(data.providerUid, "providerUid");
    const serviceId = requireNonEmptyString(data.serviceId, "serviceId");
    const slotId = requireNonEmptyString(data.slotId, "slotId");
    const petId = requireNonEmptyString(data.petId, "petId");
    const rawNote = typeof data.note === "string" ? data.note.trim() : "";
    const ownerNote = rawNote.slice(0, 300);

    if (providerUid.startsWith("example-")) {
      throw new ApiError(400, "failed-precondition", "Example listings cannot be booked.");
    }
    if (providerUid === ownerUid) {
      throw new ApiError(400, "failed-precondition", "You cannot book your own listing.");
    }

    const userRef = db.collection("users").doc(ownerUid);
    const petRef = userRef.collection("pets").doc(petId);
    const providerRef = db.collection("providers").doc(providerUid);
    const serviceRef = providerRef.collection("services").doc(serviceId);
    const slotRef = providerRef.collection("openTimes").doc(slotId);
    const bookingRef = db.collection("bookings").doc();

    await db.runTransaction(async (tx) => {
      const [userSnap, petSnap, providerSnap, serviceSnap, slotSnap] =
        await Promise.all([
          tx.get(userRef),
          tx.get(petRef),
          tx.get(providerRef),
          tx.get(serviceRef),
          tx.get(slotRef),
        ]);

      if (!userSnap.exists) {
        throw new ApiError(
          400,
          "failed-precondition",
          "Please complete your profile (name and phone number) before booking.",
        );
      }
      const userData = userSnap.data() as DocumentData;
      const ownerPhone = typeof userData.phone === "string" ? userData.phone.trim() : "";
      const ownerName =
        typeof userData.name === "string" && userData.name.trim().length > 0
          ? userData.name.trim()
          : "Pet Owner";

      if (ownerPhone.length < 7) {
        throw new ApiError(
          400,
          "failed-precondition",
          "Please add your phone number in Account before sending a booking request.",
        );
      }
      if (!petSnap.exists) throw new ApiError(404, "not-found", "Selected pet was not found.");
      if (!providerSnap.exists || providerSnap.get("isActive") === false) {
        throw new ApiError(404, "not-found", "This provider is no longer available.");
      }
      if (!serviceSnap.exists) throw new ApiError(404, "not-found", "Selected service was not found.");
      if (!slotSnap.exists) throw new ApiError(404, "not-found", "This open time slot is no longer available.");

      const slotData = slotSnap.data() as DocumentData;
      if (slotData.status !== "open") {
        throw new ApiError(400, "failed-precondition", "This time slot has already been booked.");
      }
      if (!(slotData.startAt instanceof Timestamp)) {
        throw new ApiError(400, "failed-precondition", "This time slot is missing a valid start time.");
      }
      if (slotData.startAt.toMillis() <= Date.now()) {
        throw new ApiError(400, "failed-precondition", "This time slot has already passed.");
      }

      const providerData = providerSnap.data() as DocumentData;
      if (!ALLOWED_SERVICE_TYPES.has(providerData.serviceType)) {
        throw new ApiError(400, "failed-precondition", "Invalid provider service type.");
      }

      const existingQuery = db
        .collection("bookings")
        .where("ownerUid", "==", ownerUid)
        .where("providerUid", "==", providerUid)
        .where("slotId", "==", slotId)
        .where("status", "==", "waiting");
      const existingSnap = await tx.get(existingQuery);
      if (!existingSnap.empty) {
        throw new ApiError(409, "already-exists", "You already have a waiting request for this time slot.");
      }

      const serviceData = serviceSnap.data() as DocumentData;
      const petData = petSnap.data() as DocumentData;
      const now = FieldValue.serverTimestamp();

      tx.set(bookingRef, {
        ownerUid,
        providerUid,
        slotId,
        status: "waiting",
        ownerName,
        ownerNote,
        // ownerPhone intentionally omitted while waiting!
        ownerDeleted: false,
        providerDeleted: false,
        reviewSubmitted: false,
        serviceSnapshot: {
          serviceId,
          name: serviceData.name,
          durationMinutes: serviceData.durationMinutes,
          priceInr: serviceData.priceInr,
        },
        petSnapshot: {
          petId,
          name: petData.name,
          type: petData.type,
          breed: petData.breed ?? "",
          age: petData.age ?? "",
          notes: petData.notes ?? "",
          weightKg: typeof petData.weightKg === "string" ? petData.weightKg : "",
          allergies: typeof petData.allergies === "string" ? petData.allergies : "",
          behaviorTags: Array.isArray(petData.behaviorTags)
            ? petData.behaviorTags.slice(0, 6)
            : [],
        },
        providerSnapshot: {
          businessName: providerData.businessName,
          area: providerData.area,
          serviceType: providerData.serviceType,
          cancellationPolicy:
            typeof providerData.cancellationPolicy === "string"
              ? providerData.cancellationPolicy
              : "",
          preVisitChecklist:
            typeof providerData.preVisitChecklist === "string"
              ? providerData.preVisitChecklist
              : "",
          slotDateKey: slotData.dateKey,
          slotTimeLabel: slotData.timeLabel,
          slotStartAt: slotData.startAt,
        },
        createdAt: now,
        updatedAt: now,
      });
    });

    void sendPushToUser(
      providerUid,
      "New booking request",
      "A pet owner requested one of your open slots. Tap to review.",
      bookingRef.id,
    );
    return { bookingId: bookingRef.id };
  }),
);

app.post(
  "/api/confirmBooking",
  wrap(async (providerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const bookingRef = db.collection("bookings").doc(bookingId);
    let autoDeclinedCount = 0;
    let confirmedOwnerUid = "";
    const autoDeclinedOwners: string[] = [];

    await db.runTransaction(async (tx) => {
      autoDeclinedCount = 0;
      autoDeclinedOwners.length = 0;
      const bookingSnap = await tx.get(bookingRef);
      if (!bookingSnap.exists) throw new ApiError(404, "not-found", "Booking request not found.");
      const booking = bookingSnap.data() as DocumentData;
      if (booking.providerUid !== providerUid) {
        throw new ApiError(403, "permission-denied", "Only the provider can confirm this booking request.");
      }
      if (booking.status !== "waiting") {
        throw new ApiError(400, "failed-precondition", "Only waiting requests can be confirmed.");
      }

      const slotRef = db
        .collection("providers")
        .doc(providerUid)
        .collection("openTimes")
        .doc(booking.slotId);
      const ownerRef = db.collection("users").doc(booking.ownerUid);
      const competingQuery = db
        .collection("bookings")
        .where("providerUid", "==", providerUid)
        .where("slotId", "==", booking.slotId)
        .where("status", "==", "waiting");

      const [slotSnap, ownerSnap, competingSnap] = await Promise.all([
        tx.get(slotRef),
        tx.get(ownerRef),
        tx.get(competingQuery),
      ]);

      if (!slotSnap.exists) throw new ApiError(400, "failed-precondition", "This open time slot was removed.");
      if (slotSnap.get("status") !== "open") {
        throw new ApiError(400, "failed-precondition", "This time slot is already confirmed for another booking.");
      }

      const ownerPhone =
        ownerSnap.exists && typeof ownerSnap.get("phone") === "string"
          ? ownerSnap.get("phone").trim()
          : "";
      const ownerName =
        ownerSnap.exists &&
        typeof ownerSnap.get("name") === "string" &&
        ownerSnap.get("name").trim().length > 0
          ? ownerSnap.get("name").trim()
          : booking.ownerName ?? "Pet Owner";

      const now = FieldValue.serverTimestamp();
      confirmedOwnerUid = typeof booking.ownerUid === "string" ? booking.ownerUid : "";
      tx.update(slotRef, { status: "booked", updatedAt: now });
      tx.update(bookingRef, {
        status: "confirmed",
        ownerName,
        ownerPhone,
        confirmedAt: now,
        updatedAt: now,
      });

      for (const doc of competingSnap.docs) {
        if (doc.id !== bookingId) {
          tx.update(doc.ref, {
            status: "declined",
            declineReason: "This time slot was confirmed for another booking.",
            respondedAt: now,
            updatedAt: now,
          });
          autoDeclinedCount += 1;
          const competingOwner = doc.get("ownerUid");
          if (typeof competingOwner === "string") autoDeclinedOwners.push(competingOwner);
        }
      }
    });

    void sendPushToUser(
      confirmedOwnerUid,
      "Booking confirmed",
      "Your pet care booking is confirmed. Tap to view details and contact info.",
      bookingId,
    );
    for (const otherUid of autoDeclinedOwners) {
      void sendPushToUser(
        otherUid,
        "Time slot taken",
        "Another booking was confirmed for that time slot. Tap to pick another time.",
        bookingId,
      );
    }
    return { status: "confirmed", autoDeclinedCount };
  }),
);

app.post(
  "/api/declineBooking",
  wrap(async (providerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const rawReason = typeof data.reason === "string" ? data.reason.trim() : "";
    const reason = rawReason.slice(0, 240) || "The provider declined this request.";
    const bookingRef = db.collection("bookings").doc(bookingId);
    let declinedOwnerUid = "";

    await db.runTransaction(async (tx) => {
      const snap = await tx.get(bookingRef);
      if (!snap.exists) throw new ApiError(404, "not-found", "Booking request not found.");
      const booking = snap.data() as DocumentData;
      if (booking.providerUid !== providerUid) {
        throw new ApiError(403, "permission-denied", "Only the provider can decline this request.");
      }
      if (booking.status !== "waiting") {
        throw new ApiError(400, "failed-precondition", "Only waiting requests can be declined.");
      }
      declinedOwnerUid = typeof booking.ownerUid === "string" ? booking.ownerUid : "";
      const now = FieldValue.serverTimestamp();
      tx.update(bookingRef, { status: "declined", declineReason: reason, respondedAt: now, updatedAt: now });
    });

    void sendPushToUser(declinedOwnerUid, "Booking declined", reason, bookingId);
    return { status: "declined" };
  }),
);

app.post(
  "/api/cancelBooking",
  wrap(async (ownerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const bookingRef = db.collection("bookings").doc(bookingId);
    let cancelledProviderUid = "";

    await db.runTransaction(async (tx) => {
      const snap = await tx.get(bookingRef);
      if (!snap.exists) throw new ApiError(404, "not-found", "Booking request not found.");
      const booking = snap.data() as DocumentData;
      if (booking.ownerUid !== ownerUid) {
        throw new ApiError(403, "permission-denied", "Only the pet owner can cancel this booking request.");
      }
      if (booking.status !== "waiting" && booking.status !== "confirmed") {
        throw new ApiError(
          400,
          "failed-precondition",
          "Only waiting or confirmed bookings can be cancelled.",
        );
      }
      cancelledProviderUid = typeof booking.providerUid === "string" ? booking.providerUid : "";
      const now = FieldValue.serverTimestamp();
      if (booking.status === "confirmed" && typeof booking.providerUid === "string" && typeof booking.slotId === "string") {
        const slotRef = db
          .collection("providers")
          .doc(booking.providerUid)
          .collection("openTimes")
          .doc(booking.slotId);
        const slotSnap = await tx.get(slotRef);
        if (slotSnap.exists && slotSnap.get("status") === "booked") {
          tx.update(slotRef, { status: "open", updatedAt: now });
        }
      }
      tx.update(bookingRef, { status: "cancelled", cancelledAt: now, updatedAt: now });
    });

    void sendPushToUser(
      cancelledProviderUid,
      "Booking cancelled",
      "A pet owner cancelled their booking.",
      bookingId,
    );
    return { status: "cancelled" };
  }),
);

app.post(
  "/api/completeBooking",
  wrap(async (providerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const bookingRef = db.collection("bookings").doc(bookingId);
    let completedOwnerUid = "";

    await db.runTransaction(async (tx) => {
      const snap = await tx.get(bookingRef);
      if (!snap.exists) throw new ApiError(404, "not-found", "Booking not found.");
      const booking = snap.data() as DocumentData;
      if (booking.providerUid !== providerUid) {
        throw new ApiError(403, "permission-denied", "Only the provider can mark this booking as completed.");
      }
      if (booking.status !== "confirmed") {
        throw new ApiError(400, "failed-precondition", "Only confirmed bookings can be marked as completed.");
      }
      const slotStartAt = booking.providerSnapshot?.slotStartAt;
      if (slotStartAt instanceof Timestamp && slotStartAt.toMillis() > Date.now()) {
        throw new ApiError(
          400,
          "failed-precondition",
          "You cannot mark a booking completed before its scheduled visit time.",
        );
      }

      completedOwnerUid = typeof booking.ownerUid === "string" ? booking.ownerUid : "";
      const ownerRef = db.collection("users").doc(booking.ownerUid);
      const ownerSnap = await tx.get(ownerRef);
      const now = FieldValue.serverTimestamp();

      tx.update(bookingRef, { status: "completed", completedAt: now, updatedAt: now });
      if (ownerSnap.exists) {
        tx.update(ownerRef, { loyaltyPoints: FieldValue.increment(10), updatedAt: now });
      }
    });

    void sendPushToUser(
      completedOwnerUid,
      "Booking completed",
      "Your booking is marked complete (+10 loyalty points). Tap to leave a review!",
      bookingId,
    );
    return { status: "completed" };
  }),
);

app.post(
  "/api/saveServiceReport",
  wrap(async (providerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const mood = typeof data.mood === "string" ? data.mood.trim().slice(0, 60) : "";
    const food = typeof data.food === "string" ? data.food.trim().slice(0, 120) : "";
    const medicine = typeof data.medicine === "string" ? data.medicine.trim().slice(0, 120) : "";
    const notes = typeof data.notes === "string" ? data.notes.trim().slice(0, 400) : "";

    const bookingRef = db.collection("bookings").doc(bookingId);
    await db.runTransaction(async (tx) => {
      const snap = await tx.get(bookingRef);
      if (!snap.exists) throw new ApiError(404, "not-found", "Booking not found.");
      const booking = snap.data() as DocumentData;
      if (booking.providerUid !== providerUid) {
        throw new ApiError(403, "permission-denied", "Only the provider can write a service report.");
      }
      if (booking.status !== "confirmed" && booking.status !== "completed") {
        throw new ApiError(
          400,
          "failed-precondition",
          "Service reports can only be added to confirmed or completed bookings.",
        );
      }
      const reportStartAt = booking.providerSnapshot?.slotStartAt;
      if (
        booking.status === "confirmed" &&
        reportStartAt instanceof Timestamp &&
        reportStartAt.toMillis() > Date.now()
      ) {
        throw new ApiError(
          400,
          "failed-precondition",
          "Service reports can only be added once the visit has started.",
        );
      }
      const now = FieldValue.serverTimestamp();
      tx.update(bookingRef, { serviceReport: { mood, food, medicine, notes, updatedAt: now }, updatedAt: now });
    });

    return { saved: true };
  }),
);

app.post(
  "/api/removeOpenTime",
  wrap(async (providerUid, data) => {
    const slotId = requireNonEmptyString(data.slotId, "slotId");
    const slotRef = db
      .collection("providers")
      .doc(providerUid)
      .collection("openTimes")
      .doc(slotId);
    let declinedCount = 0;

    await db.runTransaction(async (tx) => {
      const slotSnap = await tx.get(slotRef);
      if (!slotSnap.exists) throw new ApiError(404, "not-found", "Time slot not found.");
      if (slotSnap.get("status") === "booked") {
        throw new ApiError(
          400,
          "failed-precondition",
          "Cannot remove a time slot that has a confirmed booking.",
        );
      }

      const waitingQuery = db
        .collection("bookings")
        .where("providerUid", "==", providerUid)
        .where("slotId", "==", slotId)
        .where("status", "==", "waiting");
      const waitingSnap = await tx.get(waitingQuery);

      const now = FieldValue.serverTimestamp();
      for (const doc of waitingSnap.docs) {
        tx.update(doc.ref, {
          status: "declined",
          declineReason: "The provider removed this time slot.",
          respondedAt: now,
          updatedAt: now,
        });
        declinedCount += 1;
      }

      tx.delete(slotRef);
    });

    return { removed: true, declinedCount };
  }),
);

app.post(
  "/api/submitReview",
  wrap(async (ownerUid, data) => {
    const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
    const rating = data.rating;
    if (typeof rating !== "number" || !Number.isInteger(rating) || rating < 1 || rating > 5) {
      throw new ApiError(400, "invalid-argument", "Rating must be a whole number between 1 and 5.");
    }
    const rawComment = typeof data.comment === "string" ? data.comment.trim() : "";
    const comment = rawComment.slice(0, 400);

    const bookingRef = db.collection("bookings").doc(bookingId);
    let updatedAverage = rating;
    let updatedCount = 1;

    await db.runTransaction(async (tx) => {
      const bookingSnap = await tx.get(bookingRef);
      if (!bookingSnap.exists) throw new ApiError(404, "not-found", "Booking not found.");
      const booking = bookingSnap.data() as DocumentData;
      if (booking.ownerUid !== ownerUid) {
        throw new ApiError(403, "permission-denied", "Only the pet owner can submit a review.");
      }
      if (booking.status !== "completed") {
        throw new ApiError(400, "failed-precondition", "You can only review a completed booking.");
      }
      if (booking.reviewSubmitted === true) {
        throw new ApiError(409, "already-exists", "You have already reviewed this booking.");
      }

      const providerUid = booking.providerUid as string;
      const providerRef = db.collection("providers").doc(providerUid);
      const reviewRef = providerRef.collection("reviews").doc(bookingId);

      const [providerSnap, existingReviewSnap] = await Promise.all([
        tx.get(providerRef),
        tx.get(reviewRef),
      ]);
      if (existingReviewSnap.exists) {
        throw new ApiError(409, "already-exists", "You have already reviewed this booking.");
      }

      const now = FieldValue.serverTimestamp();
      const authorName =
        typeof booking.ownerName === "string" && booking.ownerName.trim().length > 0
          ? booking.ownerName.trim()
          : "Pet Owner";

      tx.set(reviewRef, {
        bookingId,
        authorName,
        rating,
        comment,
        petName: booking.petSnapshot?.name ?? "",
        serviceName: booking.serviceSnapshot?.name ?? "",
        createdAt: now,
      });

      tx.update(bookingRef, {
        reviewSubmitted: true,
        reviewRating: rating,
        reviewedAt: now,
        updatedAt: now,
      });

      if (providerSnap.exists) {
        const prevCount =
          typeof providerSnap.get("reviewCount") === "number"
            ? providerSnap.get("reviewCount")
            : 0;
        const prevAvg =
          typeof providerSnap.get("averageRating") === "number"
            ? providerSnap.get("averageRating")
            : 0;
        const prevSum =
          typeof providerSnap.get("ratingSum") === "number"
            ? providerSnap.get("ratingSum")
            : prevAvg * prevCount;
        updatedCount = prevCount + 1;
        const nextSum = prevSum + rating;
        updatedAverage = Math.round((nextSum / updatedCount) * 10) / 10;

        tx.update(providerRef, {
          ratingSum: nextSum,
          averageRating: updatedAverage,
          reviewCount: updatedCount,
          updatedAt: now,
        });
      }
    });

    return { submitted: true, averageRating: updatedAverage, reviewCount: updatedCount };
  }),
);

const MAX_BATCH_WRITES = 400;

async function commitInChunks(ops: Array<(batch: FirebaseFirestore.WriteBatch) => void>) {
  for (let i = 0; i < ops.length; i += MAX_BATCH_WRITES) {
    const batch = db.batch();
    const chunk = ops.slice(i, i + MAX_BATCH_WRITES);
    for (const apply of chunk) apply(batch);
    await batch.commit();
  }
}

async function deleteCollectionDocs(collectionRef: FirebaseFirestore.CollectionReference) {
  const snap = await collectionRef.get();
  await commitInChunks(snap.docs.map((doc) => (batch) => batch.delete(doc.ref)));
}

app.post(
  "/api/deleteAccount",
  wrap(async (uid) => {
    const userRef = db.collection("users").doc(uid);
    const providerRef = db.collection("providers").doc(uid);

    const ownerBookingsSnap = await db
      .collection("bookings")
      .where("ownerUid", "==", uid)
      .get();
    if (!ownerBookingsSnap.empty) {
      const ops: Array<(batch: FirebaseFirestore.WriteBatch) => void> = [];
      for (const doc of ownerBookingsSnap.docs) {
        const status = doc.get("status");
        const updates: Record<string, unknown> = {
          ownerName: "Deleted user",
          ownerPhone: FieldValue.delete(),
          ownerDeleted: true,
          updatedAt: FieldValue.serverTimestamp(),
        };
        if (status === "waiting") {
          updates.status = "cancelled";
          updates.cancelledAt = FieldValue.serverTimestamp();
        }
        ops.push((batch) => batch.set(doc.ref, updates, { merge: true }));

        await deleteCollectionDocs(doc.ref.collection("messages"));

        if (doc.get("reviewSubmitted") === true && typeof doc.get("providerUid") === "string") {
          const reviewRef = db
            .collection("providers")
            .doc(doc.get("providerUid"))
            .collection("reviews")
            .doc(doc.id);
          const reviewSnap = await reviewRef.get();
          if (reviewSnap.exists) {
            ops.push((batch) => batch.update(reviewRef, { authorName: "Deleted user" }));
          }
        }
      }
      await commitInChunks(ops);
    }

    const providerBookingsSnap = await db
      .collection("bookings")
      .where("providerUid", "==", uid)
      .get();
    if (!providerBookingsSnap.empty) {
      for (const doc of providerBookingsSnap.docs) {
        await deleteCollectionDocs(doc.ref.collection("messages"));
      }
      await commitInChunks(
        providerBookingsSnap.docs.map((doc) => (batch) => {
          const status = doc.get("status");
          const updates: Record<string, unknown> = {
            providerSnapshot: { businessName: "Deleted provider" },
            providerDeleted: true,
            updatedAt: FieldValue.serverTimestamp(),
          };
          if (status === "waiting") {
            updates.status = "declined";
            updates.declineReason = "This provider account was deleted.";
            updates.respondedAt = FieldValue.serverTimestamp();
          }
          batch.set(doc.ref, updates, { merge: true });
        }),
      );
    }

    await Promise.all([
      deleteCollectionDocs(userRef.collection("pets")),
      deleteCollectionDocs(userRef.collection("savedProviders")),
      deleteCollectionDocs(userRef.collection("fcmTokens")),
      deleteCollectionDocs(providerRef.collection("services")),
      deleteCollectionDocs(providerRef.collection("openTimes")),
      deleteCollectionDocs(providerRef.collection("reviews")),
      deleteCollectionDocs(providerRef.collection("customerNotes")),
    ]);

    const [lostPetsSnap, adoptionsSnap, supportTicketsSnap] = await Promise.all([
      db.collection("lostPets").where("reporterUid", "==", uid).get(),
      db.collection("adoptions").where("posterUid", "==", uid).get(),
      db.collection("supportTickets").where("reporterUid", "==", uid).get(),
    ]);
    await commitInChunks([
      ...lostPetsSnap.docs.map((doc) => (batch: FirebaseFirestore.WriteBatch) => batch.delete(doc.ref)),
      ...adoptionsSnap.docs.map((doc) => (batch: FirebaseFirestore.WriteBatch) => batch.delete(doc.ref)),
      ...supportTicketsSnap.docs.map((doc) => (batch: FirebaseFirestore.WriteBatch) => batch.delete(doc.ref)),
    ]);

    const rootBatch = db.batch();
    rootBatch.delete(providerRef);
    rootBatch.delete(userRef);
    await rootBatch.commit();

    try {
      await getAuth().deleteUser(uid);
    } catch (err: unknown) {
      const code = (err as { code?: string } | null)?.code;
      if (code !== "auth/user-not-found") {
        throw err;
      }
    }
    return { deleted: true };
  }),
);

app.use("/api", (_req, res) => {
  res.status(404).json({ error: { code: "not-found", message: "Endpoint not found." } });
});

const rawPort = Number(process.env.PORT);
const port = Number.isInteger(rawPort) && rawPort > 0 && rawPort <= 65535 ? rawPort : 8080;
const httpServer = app.listen(port, () => {
  console.log(`forpet-api listening on :${port}`);
});

process.on("SIGTERM", () => {
  console.log("SIGTERM received, closing HTTP server gracefully...");
  const forceExitTimer = setTimeout(() => {
    console.error("Graceful shutdown timed out; forcing exit.");
    process.exit(1);
  }, 10_000);
  forceExitTimer.unref();
  httpServer.close(() => {
    clearTimeout(forceExitTimer);
    process.exit(0);
  });
});
