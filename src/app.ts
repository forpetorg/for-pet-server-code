import crypto from "crypto";
import cors from "cors";
import express, { type Express, type NextFunction, type Request, type Response } from "express";
import {
  FieldValue,
  Timestamp,
  type DocumentData,
  type DocumentReference,
  type Firestore,
  type WriteBatch,
} from "firebase-admin/firestore";
import {
  ALLOWED_SERVICE_TYPES,
  ApiError,
  CHANNEL_BOOKINGS,
  CHANNEL_CHAT,
  CHAT_ALLOWED_BOOKING_STATUSES,
  DEFAULT_DURATION_MINUTES,
  IDEMPOTENCY_KEY_REGEX,
  MAX_DURATION_MINUTES,
  MAX_PRICE_INR,
  MAX_REDEEM_POINTS,
  PHONE_GRACE_MS,
  cleanText,
  intervalsOverlap,
  isProviderApprovedAndActive,
  isSlotCoveredByOtherConfirmedBooking,
  isStaffToken,
  isVerifiedUserToken,
  requireDocId,
  requireNonEmptyString,
  resolveBookingIntervalMs,
  toMillis,
  validateDurationMinutes,
  validatePriceInr,
  type AuthTokenClaims,
} from "./domain";

export interface MulticastMessageLike {
  tokens: string[];
  notification: { title: string; body: string };
  data: Record<string, string>;
  android: {
    priority: "high" | "normal";
    notification: {
      channelId: string;
      icon: string;
    };
  };
}

export interface MulticastResponseLike {
  responses: Array<{ error?: { code?: string } }>;
}

export interface AppDeps {
  db: Firestore;
  verifyIdToken: (idToken: string, checkRevoked?: boolean) => Promise<AuthTokenClaims>;
  deleteAuthUser: (uid: string) => Promise<void>;
  getAuthUser?: (uid: string) => Promise<{ emailVerified: boolean } | null>;
  setUserRoleByEmail?: (
    email: string,
    role: "staff" | "admin" | "revoke",
    actorUid: string,
  ) => Promise<{ uid: string; email: string; role: string }>;
  sendMulticast: (message: MulticastMessageLike) => Promise<MulticastResponseLike>;
  nowMs?: () => number;
  allowedOrigins?: string[];
  rateLimitMaxRequests?: number;
}

const MAX_BATCH_WRITES = 400;
const RATE_LIMIT_WINDOW_MS = 60_000;

function normalizePhoneKey(raw: unknown): string {
  if (typeof raw !== "string") return "";
  const digits = raw.replace(/\D/g, "");
  if (digits.length < 7) return "";
  // Canonicalize bare 10-digit local numbers to default India (+91) while preserving
  // full international country codes so +44 and +91 with the same suffix stay distinct.
  if (digits.length === 10 && !raw.trim().startsWith("+")) return `91${digits}`;
  return digits;
}

function normalizeEmailKey(raw: unknown): string {
  if (typeof raw !== "string") return "";
  const clean = raw.trim().toLowerCase();
  return clean.includes("@") ? clean : "";
}

export function createApp(deps: AppDeps): Express {
  const { db, verifyIdToken, deleteAuthUser, getAuthUser, setUserRoleByEmail, sendMulticast } = deps;
  const nowMs = deps.nowMs ?? (() => Date.now());
  const rateLimitMax = deps.rateLimitMaxRequests ?? 60;
  const allowedOrigins =
    deps.allowedOrigins ??
    (process.env.ALLOWED_ORIGINS || "")
      .split(",")
      .map((o) => o.trim())
      .filter(Boolean);

  const app = express();
  app.disable("x-powered-by");
  // Trust Render's reverse proxy so req.ip reflects the real client IP for rate limiting.
  app.set("trust proxy", 1);
  app.use((req, res, next) => {
    res.setHeader("X-Content-Type-Options", "nosniff");
    res.setHeader("X-Frame-Options", "DENY");
    res.setHeader("Referrer-Policy", "no-referrer");
    if (req.path.startsWith("/api/")) {
      res.setHeader("Cache-Control", "no-store, private");
    }
    next();
  });
  app.use(
    cors({
      origin(origin, callback) {
        // Allow native mobile / curl requests that do not send an Origin header.
        if (!origin) return callback(null, true);
        if (allowedOrigins.includes(origin)) return callback(null, true);
        return callback(null, false);
      },
      methods: ["GET", "POST"],
      allowedHeaders: ["Content-Type", "Authorization", "X-Firebase-AppCheck"],
      maxAge: 600,
    }),
  );
  app.use(express.json({ limit: "64kb" }));
  app.use((err: unknown, _req: Request, res: Response, next: NextFunction) => {
    if (err instanceof SyntaxError) {
      res.status(400).json({ error: { code: "invalid-argument", message: "Malformed JSON body." } });
      return;
    }
    const status = (err as { status?: number } | null)?.status;
    if (status === 413) {
      res.status(413).json({ error: { code: "invalid-argument", message: "Request body is too large." } });
      return;
    }
    next(err);
  });

  const rateBuckets = new Map<string, { count: number; resetAt: number }>();
  function checkRateLimit(key: string, maxRequests = rateLimitMax) {
    const now = nowMs();
    const entry = rateBuckets.get(key);
    if (!entry || now >= entry.resetAt) {
      rateBuckets.set(key, { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS });
      if (rateBuckets.size > 5_000) {
        for (const [k, v] of rateBuckets) {
          if (now >= v.resetAt) rateBuckets.delete(k);
        }
        // Hard cap: evict oldest entries if all buckets are still active.
        while (rateBuckets.size > 5_000) {
          const oldestKey = rateBuckets.keys().next().value;
          if (oldestKey === undefined) break;
          rateBuckets.delete(oldestKey);
        }
      }
      return;
    }
    entry.count += 1;
    if (entry.count > maxRequests) {
      throw new ApiError(
        429,
        "resource-exhausted",
        "Too many requests. Please slow down and try again.",
      );
    }
  }

  async function commitInChunks(ops: Array<(batch: WriteBatch) => void>) {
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

  async function sendPushToUser(
    targetUid: string,
    title: string,
    body: string,
    bookingId?: string,
    channelId = CHANNEL_BOOKINGS,
    extraData?: Record<string, string>,
  ): Promise<void> {
    if (!targetUid) return;
    try {
      const snap = await db
        .collection("users")
        .doc(targetUid)
        .collection("fcmTokens")
        .limit(20)
        .get();
      if (snap.empty) return;
      const docs = snap.docs
        .map((d) => ({ ref: d.ref, token: d.get("token") }))
        .filter(
          (x): x is { ref: DocumentReference; token: string } =>
            typeof x.token === "string" && x.token.length >= 20,
        );
      if (docs.length === 0) return;

      const chunks: Array<typeof docs> = [];
      for (let i = 0; i < docs.length; i += 500) {
        chunks.push(docs.slice(i, i + 500));
      }

      const staleRefs: DocumentReference[] = [];
      for (const batchDocs of chunks) {
        const response = await sendMulticast({
          tokens: batchDocs.map((d) => d.token),
          notification: { title, body },
          data: {
            title,
            body,
            channelId,
            recipientUid: targetUid,
            ...(bookingId ? { bookingId } : {}),
            ...(extraData ?? {}),
          },
          android: {
            priority: "high",
            notification: {
              channelId,
              icon: "ic_stat_forpet",
            },
          },
        });

        response.responses.forEach((res, idx) => {
          const code = res.error?.code;
          if (
            code === "messaging/registration-token-not-registered" ||
            code === "messaging/invalid-registration-token"
          ) {
            staleRefs.push(batchDocs[idx].ref);
          }
        });
      }
      if (staleRefs.length > 0) {
        await commitInChunks(staleRefs.map((ref) => (batch) => batch.delete(ref)));
      }
    } catch (err) {
      console.warn("FCM push skipped:", err instanceof Error ? err.message : "error");
    }
  }

  async function requireAuthContext(req: Request): Promise<{ uid: string; token: AuthTokenClaims }> {
    const header = req.header("authorization") || req.header("Authorization") || "";
    if (!header.startsWith("Bearer ")) {
      throw new ApiError(401, "unauthenticated", "Please sign in to continue.");
    }
    const idToken = header.slice("Bearer ".length).trim();
    if (!idToken) {
      throw new ApiError(401, "unauthenticated", "Missing authentication token.");
    }
    let decoded: AuthTokenClaims;
    try {
      decoded = await verifyIdToken(idToken, true);
    } catch (err: unknown) {
      const code = (err as { code?: string } | null)?.code || "";
      if (
        code === "auth/internal-error" ||
        code === "auth/network-request-failed" ||
        code === "app/network-error" ||
        code === "unavailable"
      ) {
        throw new ApiError(
          503,
          "unavailable",
          "Authentication service is temporarily unavailable. Please try again.",
        );
      }
      throw new ApiError(401, "unauthenticated", "Session expired. Please sign in again.");
    }
    if (!decoded || typeof decoded.uid !== "string" || decoded.uid.length === 0) {
      throw new ApiError(401, "unauthenticated", "Invalid authentication token.");
    }
    return { uid: decoded.uid, token: decoded };
  }

  function wrap(
    handler: (
      ctx: { uid: string; token: AuthTokenClaims },
      body: Record<string, unknown>,
    ) => Promise<unknown>,
  ) {
    return async (req: Request, res: Response) => {
      try {
        const ipKey = req.ip || "unknown";
        checkRateLimit(`ip:${ipKey}`, rateLimitMax * 4);
        const authCtx = await requireAuthContext(req);
        checkRateLimit(`uid:${authCtx.uid}`, rateLimitMax);
        if (Array.isArray(req.body)) {
          throw new ApiError(400, "invalid-argument", "Request body must be a JSON object.");
        }
        const body = (req.body && typeof req.body === "object" ? req.body : {}) as Record<
          string,
          unknown
        >;
        const result = await handler(authCtx, body);
        res.status(200).json({ data: result });
      } catch (err) {
        if (err instanceof ApiError) {
          res.status(err.status).json({ error: { code: err.code, message: err.message } });
        } else {
          console.error("Unhandled API error:", err instanceof Error ? err.message : "error");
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

  let readyCache: { ok: boolean; expiresAt: number } | null = null;
  app.get("/health/ready", async (req, res) => {
    try {
      checkRateLimit(`ready:${req.ip || "unknown"}`, 30);
      const now = nowMs();
      if (readyCache && now < readyCache.expiresAt) {
        res.status(readyCache.ok ? 200 : 503).json({
          ok: readyCache.ok,
          service: "forpet-api",
          firestore: readyCache.ok ? "ready" : "unavailable",
        });
        return;
      }
      await db.collection("providers").limit(1).get();
      readyCache = { ok: true, expiresAt: now + 10_000 };
      res.json({ ok: true, service: "forpet-api", firestore: "ready" });
    } catch (err) {
      if (err instanceof ApiError) {
        res.status(err.status).json({ ok: false, service: "forpet-api", error: err.code });
        return;
      }
      readyCache = { ok: false, expiresAt: nowMs() + 5_000 };
      console.error("Readiness check failed:", err instanceof Error ? err.message : "error");
      res.status(503).json({ ok: false, service: "forpet-api", firestore: "unavailable" });
    }
  });

  app.post(
    "/api/syncStartingPrice",
    wrap(async ({ uid: providerUid }) => {
      const providerRef = db.collection("providers").doc(providerUid);
      let minPrice: number | null = null;
      await db.runTransaction(async (tx) => {
        const providerSnap = await tx.get(providerRef);
        if (!providerSnap.exists) return;

        const servicesSnap = await tx.get(providerRef.collection("services"));
        let computedMin: number | null = null;
        for (const doc of servicesSnap.docs) {
          const price = doc.get("priceInr");
          if (typeof price === "number" && Number.isFinite(price) && price > 0 && price <= MAX_PRICE_INR) {
            if (computedMin === null || price < computedMin) computedMin = Math.round(price);
          }
        }
        minPrice = computedMin;
        if (providerSnap.get("startingPriceInr") === computedMin) return;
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
    wrap(async ({ uid: ownerUid, token }, data) => {
      if (!isVerifiedUserToken(token)) {
        throw new ApiError(
          403,
          "permission-denied",
          "Please verify your email address before creating a booking request.",
        );
      }
      const providerUid = requireDocId(data.providerUid, "providerUid");
      const serviceId = requireDocId(data.serviceId, "serviceId");
      const slotId = requireDocId(data.slotId, "slotId");
      const petId = requireDocId(data.petId, "petId");
      const ownerNote = cleanText(data.note, 300);
      if (data.expectedPriceInr !== undefined && data.expectedPriceInr !== null) {
        if (typeof data.expectedPriceInr !== "number" || !Number.isFinite(data.expectedPriceInr)) {
          throw new ApiError(400, "invalid-argument", "Invalid expectedPriceInr.");
        }
      }
      if (data.expectedDurationMinutes !== undefined && data.expectedDurationMinutes !== null) {
        if (
          typeof data.expectedDurationMinutes !== "number" ||
          !Number.isFinite(data.expectedDurationMinutes)
        ) {
          throw new ApiError(400, "invalid-argument", "Invalid expectedDurationMinutes.");
        }
      }
      const expectedPriceInr =
        typeof data.expectedPriceInr === "number" ? data.expectedPriceInr : null;
      const expectedDurationMinutes =
        typeof data.expectedDurationMinutes === "number"
          ? Math.round(data.expectedDurationMinutes)
          : null;

      if (providerUid.startsWith("example-")) {
        throw new ApiError(400, "failed-precondition", "Example listings cannot be booked.");
      }
      if (providerUid === ownerUid) {
        throw new ApiError(400, "failed-precondition", "You cannot book your own listing.");
      }

      const userRef = db.collection("users").doc(ownerUid);
      const configRef = db.collection("appConfig").doc("global");
      const petRef = userRef.collection("pets").doc(petId);
      const providerRef = db.collection("providers").doc(providerUid);
      const serviceRef = providerRef.collection("services").doc(serviceId);
      const slotRef = providerRef.collection("openTimes").doc(slotId);
      const bookingRef = db.collection("bookings").doc();

      await db.runTransaction(async (tx) => {
        const [configSnap, userSnap, petSnap, providerSnap, serviceSnap, slotSnap] =
          await Promise.all([
            tx.get(configRef),
            tx.get(userRef),
            tx.get(petRef),
            tx.get(providerRef),
            tx.get(serviceRef),
            tx.get(slotRef),
          ]);

        if (configSnap.exists && configSnap.get("bookingEnabled") === false) {
          throw new ApiError(
            503,
            "unavailable",
            "New bookings are temporarily paused for maintenance. Please try again later.",
          );
        }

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
        if (!petSnap.exists) {
          throw new ApiError(404, "not-found", "Selected pet was not found.");
        }
        if (!providerSnap.exists) {
          throw new ApiError(404, "not-found", "This provider is no longer available.");
        }
        const providerData = providerSnap.data() as DocumentData;
        if (!isProviderApprovedAndActive(providerData)) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This provider listing is not approved for bookings yet.",
          );
        }
        if (!ALLOWED_SERVICE_TYPES.has(providerData.serviceType)) {
          throw new ApiError(400, "failed-precondition", "Invalid provider service type.");
        }
        if (!serviceSnap.exists) {
          throw new ApiError(404, "not-found", "Selected service was not found.");
        }
        if (!slotSnap.exists) {
          throw new ApiError(404, "not-found", "This open time slot is no longer available.");
        }

        const slotData = slotSnap.data() as DocumentData;
        if (slotData.status !== "open") {
          throw new ApiError(400, "failed-precondition", "This time slot has already been booked.");
        }
        const reqStartMs = toMillis(slotData.startAt);
        if (reqStartMs === null) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This time slot is missing a valid start time.",
          );
        }
        if (reqStartMs <= nowMs()) {
          throw new ApiError(400, "failed-precondition", "This time slot has already passed.");
        }

        const serviceData = serviceSnap.data() as DocumentData;
        const durationMinutes = validateDurationMinutes(serviceData.durationMinutes);
        const authoritativePriceInr = validatePriceInr(serviceData.priceInr);
        if (
          expectedPriceInr !== null &&
          Math.abs(authoritativePriceInr - expectedPriceInr) > 0.001
        ) {
          throw new ApiError(
            409,
            "failed-precondition",
            "This service price changed. Please review the latest price before booking.",
          );
        }
        if (expectedDurationMinutes !== null && durationMinutes !== expectedDurationMinutes) {
          throw new ApiError(
            409,
            "failed-precondition",
            "This service duration changed. Please review the updated duration before booking.",
          );
        }
        const reqEndMs = reqStartMs + durationMinutes * 60_000;
        const slotStartTs = Timestamp.fromMillis(reqStartMs);
        const slotEndTs = Timestamp.fromMillis(reqEndMs);

        const existingQuery = db
          .collection("bookings")
          .where("ownerUid", "==", ownerUid)
          .where("providerUid", "==", providerUid)
          .where("slotId", "==", slotId)
          .where("status", "==", "waiting");
        const confirmedQuery = db
          .collection("bookings")
          .where("providerUid", "==", providerUid)
          .where("status", "==", "confirmed");
        const ownerConfirmedQuery = db
          .collection("bookings")
          .where("ownerUid", "==", ownerUid)
          .where("status", "==", "confirmed");
        const overlappingSlotsQuery = providerRef
          .collection("openTimes")
          .where("startAt", ">=", slotStartTs)
          .where("startAt", "<", slotEndTs);

        const [existingSnap, confirmedSnap, ownerConfirmedSnap, overlappingSlotsSnap] =
          await Promise.all([
            tx.get(existingQuery),
            tx.get(confirmedQuery),
            tx.get(ownerConfirmedQuery),
            tx.get(overlappingSlotsQuery),
          ]);

        if (!existingSnap.empty) {
          throw new ApiError(
            409,
            "already-exists",
            "You already have a waiting request for this time slot.",
          );
        }

        for (const confirmedDoc of confirmedSnap.docs) {
          const interval = resolveBookingIntervalMs(confirmedDoc.data(), DEFAULT_DURATION_MINUTES);
          if (interval && intervalsOverlap(interval.startMs, interval.endMs, reqStartMs, reqEndMs)) {
            throw new ApiError(
              400,
              "failed-precondition",
              "This time overlaps an existing confirmed booking for the selected service duration.",
            );
          }
        }

        for (const ownerDoc of ownerConfirmedSnap.docs) {
          if (ownerDoc.get("petSnapshot")?.petId !== petId) continue;
          const interval = resolveBookingIntervalMs(ownerDoc.data(), DEFAULT_DURATION_MINUTES);
          if (interval && intervalsOverlap(interval.startMs, interval.endMs, reqStartMs, reqEndMs)) {
            throw new ApiError(
              409,
              "failed-precondition",
              "This pet already has a confirmed booking that overlaps this time.",
            );
          }
        }

        for (const sDoc of overlappingSlotsSnap.docs) {
          if (sDoc.get("status") === "booked") {
            throw new ApiError(
              400,
              "failed-precondition",
              "This time overlaps an already booked time slot for the selected service duration.",
            );
          }
        }

        const petData = petSnap.data() as DocumentData;
        const now = FieldValue.serverTimestamp();

        tx.set(bookingRef, {
          ownerUid,
          providerUid,
          slotId,
          status: "waiting",
          ownerName,
          ownerNote,
          // ownerPhone intentionally omitted while waiting (stored in private/contact on confirm)
          ownerDeleted: false,
          providerDeleted: false,
          reviewSubmitted: false,
          serviceSnapshot: {
            serviceId,
            name: serviceData.name,
            durationMinutes,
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
            slotStartAt: slotStartTs,
            slotEndAt: slotEndTs,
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
        CHANNEL_BOOKINGS,
      );
      return { bookingId: bookingRef.id };
    }),
  );

  app.post(
    "/api/confirmBooking",
    wrap(async ({ uid: providerUid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const bookingRef = db.collection("bookings").doc(bookingId);
      let autoDeclinedCount = 0;
      let confirmedOwnerUid = "";
      const autoDeclinedNotifications: Array<{ uid: string; bookingId: string }> = [];

      await db.runTransaction(async (tx) => {
        autoDeclinedCount = 0;
        autoDeclinedNotifications.length = 0;
        const bookingSnap = await tx.get(bookingRef);
        if (!bookingSnap.exists) throw new ApiError(404, "not-found", "Booking request not found.");
        const booking = bookingSnap.data() as DocumentData;
        if (booking.providerUid !== providerUid) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only the provider can confirm this booking request.",
          );
        }
        if (booking.status !== "waiting") {
          throw new ApiError(400, "failed-precondition", "Only waiting requests can be confirmed.");
        }

        const providerRef = db.collection("providers").doc(providerUid);
        const slotRef = providerRef.collection("openTimes").doc(booking.slotId);
        const ownerRef = db.collection("users").doc(booking.ownerUid);

        const reqInterval = resolveBookingIntervalMs(booking, DEFAULT_DURATION_MINUTES);
        if (!reqInterval) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This booking request is missing a valid start time.",
          );
        }
        const { startMs: reqStartMs, endMs: reqEndMs } = reqInterval;
        if (reqStartMs <= nowMs()) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This booking request has already expired and cannot be confirmed.",
          );
        }
        const startTs = Timestamp.fromMillis(reqStartMs);
        const endTs = Timestamp.fromMillis(reqEndMs);

        const confirmedBookingsQuery = db
          .collection("bookings")
          .where("providerUid", "==", providerUid)
          .where("status", "==", "confirmed");
        const ownerConfirmedQuery = db
          .collection("bookings")
          .where("ownerUid", "==", booking.ownerUid)
          .where("status", "==", "confirmed");
        const waitingBookingsQuery = db
          .collection("bookings")
          .where("providerUid", "==", providerUid)
          .where("status", "==", "waiting");
        const overlappingSlotsQuery = providerRef
          .collection("openTimes")
          .where("startAt", ">=", startTs)
          .where("startAt", "<", endTs);

        const [
          slotSnap,
          providerSnap,
          ownerSnap,
          confirmedSnap,
          ownerConfirmedSnap,
          waitingSnap,
          overlappingSlotsSnap,
        ] = await Promise.all([
          tx.get(slotRef),
          tx.get(providerRef),
          tx.get(ownerRef),
          tx.get(confirmedBookingsQuery),
          tx.get(ownerConfirmedQuery),
          tx.get(waitingBookingsQuery),
          tx.get(overlappingSlotsQuery),
        ]);

        if (!providerSnap.exists || !isProviderApprovedAndActive(providerSnap.data())) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This provider listing is not currently active for bookings.",
          );
        }
        if (!slotSnap.exists) {
          throw new ApiError(400, "failed-precondition", "This open time slot was removed.");
        }
        if (slotSnap.get("status") !== "open") {
          throw new ApiError(
            400,
            "failed-precondition",
            "This time slot is already confirmed for another booking.",
          );
        }

        for (const confirmedDoc of confirmedSnap.docs) {
          const interval = resolveBookingIntervalMs(confirmedDoc.data(), DEFAULT_DURATION_MINUTES);
          if (interval && intervalsOverlap(interval.startMs, interval.endMs, reqStartMs, reqEndMs)) {
            throw new ApiError(
              400,
              "failed-precondition",
              "This booking overlaps an existing confirmed booking.",
            );
          }
        }

        const requestedPetId =
          typeof booking.petSnapshot?.petId === "string" ? booking.petSnapshot.petId : "";
        if (requestedPetId.length > 0) {
          for (const ownerDoc of ownerConfirmedSnap.docs) {
            if (ownerDoc.id === bookingId) continue;
            if (ownerDoc.get("petSnapshot")?.petId !== requestedPetId) continue;
            const interval = resolveBookingIntervalMs(ownerDoc.data(), DEFAULT_DURATION_MINUTES);
            if (interval && intervalsOverlap(interval.startMs, interval.endMs, reqStartMs, reqEndMs)) {
              throw new ApiError(
                409,
                "failed-precondition",
                "This pet already has another confirmed booking at an overlapping time.",
              );
            }
          }
        }

        for (const sDoc of overlappingSlotsSnap.docs) {
          if (sDoc.get("status") !== "open") {
            throw new ApiError(
              400,
              "failed-precondition",
              "An overlapping time slot is already booked.",
            );
          }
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
        const phoneExpiresAt = Timestamp.fromMillis(reqEndMs + PHONE_GRACE_MS);
        confirmedOwnerUid = typeof booking.ownerUid === "string" ? booking.ownerUid : "";

        const slotsToBook = new Map<string, DocumentReference>();
        slotsToBook.set(slotRef.id, slotRef);
        for (const sDoc of overlappingSlotsSnap.docs) {
          slotsToBook.set(sDoc.id, sDoc.ref);
        }
        const blockedSlotIds: string[] = [];
        for (const [id, ref] of slotsToBook) {
          tx.update(ref, { status: "booked", updatedAt: now });
          blockedSlotIds.push(id);
        }

        const contactRef = bookingRef.collection("private").doc("contact");
        tx.set(contactRef, {
          ownerUid: confirmedOwnerUid,
          providerUid,
          ownerPhone,
          status: "confirmed",
          expiresAt: phoneExpiresAt,
        });

        tx.update(bookingRef, {
          status: "confirmed",
          ownerName,
          blockedSlotIds,
          ownerPhoneExpiresAt: phoneExpiresAt,
          ownerPhoneHidden: false,
          confirmedAt: now,
          updatedAt: now,
        });

        for (const doc of waitingSnap.docs) {
          if (doc.id === bookingId) continue;
          const wData = doc.data();
          const wInterval = resolveBookingIntervalMs(wData, DEFAULT_DURATION_MINUTES);
          const sameSlot = wData.slotId === booking.slotId;
          const overlaps =
            sameSlot ||
            (wInterval !== null &&
              intervalsOverlap(wInterval.startMs, wInterval.endMs, reqStartMs, reqEndMs));
          if (overlaps) {
            tx.update(doc.ref, {
              status: "declined",
              declineReason: "This time slot was confirmed for another booking.",
              respondedAt: now,
              updatedAt: now,
            });
            autoDeclinedCount += 1;
            const competingOwner = doc.get("ownerUid");
            if (typeof competingOwner === "string" && competingOwner.length > 0) {
              autoDeclinedNotifications.push({ uid: competingOwner, bookingId: doc.id });
            }
          }
        }
      });

      void sendPushToUser(
        confirmedOwnerUid,
        "Booking confirmed",
        "Your pet care booking is confirmed. Tap to view details and contact info.",
        bookingId,
        CHANNEL_BOOKINGS,
      );
      for (const item of autoDeclinedNotifications) {
        void sendPushToUser(
          item.uid,
          "Time slot taken",
          "Another booking was confirmed for that time slot. Tap to pick another time.",
          item.bookingId,
          CHANNEL_BOOKINGS,
        );
      }
      return { status: "confirmed", autoDeclinedCount };
    }),
  );

  app.post(
    "/api/declineBooking",
    wrap(async ({ uid: providerUid }, data) => {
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
          throw new ApiError(
            403,
            "permission-denied",
            "Only the provider can decline this request.",
          );
        }
        if (booking.status !== "waiting") {
          throw new ApiError(400, "failed-precondition", "Only waiting requests can be declined.");
        }
        declinedOwnerUid = typeof booking.ownerUid === "string" ? booking.ownerUid : "";
        const now = FieldValue.serverTimestamp();
        tx.update(bookingRef, {
          status: "declined",
          declineReason: reason,
          respondedAt: now,
          updatedAt: now,
        });
      });

      void sendPushToUser(declinedOwnerUid, "Booking declined", reason, bookingId, CHANNEL_BOOKINGS);
      return { status: "declined" };
    }),
  );

  app.post(
    "/api/cancelBooking",
    wrap(async ({ uid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const rawReason = typeof data.reason === "string" ? data.reason.trim().slice(0, 240) : "";
      const expectedStatus =
        typeof data.expectedStatus === "string" ? data.expectedStatus.trim() : "";
      const bookingRef = db.collection("bookings").doc(bookingId);
      let counterpartyUid = "";
      let cancelledBy: "owner" | "provider" = "owner";
      let reopenedSlotsCount = 0;

      await db.runTransaction(async (tx) => {
        reopenedSlotsCount = 0;
        const snap = await tx.get(bookingRef);
        if (!snap.exists) throw new ApiError(404, "not-found", "Booking request not found.");
        const booking = snap.data() as DocumentData;
        const isOwner = booking.ownerUid === uid;
        const isProvider = booking.providerUid === uid;

        if (!isOwner && !isProvider) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only the booking owner or provider can cancel this booking.",
          );
        }

        if (expectedStatus.length > 0 && booking.status !== expectedStatus) {
          throw new ApiError(
            409,
            "failed-precondition",
            "This booking status changed. Please refresh and try again.",
          );
        }

        if (isProvider && booking.status === "waiting") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Please decline waiting requests instead of cancelling.",
          );
        }

        if (booking.status !== "waiting" && booking.status !== "confirmed") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Only waiting or confirmed bookings can be cancelled.",
          );
        }

        cancelledBy = isOwner ? "owner" : "provider";
        counterpartyUid = isOwner
          ? typeof booking.providerUid === "string"
            ? booking.providerUid
            : ""
          : typeof booking.ownerUid === "string"
            ? booking.ownerUid
            : "";

        const slotIdsToReopen: string[] = [];
        if (Array.isArray(booking.blockedSlotIds) && booking.blockedSlotIds.length > 0) {
          for (const id of booking.blockedSlotIds) {
            if (typeof id === "string" && id.length > 0 && !slotIdsToReopen.includes(id)) {
              slotIdsToReopen.push(id);
            }
          }
        } else if (typeof booking.slotId === "string" && booking.slotId.length > 0) {
          slotIdsToReopen.push(booking.slotId);
        }

        let slotSnaps: FirebaseFirestore.DocumentSnapshot[] = [];
        let otherConfirmedBookings: Array<{ id: string; data: DocumentData }> = [];

        if (booking.status === "confirmed" && typeof booking.providerUid === "string") {
          const openTimesCol = db
            .collection("providers")
            .doc(booking.providerUid)
            .collection("openTimes");
          const slotRefs = slotIdsToReopen.map((id) => openTimesCol.doc(id));
          const confirmedQuery = db
            .collection("bookings")
            .where("providerUid", "==", booking.providerUid)
            .where("status", "==", "confirmed");

          const [confirmedSnap, ...fetchedSlots] = await Promise.all([
            tx.get(confirmedQuery),
            ...slotRefs.map((ref) => tx.get(ref)),
          ]);
          slotSnaps = fetchedSlots;
          otherConfirmedBookings = confirmedSnap.docs.map((d) => ({ id: d.id, data: d.data() }));
        }

        const now = FieldValue.serverTimestamp();
        for (const slotSnap of slotSnaps) {
          if (!slotSnap.exists || slotSnap.get("status") !== "booked") continue;
          const slotStartMs = toMillis(slotSnap.get("startAt"));
          if (slotStartMs === null) continue;
          if (
            !isSlotCoveredByOtherConfirmedBooking(
              slotSnap.id,
              slotStartMs,
              otherConfirmedBookings,
              bookingId,
            )
          ) {
            tx.update(slotSnap.ref, { status: "open", updatedAt: now });
            reopenedSlotsCount += 1;
          }
        }

        const contactRef = bookingRef.collection("private").doc("contact");
        tx.delete(contactRef);

        const cancelReason =
          rawReason || (cancelledBy === "provider" ? "The provider cancelled this confirmed booking." : "");

        const bookingUpdates: Record<string, unknown> = {
          status: "cancelled",
          cancelledBy,
          cancelReason,
          ownerPhone: FieldValue.delete(),
          ownerPhoneExpiresAt: FieldValue.delete(),
          cancelledAt: now,
          updatedAt: now,
        };
        if (cancelReason.length > 0) {
          bookingUpdates.declineReason = cancelReason;
        }
        tx.update(bookingRef, bookingUpdates);
      });

      const pushBody =
        cancelledBy === "owner"
          ? "A pet owner cancelled their booking."
          : "The provider cancelled your confirmed booking. Tap to view details.";
      void sendPushToUser(
        counterpartyUid,
        "Booking cancelled",
        pushBody,
        bookingId,
        CHANNEL_BOOKINGS,
      );
      return { status: "cancelled", reopenedSlotsCount };
    }),
  );

  app.post(
    "/api/completeBooking",
    wrap(async ({ uid: providerUid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const bookingRef = db.collection("bookings").doc(bookingId);
      let completedOwnerUid = "";

      await db.runTransaction(async (tx) => {
        const snap = await tx.get(bookingRef);
        if (!snap.exists) throw new ApiError(404, "not-found", "Booking not found.");
        const booking = snap.data() as DocumentData;
        if (booking.providerUid !== providerUid) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only the provider can mark this booking as completed.",
          );
        }
        if (booking.status !== "confirmed") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Only confirmed bookings can be marked as completed.",
          );
        }
        const slotStartMs = toMillis(booking.providerSnapshot?.slotStartAt);
        if (slotStartMs !== null && slotStartMs > nowMs()) {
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

        tx.delete(bookingRef.collection("private").doc("contact"));
        tx.update(bookingRef, {
          status: "completed",
          ownerPhone: FieldValue.delete(),
          ownerPhoneExpiresAt: FieldValue.delete(),
          completedAt: now,
          updatedAt: now,
        });
        if (ownerSnap.exists) {
          tx.update(ownerRef, { loyaltyPoints: FieldValue.increment(10), updatedAt: now });
        }
      });

      void sendPushToUser(
        completedOwnerUid,
        "Booking completed",
        "Your booking is marked complete (+10 loyalty points). Tap to leave a review!",
        bookingId,
        CHANNEL_BOOKINGS,
      );
      return { status: "completed" };
    }),
  );

  app.post(
    "/api/revokeBookingPhone",
    wrap(async ({ uid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const bookingRef = db.collection("bookings").doc(bookingId);

      await db.runTransaction(async (tx) => {
        const snap = await tx.get(bookingRef);
        if (!snap.exists) throw new ApiError(404, "not-found", "Booking not found.");
        const booking = snap.data() as DocumentData;
        if (booking.ownerUid !== uid) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only the pet owner can hide their phone number.",
          );
        }
        if (booking.status !== "confirmed") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Phone sharing can only be hidden on confirmed bookings.",
          );
        }

        const now = FieldValue.serverTimestamp();
        tx.delete(bookingRef.collection("private").doc("contact"));
        tx.update(bookingRef, {
          ownerPhoneHidden: true,
          ownerPhone: FieldValue.delete(),
          ownerPhoneExpiresAt: FieldValue.delete(),
          updatedAt: now,
        });
      });

      return { hidden: true };
    }),
  );

  app.post(
    "/api/saveServiceReport",
    wrap(async ({ uid: providerUid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const mood = typeof data.mood === "string" ? data.mood.trim().slice(0, 60) : "";
      const food = typeof data.food === "string" ? data.food.trim().slice(0, 120) : "";
      const medicine = typeof data.medicine === "string" ? data.medicine.trim().slice(0, 120) : "";
      const notes = typeof data.notes === "string" ? data.notes.trim().slice(0, 400) : "";
      if (!mood && !food && !medicine && !notes) {
        throw new ApiError(
          400,
          "invalid-argument",
          "Please fill in at least one field before saving the visit report.",
        );
      }

      const bookingRef = db.collection("bookings").doc(bookingId);
      await db.runTransaction(async (tx) => {
        const snap = await tx.get(bookingRef);
        if (!snap.exists) throw new ApiError(404, "not-found", "Booking not found.");
        const booking = snap.data() as DocumentData;
        if (booking.providerUid !== providerUid) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only the provider can write a service report.",
          );
        }
        if (booking.status !== "confirmed" && booking.status !== "completed") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Service reports can only be added to confirmed or completed bookings.",
          );
        }
        const reportStartMs = toMillis(booking.providerSnapshot?.slotStartAt);
        if (
          booking.status === "confirmed" &&
          reportStartMs !== null &&
          reportStartMs > nowMs()
        ) {
          throw new ApiError(
            400,
            "failed-precondition",
            "Service reports can only be added once the visit has started.",
          );
        }
        const now = FieldValue.serverTimestamp();
        tx.update(bookingRef, {
          serviceReport: { mood, food, medicine, notes, updatedAt: now },
          updatedAt: now,
        });
      });

      return { saved: true };
    }),
  );

  app.post(
    "/api/removeOpenTime",
    wrap(async ({ uid: providerUid }, data) => {
      const slotId = requireNonEmptyString(data.slotId, "slotId");
      const slotRef = db
        .collection("providers")
        .doc(providerUid)
        .collection("openTimes")
        .doc(slotId);
      let declinedCount = 0;
      const declinedNotifications: Array<{ uid: string; bookingId: string }> = [];

      await db.runTransaction(async (tx) => {
        declinedCount = 0;
        declinedNotifications.length = 0;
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
          const ownerUid = doc.get("ownerUid");
          if (typeof ownerUid === "string" && ownerUid.length > 0) {
            declinedNotifications.push({ uid: ownerUid, bookingId: doc.id });
          }
        }

        tx.delete(slotRef);
      });

      for (const item of declinedNotifications) {
        void sendPushToUser(
          item.uid,
          "Time slot removed",
          "The provider removed this time slot. Tap to pick another available time.",
          item.bookingId,
          CHANNEL_BOOKINGS,
        );
      }

      return { removed: true, declinedCount };
    }),
  );

  app.post(
    "/api/submitReview",
    wrap(async ({ uid: ownerUid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      const rating = data.rating;
      if (typeof rating !== "number" || !Number.isInteger(rating) || rating < 1 || rating > 5) {
        throw new ApiError(
          400,
          "invalid-argument",
          "Rating must be a whole number between 1 and 5.",
        );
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
          throw new ApiError(
            400,
            "failed-precondition",
            "You can only review a completed booking.",
          );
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
        if (!providerSnap.exists) {
          throw new ApiError(404, "not-found", "This provider is no longer available.");
        }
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

  app.post(
    "/api/sendBookingMessage",
    wrap(async ({ uid }, data) => {
      const bookingId = requireNonEmptyString(data.bookingId, "bookingId");
      if (typeof data.text !== "string") {
        throw new ApiError(400, "invalid-argument", "Message must be 1–500 characters.");
      }
      const text = data.text.trim();
      if (text.length < 1 || text.length > 500) {
        throw new ApiError(400, "invalid-argument", "Message must be 1–500 characters.");
      }

      const rawClientMsgId =
        typeof data.clientMessageId === "string" ? data.clientMessageId.trim() : "";
      const clientMessageId = /^[A-Za-z0-9_-]{8,64}$/.test(rawClientMsgId)
        ? rawClientMsgId
        : "";

      const bookingRef = db.collection("bookings").doc(bookingId);
      const userRef = db.collection("users").doc(uid);
      const msgRef = clientMessageId
        ? bookingRef.collection("messages").doc(clientMessageId)
        : bookingRef.collection("messages").doc();

      let senderName = "forpet User";
      let recipientUid = "";
      let duplicate = false;

      await db.runTransaction(async (tx) => {
        const [bookingSnap, userSnap, existingMsgSnap] = await Promise.all([
          tx.get(bookingRef),
          tx.get(userRef),
          clientMessageId ? tx.get(msgRef) : Promise.resolve(null),
        ]);

        if (!bookingSnap.exists) {
          throw new ApiError(404, "not-found", "Booking not found.");
        }
        const booking = bookingSnap.data() as DocumentData;
        const isOwner = booking.ownerUid === uid;
        const isProvider = booking.providerUid === uid;
        if (!isOwner && !isProvider) {
          throw new ApiError(
            403,
            "permission-denied",
            "Only booking participants can send messages.",
          );
        }
        if (existingMsgSnap && existingMsgSnap.exists) {
          const prevSender = existingMsgSnap.get("senderUid");
          const prevText = existingMsgSnap.get("text");
          if (prevSender === uid && prevText === text) {
            duplicate = true;
            return;
          }
          throw new ApiError(
            409,
            "already-exists",
            "A message with this ID was already sent with different content.",
          );
        }
        if (booking.ownerDeleted === true || booking.providerDeleted === true) {
          throw new ApiError(
            400,
            "failed-precondition",
            "Chat is closed because a participant deleted their account.",
          );
        }
        if (!CHAT_ALLOWED_BOOKING_STATUSES.has(booking.status)) {
          throw new ApiError(
            400,
            "failed-precondition",
            "Chat is closed for declined or cancelled bookings.",
          );
        }

        const userDocName =
          userSnap.exists && typeof userSnap.get("name") === "string"
            ? userSnap.get("name").trim()
            : "";
        const fallbackName = isOwner
          ? typeof booking.ownerName === "string"
            ? booking.ownerName.trim()
            : ""
          : typeof booking.providerSnapshot?.businessName === "string"
            ? booking.providerSnapshot.businessName.trim()
            : "";
        senderName = (userDocName || fallbackName || "forpet User").slice(0, 80);

        tx.set(msgRef, {
          senderUid: uid,
          senderName,
          text,
          createdAt: FieldValue.serverTimestamp(),
        });

        recipientUid = isOwner
          ? typeof booking.providerUid === "string"
            ? booking.providerUid
            : ""
          : typeof booking.ownerUid === "string"
            ? booking.ownerUid
            : "";
      });

      if (!duplicate) {
        void sendPushToUser(
          recipientUid,
          senderName,
          text.slice(0, 140),
          bookingId,
          CHANNEL_CHAT,
          { type: "chat" },
        );
      }

      return { messageId: msgRef.id, sent: true, duplicate };
    }),
  );

  app.post(
    "/api/admin/reviewProvider",
    wrap(async ({ uid, token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(
          403,
          "permission-denied",
          "Staff or admin privileges are required to review provider listings.",
        );
      }
      const providerUid = requireNonEmptyString(data.providerUid, "providerUid");
      const decision = data.decision;
      if (decision !== "approved" && decision !== "rejected") {
        throw new ApiError(
          400,
          "invalid-argument",
          "Decision must be either 'approved' or 'rejected'.",
        );
      }
      if (decision === "approved" && getAuthUser) {
        const providerAuthUser = await getAuthUser(providerUid).catch(() => null);
        if (!providerAuthUser?.emailVerified) {
          throw new ApiError(
            400,
            "failed-precondition",
            "Cannot approve a provider listing until the provider's email is verified.",
          );
        }
      }
      const cleanReason = typeof data.reason === "string" ? data.reason.trim().slice(0, 240) : "";
      const allowDuplicate = data.allowDuplicate === true;
      const rejectionReason =
        decision === "approved"
          ? ""
          : cleanReason || "Listing did not meet verification requirements.";

      const providerRef = db.collection("providers").doc(providerUid);
      const verificationRef = providerRef.collection("private").doc("verification");
      const userRef = db.collection("users").doc(providerUid);
      const declinedWaitingNotifications: Array<{ uid: string; bookingId: string }> = [];
      const cancelledConfirmedNotifications: Array<{ uid: string; bookingId: string }> = [];

      await db.runTransaction(async (tx) => {
        declinedWaitingNotifications.length = 0;
        cancelledConfirmedNotifications.length = 0;
        const waitingQuery = db
          .collection("bookings")
          .where("providerUid", "==", providerUid)
          .where("status", "==", "waiting");
        const confirmedQuery = db
          .collection("bookings")
          .where("providerUid", "==", providerUid)
          .where("status", "==", "confirmed");
        const approvedProvidersQuery = db
          .collection("providers")
          .where("approvalStatus", "==", "approved");
        const [providerSnap, verificationSnap, userSnap, waitingSnap, confirmedSnap, approvedSnap] =
          await Promise.all([
            tx.get(providerRef),
            tx.get(verificationRef),
            decision === "approved" && !allowDuplicate ? tx.get(userRef) : Promise.resolve(null),
            decision === "rejected" ? tx.get(waitingQuery) : Promise.resolve(null),
            decision === "rejected" ? tx.get(confirmedQuery) : Promise.resolve(null),
            decision === "approved" && !allowDuplicate
              ? tx.get(approvedProvidersQuery)
              : Promise.resolve(null),
          ]);
        if (!providerSnap.exists) {
          throw new ApiError(404, "not-found", "Provider listing not found.");
        }
        if (decision === "approved" && !verificationSnap.exists) {
          throw new ApiError(
            400,
            "failed-precondition",
            "Cannot approve a provider listing without verification details.",
          );
        }

        if (decision === "approved" && !allowDuplicate && approvedSnap && !approvedSnap.empty) {
          const candidatePhoneKey = normalizePhoneKey(verificationSnap.get("businessPhone"));
          const candidateEmailKey = normalizeEmailKey(userSnap?.get("email"));
          const others = approvedSnap.docs.filter((d) => d.id !== providerUid);
          if (others.length > 0 && (candidatePhoneKey || candidateEmailKey)) {
            const otherReads = await Promise.all(
              others.map(async (otherDoc) => {
                const [otherVer, otherUser] = await Promise.all([
                  candidatePhoneKey
                    ? tx.get(otherDoc.ref.collection("private").doc("verification"))
                    : Promise.resolve(null),
                  candidateEmailKey
                    ? tx.get(db.collection("users").doc(otherDoc.id))
                    : Promise.resolve(null),
                ]);
                return { id: otherDoc.id, otherVer, otherUser };
              }),
            );
            for (const item of otherReads) {
              if (
                candidatePhoneKey &&
                item.otherVer?.exists &&
                normalizePhoneKey(item.otherVer.get("businessPhone")) === candidatePhoneKey
              ) {
                throw new ApiError(
                  409,
                  "already-exists",
                  "Another approved provider is already using this business phone number.",
                );
              }
              if (
                candidateEmailKey &&
                item.otherUser?.exists &&
                normalizeEmailKey(item.otherUser.get("email")) === candidateEmailKey
              ) {
                throw new ApiError(
                  409,
                  "already-exists",
                  "Another approved provider is already using this email address.",
                );
              }
            }
          }
        }

        const currentMs = nowMs();
        const futureConfirmedDocs = (confirmedSnap?.docs ?? []).filter((cDoc) => {
          const startMs = toMillis(cDoc.get("providerSnapshot")?.slotStartAt);
          return startMs === null || startMs > currentMs;
        });

        const slotRefById = new Map<string, FirebaseFirestore.DocumentReference>();
        for (const cDoc of futureConfirmedDocs) {
          const slotIds = Array.isArray(cDoc.get("blockedSlotIds"))
            ? (cDoc.get("blockedSlotIds") as string[])
            : [];
          const primarySlotId = cDoc.get("slotId");
          for (const sid of [...slotIds, ...(typeof primarySlotId === "string" ? [primarySlotId] : [])]) {
            if (sid && !slotRefById.has(sid)) {
              slotRefById.set(sid, providerRef.collection("openTimes").doc(sid));
            }
          }
        }
        const slotSnaps =
          slotRefById.size > 0
            ? await Promise.all([...slotRefById.values()].map((ref) => tx.get(ref)))
            : [];

        const now = FieldValue.serverTimestamp();
        tx.update(providerRef, {
          approvalStatus: decision,
          isActive: decision === "approved",
          rejectionReason,
          updatedAt: now,
        });
        if (verificationSnap.exists) {
          tx.update(verificationRef, {
            decision,
            rejectionReason,
            reviewedByUid: uid,
            reviewedAt: now,
          });
        }
        if (waitingSnap && !waitingSnap.empty) {
          for (const wDoc of waitingSnap.docs) {
            tx.update(wDoc.ref, {
              status: "declined",
              declineReason: "This provider listing is no longer approved for bookings.",
              respondedAt: now,
              updatedAt: now,
            });
            const ownerUid = wDoc.get("ownerUid");
            if (typeof ownerUid === "string" && ownerUid.length > 0) {
              declinedWaitingNotifications.push({ uid: ownerUid, bookingId: wDoc.id });
            }
          }
        }
        for (const cDoc of futureConfirmedDocs) {
          tx.delete(cDoc.ref.collection("private").doc("contact"));
          tx.update(cDoc.ref, {
            status: "cancelled",
            cancelledBy: "provider",
            cancelReason: "This provider listing is no longer approved for bookings.",
            ownerPhone: FieldValue.delete(),
            ownerPhoneExpiresAt: FieldValue.delete(),
            cancelledAt: now,
            updatedAt: now,
          });
          const ownerUid = cDoc.get("ownerUid");
          if (typeof ownerUid === "string" && ownerUid.length > 0) {
            cancelledConfirmedNotifications.push({ uid: ownerUid, bookingId: cDoc.id });
          }
        }
        for (const slotSnap of slotSnaps) {
          if (slotSnap.exists && slotSnap.get("status") === "booked") {
            tx.update(slotSnap.ref, { status: "open", updatedAt: now });
          }
        }
        tx.set(db.collection("adminAuditLogs").doc(), {
          action: "provider_review",
          actorUid: uid,
          providerUid,
          decision,
          reason: rejectionReason,
          createdAt: now,
        });
      });

      void sendPushToUser(
        providerUid,
        decision === "approved" ? "Listing approved" : "Listing needs updates",
        decision === "approved"
          ? "Your provider listing has been approved and is now live on forpet."
          : rejectionReason,
        undefined,
        CHANNEL_BOOKINGS,
        { type: "provider_review" },
      );
      for (const item of declinedWaitingNotifications) {
        void sendPushToUser(
          item.uid,
          "Booking request declined",
          "This provider listing is no longer approved for bookings.",
          item.bookingId,
          CHANNEL_BOOKINGS,
        );
      }
      for (const item of cancelledConfirmedNotifications) {
        void sendPushToUser(
          item.uid,
          "Confirmed booking cancelled",
          "This provider listing is no longer approved for bookings.",
          item.bookingId,
          CHANNEL_BOOKINGS,
        );
      }

      return { providerUid, approvalStatus: decision };
    }),
  );

  app.post(
    "/api/deleteAccount",
    wrap(async ({ uid }) => {
      const userRef = db.collection("users").doc(uid);
      const providerRef = db.collection("providers").doc(uid);
      const deletionRef = db.collection("accountDeletions").doc(uid);
      // Write a retry marker first so a failed final step leaves a clear pending state.
      await deletionRef.set(
        { uid, status: "pending", startedAt: FieldValue.serverTimestamp() },
        { merge: true },
      );

      const ownerBookingsSnap = await db
        .collection("bookings")
        .where("ownerUid", "==", uid)
        .get();
      if (!ownerBookingsSnap.empty) {
        const ops: Array<(batch: WriteBatch) => void> = [];
        const currentMs = nowMs();
        for (const doc of ownerBookingsSnap.docs) {
          const status = doc.get("status");
          const slotStartMs = toMillis(doc.get("providerSnapshot")?.slotStartAt);
          const rawPetSnap = doc.get("petSnapshot");
          const prevPetSnap =
            rawPetSnap && typeof rawPetSnap === "object"
              ? { ...(rawPetSnap as Record<string, unknown>) }
              : {};
          const updates: Record<string, unknown> = {
            ownerName: "Deleted user",
            ownerNote: "",
            ownerPhone: FieldValue.delete(),
            ownerPhoneExpiresAt: FieldValue.delete(),
            ownerDeleted: true,
            petSnapshot: {
              ...prevPetSnap,
              name: "Pet",
              notes: "",
              allergies: "",
            },
            updatedAt: FieldValue.serverTimestamp(),
          };
          const bookedProviderId = doc.get("providerUid");
          if (typeof bookedProviderId === "string" && bookedProviderId.length > 0) {
            ops.push((batch) => {
              batch.delete(
                db.collection("providers").doc(bookedProviderId).collection("customerNotes").doc(uid),
              );
            });
          }
          if (status === "waiting") {
            updates.status = "cancelled";
            updates.cancelledAt = FieldValue.serverTimestamp();
            updates.cancelReason = "The pet owner account was deleted.";
          } else if (status === "confirmed") {
            const isFutureOrUnknown = slotStartMs === null || slotStartMs > currentMs;
            if (isFutureOrUnknown || doc.get("providerDeleted") === true) {
              updates.status = "cancelled";
              updates.cancelledAt = FieldValue.serverTimestamp();
              updates.cancelReason =
                doc.get("providerDeleted") === true
                  ? "Both accounts were deleted."
                  : "The pet owner account was deleted.";
              // Release future booked slots belonging to the provider
              const providerId = doc.get("providerUid");
              if (
                isFutureOrUnknown &&
                typeof providerId === "string" &&
                providerId.length > 0 &&
                doc.get("providerDeleted") !== true
              ) {
                const blockedIds: string[] = Array.isArray(doc.get("blockedSlotIds"))
                  ? doc.get("blockedSlotIds")
                  : typeof doc.get("slotId") === "string"
                    ? [doc.get("slotId")]
                    : [];
                for (const sId of blockedIds) {
                  if (typeof sId === "string" && sId.length > 0) {
                    const sRef = db
                      .collection("providers")
                      .doc(providerId)
                      .collection("openTimes")
                      .doc(sId);
                    const sSnap = await sRef.get();
                    const sStartMs = toMillis(sSnap.get("startAt"));
                    if (
                      sSnap.exists &&
                      sSnap.get("status") === "booked" &&
                      (sStartMs === null || sStartMs > currentMs)
                    ) {
                      ops.push((batch) =>
                        batch.update(sRef, {
                          status: "open",
                          updatedAt: FieldValue.serverTimestamp(),
                        }),
                      );
                    }
                  }
                }
              }
            }
          }
          ops.push((batch) => batch.update(doc.ref, updates));
          ops.push((batch) => batch.delete(doc.ref.collection("private").doc("contact")));

          await deleteCollectionDocs(doc.ref.collection("messages"));

          if (doc.get("reviewSubmitted") === true && typeof doc.get("providerUid") === "string") {
            const reviewRef = db
              .collection("providers")
              .doc(doc.get("providerUid"))
              .collection("reviews")
              .doc(doc.id);
            const reviewSnap = await reviewRef.get();
            if (reviewSnap.exists) {
              ops.push((batch) => batch.update(reviewRef, { authorName: "Deleted user", petName: "" }));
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
        const currentMs = nowMs();
        for (const doc of providerBookingsSnap.docs) {
          await deleteCollectionDocs(doc.ref.collection("messages"));
        }
        const ops: Array<(batch: WriteBatch) => void> = [];
        for (const doc of providerBookingsSnap.docs) {
          const status = doc.get("status");
          const slotStartMs = toMillis(doc.get("providerSnapshot")?.slotStartAt);
          const rawProvSnap = doc.get("providerSnapshot");
          const prevProvSnap =
            rawProvSnap && typeof rawProvSnap === "object"
              ? { ...(rawProvSnap as Record<string, unknown>) }
              : {};
          const updates: Record<string, unknown> = {
            providerSnapshot: {
              ...prevProvSnap,
              businessName: "Deleted provider",
            },
            ownerPhone: FieldValue.delete(),
            ownerPhoneExpiresAt: FieldValue.delete(),
            providerDeleted: true,
            updatedAt: FieldValue.serverTimestamp(),
          };
          if (status === "waiting") {
            updates.status = "declined";
            updates.declineReason = "This provider account was deleted.";
            updates.respondedAt = FieldValue.serverTimestamp();
          } else if (status === "confirmed") {
            const isFutureOrUnknown = slotStartMs === null || slotStartMs > currentMs;
            if (isFutureOrUnknown || doc.get("ownerDeleted") === true) {
              updates.status = "cancelled";
              updates.cancelledAt = FieldValue.serverTimestamp();
              updates.cancelReason =
                doc.get("ownerDeleted") === true
                  ? "Both accounts were deleted."
                  : "This provider account was deleted.";
            }
          }
          ops.push((batch) => batch.update(doc.ref, updates));
          ops.push((batch) => batch.delete(doc.ref.collection("private").doc("contact")));
        }
        await commitInChunks(ops);
      }

      await Promise.all([
        deleteCollectionDocs(userRef.collection("pets")),
        deleteCollectionDocs(userRef.collection("savedProviders")),
        deleteCollectionDocs(userRef.collection("fcmTokens")),
        deleteCollectionDocs(userRef.collection("vouchers")),
        deleteCollectionDocs(providerRef.collection("services")),
        deleteCollectionDocs(providerRef.collection("openTimes")),
        deleteCollectionDocs(providerRef.collection("reviews")),
        deleteCollectionDocs(providerRef.collection("customerNotes")),
        deleteCollectionDocs(providerRef.collection("verificationProofs")),
      ]);

      const [lostPetsSnap, adoptionsSnap, supportTicketsSnap] = await Promise.all([
        db.collection("lostPets").where("reporterUid", "==", uid).get(),
        db.collection("adoptions").where("posterUid", "==", uid).get(),
        db.collection("supportTickets").where("reporterUid", "==", uid).get(),
      ]);
      await commitInChunks([
        ...lostPetsSnap.docs.map((doc) => (batch: WriteBatch) => batch.delete(doc.ref)),
        ...adoptionsSnap.docs.map((doc) => (batch: WriteBatch) => batch.delete(doc.ref)),
        ...supportTicketsSnap.docs.map((doc) => (batch: WriteBatch) => batch.delete(doc.ref)),
      ]);

      const rootBatch = db.batch();
      rootBatch.delete(providerRef.collection("private").doc("verification"));
      rootBatch.delete(providerRef);
      rootBatch.delete(userRef);
      await rootBatch.commit();

      try {
        await deleteAuthUser(uid);
      } catch (err: unknown) {
        const code = (err as { code?: string } | null)?.code;
        if (code !== "auth/user-not-found") {
          throw new ApiError(
            500,
            "internal",
            "Your account data was removed, but sign-in could not be closed yet. Please retry deletion.",
          );
        }
      }
      await deletionRef.delete();
      return { deleted: true };
    }),
  );

  // Phase 4: Atomic booking reschedule (moves a waiting/confirmed booking to another open future slot).
  app.post(
    "/api/rescheduleBooking",
    wrap(async ({ uid, token }, data) => {
      if (!isVerifiedUserToken(token)) {
        throw new ApiError(
          403,
          "permission-denied",
          "Please verify your email address before rescheduling a booking.",
        );
      }
      const bookingId = requireDocId(data.bookingId, "bookingId");
      const newSlotId = requireDocId(data.newSlotId, "newSlotId");
      const bookingRef = db.collection("bookings").doc(bookingId);
      let notifyUid: string | null = null;
      let newTimeLabel = "";
      let newDateKey = "";

      await db.runTransaction(async (tx) => {
        const bookingSnap = await tx.get(bookingRef);
        if (!bookingSnap.exists) {
          throw new ApiError(404, "not-found", "Booking not found.");
        }
        const booking = bookingSnap.data() as DocumentData;
        const isOwner = booking.ownerUid === uid;
        const isProvider = booking.providerUid === uid;
        if (!isOwner && !isProvider) {
          throw new ApiError(403, "permission-denied", "Only booking participants can reschedule.");
        }
        if (booking.ownerDeleted === true || booking.providerDeleted === true) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This booking cannot be rescheduled because an account was deleted.",
          );
        }
        if (booking.status !== "waiting" && booking.status !== "confirmed") {
          throw new ApiError(
            400,
            "failed-precondition",
            "Only waiting or confirmed bookings can be rescheduled.",
          );
        }
        if (booking.slotId === newSlotId) {
          throw new ApiError(400, "invalid-argument", "Choose a different time slot.");
        }

        const configRef = db.collection("appConfig").doc("global");
        const providerRef = db.collection("providers").doc(booking.providerUid);
        const newSlotRef = providerRef.collection("openTimes").doc(newSlotId);
        const contactRef = bookingRef.collection("private").doc("contact");
        const oldSlotIds: string[] = Array.isArray(booking.blockedSlotIds)
          ? booking.blockedSlotIds
          : typeof booking.slotId === "string" && booking.slotId.length > 0
            ? [booking.slotId]
            : [];
        const oldSlotRefs = oldSlotIds.map((id) => providerRef.collection("openTimes").doc(id));
        const confirmedQuery = db
          .collection("bookings")
          .where("providerUid", "==", booking.providerUid)
          .where("status", "==", "confirmed");
        const ownerConfirmedQuery = db
          .collection("bookings")
          .where("ownerUid", "==", booking.ownerUid)
          .where("status", "==", "confirmed");

        const [configSnap, providerSnap, newSlotSnap, confirmedSnap, ownerConfirmedSnap, contactSnap, ...oldSlotSnaps] =
          await Promise.all([
            tx.get(configRef),
            tx.get(providerRef),
            tx.get(newSlotRef),
            tx.get(confirmedQuery),
            tx.get(ownerConfirmedQuery),
            booking.status === "confirmed" ? tx.get(contactRef) : Promise.resolve(null),
            ...oldSlotRefs.map((r) => tx.get(r)),
          ]);

        if (configSnap.exists && configSnap.get("bookingEnabled") === false) {
          throw new ApiError(
            503,
            "unavailable",
            "Booking changes are temporarily paused for maintenance.",
          );
        }
        if (!providerSnap.exists || !isProviderApprovedAndActive(providerSnap.data())) {
          throw new ApiError(
            400,
            "failed-precondition",
            "This provider is currently unavailable for rescheduling.",
          );
        }
        const oldRefSet = new Set(oldSlotRefs.map((r) => r.id));
        const newSlotStatus = newSlotSnap.exists ? newSlotSnap.get("status") : null;
        const heldBySelf = booking.status === "confirmed" && oldRefSet.has(newSlotId) && newSlotStatus === "booked";
        if (!newSlotSnap.exists || (newSlotStatus !== "open" && !heldBySelf)) {
          throw new ApiError(400, "failed-precondition", "The selected new slot is not available.");
        }
        const currentNowMs = nowMs();
        const currentStartMs = toMillis(booking.providerSnapshot?.slotStartAt);
        if (booking.status === "confirmed" && currentStartMs !== null && currentStartMs <= currentNowMs) {
          throw new ApiError(
            400,
            "failed-precondition",
            "An already-started confirmed booking cannot be rescheduled.",
          );
        }
        const newStartMs = toMillis(newSlotSnap.get("startAt"));
        if (newStartMs === null || newStartMs <= currentNowMs) {
          throw new ApiError(400, "failed-precondition", "The new slot must be in the future.");
        }

        const rawDuration = booking.serviceSnapshot?.durationMinutes;
        const durationMinutes =
          typeof rawDuration === "number" && Number.isFinite(rawDuration) && rawDuration >= 1 && rawDuration <= MAX_DURATION_MINUTES
            ? rawDuration
            : DEFAULT_DURATION_MINUTES;
        const newEndMs = newStartMs + durationMinutes * 60_000;
        const targetOpenTimesQuery = providerRef
          .collection("openTimes")
          .where("startAt", ">=", Timestamp.fromMillis(newStartMs))
          .where("startAt", "<", Timestamp.fromMillis(newEndMs));
        const targetOpenTimesSnap =
          booking.status === "confirmed" ? await tx.get(targetOpenTimesQuery) : null;

        const now = FieldValue.serverTimestamp();
        const otherConfirmed = confirmedSnap.docs.map((d) => ({ id: d.id, data: d.data() }));

        for (const other of otherConfirmed) {
          if (other.id === bookingId) continue;
          const otherInterval = resolveBookingIntervalMs(other.data);
          if (
            otherInterval &&
            intervalsOverlap(newStartMs, newEndMs, otherInterval.startMs, otherInterval.endMs)
          ) {
            throw new ApiError(
              400,
              "failed-precondition",
              "This time overlaps another confirmed booking.",
            );
          }
        }

        const petId = booking.petSnapshot?.petId;
        if (typeof petId === "string" && petId.length > 0) {
          for (const ownerDoc of ownerConfirmedSnap.docs) {
            if (ownerDoc.id === bookingId) continue;
            if (ownerDoc.get("petSnapshot")?.petId !== petId) continue;
            const otherInterval = resolveBookingIntervalMs(ownerDoc.data());
            if (
              otherInterval &&
              intervalsOverlap(newStartMs, newEndMs, otherInterval.startMs, otherInterval.endMs)
            ) {
              throw new ApiError(
                409,
                "failed-precondition",
                "This pet already has a confirmed booking that overlaps this time.",
              );
            }
          }
        }

        if (targetOpenTimesSnap) {
          for (const slotDoc of targetOpenTimesSnap.docs) {
            if (slotDoc.id === newSlotId) continue;
            if (slotDoc.get("status") === "booked" && !oldRefSet.has(slotDoc.id)) {
              throw new ApiError(
                400,
                "failed-precondition",
                "This time overlaps an already booked time slot.",
              );
            }
          }
        }

        const newBlockedSlotIds: string[] = [];
        if (booking.status === "confirmed") {
          for (const oldSnap of oldSlotSnaps) {
            if (!oldSnap.exists || oldSnap.get("status") !== "booked") continue;
            const oldStartMs = toMillis(oldSnap.get("startAt"));
            if (
              oldStartMs !== null &&
              oldStartMs > currentNowMs &&
              !isSlotCoveredByOtherConfirmedBooking(oldSnap.id, oldStartMs, otherConfirmed, bookingId)
            ) {
              tx.update(oldSnap.ref, { status: "open", updatedAt: now });
            }
          }
          newBlockedSlotIds.push(newSlotId);
          tx.update(newSlotRef, { status: "booked", updatedAt: now });
          if (targetOpenTimesSnap) {
            for (const slotDoc of targetOpenTimesSnap.docs) {
              if (slotDoc.id === newSlotId) continue;
              const status = slotDoc.get("status");
              if (status === "open" || oldRefSet.has(slotDoc.id)) {
                tx.update(slotDoc.ref, { status: "booked", updatedAt: now });
                newBlockedSlotIds.push(slotDoc.id);
              }
            }
          }
          if (contactSnap?.exists) {
            tx.update(contactRef, {
              expiresAt: Timestamp.fromMillis(newEndMs + PHONE_GRACE_MS),
              updatedAt: now,
            });
          }
        }

        newDateKey = String(newSlotSnap.get("dateKey") ?? "");
        newTimeLabel = String(newSlotSnap.get("timeLabel") ?? "");
        const prevProviderSnap = (booking.providerSnapshot as Record<string, unknown> | undefined) ?? {};
        const bookingUpdate: Record<string, unknown> = {
          slotId: newSlotId,
          blockedSlotIds: newBlockedSlotIds,
          providerSnapshot: {
            ...prevProviderSnap,
            slotDateKey: newDateKey,
            slotTimeLabel: newTimeLabel,
            slotStartAt: Timestamp.fromMillis(newStartMs),
            slotEndAt: Timestamp.fromMillis(newEndMs),
          },
          rescheduledBy: isOwner ? "owner" : "provider",
          rescheduledAt: now,
          updatedAt: now,
        };
        if (booking.status === "confirmed") {
          bookingUpdate.ownerPhoneExpiresAt = Timestamp.fromMillis(newEndMs + PHONE_GRACE_MS);
        }
        tx.update(bookingRef, bookingUpdate);
        notifyUid = isOwner ? booking.providerUid : booking.ownerUid;
      });

      if (notifyUid) {
        void sendPushToUser(
          notifyUid,
          "Booking rescheduled",
          `Moved to ${newDateKey} · ${newTimeLabel}.`,
          bookingId,
          CHANNEL_BOOKINGS,
        );
      }
      return { bookingId, newSlotId, dateKey: newDateKey, timeLabel: newTimeLabel };
    }),
  );

  // Phase 4: Staff/admin endpoint to expire stale waiting booking requests (default >24h).
  app.post(
    "/api/expireStaleRequests",
    wrap(async ({ uid, token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const rawHours = typeof data.maxAgeHours === "number" ? data.maxAgeHours : 24;
      const maxAgeHours = Math.max(1, Math.min(168, Math.round(rawHours)));
      const cutoffMs = nowMs() - maxAgeHours * 60 * 60_000;

      const waitingSnap = await db
        .collection("bookings")
        .where("status", "==", "waiting")
        .get();
      const stale = waitingSnap.docs
        .filter((d) => {
          const createdMs = toMillis(d.get("createdAt"));
          return createdMs !== null && createdMs <= cutoffMs;
        })
        .sort((a, b) => (toMillis(a.get("createdAt")) ?? 0) - (toMillis(b.get("createdAt")) ?? 0))
        .slice(0, 100);

      const now = FieldValue.serverTimestamp();
      const notified: Array<{ ownerUid: string; bookingId: string }> = [];
      let actuallyExpiredCount = 0;
      for (const doc of stale) {
        let transitioned = false;
        await db.runTransaction(async (tx) => {
          const fresh = await tx.get(doc.ref);
          if (!fresh.exists || fresh.get("status") !== "waiting") return;
          const freshCreatedMs = toMillis(fresh.get("createdAt"));
          if (freshCreatedMs === null || freshCreatedMs > cutoffMs) return;
          tx.update(doc.ref, {
            status: "declined",
            declineReason: `Request expired after ${maxAgeHours} hours without a response.`,
            respondedAt: now,
            updatedAt: now,
          });
          transitioned = true;
          const ownerUid = fresh.get("ownerUid");
          if (typeof ownerUid === "string" && ownerUid.length > 0) {
            notified.push({ ownerUid, bookingId: doc.id });
          }
        });
        if (transitioned) actuallyExpiredCount += 1;
      }

      for (const item of notified) {
        void sendPushToUser(
          item.ownerUid,
          "Booking request expired",
          "No response received in time. Please pick another slot.",
          item.bookingId,
          CHANNEL_BOOKINGS,
        );
      }

      if (actuallyExpiredCount > 0) {
        await db.collection("adminAuditLogs").doc().set({
          action: "expire_stale_requests",
          actorUid: uid,
          expiredCount: actuallyExpiredCount,
          maxAgeHours,
          createdAt: now,
        });
      }

      return { expiredCount: actuallyExpiredCount, maxAgeHours };
    }),
  );

  // Phase 4: Staff/admin support ticket queue (list or update status).
  app.post(
    "/api/admin/supportTickets",
    wrap(async ({ uid, token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const ticketId = typeof data.ticketId === "string" ? data.ticketId.trim() : "";
      const newStatus = typeof data.status === "string" ? data.status.trim() : "";
      const hasAdminNote = typeof data.adminNote === "string";
      const adminNote = hasAdminNote ? (data.adminNote as string).trim().slice(0, 400) : "";

      if (ticketId && newStatus) {
        const allowedStatuses = new Set(["open", "in_progress", "resolved", "closed"]);
        if (!allowedStatuses.has(newStatus)) {
          throw new ApiError(400, "invalid-argument", "Invalid ticket status.");
        }
        const ticketRef = db.collection("supportTickets").doc(ticketId);
        const snap = await ticketRef.get();
        if (!snap.exists) {
          throw new ApiError(404, "not-found", "Support ticket not found.");
        }
        const now = FieldValue.serverTimestamp();
        const ticketUpdate: Record<string, unknown> = {
          status: newStatus,
          updatedByUid: uid,
          updatedAt: now,
        };
        if (hasAdminNote) {
          ticketUpdate.adminNote = adminNote;
        }
        await ticketRef.update(ticketUpdate);
        await db.collection("adminAuditLogs").doc().set({
          action: "update_support_ticket",
          actorUid: uid,
          ticketId,
          status: newStatus,
          createdAt: now,
        });
        return { updated: true, ticketId, status: newStatus };
      }

      const snap = await db
        .collection("supportTickets")
        .orderBy("createdAt", "desc")
        .limit(100)
        .get();
      const tickets = snap.docs.map((d) => ({
        id: d.id,
        reporterUid: String(d.get("reporterUid") ?? ""),
        category: String(d.get("category") ?? ""),
        subject: String(d.get("subject") ?? ""),
        details: String(d.get("details") ?? ""),
        status: String(d.get("status") ?? "open"),
        adminNote: String(d.get("adminNote") ?? ""),
        createdAtMs: toMillis(d.get("createdAt")) ?? 0,
      }));
      return { tickets };
    }),
  );

  // Phase 4: User data portability export (DPDP Act friendly JSON snapshot).
  app.post(
    "/api/exportAccountData",
    wrap(async ({ uid }) => {
      const userRef = db.collection("users").doc(uid);
      const [
        userSnap,
        petsSnap,
        vouchersSnap,
        savedProvidersSnap,
        ownerBookingsSnap,
        providerBookingsSnap,
        lostSnap,
        adoptSnap,
        ticketsSnap,
      ] = await Promise.all([
        userRef.get(),
        userRef.collection("pets").limit(100).get(),
        userRef.collection("vouchers").limit(100).get(),
        userRef.collection("savedProviders").limit(100).get(),
        db.collection("bookings").where("ownerUid", "==", uid).limit(250).get(),
        db.collection("bookings").where("providerUid", "==", uid).limit(250).get(),
        db.collection("lostPets").where("reporterUid", "==", uid).limit(100).get(),
        db.collection("adoptions").where("posterUid", "==", uid).limit(100).get(),
        db.collection("supportTickets").where("reporterUid", "==", uid).limit(100).get(),
      ]);

      const stripPhoto = (obj: Record<string, unknown>) => {
        const copy = { ...obj };
        if (typeof copy.photoDataUrl === "string" && copy.photoDataUrl.length > 0) {
          copy.photoDataUrl = "[omitted-in-json-export]";
        }
        return copy;
      };
      const redactProviderBooking = (id: string, obj: Record<string, unknown>) => {
        const petSnap = (obj.petSnapshot as Record<string, unknown> | undefined) ?? {};
        return {
          id,
          status: obj.status ?? "",
          slotId: obj.slotId ?? "",
          serviceSnapshot: obj.serviceSnapshot ?? null,
          providerSnapshot: obj.providerSnapshot ?? null,
          petSummary: {
            type: petSnap.type ?? "",
            breed: petSnap.breed ?? "",
          },
          createdAt: obj.createdAt ?? null,
          updatedAt: obj.updatedAt ?? null,
        };
      };

      return {
        exportedAtIso: new Date(nowMs()).toISOString(),
        uid,
        profile: userSnap.exists ? stripPhoto(userSnap.data() as Record<string, unknown>) : null,
        pets: petsSnap.docs.map((d) => ({ id: d.id, ...stripPhoto(d.data() as Record<string, unknown>) })),
        vouchers: vouchersSnap.docs.map((d) => ({ id: d.id, ...d.data() })),
        savedProviders: savedProvidersSnap.docs.map((d) => ({ id: d.id, ...d.data() })),
        ownerBookings: ownerBookingsSnap.docs.map((d) => ({ id: d.id, ...d.data() })),
        providerBookings: providerBookingsSnap.docs.map((d) =>
          redactProviderBooking(d.id, d.data() as Record<string, unknown>),
        ),
        lostPets: lostSnap.docs.map((d) => ({ id: d.id, ...stripPhoto(d.data() as Record<string, unknown>) })),
        adoptions: adoptSnap.docs.map((d) => ({ id: d.id, ...stripPhoto(d.data() as Record<string, unknown>) })),
        supportTickets: ticketsSnap.docs.map((d) => ({ id: d.id, ...d.data() })),
        truncated: {
          pets: petsSnap.size >= 100,
          vouchers: vouchersSnap.size >= 100,
          savedProviders: savedProvidersSnap.size >= 100,
          ownerBookings: ownerBookingsSnap.size >= 250,
          providerBookings: providerBookingsSnap.size >= 250,
          lostPets: lostSnap.size >= 100,
          adoptions: adoptSnap.size >= 100,
          supportTickets: ticketsSnap.size >= 100,
        },
      };
    }),
  );

  // Phase 4: Transaction-safe loyalty points redemption into a voucher code.
  app.post(
    "/api/redeemLoyaltyPoints",
    wrap(async ({ uid, token }, data) => {
      if (!isVerifiedUserToken(token)) {
        throw new ApiError(
          403,
          "permission-denied",
          "Please verify your email address before redeeming loyalty points.",
        );
      }
      const pointsInput = data.points === undefined ? 50 : data.points;
      if (
        typeof pointsInput !== "number" ||
        !Number.isInteger(pointsInput) ||
        pointsInput < 50 ||
        pointsInput > MAX_REDEEM_POINTS ||
        pointsInput % 50 !== 0
      ) {
        throw new ApiError(
          400,
          "invalid-argument",
          `Points must be an integer multiple of 50 (between 50 and ${MAX_REDEEM_POINTS}).`,
        );
      }
      const rawPoints = pointsInput;
      const discountInr = rawPoints; // 1 point = ₹1 off partner perk voucher
      let rawIdempotencyKey = "";
      if (data.idempotencyKey !== undefined && data.idempotencyKey !== null && data.idempotencyKey !== "") {
        if (typeof data.idempotencyKey !== "string" || !IDEMPOTENCY_KEY_REGEX.test(data.idempotencyKey.trim())) {
          throw new ApiError(
            400,
            "invalid-argument",
            "idempotencyKey must be 8–64 characters using letters, numbers, '-' or '_'.",
          );
        }
        rawIdempotencyKey = data.idempotencyKey.trim();
      }
      const userRef = db.collection("users").doc(uid);
      const voucherRef = rawIdempotencyKey
        ? userRef.collection("vouchers").doc(`idem_${rawIdempotencyKey}`)
        : userRef.collection("vouchers").doc();
      const generatedCode = `FP-${crypto.randomBytes(4).toString("hex").toUpperCase()}`;

      let remainingPoints = 0;
      let resolvedCode = generatedCode;
      let resolvedPointsSpent = rawPoints;
      let resolvedDiscountInr = discountInr;
      await db.runTransaction(async (tx) => {
        const [userSnap, existingVoucher] = await Promise.all([
          tx.get(userRef),
          rawIdempotencyKey ? tx.get(voucherRef) : Promise.resolve(null),
        ]);
        if (!userSnap.exists) {
          throw new ApiError(404, "not-found", "User profile not found.");
        }
        const rawBalance = userSnap.get("loyaltyPoints");
        const currentPoints =
          typeof rawBalance === "number" && Number.isInteger(rawBalance) && rawBalance >= 0
            ? rawBalance
            : 0;
        if (existingVoucher?.exists) {
          const prevPoints = Number(existingVoucher.get("pointsSpent") ?? rawPoints);
          if (prevPoints !== rawPoints) {
            throw new ApiError(
              409,
              "already-exists",
              "Idempotency key was already used with a different point amount.",
            );
          }
          resolvedCode = String(existingVoucher.get("code") ?? generatedCode);
          resolvedPointsSpent = prevPoints;
          resolvedDiscountInr = Number(existingVoucher.get("discountInr") ?? discountInr);
          const storedRemaining = existingVoucher.get("remainingPointsAfter");
          remainingPoints = typeof storedRemaining === "number" ? storedRemaining : currentPoints;
          return;
        }
        if (currentPoints < rawPoints) {
          throw new ApiError(
            400,
            "failed-precondition",
            `Not enough loyalty points. You have ${currentPoints}.`,
          );
        }
        remainingPoints = currentPoints - rawPoints;
        const now = FieldValue.serverTimestamp();
        const expiresAt = Timestamp.fromMillis(nowMs() + 90 * 24 * 60 * 60 * 1000);
        tx.update(userRef, {
          loyaltyPoints: remainingPoints,
          updatedAt: now,
        });
        tx.set(voucherRef, {
          code: generatedCode,
          pointsSpent: rawPoints,
          discountInr,
          remainingPointsAfter: remainingPoints,
          status: "active",
          expiresAt,
          createdAt: now,
        });
      });

      return {
        code: resolvedCode,
        pointsSpent: resolvedPointsSpent,
        discountInr: resolvedDiscountInr,
        remainingPoints,
      };
    }),
  );

  // Phase 5 (Admin): Recent admin audit logs (staff/admin read-only).
  app.post(
    "/api/admin/auditLogs",
    wrap(async ({ token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const rawLimit = typeof data.limit === "number" ? Math.round(data.limit) : 50;
      const maxRows = Math.max(1, Math.min(100, rawLimit));
      const snap = await db
        .collection("adminAuditLogs")
        .orderBy("createdAt", "desc")
        .limit(maxRows)
        .get();
      const logs = snap.docs.map((d) => ({
        id: d.id,
        action: String(d.get("action") ?? ""),
        actorUid: String(d.get("actorUid") ?? ""),
        providerUid: String(d.get("providerUid") ?? ""),
        ticketId: String(d.get("ticketId") ?? ""),
        decision: String(d.get("decision") ?? ""),
        status: String(d.get("status") ?? ""),
        reason: String(d.get("reason") ?? ""),
        createdAtMs: toMillis(d.get("createdAt")) ?? 0,
      }));
      return { logs };
    }),
  );

  // Phase 5 (Admin): Global app controls (read for staff, write strictly for admin === true).
  app.post(
    "/api/admin/appConfig",
    wrap(async ({ uid, token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const configRef = db.collection("appConfig").doc("global");
      const mode = data.mode === "update" ? "update" : "get";
      if (mode === "update") {
        if (token.admin !== true) {
          throw new ApiError(403, "permission-denied", "Only full admins can change global app controls.");
        }
        const updates: Record<string, unknown> = { updatedAt: FieldValue.serverTimestamp(), updatedByUid: uid };
        if (typeof data.bookingEnabled === "boolean") updates.bookingEnabled = data.bookingEnabled;
        if (typeof data.maintenanceMode === "boolean") updates.maintenanceMode = data.maintenanceMode;
        if (typeof data.maintenanceMessage === "string") {
          updates.maintenanceMessage = data.maintenanceMessage.trim().slice(0, 240);
        }
        if (typeof data.announcementText === "string") {
          updates.announcementText = data.announcementText.trim().slice(0, 240);
        }
        if (typeof data.minVersionCode === "number" && Number.isFinite(data.minVersionCode)) {
          updates.minVersionCode = Math.max(1, Math.round(data.minVersionCode));
        }
        await configRef.set(updates, { merge: true });
        await db.collection("adminAuditLogs").doc().set({
          action: "update_app_config",
          actorUid: uid,
          reason: `bookingEnabled=${updates.bookingEnabled ?? "unchanged"}, maintenanceMode=${updates.maintenanceMode ?? "unchanged"}`,
          createdAt: FieldValue.serverTimestamp(),
        });
      }
      const snap = await configRef.get();
      return {
        bookingEnabled: snap.exists ? snap.get("bookingEnabled") !== false : true,
        maintenanceMode: snap.exists ? snap.get("maintenanceMode") === true : false,
        maintenanceMessage: snap.exists ? String(snap.get("maintenanceMessage") ?? "") : "",
        announcementText: snap.exists ? String(snap.get("announcementText") ?? "") : "",
        minVersionCode:
          snap.exists && typeof snap.get("minVersionCode") === "number"
            ? snap.get("minVersionCode")
            : 1,
      };
    }),
  );

  // Phase 5 (Admin): Community moderation queue for lostPets and adoptions.
  app.post(
    "/api/admin/communityModeration",
    wrap(async ({ uid, token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const action = typeof data.action === "string" ? data.action.trim() : "";
      const collection = typeof data.collection === "string" ? data.collection.trim() : "";
      const postId = data.postId ? requireDocId(data.postId, "postId") : "";

      if (action && postId) {
        if (collection !== "lostPets" && collection !== "adoptions") {
          throw new ApiError(400, "invalid-argument", "Invalid collection.");
        }
        const ref = db.collection(collection).doc(postId);
        const snap = await ref.get();
        if (!snap.exists) {
          throw new ApiError(404, "not-found", "Post not found.");
        }
        const now = FieldValue.serverTimestamp();
        if (action === "delete") {
          await ref.delete();
        } else if (action === "resolve") {
          const nextStatus = collection === "lostPets" ? "found" : "adopted";
          await ref.update({ status: nextStatus, updatedAt: now });
        } else if (action === "hide") {
          await ref.update({ status: "hidden", updatedAt: now });
        } else {
          throw new ApiError(400, "invalid-argument", "Unsupported moderation action.");
        }
        await db.collection("adminAuditLogs").doc().set({
          action: `moderate_${collection}_${action}`,
          actorUid: uid,
          reason: postId,
          createdAt: now,
        });
        return { updated: true, collection, postId, action };
      }

      const [lostSnap, adoptSnap] = await Promise.all([
        db.collection("lostPets").orderBy("createdAt", "desc").limit(50).get(),
        db.collection("adoptions").orderBy("createdAt", "desc").limit(50).get(),
      ]);
      return {
        lostPets: lostSnap.docs.map((d) => ({
          id: d.id,
          name: String(d.get("petName") ?? ""),
          area: String(d.get("area") ?? ""),
          status: String(d.get("status") ?? "lost"),
          reporterUid: String(d.get("reporterUid") ?? ""),
        })),
        adoptions: adoptSnap.docs.map((d) => ({
          id: d.id,
          name: String(d.get("petName") ?? ""),
          area: String(d.get("area") ?? ""),
          status: String(d.get("status") ?? "available"),
          posterUid: String(d.get("posterUid") ?? ""),
        })),
      };
    }),
  );

  // Phase 5 (Admin): Search/list recent bookings for operations.
  app.post(
    "/api/admin/bookings",
    wrap(async ({ token }, data) => {
      if (!isStaffToken(token)) {
        throw new ApiError(403, "permission-denied", "Staff or admin privileges are required.");
      }
      const query = typeof data.query === "string" ? data.query.trim().toLowerCase() : "";
      const snap = await db.collection("bookings").orderBy("updatedAt", "desc").limit(100).get();
      const rows = snap.docs
        .map((d) => {
          const prov = (d.get("providerSnapshot") as Record<string, unknown> | undefined) ?? {};
          const svc = (d.get("serviceSnapshot") as Record<string, unknown> | undefined) ?? {};
          const pet = (d.get("petSnapshot") as Record<string, unknown> | undefined) ?? {};
          return {
            id: d.id,
            status: String(d.get("status") ?? ""),
            ownerUid: String(d.get("ownerUid") ?? ""),
            providerUid: String(d.get("providerUid") ?? ""),
            businessName: String(prov.businessName ?? ""),
            dateKey: String(prov.slotDateKey ?? ""),
            timeLabel: String(prov.slotTimeLabel ?? ""),
            serviceName: String(svc.name ?? ""),
            petName: String(pet.name ?? ""),
          };
        })
        .filter((r) => {
          if (!query) return true;
          return (
            r.id.toLowerCase().includes(query) ||
            r.ownerUid.toLowerCase().includes(query) ||
            r.providerUid.toLowerCase().includes(query) ||
            r.businessName.toLowerCase().includes(query) ||
            r.petName.toLowerCase().includes(query)
          );
        });
      return { bookings: rows };
    }),
  );

  // Phase 5 (Provider): Reply to a customer review on the caller's own provider listing.
  app.post(
    "/api/replyToReview",
    wrap(async ({ uid }, data) => {
      const reviewId = requireNonEmptyString(data.reviewId, "reviewId");
      const reply = typeof data.reply === "string" ? data.reply.trim().slice(0, 400) : "";
      if (reply.length < 2) {
        throw new ApiError(400, "invalid-argument", "Reply must be at least 2 characters.");
      }
      const reviewRef = db.collection("providers").doc(uid).collection("reviews").doc(reviewId);
      const snap = await reviewRef.get();
      if (!snap.exists) {
        throw new ApiError(404, "not-found", "Review not found on your listing.");
      }
      await reviewRef.update({
        providerReply: reply,
        providerRepliedAt: FieldValue.serverTimestamp(),
      });
      return { updated: true, reviewId, providerReply: reply };
    }),
  );

  // Admin-only: Grant or revoke staff/admin custom claims by email (no local service account key needed).
  app.post(
    "/api/admin/setRole",
    wrap(async ({ uid, token }, data) => {
      if (token.email_verified !== true || token.admin !== true) {
        throw new ApiError(403, "permission-denied", "Only verified admin accounts can manage roles.");
      }
      if (!setUserRoleByEmail) {
        throw new ApiError(501, "unimplemented", "Role management is not configured on this server.");
      }
      const rawEmail = typeof data.email === "string" ? data.email.trim().toLowerCase() : "";
      if (!rawEmail || !rawEmail.includes("@") || rawEmail.length > 160) {
        throw new ApiError(400, "invalid-argument", "Please enter a valid email address.");
      }
      const role = typeof data.role === "string" ? data.role.trim() : "";
      if (role !== "staff" && role !== "admin" && role !== "revoke") {
        throw new ApiError(400, "invalid-argument", "Role must be 'staff', 'admin', or 'revoke'.");
      }
      let result: { uid: string; email: string; role: string };
      try {
        result = await setUserRoleByEmail(rawEmail, role, uid);
      } catch (err) {
        const msg = err instanceof Error ? err.message : "Could not update role.";
        const code = (err as { code?: string })?.code;
        if (code === "auth/user-not-found") {
          throw new ApiError(404, "not-found", `No Forpet account found for ${rawEmail}. Have them sign in once first.`);
        }
        throw new ApiError(400, "failed-precondition", msg);
      }
      try {
        await db.collection("adminAuditLogs").doc().set({
          action: "admin_set_role",
          actorUid: uid,
          targetUid: result.uid,
          targetEmail: result.email,
          role: result.role,
          createdAt: FieldValue.serverTimestamp(),
        });
      } catch {
        // Keep role change successful even if audit log write fails transiently.
      }
      return result;
    }),
  );

  app.use("/api", (_req, res) => {
    res.status(404).json({ error: { code: "not-found", message: "Endpoint not found." } });
  });

  return app;
}
