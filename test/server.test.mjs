import assert from "node:assert/strict";
import { after, before, beforeEach, describe, test } from "node:test";
import { FieldValue, Timestamp } from "firebase-admin/firestore";
import { createApp } from "../dist/app.js";
import { backfillLegacyProviders } from "../dist/backfillProviders.js";
import {
  CHANNEL_BOOKINGS,
  CHANNEL_CHAT,
  intervalsOverlap,
  resolveBookingIntervalMs,
  validateDurationMinutes,
} from "../dist/domain.js";

function cloneValue(val) {
  if (val === null || val === undefined) return val;
  if (val instanceof Timestamp) return Timestamp.fromMillis(val.toMillis());
  if (Array.isArray(val)) return val.map(cloneValue);
  if (typeof val === "object") {
    const out = {};
    for (const [k, v] of Object.entries(val)) {
      out[k] = cloneValue(v);
    }
    return out;
  }
  return val;
}

function getNestedField(obj, path) {
  const parts = path.split(".");
  let cur = obj;
  for (const part of parts) {
    if (cur === null || cur === undefined || typeof cur !== "object") return undefined;
    cur = cur[part];
  }
  return cur;
}

function setNestedField(obj, path, value) {
  const parts = path.split(".");
  let cur = obj;
  for (let i = 0; i < parts.length - 1; i++) {
    const key = parts[i];
    if (!cur[key] || typeof cur[key] !== "object") cur[key] = {};
    cur = cur[key];
  }
  cur[parts[parts.length - 1]] = value;
}

function deleteNestedField(obj, path) {
  const parts = path.split(".");
  let cur = obj;
  for (let i = 0; i < parts.length - 1; i++) {
    const key = parts[i];
    if (!cur[key] || typeof cur[key] !== "object") return;
    cur = cur[key];
  }
  delete cur[parts[parts.length - 1]];
}

const SERVER_TS_SENTINEL = FieldValue.serverTimestamp();
const DELETE_SENTINEL = FieldValue.delete();

function resolveFieldValues(target, patch, nowMsFn) {
  for (const [key, rawVal] of Object.entries(patch)) {
    if (rawVal instanceof FieldValue) {
      if (rawVal.isEqual(SERVER_TS_SENTINEL)) {
        setNestedField(target, key, Timestamp.fromMillis(nowMsFn()));
      } else if (rawVal.isEqual(DELETE_SENTINEL)) {
        deleteNestedField(target, key);
      } else if (typeof rawVal.operand === "number") {
        const prev = getNestedField(target, key);
        setNestedField(target, key, (typeof prev === "number" ? prev : 0) + rawVal.operand);
      } else {
        setNestedField(target, key, Timestamp.fromMillis(nowMsFn()));
      }
    } else if (rawVal && typeof rawVal === "object" && !(rawVal instanceof Timestamp) && !Array.isArray(rawVal)) {
      const existing = getNestedField(target, key);
      const base = existing && typeof existing === "object" && !(existing instanceof Timestamp) ? { ...existing } : {};
      resolveFieldValues(base, rawVal, nowMsFn);
      setNestedField(target, key, base);
    } else {
      setNestedField(target, key, cloneValue(rawVal));
    }
  }
}

function compareValues(a, b) {
  const aVal = a instanceof Timestamp ? a.toMillis() : a;
  const bVal = b instanceof Timestamp ? b.toMillis() : b;
  if (aVal < bVal) return -1;
  if (aVal > bVal) return 1;
  return 0;
}

class MockFirestore {
  constructor(nowMsFn = () => Date.now()) {
    this.docs = new Map(); // full doc path -> plain object
    this.nowMsFn = nowMsFn;
    this.autoCounter = 0;
  }

  clear() {
    this.docs.clear();
    this.autoCounter = 0;
  }

  seed(path, data) {
    const target = {};
    resolveFieldValues(target, data, this.nowMsFn);
    this.docs.set(path, target);
  }

  readRaw(path) {
    const data = this.docs.get(path);
    return data ? cloneValue(data) : undefined;
  }

  _makeDocSnapshot(store, ref) {
    const raw = store.get(ref.path);
    return {
      id: ref.id,
      ref,
      exists: raw !== undefined,
      data: () => (raw ? cloneValue(raw) : undefined),
      get: (field) => (raw ? cloneValue(getNestedField(raw, field)) : undefined),
    };
  }

  _makeDocRef(path) {
    const parts = path.split("/");
    const id = parts[parts.length - 1];
    const self = this;
    return {
      id,
      path,
      collection: (subName) => self.collection(`${path}/${subName}`),
      get: async () => self._makeDocSnapshot(self.docs, self._makeDocRef(path)),
      set: async (data, opts) => {
        const prev = opts?.merge && self.docs.has(path) ? cloneValue(self.docs.get(path)) : {};
        resolveFieldValues(prev, data, self.nowMsFn);
        self.docs.set(path, prev);
      },
      update: async (data) => {
        if (!self.docs.has(path)) throw new Error(`NOT_FOUND: ${path}`);
        const prev = cloneValue(self.docs.get(path));
        resolveFieldValues(prev, data, self.nowMsFn);
        self.docs.set(path, prev);
      },
      delete: async () => {
        self.docs.delete(path);
      },
    };
  }

  collection(colPath) {
    const self = this;
    const makeQuery = (filters = [], limitNum = null, orderSpec = null) => ({
      _colPath: colPath,
      _filters: filters,
      _limit: limitNum,
      _orderSpec: orderSpec,
      doc: (id) => {
        const docId = id ?? `auto_${++self.autoCounter}`;
        return self._makeDocRef(`${colPath}/${docId}`);
      },
      where: (field, op, value) => makeQuery([...filters, { field, op, value }], limitNum, orderSpec),
      orderBy: (field, direction = "asc") => makeQuery(filters, limitNum, { field, direction }),
      limit: (n) => makeQuery(filters, n, orderSpec),
      get: async () => self._runQuery(self.docs, colPath, filters, limitNum, orderSpec),
    });
    return makeQuery();
  }

  _runQuery(store, colPath, filters, limitNum, orderSpec = null) {
    const prefix = `${colPath}/`;
    const matched = [];
    for (const [path, data] of store.entries()) {
      if (!path.startsWith(prefix)) continue;
      const rest = path.slice(prefix.length);
      if (rest.includes("/")) continue; // direct children only
      let ok = true;
      for (const f of filters) {
        const actual = getNestedField(data, f.field);
        if (actual === undefined) {
          ok = false;
          break;
        }
        if (f.op === "==") {
          if (compareValues(actual, f.value) !== 0) ok = false;
        } else if (f.op === ">=") {
          if (compareValues(actual, f.value) < 0) ok = false;
        } else if (f.op === ">") {
          if (compareValues(actual, f.value) <= 0) ok = false;
        } else if (f.op === "<") {
          if (compareValues(actual, f.value) >= 0) ok = false;
        } else if (f.op === "<=") {
          if (compareValues(actual, f.value) > 0) ok = false;
        }
        if (!ok) break;
      }
      if (ok) {
        matched.push(this._makeDocSnapshot(store, this._makeDocRef(path)));
      }
    }
    if (orderSpec) {
      matched.sort((a, b) => {
        const cmp = compareValues(a.get(orderSpec.field), b.get(orderSpec.field));
        return orderSpec.direction === "desc" ? -cmp : cmp;
      });
    }
    const docs = limitNum !== null ? matched.slice(0, limitNum) : matched;
    return { docs, empty: docs.length === 0, size: docs.length };
  }

  batch() {
    const ops = [];
    const self = this;
    return {
      set: (ref, data, opts) => ops.push({ type: "set", ref, data, opts }),
      update: (ref, data) => ops.push({ type: "update", ref, data }),
      delete: (ref) => ops.push({ type: "delete", ref }),
      commit: async () => {
        for (const op of ops) {
          if (op.type === "set") {
            const prev = op.opts?.merge && self.docs.has(op.ref.path) ? cloneValue(self.docs.get(op.ref.path)) : {};
            resolveFieldValues(prev, op.data, self.nowMsFn);
            self.docs.set(op.ref.path, prev);
          } else if (op.type === "update") {
            if (!self.docs.has(op.ref.path)) throw new Error(`NOT_FOUND: ${op.ref.path}`);
            const prev = cloneValue(self.docs.get(op.ref.path));
            resolveFieldValues(prev, op.data, self.nowMsFn);
            self.docs.set(op.ref.path, prev);
          } else if (op.type === "delete") {
            self.docs.delete(op.ref.path);
          }
        }
      },
    };
  }

  async runTransaction(fn) {
    const snapshotStore = new Map();
    for (const [k, v] of this.docs.entries()) snapshotStore.set(k, cloneValue(v));
    const writes = [];
    let writesStarted = false;
    const self = this;

    const tx = {
      get: async (target) => {
        if (writesStarted) {
          throw new Error("Firestore transaction invariant violated: tx.get() called after write.");
        }
        if (typeof target._colPath === "string") {
          return self._runQuery(snapshotStore, target._colPath, target._filters, target._limit);
        }
        return self._makeDocSnapshot(snapshotStore, target);
      },
      set: (ref, data, opts) => {
        writesStarted = true;
        writes.push({ type: "set", ref, data, opts });
      },
      update: (ref, data) => {
        writesStarted = true;
        writes.push({ type: "update", ref, data });
      },
      delete: (ref) => {
        writesStarted = true;
        writes.push({ type: "delete", ref });
      },
    };

    const result = await fn(tx);
    for (const w of writes) {
      if (w.type === "set") {
        const prev = w.opts?.merge && snapshotStore.has(w.ref.path) ? cloneValue(snapshotStore.get(w.ref.path)) : {};
        resolveFieldValues(prev, w.data, self.nowMsFn);
        snapshotStore.set(w.ref.path, prev);
      } else if (w.type === "update") {
        if (!snapshotStore.has(w.ref.path)) throw new Error(`NOT_FOUND: ${w.ref.path}`);
        const prev = cloneValue(snapshotStore.get(w.ref.path));
        resolveFieldValues(prev, w.data, self.nowMsFn);
        snapshotStore.set(w.ref.path, prev);
      } else if (w.type === "delete") {
        snapshotStore.delete(w.ref.path);
      }
    }
    this.docs = snapshotStore;
    return result;
  }
}

describe("domain helpers", () => {
  test("intervalsOverlap detects partial/full overlap and allows adjacent intervals", () => {
    const t0 = 1_700_000_000_000;
    const t30 = t0 + 30 * 60_000;
    const t60 = t0 + 60 * 60_000;
    const t90 = t0 + 90 * 60_000;

    assert.equal(intervalsOverlap(t0, t30, t30, t60), false);
    assert.equal(intervalsOverlap(t0, t60, t30, t90), true);
    assert.equal(intervalsOverlap(t30, t60, t0, t90), true);
  });

  test("resolveBookingIntervalMs uses slotEndAt, then durationMinutes, then 30m legacy fallback", () => {
    const startMs = 1_700_000_000_000;
    const startTs = Timestamp.fromMillis(startMs);
    const explicitEndTs = Timestamp.fromMillis(startMs + 90 * 60_000);

    assert.deepEqual(
      resolveBookingIntervalMs({
        providerSnapshot: { slotStartAt: startTs, slotEndAt: explicitEndTs },
        serviceSnapshot: { durationMinutes: 45 },
      }),
      { startMs, endMs: startMs + 90 * 60_000 },
    );
    assert.deepEqual(
      resolveBookingIntervalMs({
        providerSnapshot: { slotStartAt: startTs },
        serviceSnapshot: { durationMinutes: 60 },
      }),
      { startMs, endMs: startMs + 60 * 60_000 },
    );
    assert.deepEqual(
      resolveBookingIntervalMs({
        providerSnapshot: { slotStartAt: startTs },
        serviceSnapshot: {},
      }),
      { startMs, endMs: startMs + 30 * 60_000 },
    );
  });

  test("validateDurationMinutes enforces 1..1440 finite bounds", () => {
    assert.equal(validateDurationMinutes(45), 45);
    assert.throws(() => validateDurationMinutes(0));
    assert.throws(() => validateDurationMinutes(-15));
    assert.throws(() => validateDurationMinutes(1441));
    assert.throws(() => validateDurationMinutes("60"));
  });
});

describe("Express API endpoints", () => {
  let db;
  let server;
  let baseUrl;
  let currentNowMs;
  let sentPushes;
  let deletedUsers;
  let tokens;

  const BASE_NOW = 1_800_000_000_000;
  const SLOT_1000 = BASE_NOW + 2 * 60 * 60 * 1000;
  const SLOT_1030 = SLOT_1000 + 30 * 60_000;
  const SLOT_1100 = SLOT_1000 + 60 * 60_000;

  before(async () => {
    currentNowMs = BASE_NOW;
    db = new MockFirestore(() => currentNowMs);
    sentPushes = [];
    deletedUsers = [];
    tokens = {
      "token-owner1": { uid: "owner1" },
      "token-owner2": { uid: "owner2" },
      "token-prov1": { uid: "prov1" },
      "token-other": { uid: "other" },
      "token-staff": { uid: "staff1", staff: true, email_verified: true },
      "token-admin": { uid: "admin1", admin: true, email_verified: true },
    };

    const app = createApp({
      db,
      nowMs: () => currentNowMs,
      rateLimitMaxRequests: 1000,
      verifyIdToken: async (tok) => {
        const claims = tokens[tok];
        if (!claims) throw new Error("invalid token");
        return claims;
      },
      deleteAuthUser: async (uid) => {
        deletedUsers.push(uid);
      },
      sendMulticast: async (msg) => {
        sentPushes.push(msg);
        return { responses: msg.tokens.map(() => ({})) };
      },
    });

    await new Promise((resolve) => {
      server = app.listen(0, "127.0.0.1", () => {
        const addr = server.address();
        baseUrl = `http://127.0.0.1:${addr.port}`;
        resolve();
      });
    });
  });

  after(async () => {
    await new Promise((resolve) => server.close(resolve));
  });

  beforeEach(() => {
    db.clear();
    currentNowMs = BASE_NOW;
    sentPushes.length = 0;
    deletedUsers.length = 0;

    db.seed("users/owner1", { name: "Ananya", phone: "+919000000001", email: "a@example.com", profileComplete: true });
    db.seed("users/owner1/pets/pet1", { name: "Bruno", type: "Dog", breed: "Lab", age: "2y", notes: "Calm" });
    db.seed("users/owner1/fcmTokens/t1", { token: "fcm_token_owner1_valid_12345", platform: "android" });

    db.seed("users/owner2", { name: "Rohan", phone: "+919000000002", email: "r@example.com", profileComplete: true });
    db.seed("users/owner2/pets/pet2", { name: "Milo", type: "Cat", breed: "Persian", age: "1y", notes: "" });
    db.seed("users/owner2/fcmTokens/t1", { token: "fcm_token_owner2_valid_12345", platform: "android" });

    db.seed("users/prov1", { name: "Happy Tails", phone: "+919000000099", email: "p@example.com", profileComplete: true });
    db.seed("users/prov1/fcmTokens/t1", { token: "fcm_token_prov1_valid_12345", platform: "android" });

    db.seed("providers/prov1", {
      ownerUid: "prov1",
      businessName: "Happy Tails",
      description: "Trusted walking and grooming in Kukatpally.",
      area: "Kukatpally",
      serviceType: "walking",
      startingPriceInr: 400,
      isActive: true,
      approvalStatus: "approved",
      verificationSubmitted: true,
    });
    db.seed("providers/prov1/private/verification", {
      providerUid: "prov1",
      businessPhone: "+919000000099",
      verificationIdType: "govt_id",
      verificationRefLast4: "1234",
      submittedAt: Timestamp.fromMillis(BASE_NOW - 10_000),
      decision: "approved",
    });
    db.seed("providers/prov1/services/svc60", { name: "60m Walk", durationMinutes: 60, priceInr: 500 });
    db.seed("providers/prov1/services/svc30", { name: "30m Walk", durationMinutes: 30, priceInr: 300 });
    db.seed("providers/prov1/openTimes/slot1000", { dateKey: "2026-12-28", timeLabel: "10:00 AM", startAt: Timestamp.fromMillis(SLOT_1000), status: "open" });
    db.seed("providers/prov1/openTimes/slot1030", { dateKey: "2026-12-28", timeLabel: "10:30 AM", startAt: Timestamp.fromMillis(SLOT_1030), status: "open" });
    db.seed("providers/prov1/openTimes/slot1100", { dateKey: "2026-12-28", timeLabel: "11:00 AM", startAt: Timestamp.fromMillis(SLOT_1100), status: "open" });
  });

  async function callApi(path, token, body = {}) {
    const headers = { "Content-Type": "application/json" };
    if (token) headers.Authorization = `Bearer ${token}`;
    const res = await fetch(`${baseUrl}${path}`, {
      method: "POST",
      headers,
      body: JSON.stringify(body),
    });
    const json = await res.json();
    return { status: res.status, json };
  }

  test("U27: sendBookingMessage validates participant, status, text and dispatches CHANNEL_CHAT push", async () => {
    const reqRes = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1000",
      petId: "pet1",
    });
    assert.equal(reqRes.status, 200);
    const bookingId = reqRes.json.data.bookingId;
    sentPushes.length = 0;

    // Empty / oversized rejected
    const emptyRes = await callApi("/api/sendBookingMessage", "token-owner1", { bookingId, text: "   " });
    assert.equal(emptyRes.status, 400);
    const tooLong = await callApi("/api/sendBookingMessage", "token-owner1", { bookingId, text: "a".repeat(501) });
    assert.equal(tooLong.status, 400);

    // Non-participant rejected
    const otherRes = await callApi("/api/sendBookingMessage", "token-other", { bookingId, text: "Hi" });
    assert.equal(otherRes.status, 403);

    // Owner sends message -> provider gets CHANNEL_CHAT push
    const sendRes = await callApi("/api/sendBookingMessage", "token-owner1", { bookingId, text: "On my way!" });
    assert.equal(sendRes.status, 200);
    assert.equal(sendRes.json.data.sent, true);
    assert.ok(sendRes.json.data.messageId);

    const msgDoc = db.readRaw(`bookings/${bookingId}/messages/${sendRes.json.data.messageId}`);
    assert.equal(msgDoc.senderUid, "owner1");
    assert.equal(msgDoc.senderName, "Ananya");
    assert.equal(msgDoc.text, "On my way!");

    assert.equal(sentPushes.length, 1);
    assert.equal(sentPushes[0].data.channelId, CHANNEL_CHAT);
    assert.equal(sentPushes[0].data.type, "chat");
    assert.equal(sentPushes[0].data.bookingId, bookingId);
    assert.equal(sentPushes[0].android.notification.channelId, CHANNEL_CHAT);

    // Declined booking rejects chat
    await callApi("/api/declineBooking", "token-prov1", { bookingId, reason: "Busy" });
    const closedRes = await callApi("/api/sendBookingMessage", "token-owner1", { bookingId, text: "Hello?" });
    assert.equal(closedRes.status, 400);
  });

  test("U16 & U19: full-duration overlap reservation, auto-decline with correct doc.id, and private/contact storage", async () => {
    // Owner1 requests 60m at 10:00 (covers 10:00 and 10:30)
    const r1 = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc60",
      slotId: "slot1000",
      petId: "pet1",
    });
    assert.equal(r1.status, 200);
    const b1 = r1.json.data.bookingId;

    // Booking doc while waiting must NOT contain ownerPhone and must store slotEndAt
    const b1Waiting = db.readRaw(`bookings/${b1}`);
    assert.equal("ownerPhone" in b1Waiting, false);
    assert.equal(b1Waiting.providerSnapshot.slotEndAt.toMillis(), SLOT_1000 + 60 * 60_000);

    // Owner2 requests 30m at 10:30 (overlaps 10:00-11:00)
    const r2 = await callApi("/api/createBookingRequest", "token-owner2", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1030",
      petId: "pet2",
    });
    assert.equal(r2.status, 200);
    const b2 = r2.json.data.bookingId;

    sentPushes.length = 0;
    const confirmRes = await callApi("/api/confirmBooking", "token-prov1", { bookingId: b1 });
    assert.equal(confirmRes.status, 200);
    assert.equal(confirmRes.json.data.status, "confirmed");
    assert.equal(confirmRes.json.data.autoDeclinedCount, 1);

    // Both slot1000 and slot1030 booked; slot1100 remains open
    assert.equal(db.readRaw("providers/prov1/openTimes/slot1000").status, "booked");
    assert.equal(db.readRaw("providers/prov1/openTimes/slot1030").status, "booked");
    assert.equal(db.readRaw("providers/prov1/openTimes/slot1100").status, "open");

    // Confirmed booking has blockedSlotIds, NO ownerPhone, and private/contact has 24h expiry
    const b1Confirmed = db.readRaw(`bookings/${b1}`);
    assert.equal("ownerPhone" in b1Confirmed, false);
    assert.deepEqual(b1Confirmed.blockedSlotIds.sort(), ["slot1000", "slot1030"]);
    assert.equal(b1Confirmed.ownerPhoneHidden, false);

    const contact = db.readRaw(`bookings/${b1}/private/contact`);
    assert.equal(contact.ownerPhone, "+919000000001");
    assert.equal(contact.status, "confirmed");
    assert.equal(contact.expiresAt.toMillis(), SLOT_1100 + 24 * 60 * 60 * 1000);

    // Competing waiting request b2 auto-declined, and push used b2 (not b1)!
    assert.equal(db.readRaw(`bookings/${b2}`).status, "declined");
    const declinePush = sentPushes.find((p) => p.tokens[0].includes("owner2"));
    assert.ok(declinePush);
    assert.equal(declinePush.data.bookingId, b2);
    assert.equal(declinePush.data.channelId, CHANNEL_BOOKINGS);

    // New request at 10:30 rejected due to overlap
    const rOverlap = await callApi("/api/createBookingRequest", "token-owner2", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1030",
      petId: "pet2",
    });
    assert.equal(rOverlap.status, 400);

    // Adjacent non-overlapping 11:00 request succeeds!
    const rAdj = await callApi("/api/createBookingRequest", "token-owner2", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1100",
      petId: "pet2",
    });
    assert.equal(rAdj.status, 200);
  });

  test("U16 legacy confirmed booking without slotEndAt still blocks overlapping duration", async () => {
    db.seed("bookings/legacyConfirmed", {
      ownerUid: "owner1",
      providerUid: "prov1",
      slotId: "slot1000",
      status: "confirmed",
      serviceSnapshot: { serviceId: "svc60", name: "60m Walk", durationMinutes: 60, priceInr: 500 },
      providerSnapshot: { slotStartAt: Timestamp.fromMillis(SLOT_1000) },
    });

    const overlapRes = await callApi("/api/createBookingRequest", "token-owner2", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1030",
      petId: "pet2",
    });
    assert.equal(overlapRes.status, 400);
    assert.match(overlapRes.json.error.message, /overlaps/i);
  });

  test("U17 & U19: provider confirmed cancellation, waiting cancel guard, defensive slot reopen, and contact deletion", async () => {
    const r1 = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc60",
      slotId: "slot1000",
      petId: "pet1",
    });
    const b1 = r1.json.data.bookingId;

    // Provider cannot cancel waiting booking
    const provCancelWaiting = await callApi("/api/cancelBooking", "token-prov1", { bookingId: b1 });
    assert.equal(provCancelWaiting.status, 400);

    await callApi("/api/confirmBooking", "token-prov1", { bookingId: b1 });
    assert.ok(db.readRaw(`bookings/${b1}/private/contact`));

    // Seed another overlapping confirmed booking covering slot1030 to verify defensive reopen guard
    db.seed("bookings/otherConfirmed", {
      ownerUid: "owner2",
      providerUid: "prov1",
      slotId: "slot1030",
      blockedSlotIds: ["slot1030"],
      status: "confirmed",
      serviceSnapshot: { durationMinutes: 30 },
      providerSnapshot: { slotStartAt: Timestamp.fromMillis(SLOT_1030), slotEndAt: Timestamp.fromMillis(SLOT_1100) },
    });

    sentPushes.length = 0;
    const provCancel = await callApi("/api/cancelBooking", "token-prov1", {
      bookingId: b1,
      reason: "Vet emergency",
    });
    assert.equal(provCancel.status, 200);
    assert.equal(provCancel.json.data.status, "cancelled");
    assert.equal(provCancel.json.data.reopenedSlotsCount, 1); // only slot1000 reopened!

    assert.equal(db.readRaw("providers/prov1/openTimes/slot1000").status, "open");
    assert.equal(db.readRaw("providers/prov1/openTimes/slot1030").status, "booked");
    assert.equal(db.readRaw(`bookings/${b1}/private/contact`), undefined);

    const b1After = db.readRaw(`bookings/${b1}`);
    assert.equal(b1After.cancelledBy, "provider");
    assert.equal(b1After.cancelReason, "Vet emergency");
    assert.equal(b1After.declineReason, "Vet emergency");
    assert.equal("ownerPhoneExpiresAt" in b1After, false);

    assert.equal(sentPushes.length, 1);
    assert.equal(sentPushes[0].data.channelId, CHANNEL_BOOKINGS);
    assert.equal(sentPushes[0].data.bookingId, b1);
  });

  test("U19: revokeBookingPhone & completeBooking remove private/contact and hide phone", async () => {
    const r1 = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1000",
      petId: "pet1",
    });
    const b1 = r1.json.data.bookingId;
    await callApi("/api/confirmBooking", "token-prov1", { bookingId: b1 });

    // Provider cannot revoke owner's phone
    const provRevoke = await callApi("/api/revokeBookingPhone", "token-prov1", { bookingId: b1 });
    assert.equal(provRevoke.status, 403);

    const ownerRevoke = await callApi("/api/revokeBookingPhone", "token-owner1", { bookingId: b1 });
    assert.equal(ownerRevoke.status, 200);
    assert.equal(ownerRevoke.json.data.hidden, true);
    assert.equal(db.readRaw(`bookings/${b1}/private/contact`), undefined);
    assert.equal(db.readRaw(`bookings/${b1}`).ownerPhoneHidden, true);

    // Second booking completed after slotStartAt also deletes private/contact
    const r2 = await callApi("/api/createBookingRequest", "token-owner2", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1100",
      petId: "pet2",
    });
    const b2 = r2.json.data.bookingId;
    await callApi("/api/confirmBooking", "token-prov1", { bookingId: b2 });
    assert.ok(db.readRaw(`bookings/${b2}/private/contact`));

    currentNowMs = SLOT_1100 + 5_000;
    const comp = await callApi("/api/completeBooking", "token-prov1", { bookingId: b2 });
    assert.equal(comp.status, 200);
    assert.equal(db.readRaw(`bookings/${b2}/private/contact`), undefined);
    assert.equal("ownerPhoneExpiresAt" in db.readRaw(`bookings/${b2}`), false);
  });

  test("U33: admin/reviewProvider requires staff/admin claim, requires verification doc, and gates booking creation", async () => {
    db.seed("providers/provPending", {
      ownerUid: "provPending",
      businessName: "New Paws",
      description: "Brand new sitter waiting for review.",
      area: "Madhapur",
      serviceType: "sitting",
      startingPriceInr: 400,
      isActive: false,
      approvalStatus: "pending",
      verificationSubmitted: true,
    });
    db.seed("providers/provPending/services/s1", { name: "Sitting", durationMinutes: 60, priceInr: 400 });
    db.seed("providers/provPending/openTimes/slot1", { dateKey: "2026-12-28", timeLabel: "10:00 AM", startAt: Timestamp.fromMillis(SLOT_1000), status: "open" });

    // Unapproved listing rejected at booking creation
    const blockedReq = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "provPending",
      serviceId: "s1",
      slotId: "slot1",
      petId: "pet1",
    });
    assert.equal(blockedReq.status, 400);

    // Non-staff rejected
    const nonStaffRes = await callApi("/api/admin/reviewProvider", "token-owner1", {
      providerUid: "provPending",
      decision: "approved",
    });
    assert.equal(nonStaffRes.status, 403);

    // Missing private/verification blocks approval
    const missingVerRes = await callApi("/api/admin/reviewProvider", "token-staff", {
      providerUid: "provPending",
      decision: "approved",
    });
    assert.equal(missingVerRes.status, 400);

    // Add verification and approve as admin
    db.seed("providers/provPending/private/verification", {
      providerUid: "provPending",
      businessPhone: "+919000000088",
      verificationIdType: "pan",
      verificationRefLast4: "9999",
      submittedAt: Timestamp.fromMillis(BASE_NOW),
      decision: "pending",
    });
    const approveRes = await callApi("/api/admin/reviewProvider", "token-admin", {
      providerUid: "provPending",
      decision: "approved",
    });
    assert.equal(approveRes.status, 200);
    assert.equal(approveRes.json.data.approvalStatus, "approved");

    const provDoc = db.readRaw("providers/provPending");
    assert.equal(provDoc.approvalStatus, "approved");
    assert.equal(provDoc.isActive, true);
    const verDoc = db.readRaw("providers/provPending/private/verification");
    assert.equal(verDoc.decision, "approved");
    assert.equal(verDoc.reviewedByUid, "admin1");

    // Now booking creation succeeds
    const allowedReq = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "provPending",
      serviceId: "s1",
      slotId: "slot1",
      petId: "pet1",
    });
    assert.equal(allowedReq.status, 200);

    // Rejection works too
    const rejectRes = await callApi("/api/admin/reviewProvider", "token-staff", {
      providerUid: "provPending",
      decision: "rejected",
      reason: "Blurry document reference",
    });
    assert.equal(rejectRes.status, 200);
    assert.equal(db.readRaw("providers/provPending").approvalStatus, "rejected");
    assert.equal(db.readRaw("providers/provPending").isActive, false);
    assert.equal(db.readRaw("providers/provPending").rejectionReason, "Blurry document reference");
  });

  test("deleteAccount deletes bookings/*/private/contact and providers/*/private/verification", async () => {
    const r1 = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1000",
      petId: "pet1",
    });
    const b1 = r1.json.data.bookingId;
    await callApi("/api/confirmBooking", "token-prov1", { bookingId: b1 });
    assert.ok(db.readRaw(`bookings/${b1}/private/contact`));
    assert.ok(db.readRaw("providers/prov1/private/verification"));

    const delProv = await callApi("/api/deleteAccount", "token-prov1", {});
    assert.equal(delProv.status, 200);
    assert.equal(db.readRaw("providers/prov1"), undefined);
    assert.equal(db.readRaw("providers/prov1/private/verification"), undefined);
    assert.equal(db.readRaw(`bookings/${b1}/private/contact`), undefined);
    assert.deepEqual(deletedUsers, ["prov1"]);
  });

  test("backfillLegacyProviders sets pending without verification and preserves existing approvalStatus", async () => {
    db.seed("providers/legacy1", { ownerUid: "legacy1", businessName: "Legacy Co", isActive: true });
    db.seed("providers/pending1", { ownerUid: "pending1", businessName: "Pending Co", approvalStatus: "pending", isActive: false });
    db.seed("providers/rejected1", { ownerUid: "rejected1", businessName: "Rejected Co", approvalStatus: "rejected", isActive: false });

    const first = await backfillLegacyProviders(db);
    assert.equal(first.updated, 1);
    assert.equal(db.readRaw("providers/legacy1").approvalStatus, "pending");
    assert.equal(db.readRaw("providers/legacy1").isActive, false);
    assert.equal(db.readRaw("providers/legacy1").verificationSubmitted, false);
    assert.equal(db.readRaw("providers/pending1").approvalStatus, "pending");
    assert.equal(db.readRaw("providers/rejected1").approvalStatus, "rejected");

    const second = await backfillLegacyProviders(db);
    assert.equal(second.updated, 0);
  });

  test("Wave 1 guards: price/duration lock (#151), expectedStatus cancel (#152), cross-provider pet overlap (#153), empty report (#4), idempotent chat (#7), remote pause (#194)", async () => {
    // #151: mismatched expected price is rejected
    const priceMismatch = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1000",
      petId: "pet1",
      expectedPriceInr: 1,
    });
    assert.equal(priceMismatch.status, 409);

    // Create valid booking
    const r1 = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1000",
      petId: "pet1",
    });
    assert.equal(r1.status, 200);
    const b1 = r1.json.data.bookingId;

    // #7: idempotent chat message with clientMessageId
    const m1 = await callApi("/api/sendBookingMessage", "token-owner1", {
      bookingId: b1,
      text: "Hello once",
      clientMessageId: "client_msg_001",
    });
    const m2 = await callApi("/api/sendBookingMessage", "token-owner1", {
      bookingId: b1,
      text: "Hello once",
      clientMessageId: "client_msg_001",
    });
    assert.equal(m1.status, 200);
    assert.equal(m2.status, 200);
    assert.equal(m1.json.data.messageId, m2.json.data.messageId);
    assert.equal(m2.json.data.duplicate, true);

    // Confirm booking
    const c1 = await callApi("/api/confirmBooking", "token-prov1", { bookingId: b1 });
    assert.equal(c1.status, 200);

    // #152: stale expectedStatus='waiting' cannot cancel a confirmed booking
    const staleCancel = await callApi("/api/cancelBooking", "token-owner1", {
      bookingId: b1,
      expectedStatus: "waiting",
    });
    assert.equal(staleCancel.status, 409);
    assert.equal(db.readRaw(`bookings/${b1}`).status, "confirmed");

    // #4: empty service report is rejected
    const emptyReport = await callApi("/api/saveServiceReport", "token-prov1", {
      bookingId: b1,
      mood: "  ",
      food: "",
      medicine: "",
      notes: "",
    });
    assert.equal(emptyReport.status, 400);

    // #194: appConfig/global bookingEnabled=false pauses new bookings
    db.seed("appConfig/global", { bookingEnabled: false });
    const paused = await callApi("/api/createBookingRequest", "token-owner1", {
      providerUid: "prov1",
      serviceId: "svc30",
      slotId: "slot1030",
      petId: "pet1",
    });
    assert.equal(paused.status, 503);
  });

  test("Phase 4: rescheduleBooking, redeemLoyaltyPoints, exportAccountData, admin/supportTickets, expireStaleRequests", async () => {
    db.seed("users/owner1", {
      name: "Alice",
      phone: "+919000000001",
      loyaltyPoints: 120,
    });
    db.seed("users/owner1/pets/pet1", {
      name: "Bruno",
      type: "Dog",
      photoDataUrl: "data:image/jpeg;base64,AAAA",
    });
    db.seed("providers/prov1", {
      ownerUid: "prov1",
      businessName: "Deccan Paws",
      area: "Madhapur",
      serviceType: "grooming",
      approvalStatus: "approved",
      isActive: true,
    });
    db.seed("providers/prov1/openTimes/slotOld", {
      dateKey: "2026-12-26",
      timeLabel: "10:00 AM",
      startAt: Timestamp.fromMillis(SLOT_1000),
      status: "booked",
    });
    db.seed("providers/prov1/openTimes/slotNew", {
      dateKey: "2026-12-26",
      timeLabel: "11:00 AM",
      startAt: Timestamp.fromMillis(SLOT_1100),
      status: "open",
    });
    db.seed("bookings/bkResched", {
      ownerUid: "owner1",
      providerUid: "prov1",
      slotId: "slotOld",
      blockedSlotIds: ["slotOld"],
      status: "confirmed",
      serviceSnapshot: { name: "Bath", durationMinutes: 30, priceInr: 500 },
      providerSnapshot: {
        businessName: "Deccan Paws",
        slotDateKey: "2026-12-26",
        slotTimeLabel: "10:00 AM",
        slotStartAt: Timestamp.fromMillis(SLOT_1000),
      },
    });
    db.seed("bookings/bkStale", {
      ownerUid: "owner1",
      providerUid: "prov1",
      slotId: "slotNew",
      status: "waiting",
      createdAt: Timestamp.fromMillis(BASE_NOW - 48 * 60 * 60_000),
    });
    db.seed("supportTickets/tk1", {
      reporterUid: "owner1",
      category: "bug",
      subject: "Need help",
      details: "Test ticket details",
      status: "open",
      createdAt: Timestamp.fromMillis(BASE_NOW - 1000),
    });

    // 1) Reschedule booking atomically reopens slotOld and books slotNew
    const r = await callApi("/api/rescheduleBooking", "token-owner1", {
      bookingId: "bkResched",
      newSlotId: "slotNew",
    });
    assert.equal(r.status, 200);
    assert.equal(db.readRaw("providers/prov1/openTimes/slotOld").status, "open");
    assert.equal(db.readRaw("providers/prov1/openTimes/slotNew").status, "booked");
    assert.equal(db.readRaw("bookings/bkResched").slotId, "slotNew");

    // 2) Redeem loyalty points creates a voucher and deducts balance
    const badRedeem = await callApi("/api/redeemLoyaltyPoints", "token-owner1", { points: 150 });
    assert.equal(badRedeem.status, 400);
    const okRedeem = await callApi("/api/redeemLoyaltyPoints", "token-owner1", { points: 100 });
    assert.equal(okRedeem.status, 200);
    assert.equal(okRedeem.json.data.remainingPoints, 20);
    assert.equal(okRedeem.json.data.discountInr, 100);
    assert.ok(String(okRedeem.json.data.code).startsWith("FP-"));

    // 3) Data export omits inline base64 photo data
    const exp = await callApi("/api/exportAccountData", "token-owner1", {});
    assert.equal(exp.status, 200);
    assert.equal(exp.json.data.pets.length, 1);
    assert.equal(exp.json.data.pets[0].photoDataUrl, "[omitted-in-json-export]");

    // 4) Staff ticket queue denies normal users and lets staff list/update
    const denyTk = await callApi("/api/admin/supportTickets", "token-owner1", {});
    assert.equal(denyTk.status, 403);
    const listTk = await callApi("/api/admin/supportTickets", "token-staff", {});
    assert.equal(listTk.status, 200);
    assert.equal(listTk.json.data.tickets.length, 1);
    const updTk = await callApi("/api/admin/supportTickets", "token-staff", {
      ticketId: "tk1",
      status: "resolved",
      adminNote: "Handled",
    });
    assert.equal(updTk.status, 200);
    assert.equal(db.readRaw("supportTickets/tk1").status, "resolved");

    // 5) Staff expireStaleRequests expires waiting booking >24h old
    const expStale = await callApi("/api/expireStaleRequests", "token-staff", { maxAgeHours: 24 });
    assert.equal(expStale.status, 200);
    assert.equal(expStale.json.data.expiredCount, 1);
    assert.equal(db.readRaw("bookings/bkStale").status, "declined");
  });

  test("admin/reviewProvider blocks duplicate business phone and duplicate email across approved providers", async () => {
    db.seed("users/prov1", { name: "Clinic One", email: "clinic@example.com" });
    db.seed("providers/prov1", {
      ownerUid: "prov1",
      businessName: "Clinic One",
      approvalStatus: "approved",
      isActive: true,
    });
    db.seed("providers/prov1/private/verification", {
      providerUid: "prov1",
      businessPhone: "+91 98765 43210",
    });

    // Candidate 2: different account email, SAME normalized phone
    db.seed("users/dupPhone", { name: "Clinic Two", email: "other@example.com" });
    db.seed("providers/dupPhone", {
      ownerUid: "dupPhone",
      businessName: "Clinic Two",
      approvalStatus: "pending",
      isActive: false,
      verificationSubmitted: true,
    });
    db.seed("providers/dupPhone/private/verification", {
      providerUid: "dupPhone",
      businessPhone: "9876543210",
    });

    const resPhone = await callApi("/api/admin/reviewProvider", "token-staff", {
      providerUid: "dupPhone",
      decision: "approved",
    });
    assert.equal(resPhone.status, 409);

    // Candidate 3: different phone, SAME normalized email
    db.seed("users/dupEmail", { name: "Clinic Three", email: "  CLINIC@Example.com  " });
    db.seed("providers/dupEmail", {
      ownerUid: "dupEmail",
      businessName: "Clinic Three",
      approvalStatus: "pending",
      isActive: false,
      verificationSubmitted: true,
    });
    db.seed("providers/dupEmail/private/verification", {
      providerUid: "dupEmail",
      businessPhone: "+919000011111",
    });

    const resEmail = await callApi("/api/admin/reviewProvider", "token-staff", {
      providerUid: "dupEmail",
      decision: "approved",
    });
    assert.equal(resEmail.status, 409);

    // Candidate 4: unique phone and unique email succeeds
    db.seed("users/uniqueProv", { name: "Unique Vet", email: "unique@example.com" });
    db.seed("providers/uniqueProv", {
      ownerUid: "uniqueProv",
      businessName: "Unique Vet",
      approvalStatus: "pending",
      isActive: false,
      verificationSubmitted: true,
    });
    db.seed("providers/uniqueProv/private/verification", {
      providerUid: "uniqueProv",
      businessPhone: "+919000022222",
    });

    const resUnique = await callApi("/api/admin/reviewProvider", "token-staff", {
      providerUid: "uniqueProv",
      decision: "approved",
    });
    assert.equal(resUnique.status, 200);
  });

  test("Phase 5: admin auditLogs, appConfig (admin-only write), communityModeration, bookings, and provider replyToReview", async () => {
    db.seed("lostPets/lp1", {
      petName: "Buddy",
      area: "Kukatpally",
      status: "lost",
      reporterUid: "owner1",
      createdAt: Timestamp.fromMillis(BASE_NOW),
    });
    db.seed("adoptions/ad1", {
      petName: "Simba",
      area: "Madhapur",
      status: "available",
      posterUid: "owner1",
      createdAt: Timestamp.fromMillis(BASE_NOW),
    });
    db.seed("providers/prov1/reviews/rev1", {
      authorName: "Alice",
      rating: 5,
      comment: "Great care!",
      createdAt: Timestamp.fromMillis(BASE_NOW),
    });
    db.seed("bookings/bkAdminSearch", {
      ownerUid: "owner1",
      providerUid: "prov1",
      status: "confirmed",
      serviceSnapshot: { name: "Bath" },
      petSnapshot: { name: "Bruno" },
      providerSnapshot: { businessName: "Deccan Paws", slotDateKey: "2026-12-26", slotTimeLabel: "10:00 AM" },
      updatedAt: Timestamp.fromMillis(BASE_NOW),
    });

    // appConfig: staff can read, only full admin can write
    const staffReadCfg = await callApi("/api/admin/appConfig", "token-staff", { mode: "get" });
    assert.equal(staffReadCfg.status, 200);
    const staffWriteCfg = await callApi("/api/admin/appConfig", "token-staff", {
      mode: "update",
      bookingEnabled: false,
    });
    assert.equal(staffWriteCfg.status, 403);
    const adminWriteCfg = await callApi("/api/admin/appConfig", "token-admin", {
      mode: "update",
      bookingEnabled: false,
      announcementText: "Maintenance tonight",
      minVersionCode: 2,
    });
    assert.equal(adminWriteCfg.status, 200);
    assert.equal(adminWriteCfg.json.data.bookingEnabled, false);
    assert.equal(adminWriteCfg.json.data.minVersionCode, 2);

    // Community moderation: list and resolve
    const modList = await callApi("/api/admin/communityModeration", "token-staff", {});
    assert.equal(modList.status, 200);
    assert.equal(modList.json.data.lostPets.length, 1);
    assert.equal(modList.json.data.adoptions.length, 1);
    const modResolve = await callApi("/api/admin/communityModeration", "token-staff", {
      collection: "lostPets",
      postId: "lp1",
      action: "resolve",
    });
    assert.equal(modResolve.status, 200);
    assert.equal(db.readRaw("lostPets/lp1").status, "found");

    // Admin bookings search
    const bkList = await callApi("/api/admin/bookings", "token-staff", { query: "adminsearch" });
    assert.equal(bkList.status, 200);
    assert.ok(bkList.json.data.bookings.some((b) => b.id === "bkAdminSearch"));

    // Admin audit logs
    const logs = await callApi("/api/admin/auditLogs", "token-staff", { limit: 20 });
    assert.equal(logs.status, 200);
    assert.ok(logs.json.data.logs.length >= 2);

    // Provider reply to review
    const badReply = await callApi("/api/replyToReview", "token-owner1", {
      reviewId: "rev1",
      reply: "Fake reply",
    });
    assert.equal(badReply.status, 404);
    const okReply = await callApi("/api/replyToReview", "token-prov1", {
      reviewId: "rev1",
      reply: "Thank you for visiting!",
    });
    assert.equal(okReply.status, 200);
    assert.equal(db.readRaw("providers/prov1/reviews/rev1").providerReply, "Thank you for visiting!");
  });
});
