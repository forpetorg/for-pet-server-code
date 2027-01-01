import { Timestamp, type DocumentData } from "firebase-admin/firestore";

export const CHANNEL_BOOKINGS = "forpet_bookings";
export const CHANNEL_CHAT = "forpet_chat";
export const DEFAULT_DURATION_MINUTES = 30;
export const MAX_DURATION_MINUTES = 1440;
export const MAX_PRICE_INR = 1_000_000;
export const MAX_REDEEM_POINTS = 50_000;
export const PHONE_GRACE_MS = 24 * 60 * 60 * 1000;
export const DOC_ID_REGEX = /^[A-Za-z0-9_-]{1,128}$/;
export const IDEMPOTENCY_KEY_REGEX = /^[A-Za-z0-9_-]{8,64}$/;

export const ALLOWED_SERVICE_TYPES = new Set([
  "grooming",
  "walking",
  "boarding",
  "vet",
  "training",
  "sitting",
]);

export const CHAT_ALLOWED_BOOKING_STATUSES = new Set([
  "waiting",
  "confirmed",
  "completed",
]);

export interface AuthTokenClaims {
  uid: string;
  email_verified?: unknown;
  staff?: unknown;
  admin?: unknown;
  [key: string]: unknown;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
  ) {
    super(message);
  }
}

export function requireNonEmptyString(value: unknown, fieldName: string): string {
  if (typeof value !== "string" || value.trim().length === 0) {
    throw new ApiError(400, "invalid-argument", `Missing or invalid ${fieldName}.`);
  }
  return value.trim();
}

export function requireDocId(value: unknown, fieldName: string): string {
  const trimmed = requireNonEmptyString(value, fieldName);
  if (!DOC_ID_REGEX.test(trimmed)) {
    throw new ApiError(400, "invalid-argument", `Invalid ${fieldName} format.`);
  }
  return trimmed;
}

export function cleanText(value: unknown, maxLen: number): string {
  if (typeof value !== "string") return "";
  // Strip ASCII control chars (except newline/tab) and Unicode bidi override chars.
  return value
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F\u202A-\u202E\u2066-\u2069]/g, "")
    .trim()
    .slice(0, maxLen);
}

export function validatePriceInr(value: unknown): number {
  if (
    typeof value !== "number" ||
    !Number.isFinite(value) ||
    !Number.isInteger(value) ||
    value < 1 ||
    value > MAX_PRICE_INR
  ) {
    throw new ApiError(
      400,
      "failed-precondition",
      "Service price must be a whole number between ₹1 and ₹10,00,000.",
    );
  }
  return value;
}

export function isVerifiedUserToken(token: AuthTokenClaims | undefined | null): boolean {
  if (!token) return false;
  // Non-email providers (e.g. phone auth) don't carry an email claim.
  if (typeof token.email !== "string" || token.email.length === 0) return true;
  return token.email_verified === true;
}

export function isStaffToken(token: AuthTokenClaims | undefined | null): boolean {
  return Boolean(
    token &&
      token.email_verified === true &&
      (token.staff === true || token.admin === true),
  );
}

export function isProviderApprovedAndActive(providerData: DocumentData | undefined | null): boolean {
  if (!providerData) return false;
  return providerData.approvalStatus === "approved" && providerData.isActive === true;
}

export function validateDurationMinutes(value: unknown): number {
  if (
    typeof value !== "number" ||
    !Number.isFinite(value) ||
    !Number.isInteger(value) ||
    value < 1 ||
    value > MAX_DURATION_MINUTES
  ) {
    throw new ApiError(
      400,
      "failed-precondition",
      "Service duration must be a whole number between 1 and 1440 minutes.",
    );
  }
  return value;
}

export function toMillis(value: unknown): number | null {
  if (value instanceof Timestamp) {
    return value.toMillis();
  }
  if (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { toMillis?: unknown }).toMillis === "function"
  ) {
    const ms = (value as { toMillis: () => number }).toMillis();
    return typeof ms === "number" && Number.isFinite(ms) ? ms : null;
  }
  return null;
}

export function intervalsOverlap(
  startAMs: number,
  endAMs: number,
  startBMs: number,
  endBMs: number,
): boolean {
  return startAMs < endBMs && startBMs < endAMs;
}

export function resolveBookingIntervalMs(
  bookingData: DocumentData,
  fallbackDurationMinutes = DEFAULT_DURATION_MINUTES,
): { startMs: number; endMs: number } | null {
  const providerSnap = bookingData.providerSnapshot as Record<string, unknown> | undefined;
  const serviceSnap = bookingData.serviceSnapshot as Record<string, unknown> | undefined;
  const startMs = toMillis(providerSnap?.slotStartAt);
  if (startMs === null) return null;

  const explicitEndMs = toMillis(providerSnap?.slotEndAt);
  if (explicitEndMs !== null && explicitEndMs > startMs) {
    return { startMs, endMs: explicitEndMs };
  }

  const rawDuration = serviceSnap?.durationMinutes;
  const durationMinutes =
    typeof rawDuration === "number" && Number.isFinite(rawDuration) && rawDuration > 0
      ? rawDuration
      : fallbackDurationMinutes;
  return {
    startMs,
    endMs: startMs + durationMinutes * 60_000,
  };
}

export interface ConfirmedBookingRef {
  id: string;
  data: DocumentData;
}

export function isSlotCoveredByOtherConfirmedBooking(
  slotId: string,
  slotStartMs: number | null,
  confirmedBookings: ConfirmedBookingRef[],
  cancelledBookingId: string,
): boolean {
  for (const other of confirmedBookings) {
    if (other.id === cancelledBookingId) continue;
    if (other.data.status !== "confirmed") continue;

    if (other.data.slotId === slotId) return true;
    const blocked = other.data.blockedSlotIds;
    if (Array.isArray(blocked) && blocked.includes(slotId)) return true;

    if (slotStartMs !== null) {
      const interval = resolveBookingIntervalMs(other.data);
      if (interval && slotStartMs >= interval.startMs && slotStartMs < interval.endMs) {
        return true;
      }
    }
  }
  return false;
}
