import { cert, initializeApp } from "firebase-admin/app";
import { getAuth } from "firebase-admin/auth";
import { getFirestore } from "firebase-admin/firestore";
import { getMessaging } from "firebase-admin/messaging";
import { createApp } from "./app";
import type { AuthTokenClaims } from "./domain";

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
const auth = getAuth();
const messaging = getMessaging();

const app = createApp({
  db,
  verifyIdToken: async (idToken, checkRevoked) => {
    const decoded = await auth.verifyIdToken(idToken, checkRevoked);
    return decoded as unknown as AuthTokenClaims;
  },
  deleteAuthUser: (uid) => auth.deleteUser(uid),
  getAuthUser: async (uid) => {
    const user = await auth.getUser(uid);
    return { emailVerified: user.emailVerified === true };
  },
  setUserRoleByEmail: async (email, role, actorUid) => {
    const user = await auth.getUserByEmail(email);
    if (role === "revoke") {
      if (user.uid === actorUid) {
        throw new Error("You cannot revoke your own admin access.");
      }
      const nextClaims: Record<string, unknown> = { ...(user.customClaims ?? {}) };
      delete nextClaims.admin;
      delete nextClaims.staff;
      await auth.setCustomUserClaims(user.uid, nextClaims);
      await auth.revokeRefreshTokens(user.uid);
      return { uid: user.uid, email: user.email ?? email, role: "revoked" };
    }
    if (user.disabled) {
      throw new Error("Cannot grant access to a disabled account.");
    }
    if (!user.emailVerified) {
      throw new Error("This account's email is not verified yet. Verify it first, then retry.");
    }
    const existingClaims = user.customClaims ?? {};
    const newClaims =
      role === "admin"
        ? { ...existingClaims, admin: true, staff: true }
        : { ...existingClaims, staff: true };
    await auth.setCustomUserClaims(user.uid, newClaims);
    await auth.revokeRefreshTokens(user.uid);
    return { uid: user.uid, email: user.email ?? email, role };
  },
  sendMulticast: (message) => messaging.sendEachForMulticast(message),
});

const rawPort = Number(process.env.PORT);
const port = Number.isInteger(rawPort) && rawPort > 0 && rawPort <= 65535 ? rawPort : 8080;
const httpServer = app.listen(port, () => {
  console.log(`forpet-api listening on :${port}`);
});
httpServer.keepAliveTimeout = 65_000;
httpServer.headersTimeout = 66_000;
httpServer.requestTimeout = 30_000;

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
