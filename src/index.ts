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
  sendMulticast: (message) => messaging.sendEachForMulticast(message),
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
