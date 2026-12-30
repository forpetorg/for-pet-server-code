import { cert, initializeApp } from "firebase-admin/app";
import { getAuth } from "firebase-admin/auth";

/**
 * Grants the `admin: true` custom claim to a dedicated Firebase Auth admin account.
 * Usage:
 *   npm run build && node dist/grantAdmin.js admin@yourdomain.com
 *
 * Requires FIREBASE_SERVICE_ACCOUNT_JSON or GOOGLE_APPLICATION_CREDENTIALS.
 */
async function main() {
  const target = process.argv[2]?.trim();
  if (!target) {
    console.error("Usage: node dist/grantAdmin.js <email-or-uid>");
    process.exit(1);
  }

  const rawJson = process.env.FIREBASE_SERVICE_ACCOUNT_JSON?.trim();
  if (rawJson) {
    initializeApp({ credential: cert(JSON.parse(rawJson)) });
  } else {
    initializeApp();
  }

  const auth = getAuth();
  const user = target.includes("@")
    ? await auth.getUserByEmail(target)
    : await auth.getUser(target);

  if (!user.emailVerified) {
    console.error(
      `Refusing to grant admin + staff claims to ${user.email ?? user.uid} (uid=${user.uid}): email is not verified.`,
    );
    console.error("Verify the account's email address first, then re-run this script.");
    process.exit(1);
  }

  const existingClaims = user.customClaims ?? {};
  await auth.setCustomUserClaims(user.uid, { ...existingClaims, admin: true, staff: true });
  console.log(`Granted admin + staff claims to ${user.email ?? user.uid} (uid=${user.uid}).`);
  console.log("Have the admin sign out and sign back in to the forpet app to refresh their token.");
}

main().catch((err) => {
  console.error("Failed to grant admin claim:", err instanceof Error ? err.message : err);
  process.exit(1);
});
