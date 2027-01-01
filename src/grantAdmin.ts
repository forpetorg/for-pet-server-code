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
  const args = process.argv.slice(2).filter((a) => !a.startsWith("--"));
  const roleArg = process.argv.find((a) => a.startsWith("--role="))?.split("=")[1]?.trim() ?? "admin";
  const revokeFlag = process.argv.includes("--revoke");
  const target = args[0]?.trim();
  if (!target || !["staff", "admin"].includes(roleArg)) {
    console.error("Usage: node dist/grantAdmin.js <email-or-uid> [--role=staff|admin] [--revoke]");
    process.exit(1);
  }

  const rawJson = process.env.FIREBASE_SERVICE_ACCOUNT_JSON?.trim();
  if (rawJson) {
    try {
      initializeApp({ credential: cert(JSON.parse(rawJson)) });
    } catch {
      console.error("Invalid FIREBASE_SERVICE_ACCOUNT_JSON format; expected valid JSON.");
      process.exit(1);
    }
  } else {
    initializeApp();
  }

  const auth = getAuth();
  const user = target.includes("@")
    ? await auth.getUserByEmail(target)
    : await auth.getUser(target);

  if (revokeFlag) {
    const nextClaims: Record<string, unknown> = { ...(user.customClaims ?? {}) };
    delete nextClaims.admin;
    delete nextClaims.staff;
    await auth.setCustomUserClaims(user.uid, nextClaims);
    await auth.revokeRefreshTokens(user.uid);
    console.log(`Revoked admin/staff claims and refresh tokens for uid=${user.uid}.`);
    return;
  }

  if (user.disabled) {
    console.error(`Refusing to grant claims to uid=${user.uid}: account is disabled.`);
    process.exit(1);
  }

  if (!user.emailVerified) {
    console.error(
      `Refusing to grant ${roleArg} claim to uid=${user.uid}: email is not verified.`,
    );
    console.error("Verify the account's email address first, then re-run this script.");
    process.exit(1);
  }

  const existingClaims = user.customClaims ?? {};
  const newClaims =
    roleArg === "admin"
      ? { ...existingClaims, admin: true, staff: true }
      : { ...existingClaims, staff: true };
  await auth.setCustomUserClaims(user.uid, newClaims);
  await auth.revokeRefreshTokens(user.uid);
  console.log(`Granted ${roleArg} claim(s) and refreshed sessions for uid=${user.uid}.`);
  console.log("Have the user sign out and sign back in to the forpet app to refresh their token.");
}

main().catch((err) => {
  console.error("Failed to update admin claim:", err instanceof Error ? err.message : "unknown");
  process.exit(1);
});
