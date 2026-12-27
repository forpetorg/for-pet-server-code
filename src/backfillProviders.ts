import { cert, getApps, initializeApp } from "firebase-admin/app";
import { FieldValue, getFirestore, type Firestore } from "firebase-admin/firestore";

export async function backfillLegacyProviders(
  db: Firestore,
): Promise<{ scanned: number; updated: number; skipped: number }> {
  const snap = await db.collection("providers").get();
  let updated = 0;
  let skipped = 0;

  for (const candidate of snap.docs) {
    const didUpdate = await db.runTransaction(async (tx) => {
      const freshSnap = await tx.get(candidate.ref);
      if (!freshSnap.exists) return false;
      const status = freshSnap.get("approvalStatus");
      // Never overwrite an explicit status (including a concurrent admin rejection).
      if (typeof status === "string" && status.trim().length > 0) return false;

      const verificationSnap = await tx.get(
        candidate.ref.collection("private").doc("verification"),
      );
      const hasVerification = verificationSnap.exists;

      tx.update(freshSnap.ref, {
        approvalStatus: "pending",
        isActive: false,
        verificationSubmitted: hasVerification,
        updatedAt: FieldValue.serverTimestamp(),
      });
      return true;
    });

    if (didUpdate) {
      updated += 1;
    } else {
      skipped += 1;
    }
  }

  return { scanned: snap.size, updated, skipped };
}

function initAdminForCli() {
  if (getApps().length > 0) return;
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
}

if (require.main === module) {
  initAdminForCli();
  const db = getFirestore();
  backfillLegacyProviders(db)
    .then(({ scanned, updated, skipped }) => {
      console.log(
        `Provider backfill complete: scanned=${scanned}, updated=${updated}, skipped=${skipped}`,
      );
      process.exit(0);
    })
    .catch((err) => {
      console.error("Provider backfill failed:", err instanceof Error ? err.message : err);
      process.exit(1);
    });
}
