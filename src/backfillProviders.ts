import { cert, getApps, initializeApp } from "firebase-admin/app";
import { FieldValue, getFirestore, type Firestore } from "firebase-admin/firestore";

const MAX_BATCH_WRITES = 400;

export async function backfillLegacyProviders(
  db: Firestore,
): Promise<{ scanned: number; updated: number }> {
  const snap = await db.collection("providers").get();
  const candidates = snap.docs.filter((doc) => {
    const status = doc.get("approvalStatus");
    return typeof status !== "string" || status.trim().length === 0;
  });

  for (let i = 0; i < candidates.length; i += MAX_BATCH_WRITES) {
    const batch = db.batch();
    const chunk = candidates.slice(i, i + MAX_BATCH_WRITES);
    for (const doc of chunk) {
      batch.update(doc.ref, {
        approvalStatus: "approved",
        verificationSubmitted: true,
        updatedAt: FieldValue.serverTimestamp(),
      });
    }
    await batch.commit();
  }

  return { scanned: snap.size, updated: candidates.length };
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
    .then(({ scanned, updated }) => {
      console.log(`Provider backfill complete: scanned=${scanned}, updated=${updated}`);
      process.exit(0);
    })
    .catch((err) => {
      console.error("Provider backfill failed:", err instanceof Error ? err.message : err);
      process.exit(1);
    });
}
