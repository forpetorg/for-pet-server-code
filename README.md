# forpet Free-Tier Backend (`server/`)

This standalone Express server runs the **exact same** 9 transactional endpoints (+ `syncStartingPrice`) as Firebase Cloud Functions — on a **free Render / Railway / Fly.io host**, while keeping **Firebase Auth + Firestore on the free Spark plan** (no credit card or Blaze billing required).

## Deploy to Render (Free — 3 Minutes)

1. Push this repo to GitHub (make sure no service-account `.json` key file is committed!).
2. In Firebase Console → **Settings → Service accounts → Generate new private key**. Copy the downloaded JSON contents.
3. Go to [render.com](https://render.com) → **New → Web Service** → connect your GitHub repo:
   - **Root Directory:** `server`
   - **Build Command:** `npm install && npm run build`
   - **Start Command:** `npm start`
   - **Instance Type:** `Free`
   - **Environment Variable:** `FIREBASE_SERVICE_ACCOUNT_JSON` = *(paste the full JSON on one line)*
4. After Render deploys, copy your URL (e.g. `https://forpet-api.onrender.com`), put it into `BACKEND_BASE_URL` in `app/build.gradle.kts`, and rebuild the Android APK.

## Local Test
```bash
cd server
npm install
npm run build
# Set FIREBASE_SERVICE_ACCOUNT_JSON or GOOGLE_APPLICATION_CREDENTIALS, then:
npm start
```

Health check: `GET /health` → `{"ok":true,"service":"forpet-api"}`.
