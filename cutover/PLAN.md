# Rupaiyya: retire Modal, make Supabase the single source of truth

Status: **P0 + P1 code is on the branch, not yet applied or deployed.**
- Promoted: `supabase/migrations/20261206140000_rupaiyya_api_schema.sql`, `supabase/functions/rupaiyya-api/` (+ `config.toml`),
  and the manual workflow `.github/workflows/deploy-rupaiyya-api.yml`. Nothing is live until that workflow is run.
- P1: `scanner_5m.py` now writes Supabase first (`signal_store.py`, tests in `tests/`). The other scanners were already Supabase-first.
- **`scanner_5m.py` is not run by any workflow today** (the 5m job only runs `common_price_backend.py` and the OKX probe;
  signal generation is `PAUSED_PENDING_VALIDATION`), which is why Supabase `signals` ends at 2026-12-01.
- Exact route list for Phase 2: `cutover/MODAL_ROUTES.md`.

## 0. What the audit found (read this first)

1. **The Modal backend's source is not in this repo.** `grep -ri modal` finds only the two `buildConfigField`
   URLs in `android/app/build.gradle.kts`. Everything below about `/v1/*` behaviour is *inferred from the Android
   parsers* (`ApiModels.kt`, `RupaiyyaApi.kt`). Business rules (eligibility, slot cap, risk %, performance
   windows "Contract V2.1", portfolio risk, alert evaluation) cannot be reproduced exactly without that code.
   **Blocker for P4: we need the Modal repo (or a long shadow-compare run).**
2. **Firestore is not only behind Modal.** The Android app *also* talks to Firestore directly
   (`TradingRepository.kt`, `firebase-firestore` dependency): snapshot listeners on `signals`, `users/{uid}`,
   `users/{uid}/user_trades`, `users/{uid}/manual_trades`, `users/{uid}/alerts`, `config/trading`, and reads of
   `app_state/{catalogue,pulse,news}`. So swapping `API_BASE` alone does **not** make Supabase the only store;
   the app needs a release that replaces those listeners.
3. **A second Modal host exists:** `CLOUD_BUILD_BASE` = `...rupaiyya-builder-fastapi-app...modal.run`
   (`CloudBuildScreen.kt`, "cloud build"). Not covered by the `/v1` API; decide separately (keep, move, or drop).
4. **`API_BASE` is a compile-time constant.** Old installs keep calling Modal until they update. Modal can only be
   switched off after a minimum-supported-version gate. "Single URL swap" is true for the code change, but
   zero-downtime means: ship the new build, keep Modal alive until adoption, then cut.
5. **FIREBASE_SA_JSON cannot be fully retired.** Firebase **Auth** (identity) and **FCM** push stay. The scanners
   send FCM via `firebase_admin.messaging` (`scanner_5m.py:127,141`), which needs a service account. Plan: remove
   it from GitHub Actions and Firestore access; keep one service account as a **Supabase Edge Function secret**
   used only to send FCM (HTTP v1). Token verification needs no secret (public certs, as today).
6. **Today's mirror is already stale.** Supabase `signals` (206 docs) ends at `2026-12-01`; Firestore is live.
   `scanner_5m.py` writes **only** to Firestore (`signals` set at line 273, FCM at 297); `scanner_1h.py`,
   `market_refresh.py`, `news_refresh.py`, `common_price_backend.py` dual-write Firestore + Supabase best-effort.
7. **`eligible` is not stored.** No signals doc has it; Modal computes it per user. My draft rule is an assumption.

## 1. Endpoint map (every call the Android client makes to Modal)

Source: `android/.../net/RupaiyyaApi.kt`. "Native-ready" = data already in Supabase or trivially derivable.

| Client method | HTTP | Data owner today | Supabase replacement | Status |
|---|---|---|---|---|
| `time()` | GET `/v1/time` | none | Edge fn, clock | **drafted** |
| `liveSignals()` | GET `/v1/signals/live` | Firestore `signals` + `users/*/user_trades` | RPC `rupaiyya_signals_live(uid)` | **drafted**, needs user_trades backfill + shadow compare |
| `syncTrades()` | POST `/v1/trades/sync` | Firestore `users/*`, `user_trades` | RPC over `rupaiyya_user_trades/settings` | table drafted; logic needs Modal code |
| `confirm()` | POST `/v1/trades/confirm` | Firestore (txn, slot cap) | RPC like `rupaiyya_decide_paper_plan` | not drafted |
| `reject()` | POST `/v1/trades/reject` | Firestore | RPC | not drafted |
| `closeTrade()` | POST `/v1/trades/close` | Firestore | RPC | not drafted |
| `performance()` | GET `/v1/portfolio/performance?window&market_type` | derived from trades | SQL view/RPC | needs "Contract V2.1" definition |
| `portfolioRisk()` | GET `/v1/portfolio/risk` | derived | RPC | needs Modal code |
| `setSlots()` | POST `/v1/user/slots` | Firestore `users/{uid}` | upsert `rupaiyya_user_settings` | table drafted |
| `setRisk()` | PATCH `/v1/user/settings` | Firestore `users/{uid}` | upsert `rupaiyya_user_settings` | table drafted |
| `catalogue()` | GET `/v1/markets/catalogue` | `app_state/catalogue` (mirrored) | exists: `rupaiyya-market-read?resource=catalogue` | native-ready (reshape) |
| `pulse()` | GET `/v1/markets/pulse` | `app_state/pulse` (mirrored) | exists: `rupaiyya-market-read?resource=pulse` | native-ready |
| `news()` | GET `/v1/news` | `app_state/news` (mirrored) | exists: `...resource=news` | native-ready |
| `ohlcv()` | GET `/v1/markets/ohlcv` | live exchange fetch in Modal | Edge fn proxying exchange APIs or `candles` table | needs decision |
| `coinInfo()` | GET `/v1/markets/coin-info/{base}` | external lookup in Modal | Edge fn | needs Modal code |
| `manualTrades/create/close` | GET/POST/PATCH `/v1/manual-trades[/{id}/close]` | Firestore `users/*/manual_trades` | `rupaiyya_manual_trades` | table drafted |
| `alerts/create/update/delete` | GET/POST/PATCH/DELETE `/v1/alerts[/{id}]` | Firestore `users/*/alerts` (+ evaluator somewhere) | `rupaiyya_price_alerts` | table drafted; **who evaluates alerts and sends pushes is unknown** |

Direct-Firestore reads in the app (also must move, release required): see section 0.2.

Python / Actions writers to retarget (Firestore → Supabase primary):

| File | Today | Target |
|---|---|---|
| `scanner_5m.py` | Firestore only: reads `signals`(OPEN), `app_state/pulse`, `private_config/scalp_5m_params`; writes `signals`, `users/*` counters, `app_state/scanner_health`; FCM | Supabase via `sbdocs` for all of it; FCM via Edge Function |
| `scanner_1h.py` | Supabase + Firestore (`to_firestore`) | drop `to_firestore` |
| `market_refresh.py`, `news_refresh.py`, `common_price_backend.py` | Supabase + best-effort Firestore | drop Firestore leg |
| `.github/workflows/{scanner_1h,scalp_5m,market_refresh,news_refresh}.yml` | pass `FIREBASE_SA_JSON` | remove after code stops reading it |
| `supabase-{delta-sync,migrate,reconcile,firestore-snapshot,migration-count}.yml`, `supabase_migrate_firestore.py` | Firestore → Supabase mirror | **reverse or delete** (see P1/P5) |

## 2. Target architecture

```
GitHub Actions scanners ──write──▶ Supabase (rupaiyya_documents / typed tables)  ◀── single source of truth
Android ─ Firebase Auth ID token ─▶ Edge Function `rupaiyya-api` (verifies token, uid = sub)
        API_BASE = https://tzdttlynhakorlvremwt.supabase.co/functions/v1/rupaiyya-api   (paths /v1/* unchanged)
        native routes (NATIVE_ROUTES) → Postgres RPCs;  all other /v1/* → proxied to MODAL_BASE until migrated
FCM pushes: scanner → Edge Function `rupaiyya-push` (SA stored as a Supabase secret)
```

Why one router function: the client keeps its exact paths and error shape (`{"detail":{"code","message"}}`), and the
`NATIVE_ROUTES` / `MODAL_BASE` pair makes migration a config change per route (instant rollback = edit the secret).

## 3. Phases (each independently reversible)

**P0 - Prepare (no behaviour change)**
1. Obtain the Modal source (or accept inferred behaviour + long shadow compare).
2. Review and apply `cutover/sql/001_api_schema_DRAFT.sql` as a real migration (additive; probed and rolled back on prod data: 3 current-window signals returned, nothing left behind).
3. Deploy `rupaiyya-api` with `NATIVE_ROUTES=""` and `MODAL_BASE=<modal url>` → pure pass-through. Add `verify_jwt = false` in `supabase/config.toml`.
4. Verify pass-through with `cutover/tools/shadow_compare.py` on `/v1/time` and `/v1/signals/live` (should be identical because it *is* Modal).

**P1 - Flip authority for writes (scanners): Supabase primary, Firestore downstream**
Required before any native read, otherwise Supabase reads are stale (they already are).
1. `scanner_5m.py`: replace Firestore reads/writes with `sbdocs` equivalents; keep a Firestore **mirror write** (best effort) so Modal and old app builds keep working.
2. Backfill the current Firestore `signals`, `users/*`, `users/*/user_trades`, `config/trading`, `private_config/scalp_5m_params` into Supabase once (extend `supabase_migrate_firestore.py`; it currently copies `signals`/`app_state` only, not `users`).
3. Run scanners in both modes for ≥ 48 h; diff Firestore vs Supabase signal sets each run.

**P2 - Native reads (read-only, easy rollback)**
Enable `NATIVE_ROUTES=time,signals_live` (then markets/news/pulse). Shadow-compare with several real accounts: same `signal_id` set, same `eligible`/`user_status`. Fix the draft rule until diffs are zero for 7 days.

**P3 - Android release**
1. Change `API_BASE` in `app/build.gradle.kts` (the one-line swap, section 5).
2. Replace `TradingRepository` Firestore listeners with `/v1` calls (+ Supabase Realtime later if wanted).
3. Staged rollout (internal → 5% → 50% → 100%); Modal untouched and still serving old installs.

**P4 - Native writes**
Migrate `confirm/reject/close`, settings, manual trades, alerts one route at a time (each behind `NATIVE_ROUTES`), with user data backfilled and dual-writing during the switch. This is where Modal's real rules are required.

**P5 - Retire**
After minimum supported version ≥ the P3 build (force-update gate) and 14 days of clean metrics: stop the Firestore mirror, delete `supabase-delta-sync/migrate/reconcile/firestore-snapshot/migration-count` workflows and `supabase_migrate_firestore.py`, remove `FIREBASE_SA_JSON` from Actions and all `firebase_admin` Firestore code, unset `MODAL_BASE`, shut down Modal apps, remove `firebase-firestore` from the app. Keep Firebase Auth + FCM.

## 4. Safe cutover checklist

- [ ] Modal source obtained, or explicit acceptance of inferred behaviour
- [ ] Backup: export Firestore (`gcloud firestore export`) and Supabase (`pg_dump`/branch) before P1
- [ ] P0 migration applied; `rupaiyya-api` deployed as pure pass-through; compare = identical
- [ ] Scanner dual-write live ≥ 48 h, signal-set diff empty each run
- [ ] `users/*` data backfilled and verified (row counts per collection match Firestore)
- [ ] Shadow compare green 7 days for `/v1/signals/live` incl. `eligible` and `user_status` for ≥ 3 real accounts
- [ ] Android build with new `API_BASE` in internal track; smoke test: sign-in, deck, approve, reject, close, settings, alerts, news, markets
- [ ] Staged rollout metrics: error rate, p95 latency, deck-empty rate no worse than Modal baseline
- [ ] Minimum-supported-version gate raised; adoption confirmed
- [ ] Modal traffic = 0 for 14 days → remove `MODAL_BASE`, delete Firestore mirror + workflows + secrets, shut Modal down
- **Rollback at every step:** set `NATIVE_ROUTES` back to the previous value (instant); re-enable the Firestore mirror; Modal is never touched until the last step.

## 5. The `API_BASE` swap (P3 only, do not ship earlier)

`android/app/build.gradle.kts` line 19:
```kotlin
buildConfigField("String", "API_BASE", "\"https://tzdttlynhakorlvremwt.supabase.co/functions/v1/rupaiyya-api\"")
```
The client appends `/v1/...` itself (`RupaiyyaApi.request`), so no other client code changes for the `/v1` calls.
Edge Function secrets: `NATIVE_ROUTES`, `MODAL_BASE` (set now, unset in P5). Supabase supplies `SUPABASE_URL` and `SUPABASE_SERVICE_ROLE_KEY`.

## 6. Open questions I cannot answer from this repo

1. Modal source: exact `confirm`/`close` rules, slot cap, status vocabulary, `performance` V2.1 maths.
2. Which signals Modal returns from `/v1/signals/live` (my window: OPEN + closed in last 24 h) and its exact `eligible` rule.
3. What evaluates **price alerts** and sends their pushes (not in this repo).
4. `CLOUD_BUILD_BASE`: keep, migrate or drop.
5. Latency/cost budget: Edge Function cold starts vs Modal; consider `stable` RPCs + short caching for `signals/live`.
