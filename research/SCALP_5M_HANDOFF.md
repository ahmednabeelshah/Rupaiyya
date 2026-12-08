# Rupaiyya five-minute scanner — handoff
Updated 2026-12-08 (IST).

## Verified state
- Repository ahmednabeelshah/Rupaiyya, production repair PR #13, commit cb866c64ac5b00349376a77c8cf3858daa109e9b.
- Root cause: scalp_5m.yml ran price/market/news/OKX probe and paper tasks, but did not execute scanner_5m.py.
- December 6 commit 41ced4ef9c3b070d4b9a3e7c4978a82b2f14c167 had paused new entries; current source restored the function and added explicit SCALP_5M_LIVE gate (default off).
- 19 offline scanner/store regression tests passed (Actions run 48053045294).
- Production diagnostics runs 48053159713, 48053664826, 48054444914: 30 market checks, zero invalid or failed requests, 29 volume rejections, 1 qualifying setup, zero production writes. Supabase health document scanner_5m_health successfully written; app signal delivery not yet proven.
- Current default 10 Binance USDT perpetual markets, 24 closed bars, volume z >=1.5, taker buy ratio >=0.56 long or <=0.44 short, SL 0.6%, TP1 0.6%, TP2 1.2%, TTL 900 sec. Promoted config and paused-symbol controls respected; actual effective parameters are logged per run on evidence branch.
- Per-market SCANNER_5M_EVIDENCE records (bar timestamp, z-score, taker ratio, decision, close, parameters) in GitHub Actions logs; deduplicate by symbol, closed bar and parameter configuration when aggregating.
- Historical calibration pilot: fixed 8 configurations, Aug/Sep train, Oct validation, Nov retrospective test, official Binance raw archive checksums, next-open entry, adverse-first, 20/40 bps each side. Existing canonical OHLCV lacks taker buy volume. Pilot is retrospective and not proof of a deployable edge. Inspect CI and result artifact before interpreting.

## Broader research / infrastructure
- Primary Databricks smoke job 430040942544280 run 251899743165281 SUCCESS, ~133 sec. Secondary execution untested. Both execution policies smoke-only; signed approvals required for future runs. Do not bypass permissions or modify pinned jobs.
- Existing research artifacts: secondary exports/candle_store_v1, research_universe_v1, discovery_v1, robustness_v1, master_research_v1/v2/v3, engine_batch01–06_v1, flow_recovery_v2.
- Engine batch01: 402523 family size, 763 candidates, zero conditional screen passes. Batch03: 176 snapshots, 688 folds, 118 beating zero baseline. Batch05/06: zero active models or eligible strategies; no production authorization. Do not reinterpret exploratory results as independent validation.
- Rupaiyya uses secondary Serverless CPU when research execution authorized, maximum one research job across accounts, no GPU. Vincent AI GPU testing takes priority. Reuse checkpoints and existing artifacts; no Databricks compute required for this scanner repair/pilot.
- Supabase authoritative signal store, Firestore best-effort mirror; existing API cutover is partial. No unverified native-route switch or production database migration.
- Existing hourly scanner and paper workflows must remain untouched unless separately requested.

## Next gates (in order)
1. Collect 24–48 hours of genuine closed-bar evidence. Check coverage and cadence; count unique bars, not repeated workflow invocations. Compare effective configuration with defaults and quantify qualified setups by market/side. Inspect Gemini-origin strategy definitions/commits and identify exact model rules before testing; current provenance not established.
2. Review historical calibration pilot. Require full verified archive coverage and explicit cost sensitivity. If no edge, do not loosen parameters merely for frequency. Broader research must include venue identity, funding, slippage, non-overlap, walk-forward robustness and independent future holdout. No automatic promotions from historical or 24–48h diagnostic evidence.
3. Paper-only forward validation using real market quotes; verify Supabase readback and app visibility without making a fake live signal. Keep SCALP_5M_LIVE off until validation and owner-approved activation. No real trades. Use separate approval for changed production policy.
4. Maintain this handoff with actual results, commit refs and unresolved limitations; do not restart work from scratch.

Never store credentials, signed approvals or private signing keys in this document.
