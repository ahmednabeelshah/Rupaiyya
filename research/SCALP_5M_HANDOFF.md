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

## Candidate artifact audit — 2026-12-08
- Historical calibration workflow 48055591334: all 40 archives loaded; November original 5055 trades PF 0.066408, selected 2417 trades PF 0.063214 at 20 bps per side. Neither passed. Do not activate or relax thresholds to manufacture signals.
- Read-only candidate audit 48059587596 succeeded. Exact artifacts: master_research_v3/shortlist.json (6793932 bytes, SHA256 9daba3bdf77c966edda593c5c5d4d516e246a0fb1975275d00ba15f7d26039b1), engine_batch01_v1/candidate_audit.json (430847 bytes), engine_batch04_v1/strategy_registry.json (245409 bytes).
- All 763 identities matched exactly across the three artifacts in audit 48060039270. Timeframes: 5m 131, 15m 203, 30m 212, 1h 217. Five-minute candidates span 67 venue/market identities: 110 Binance spot, 18 KuCoin spot, 2 Gate spot, 1 Binance perpetual (candidate counts, not market counts).
- Provisional retrospective cohort: 21 of 131 have archived last bar within seven days of pinned historical cutoff 1796623200000, >=30 trades, positive net and positive stress net. Remaining 110 fail the archive recency/outside-cutoff gate. Families: 9 reversion, 6 ridge, 5 breakout, 1 volume flow proxy. Zero matches to the current ten default Binance perpetual scanner markets; zero registry-eligible, identity-verified, cost-verified, or independently verified 5m candidates. Cohort SHA256 0ca7a041633af1d2be21147b09bf570a42645d095b68149f1c64e8e918da0ebd. Reproduce with research/5m-candidate-audit commit c18e526936c29fb16628af280abf712cb0461056, tools/scalp_candidate_audit.py. Cohort JSON is generated in runner scratch only; hash recorded here, not persisted as an artifact.
- Next: recover exact kernels, verify current venue/contract identities and tradability, freeze eligible research candidates, and test only post-freeze independent bars with realistic costs and paper fills. Separate spot and perpetual research; do not transplant spot results into the existing futures scanner. Current MCP job policy is smoke-only, no new Databricks compute launched. No production signals or threshold changes.
