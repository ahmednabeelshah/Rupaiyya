# Rupaiyya December 8 backlog handoff

## Institutional paper book

On December 9 (IST), the existing main-branch [paper worker](https://github.com/ahmednabeelshah/Rupaiyya/actions/workflows/institutional-paper.yml) completed a manual run [48319006789](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/48319006789). The worker reported a committed PAPER_ONLY tick with 100,000 virtual USDT, zero open or closed positions and zero new events. A read-only Supabase query independently verified revision 2 and three ledger ticks at 19:32 IST. The configured cron is every five minutes. Workflow history showed the manual run alone, so automatic cron execution is still unverified. No real capital or orders were involved.

## Research

The [MCP handoff](https://github.com/ahmednabeelshah/rupaiyya-mcp/blob/main/HANDOFF.md) records the ingestion and forward-validation gates. Weekly adaptive learning remains dependent on reconciled input data and verified prospective results.

## Artifact synchronization

[Manual sync run 48319136526](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/48319136526) completed December 9 at 19:40 IST. Logs verified 1,200 already present and 130 newly copied with readback verification, for **1,330 of 2,373 eligible secondary exports** and **1,043 remaining**. The batch used 134,217,593 bytes of the existing 128 MiB transfer limit. No primary exports were eligible for reverse copy. The catalog reported 20 already indexed and two incomplete snapshots, with two missing catalog publications. Direct source and destination listings during the run confirmed partial master v2/v3 receipt coverage. Keep using the existing bounded exchange with immutable receipts and require both zero remaining eligible files and catalog verification before closing synchronization.

## Historical candle archive

The separate [archive workflow](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/47489626264) verified native job 135834287349456 and launched run 386397777513151 on December 5. Current results are outside the approved Databricks job status surface. This establishes earlier scheduling only. Current archive completion and deduplication are unverified. The [Bitget anchor workflow](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/47897709308) verified lineage and saved version 126, reporting that capture had not started.

A second [manual sync run 48321457975](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/48321457975) verified 80 new copies, bringing the cumulative total to **1,410 of 2,373**, with **963 remaining**. It published one more catalog snapshot and reported one incomplete snapshot.

[Sync run 48330823247](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/48330823247) verified another 39 copies at the 128 MiB cap. Cumulative **1,449 of 2,373**, with **924 remaining**. Catalog: 21 indexed previously, one snapshot incomplete and awaiting catalog publication. No reverse transfers were eligible.


## December 10 continuation verification

Independent executor reads confirmed the previous 559,624-row durable total and immutable 80-batch plan (4 complete, 76 OKX pending). No fresh resume authorization was available in this execution context; resume without duplicating the completed batches. Owner reports manual work complete; the historical source permissions require a fresh live preflight because the prior checkpoint is frozen. No new Databricks run was submitted. The original forward checkpoint/result still return HTTP 404; this does not prove terminal run state.

Read-only Supabase verification: institutional PAPER_ONLY ledger revision 3, four ticks, latest committed 2026-12-09 18:21:40 UTC (23:51 IST), 100,000 virtual USDT equity, zero positions and net P&L. Automatic five-minute cadence remains unverified. Existing bounded sync run 48330823247 was re-run as job 148864360819; GitHub accepted it and the exchange step was observed in progress. No new transfer count verified yet. No new schedules, live orders, GPU or paid API work.


## December 13 scanner and signal-delivery continuation

The scanner notification mirror defect is now isolated and the exact Firestore index is live. Regression workflow `49084649653` passed 43 tests; index provisioning run `49084679659` logged `USER_TRADES_INDEX_STATE READY`. The latest live Supabase state (08:23:16 UTC) shows 502 Binance instruments scanned, 19 candidates qualified, and zero signal writes or notifications. Earlier unmirrored signals are expired and remain suppressed. Android/device receipt of a fresh signal is not verified because none was published after the index became ready. Six-venue scanning also remains diagnostic-only and incomplete; see [SCALP_5M_HANDOFF.md](research/SCALP_5M_HANDOFF.md) for exact venue coverage.


## December 13 — owner execution-first workflow and live top-50 scope
- Canonical AGENTS.md is now on main, copied unchanged from the owner-approved scanner development branch. Commit 7e7b1ec4316b6d13ed35e9d8a8caa9466a2aa4d7. Read it and the relevant handoff at each continuation; preserve existing authorization and use evidence rather than repeated diagnostics.
- Owner temporarily limits the live five-minute scanner to top 50 eligible Binance USDT crypto perpetuals by exchange-reported rolling 24h quote turnover. PR #26 merged at c6328daf6e9ed96ed616ca5620994f71026fc6a2 after regression workflow 49120402985 succeeded. On 2026-12-13 14:42:14 UTC, Supabase health independently verified configured=50, scanned=50, status EXPERIMENTAL_LIVE_SCAN_COMPLETE, eligible_before_cap=502, excluded_by_top_n=452. This is a 90.0% reduction in configured market count, not a measured latency/bandwidth reduction. Historical full-universe research is not capped. Existing directional rule, cooldown, expiry and publication controls unchanged.
- Six-exchange shadow PR #25 remains draft; experimental all-market Cloudflare schedule was removed in the prior turn. Do not resume unrestricted feeds, publish shadow signals or modify Vincent. Alternate diagnostic coverage is separate and not evidence of live production coverage.
- Reusable primary CPU gateway development is tracked in rupaiyya-mcp draft PR #13, branch feat/reusable-primary-cpu-workloads-20261213. No new authorization or production deployment established. See that branch HANDOFF.md. Continue from this checkpoint, not from an earlier all-market scanner plan.


## December 13 — composite paper scanner TLS recovery
- GitHub run 49124995874 failed in composite_paper_refresh / research (job 151114930457) at sbdocs.read(app_state,catalogue), URLError wrapping SSL UNEXPECTED_EOF_WHILE_READING. Main scanner job 151114930116 succeeded: 50/50, no failed/stale requests, no qualifying signal. Composite alerts skipped because their prerequisite failed; no strategy defect established.
- Independent Supabase read verified recovery before patch: composite_scanner_health PAPER_READY at 15:06:59 UTC, 72/72 covered, 21 experimental candidates, completed_bar=1797170400. This is paper research only, not validated trading signals.
- PR #28 merged to main at f03c335a5b2e31acd5ed37246b18f53d575befbb. Adds opt-in bounded GET retries (three attempts, 1s/2s backoff) for transient TLS EOF/reset/timeout and eligible 502/503/504; certificate, auth, rate limits and Retry-After responses fail closed. Composite health/catalogue/decision reads opt in; no write retries, TLS weakening, scope or strategy changes. CI 49126074256 passed 50 tests including six new regressions and workflow wiring. No additional compute or services purchased.
- Live post-merge scheduled execution and real-world retry event not yet verified. Verify a new run on patched main and fresh paper health; do not force duplicate closed-hour evidence or rerun the old failed commit just to prove the fix.


## December 14 — system-wide legacy scanner trade closure
- PR #29 merged ac25816d066832d59200f9e3227369c5b66f3111; regression run 49185940544 passed 54 tests. Live repair run 49185992656 / job 151309656331 succeeded at 00:36:04 UTC: bounded index fallback, 27 signal mirrors repaired, zero target active documents found in user_trades alone. Supabase independently confirmed pending=0, terminal=27, open=1, including all five reported signal IDs. This did not establish that every Android user trade was closed.
- Inspected actual Android source archive blob f8a416d73ecf699904b8227a048ee63794a48a27 in rupaiyya-apk-build: TradingRepository reads primary users/{uid}/user_trades and older user_signals, supports ACTIVE/OPEN/CONFIRMED and doc-ID fallback; active_signal_ids is canonical slot membership. TradeLive displays closure from closedAt and closeReason when events absent. toLegacy currently does not parse detailed events. PR #30 merged cd8fced8428591f666a97488ba1973b94a7e5c88 after regression run 49186630773 passed 56 tests. Both collections and legacy active variants now included; scope every five-minute scanner coin, not only screenshots; actual user slot membership is deduplicated and count recomputed atomically. No closed/manual records overwritten; no fabricated historical stop fills. Fresh one-off repair must verify both inventories. Bounded 1000 records per collection; if incomplete, fail closed rather than mark pending cleared. Other strategy pipelines and manual positions are separate. No APK update or detailed event parsing verified; no real orders or changes to scanner top-50 selection.

## December 14 — permanent prompt-first coordinator workflow
Owner requires the long-lived discussion chat to be preserved for normal discussion, decisions, independent verification and copy-ready prompts. Major implementation/debugging/deployment/backtest tasks default to separate Claude, Gemini, Codex or fresh ChatGPT sessions; those sessions remain execution-first and must commit/push evidence and updated handoffs. The coordinator verifies their work and prepares the next prompt, without repeating implementation. Explicit owner-directed direct execution is an exception. For a fresh coordinator chat, say "Continue Rupaiyya under the permanent prompt-first workflow"; recover current state from main AGENTS.md, HANDOFF.md and the active workstream branch/PR. Do not treat old status notes as current or ask for the full old chat. Existing security, free-tier, account isolation and production safeguards remain unchanged. This is a documentation-only workflow change.

### Coordinator recovery index
- Whole-universe five-minute scanner: [draft PR #25](https://github.com/ahmednabeelshah/Rupaiyya/pull/25), branch `feat/cloudflare-do-six-exchange-scanner-20261213`, scanner-specific `cloudflare/six-exchange-scanner/HANDOFF.md`. Read current head and CI rather than relying on old snapshots. Production remains top-50 until explicitly changed.
- CPU gateway and full-universe historical research: [draft PR #16](https://github.com/ahmednabeelshah/rupaiyya-mcp/pull/16), branch `feat/registered-backtest-continuation-20261213` and its root HANDOFF.md. Recover current execution/authorization state before any submission.


## December 14 — PR #25 hybrid runtime continuation
Recovered Gemini's hybrid adapter checkpoint `7c816a1`. PR #25 remains draft. Commits `360ad7d` and `eec9523` remove automatic access-refusal fallback, enforce explicit request caps, and integrate a disabled-by-default, one-shot hybrid cycle into the real ScannerDO alarm path. GitHub CI on `eec9523`: 45/45 Node tests and 56/56 legacy Python tests (runs 49198271125 and 49198271092). Cloudflare settings verified `PUBLISH_ENABLED=false`, `SCANNER_ENABLED=true`, no active schedules. No deployment or production changes. Continuous five-minute full-universe operation cannot fit the existing 4,000 alarms/day guard with one REST candle request per market and 50 external requests/invocation; even the three previously accessible inventories require at least 15,552 invocations/day. See scanner-specific HANDOFF.md for source and live-test status. Bounded live exchange tests and actual current resource measurements remain unverified unless separately evidenced.


### One-shot live verification submission
Native GitHub workflow-write succeeded at commit `9b46c0032242aef35db3bab38c84e534eaf315a9`, adding `.github/workflows/hybrid-scanner-one-shot.yml`. It is restricted to PR #25 and the exact preceding head `fb26f42ca26250af6b1966456ed181098f25372d`, uses a standard public-repository free runner, no secrets, no publication, and strict request/wall-time limits. Parity refuses access/rate-limit fallback; whole-universe shadow is skipped if parity reports an access/rate-limit or discovery refusal to avoid an immediate retry. GitHub Actions run listings and the direct head-SHA endpoint returned zero runs at the last check; execution and live measurements are not yet verified. No manual rerun, deployment or cron enablement was attempted. Latest independently verified code tests remain 45/45 scanner and 56/56 legacy Python at `eec9523`; the subsequent wall-time test has not been observed in CI. Do not assume this one-shot workflow will run after a subsequent unrelated push, and do not duplicate a run if one appears.
