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


## December 13 — Durable Object six-exchange scanner canary

A separate canary implementation has been prepared under `cloudflare/six-exchange-scanner`; the existing Binance scanner/workflow remains unchanged and operational. The canary includes Binance, Bitget, Gate, KuCoin, MEXC and OKX linear USDT-perpetual discovery and directional trade adapters; uncapped subscriptions with per-market acknowledgements; gap-aware 5-minute candle snapshots in SQLite-backed Durable Object storage; the existing volume/taker-ratio/price-action/quote-drift filters and authoritative pause controls; cross-exchange base-asset deduplication/global ranking; and an additive service-role-only Supabase publication RPC. The additive migration also makes the existing Binance document writer share the same cooldown reservation lock, closing the staged publisher race. Start and publication default off. No real-order path exists.

Regression tests: 19 Node tests pass locally and in GitHub Actions, including the six adapter payloads, no top-N truncation (1,200-market fixture), candle continuity and gaps, strict quality/ranking/protective levels, authenticated control routes, disabled-by-default operation, and cache checkpoint restore. CI run 49093495630 completed successfully for the Node suite; run 49093495638 completed successfully for the existing Python scanner regression and the Node suite. These tests are offline and do not establish live exchange or Supabase behavior.

Cloudflare account metadata shows a standard account and two existing SQLite DO namespaces. Billing/subscription reads returned HTTP 403, so Free/Paid status and budget/spend controls remain unverified. Current Cloudflare published limits and cost calculation are documented in the canary README. A single continuously active 128 MB object is approximately 11,059 GB-s/day (331,776 GB-s/30 days), before messages/other usage; heavy incoming market feeds may exceed Free request limits. Exact costs cannot be calculated without the actual plan and observed stream volume. No deployment, migration application, secret writes, service activation, scanner start, paid usage, or Binance cutover occurred. Keep the existing scanner running until plan eligibility, spend approval, migration, live full-coverage shadow, reconnection/cache, and no-duplicate checks pass.
