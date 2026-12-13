# Rupaiyya scanner handoff — 2026-12-13

## Six-exchange Durable Object shadow scanner

Work remains isolated on branch `feat/cloudflare-do-six-exchange-scanner-20261213`, draft PR #25. The canary is live on Workers Free; the account owner supplied dashboard screenshots showing Free plan and no registered payment method. No paid plan, payment details, Vincent service, or existing Binance scanner/workflow was changed.

- Worker: `rupaiyya-six-exchange-scanner-canary`
- Active source deployment: `346eafe5a6554662a31b1bbc0ff70070` (2026-12-13 10:45:21 UTC; content-only deployment, preserving settings and secret values)
- Durable Object namespace: `31529c5b1e4b4ba9bc78a208aa34322e`
- Schedule: hourly at minute 0; runtime remains guarded by persisted daily limits.
- `SCANNER_ENABLED=true`; `PUBLISH_ENABLED=false`. Existing private control-token and Supabase publishable-key bindings are still present. No signal-writing service-role key was introduced.
- Local tests: `npm test` 26/26 passed. Node syntax checks passed. GitHub Actions for commit `955685d3b5459b5c905b14b8de6d61828553aa47` passed: runs `49098925771` (six-exchange) and `49098925779` (existing five-minute scanner regression).

The scanner implements Binance, Bitget, Gate, KuCoin, MEXC and OKX discovery/trade adapters, untruncated market subscription batching, directional-flow candles, gap-aware candle checkpoints, reconnection, global candidate ranking/deduplication, strict quality gates and Supabase publication fail-closed behavior. No order endpoint exists.

## Live feed and candle results

Authenticated SQLite status snapshot at **2026-12-13 10:44:28 UTC** (the last captured full feed snapshot):

| Exchange | Eligible markets discovered | Inventory result | Live socket | Subscription / data |
|---|---:|---|---|---|
| Binance | 0 | HTTP 403 | disconnected | unavailable |
| Bitget | 0 | HTTP 403 | disconnected | unavailable |
| Gate | 1,019 | OK | connected | 1,019 acknowledged, but status reports only 50 subscribed and incomplete |
| KuCoin | 709 | HTTP 429 on refresh | disconnected | close code 1011; 7 reconnect attempts; incomplete |
| MEXC | 1,103 | OK | connected | 1,103 acknowledged, but status reports only 1 subscribed and incomplete |
| OKX | 542 | OK | connected | 542 acknowledged, but status reports only 50 subscribed and incomplete |

The market totals are per-exchange inventory counts and can include the same underlying coin on multiple venues. They are not a count of globally deduplicated coins. Three of six sockets were connected at snapshot time, but their subscription-completion fields were false/inconsistent; therefore full feed coverage is **not verified**. Binance, Bitget and KuCoin remain blocked by the observed 403/429/socket failure. Do not promote the canary or stop the legacy Binance scanner.

The SQLite candle cache contained **957 series / 641,788 bytes**: Gate 481,376 bytes, OKX 159,779 bytes, KuCoin 627 bytes, and 2-byte empty payloads for Binance, Bitget and MEXC. Thus persisted market data was observed for Gate and OKX; the other exchanges did not show a meaningful candle cache. Cache data was persisted, but a live restart-and-restore check of the complete cache has not yet been verified.

The RLS-limited Supabase read succeeded; `supabase_shadow_read_at` was populated at the snapshot. It only confirms the existing publishable-key read path and exposed RLS data. Supabase signal writes are disabled, and no signal was published.

## Actual resource use and safeguards

Cloudflare Durable Object Metrics for this namespace (Dec 13, last-24-hour view) showed:

- 131 requests, 0 errors: 103 alarms, 21 HTTP and 7 RPC.
- 220 GB-sec billable duration.
- 253k inbound non-hibernatable WebSocket messages and 1k outbound messages.
- P99 memory 47.81 MB (P50 18.72 MB); P99 CPU time 607 microseconds.
- 289 SQLite rows read and 833 written. The dashboard displayed 0 B total storage while the private SQLite snapshot measured 641,788 bytes of candle payload; the storage figures do not reconcile, so use the SQL payload count as the observed application-cache footprint and investigate the dashboard discrepancy before scaling.
- The Workers observability usage endpoint recorded 96 canary Worker events through 10:44 UTC. These are telemetry event counts, not the Durable Object request total above.

At 10:44 UTC the persisted scanner guard reported 1,632,691 active milliseconds today (27.2 minutes), 216,683 counted incoming messages, 96 alarms and 641,788 cache bytes. Its counters differ slightly from Cloudflare's separately sampled WebSocket chart. The deployment enforces 2 active hours/day, automatic message stop at 900,000 (hard ceiling 1,000,000), 4,000 alarms/day and a 256 MiB cache ceiling. Its request-planning proxy tops out at approximately 50,440 request-equivalents/day (900,000/20 + 4,000 alarms + 1,440 scheduled invocations); this is a conservative local estimate, not Cloudflare's billed request count. The 2-hour guard corresponds to 921.6 GB-sec at a 128 MiB allocation, below the 13,000 GB-sec/day Free DO allowance, and reserves the rest for existing account services. The temporary minutely trigger used during startup verification has been returned to the hourly schedule.

The API cannot inspect account billing subscriptions (HTTP 403), but the owner-provided dashboard screenshots establish Free/no payment method. Shared account usage was not treated as a guaranteed quota forecast. Do not enable paid services or add billing details.

## Remaining blockers and next steps

1. Diagnose exchange HTTP 403/429 causes and KuCoin 1011 reconnect failures without bypassing exchange controls.
2. Fix subscription state reporting/progression and prove every eligible instrument is acknowledged on every supported feed. Add bounded, exchange-specific subscription pacing where necessary.
3. Reconcile the SQLite namespace dashboard's 0 B storage display with the measured 641,788-byte payload.
4. Run a controlled object restart and verify restored candle coverage, then observe reconnection and all six feeds under Free limits.
5. Keep `PUBLISH_ENABLED=false`; current RLS does not expose protected scanner configuration, and publication requires the already-reviewed additive migration and an authorized service-role binding. Do not broaden RLS or publish signals during shadow verification.
6. Keep the existing Binance scanner and workflow enabled until complete shadow verification (feed completeness, reconnects, cache restore, ranking/dedup and shared resource use) succeeds.

No paid service or payment method was activated. No real signal or trade was submitted.