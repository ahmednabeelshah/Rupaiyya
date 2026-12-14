# Rupaiyya six-exchange Durable Object scanner (canary)

This is an isolated shadow replacement candidate. The existing Binance scanner and workflow remain active and unchanged.

## Safety defaults and limits

- Deployed to the existing Cloudflare Worker `rupaiyya-six-exchange-scanner-canary` with `SCANNER_ENABLED=true`, `PUBLISH_ENABLED=false`, and an hourly cron. Workers Free/no payment method was confirmed by account-owner dashboard screenshots. No paid plan or payment details were added.
- All control/status routes require the private bearer `SCANNER_CONTROL_TOKEN`; no token value is committed, returned or logged. The code-only deployment endpoint preserved the existing bindings and secret values.
- WebSocket hosts are allowlisted for Binance, Bitget, Gate, KuCoin, MEXC and OKX. Supabase calls target only the existing Rupaiyya project endpoints and use the existing publishable key under current RLS.
- Signals remain signal-only; there is no order endpoint. Publication is disabled and fails closed without the service-role secret and additive SQL migration. No signal writes occurred.
- Gaps, stale quotes/configuration, missing subscriptions, unknown symbols and partial venue coverage fail closed. Candle construction uses native aggressive-side trades and never fabricates bars across gaps. SQLite stores candle checkpoints.
- Eligible active linear USDT perpetuals are discovered without a top-N cap. Subscription batches are paced; sockets rotate and reconnect with bounded exponential backoff.
- Persisted local guards: maximum 2 active hours per UTC day; stop at 900,000 inbound WebSocket messages with a 1,000,000 hard ceiling; maximum 4,000 alarms/day; maximum 256 MiB cache. The two-hour bound is 921.6 GB-sec at 128 MiB. Cache/message/alarm limits also stop the object and clear its alarm. These are per-scanner guards, not account-wide quota controls.
- Estimated request-equivalent upper bound: 50,440/day (900,000 messages ÷ 20 + 4,000 alarms + 1,440 scheduled invocations). This is a local planning estimate, not Cloudflare's billed request count.

## Free-plan usage review

The Cloudflare DO Metrics view for the canary namespace, Dec 13 (last-24-hour view, last refreshed at 10:44 UTC), showed 131 requests, 0 errors, 220 GB-sec billable duration, 253k inbound non-hibernatable WebSocket messages, 1k outbound messages, 47.81 MB P99 memory, and 289 SQLite rows read / 833 written. Request types: 103 Alarm, 21 HTTP, 7 RPC. Cloudflare's Workers observability usage endpoint counted 115 canary events through 10:49 UTC; this is a telemetry count, not the namespace's DO request metric.

At the 10:49 UTC private SQL snapshot, local counters were 1,875,987 active milliseconds (31.3 minutes), 306,049 inbound messages, 111 alarms and 781,088 bytes in cache. The message counters differ from Cloudflare's independently sampled WebSocket metric. The SQL cache was 781,088 bytes; the dashboard storage metric displayed 0 B, which remains an unresolved discrepancy. Account-wide subscription/billing API access returns HTTP 403, so account totals are not treated as a live quota guarantee. Existing Vincent namespaces must remain undisturbed. Do not activate paid services or add billing details.

## Live shadow verification (2026-12-13)

Active source deployment: `346eafe5a6554662a31b1bbc0ff70070` at 10:45:21 UTC, Durable Object namespace `31529c5b1e4b4ba9bc78a208aa34322e`. Existing `SCANNER_CONTROL_TOKEN` and `SUPABASE_PUBLISHABLE_KEY` bindings were verified after the content-only upload. The schedule was returned to hourly after startup checks.

Authenticated status at 10:49:35 UTC:

| Exchange | Eligible market count | Result |
|---|---:|---|
| Binance | 0 | inventory HTTP 403; disconnected |
| Bitget | 0 | inventory HTTP 403; disconnected |
| Gate | 1,019 | connected; 1,019 acks reported, but only 50 subscribed, 21 messages expected, completion false |
| KuCoin | 0 at latest refresh (709 earlier) | refresh HTTP 429; disconnected; close 1011 and 7 reconnect attempts observed in earlier snapshot |
| MEXC | 1,103 | connected; 94 acks at latest snapshot, but only 1 subscribed, 1,103 messages expected, completion false |
| OKX | 542 | connected; 542 acks reported, but only 50 subscribed, 11 messages expected, completion false |

Counts are per venue and may contain cross-exchange duplicate instruments. Three of six sockets were connected, but subscription status is incomplete/inconsistent. Full six-exchange feed coverage and five-minute full-universe scan performance are **not verified**. The observed subscription acknowledgement inconsistency and exchange 403/429 responses need resolution before promotion.

The private SQLite snapshot contained 996 cache series / 781,088 bytes: Gate 538,796 bytes and OKX 242,284 bytes, with 2-byte empty payloads for KuCoin, Binance, Bitget and MEXC. Candle persistence is live for Gate and OKX; a controlled restart-and-restore check is still pending. The RLS-limited Supabase shadow read succeeded (last read timestamp 10:48:34 UTC); it does not establish access to protected configuration. No signal was published.

## Regression tests and deployment history

- `npm test`: 26/26 passed locally; Node syntax checks passed.
- GitHub Actions on PR head `df4f745df3c84d9444257ab4f7009d9feee0d1fa`: run `49100538766` (six-exchange regression) and run `49100538770` (existing five-minute scanner regression), both successful.
- Deployment is isolated to the shadow canary; `PUBLISH_ENABLED=false`. Do not stop or modify the existing Binance worker.
- Do not broaden Supabase RLS. Keep publishing off until the migration and authorized service-role binding are available and reviewed. Do not activate paid services.

Run local tests from this directory with `npm test`. Tests are offline; production feed, Supabase, and quota evidence must be checked separately as above.


## Latest continuation snapshot (2026-12-13 11:17 UTC)

Read-only SQL status from the existing namespace showed the object auto-stopped after reaching 900,033 inbound messages (configured stop threshold 900,000) and 3,585,654 active ms today. It remained disabled and publication remained off. Candle cache: 1,132 series / 1,595,980 payload bytes, with meaningful cache only on Gate (916,070 bytes) and OKX (679,688 bytes). Binance/Bitget inventory still returned HTTP 403; KuCoin HTTP 429 with 27 reconnects/close 1006. Gate/MEXC/OKX subscription counts remained incomplete/inconsistent, and all sockets were disconnected after the guard stopped the scanner. The head's six-exchange and legacy five-minute regression workflows both passed. No restart or deployment was performed; continuous five-minute full-universe Free-plan coverage and restart restoration remain unverified.


### Opt-in hybrid shadow runtime (source, not deployed)
`HYBRID_SHADOW_ENABLED=true` selects a bounded, one-closed-bucket acquisition cycle inside the actual ScannerDO alarm path. It does not open legacy trade sockets and cannot publish. The default remains false; no schedule is enabled by this change. All inventories are attempted, candle acquisition is batched across venues, and directional/quote requests are limited to the shortlist. Each alarm reserves 10 of the 50 Free external subrequests, with no more than six concurrent calls; the cycle stops at the next bucket boundary or existing daily guard. An incomplete or restarted cycle is explicitly incomplete. Hybrid candles are not checkpointed; a fresh bounded run reconstructs them. Do not enable continuous operation until verified live and a viable quota design is in place.

Live CLI invocations now require a deliberate cap, e.g. `npm run shadow:parity -- --max-requests=100`. A whole-universe run must use an independently approved request cap and elapsed-time bound; a partial run is not evidence of whole-universe coverage.


Hybrid shadow windows now use an independent versioned SQLite cache with dirty-shard checkpoints and a combined legacy/hybrid byte ceiling. Restored windows must be contiguous, closed and current to satisfy Stage 1. The cache reduces redundant backfills and same-bucket reads, not the number of markets requiring a new bar each cycle. `--mode=combined` runs bounded parity and shadow with shared discovery/refusal state; use explicit max requests and wall time. No continuous schedule is enabled.
