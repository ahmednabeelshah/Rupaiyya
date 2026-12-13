# Rupaiyya six-exchange Durable Object scanner (canary)

This is an isolated replacement candidate. It does not modify or stop the existing Binance scanner.

## Safety defaults

- `SCANNER_ENABLED=false` and `PUBLISH_ENABLED=false` in `wrangler.toml`.
- All routes require the secret bearer `SCANNER_CONTROL_TOKEN`. No secret value belongs in source or logs.
- Only the six hard-coded public exchange market-data hosts are reachable by the WebSocket adapters. Supabase access is restricted to the existing Rupaiyya project host and fixed REST/RPC endpoints.
- Signals are signal-only, have the existing quality thresholds and pause controls, and are sent through the additive, service-role-only `rupaiyya_publish_scanner_signal` database function. No order endpoint exists.
- Market/candle gaps, missing subscriptions, stale quotes, unknown identities, stale configuration, and partial venue feeds fail closed. Candles are derived from native aggressor-side trades, never synthesized across a gap. The cache is checkpointed in SQLite Durable Object storage.
- Each socket is rotated before the documented 15-minute outbound-connection lifecycle window; close/reconnect uses bounded exponential backoff. Every discovered eligible native contract is subscribed; there is no top-N cap.

## Existing infrastructure requirements

Set the existing Supabase URL/key and a high-entropy scanner control token as Worker secrets. Do not create a new Supabase project or key. Existing Binance GitHub Actions workflow and secrets remain untouched. Apply the SQL migration using the repository's existing, reviewed Supabase migration workflow only after review. Deploy this as the separate canary name in this folder; do not alter the current Binance worker or workflow.

## Account and cost preflight (2026-12-13)

Cloudflare account metadata identifies a standard account and currently lists two SQLite-backed Durable Object namespaces, which confirms existing DO capability. The Billing Subscriptions endpoint returned HTTP 403, so the account's actual Workers Free/Paid enrollment, contracted coverage, and spending controls could not be verified. Do not deploy or start the scanner while that remains unresolved.

Cloudflare's current published DO limits are 100,000 requests/day and 13,000 GB-s/day on Free; SQLite Free limits are 5 million row reads/day, 100,000 row writes/day, and 5 GB stored. On Paid, the included allowances are 1 million requests/month and 400,000 GB-s/month, with overage pricing of $0.15/million requests and $12.50/million GB-s; SQLite Paid includes 25 billion reads, 50 million writes, and 5 GB-month before metered overage. An always-active 128 MB instance uses approximately 11,059 GB-s/day or 331,776 GB-s over 30 days before any other activity. The current 10-second alarm cadence alone produces about 8,640 Durable Object alarm invocations and alarm writes per day; six one-minute cache snapshots add about 8,640 SQLite row writes/day. Both fit the published Free per-day request/write ceilings in isolation, but exchange-stream message volume is additional and is not measurable without a live run. Incoming WebSocket traffic is billed at 20 messages per request for billing. Exact request, duration, and storage use cannot be estimated before real feed-volume and account-plan measurements; this workload could exceed Free request limits. No paid service or deployment was enabled.

## Test

From this directory, run `npm test`. The tests use Node's built-in runner and do not contact exchanges, Supabase, Firestore, Firebase, Cloudflare, or production. They cover universe discovery, all six directional adapters, candle continuity, quality/ranking, signal levels, uncapped subscriptions, authoritative pause controls, authorization, disabled-by-default operation, and cache checkpoint recovery.

## Cutover gate

Keep the existing Binance scheduled workflow running. Before any live canary, an owner must verify the Cloudflare plan/budget and approve the expected charges (if any), confirm Worker secrets are already available, apply the migration, deploy with publication disabled, and run a shadow feed long enough to prove full subscription acknowledgement, five-minute universe coverage, reconnection, cache restoration, and zero duplicate/reserved signals. Enable publication only after those checks, and stop the old scanner only after the replacement is independently verified.
