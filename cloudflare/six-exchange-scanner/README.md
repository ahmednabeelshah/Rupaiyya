# Rupaiyya six-exchange Durable Object scanner (canary)

This is an isolated shadow replacement candidate. It does not modify or stop the existing Binance scanner.

## Safety and operating defaults

- `SCANNER_ENABLED=false` and `PUBLISH_ENABLED=false` in `wrangler.toml`. Shadow deployment may set `SCANNER_ENABLED=true` only while `PUBLISH_ENABLED=false`.
- All control/status routes require the secret bearer `SCANNER_CONTROL_TOKEN`; no secret value is committed or logged.
- Only the six hard-coded public exchange market-data hosts are reachable by WebSocket adapters. Supabase access is restricted to the existing Rupaiyya project and fixed REST/RPC endpoints.
- Signals remain signal-only, use the existing quality thresholds and pause controls, and can be written only through the additive, service-role-only `rupaiyya_publish_scanner_signal` RPC. No order endpoint exists.
- Market/candle gaps, missing subscriptions, stale quotes, unknown identities, stale configuration, and partial venue feeds fail closed. Candles are derived from native aggressor-side trades, never synthesized across a gap. SQLite DO storage checkpoints the candles.
- Every eligible active linear USDT perpetual is subscribed without a top-N cap. Sockets rotate before the documented 15-minute outbound-connection lifecycle window and use bounded exponential reconnect backoff.
- The scanner enforces a daily 2-hour active-time cap, stops at 900,000 inbound WebSocket messages (100,000-message margin below its 1,000,000 ceiling), and stops after 4,000 Durable Object alarms in a UTC day, and refuses snapshots over 256 MiB. A limit closes sockets and deletes the alarm until the next UTC day. Counters persist across object restarts. A private minute-level `scanner_status` SQLite row records feed acknowledgements, market counts, reconnects, cache series, resource counters, and last errors for admin-only verification.

## Free-plan budget reservation

The account owner supplied dashboard screenshots confirming Workers Free and no payment method. Cloudflare metadata also confirms a standard account and two existing SQLite-backed Durable Object namespaces. The Billing Subscriptions API still returns HTTP 403 to the connected integration.

Cloudflare's published Free limits are 100,000 Durable Object requests/day and 13,000 GB-s/day; SQLite limits are 5 million reads/day, 100,000 writes/day, and 5 GB stored. The scanner's scanner-local upper bound is approximately 50,440 DO request-equivalents/day (900,000 incoming messages ÷ 20, at most 4,000 alarms, and 1,440 scheduled control requests), 921.6 GB-s/day for 2 hours at 128 MB, 256 MiB stored, and under 4,000 SQLite row writes/day including status checkpoints. This reserves roughly half the request allowance, over 90% of duration, 95% of storage, and over 96% of writes for existing account workloads.

These are per-scanner ceilings, not account-wide usage readings. The Workers Dashboard Durable Objects page showed actual Dec 13 shared usage before deployment: 206 DO requests, 0.563 GB-sec duration, 302 SQLite rows written, 0 rows read, and 69.63 kB SQLite storage across Vincent's two namespaces. `VincentRunRegistry` accounted for 185 requests, 0.55 GB-sec, and 45.06 kB; `VincentGpuJournal` accounted for 21 requests, 0.013 GB-sec, and 24.58 kB. Workers home showed 986 total requests and about 1.01k invocations over the last 24 hours. These are point-in-time baselines, not predictive account-wide caps. Free has no paid fallback while the account remains Free, but shared quota exhaustion could affect other Workers. The scanner cap reserves substantial capacity based on this observed baseline; monitor live totals and stop earlier if other workloads grow.

## Supabase boundary

Shadow mode reads the existing publishable key through RLS and never writes signals. The current RLS policy permits the `pulse` app-state document; it does not expose `scalp_5m_params` or `weekly_ai_committee`. Do not broaden RLS to expose protected configuration. Thus live shadow feed/candle verification can be separated from full policy-config verification. Publication additionally requires the existing service-role key and reviewed SQL migration, and must stay off until both are available and reviewed. No new project or service key is needed.

## Verification and deployment status

The separate Worker `rupaiyya-six-exchange-scanner-canary` was deployed on Dec 13 with `PUBLISH_ENABLED=false`, the existing project's publishable key, a generated secret control token, a SQLite DO binding, and a temporary five-minute start trigger. The DO namespace is `31529c5b1e4b4ba9bc78a208aa34322e`. The trigger had not created an object at the last check, so there is no live feed or persisted-candle evidence yet. Local Node regression suite: 24/24 pass. GitHub Actions runs `49096185916` and `49096185882` passed on the preceding 24-test cap revision; the status-row update still requires CI. The live Binance scanner/workflow remains unchanged.

Before starting a shadow deployment, validate the updated revision and bind the existing publishable key plus a generated high-entropy control token. Deploy only as this separate canary Worker; leave `PUBLISH_ENABLED=false`, do not apply the signal-writing migration for shadow-only observation, and do not alter the Binance Worker/workflow. Before any publication enablement, provide the existing service-role secret to the canary using Cloudflare's secret manager and apply the reviewed migration through the existing Supabase migration workflow. No paid service or payment method is to be activated.

## Tests

Run `npm test` from this directory. The built-in Node tests do not contact exchanges, Supabase, Firebase, Cloudflare, or production. They cover all six adapter payloads, market discovery without arbitrary truncation, candle continuity/cache restoration, quality and ranking, pause controls, authorization, disabled defaults, read-only key handling, publication fail-closed behavior, and local resource-stop behavior.
