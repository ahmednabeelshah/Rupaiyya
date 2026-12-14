<!-- Standing workflow: read AGENTS.md before resuming. CLAUDE.md and GEMINI.md point to the same instructions. This is a documentation-only update. -->

# Rupaiyya scanner handoff — 2026-12-13

## Six-exchange Durable Object shadow scanner

Work remains isolated on branch `feat/cloudflare-do-six-exchange-scanner-20261213`, draft PR #25. The canary is live on Workers Free; the account owner supplied dashboard screenshots showing Free plan and no registered payment method. No paid plan, payment details, Vincent service, or existing Binance scanner/workflow was changed.

- Worker: `rupaiyya-six-exchange-scanner-canary`
- Active source deployment: `346eafe5a6554662a31b1bbc0ff70070` (2026-12-13 10:45:21 UTC; content-only deployment, preserving settings and secret values)
- Durable Object namespace: `31529c5b1e4b4ba9bc78a208aa34322e`
- Schedule: hourly at minute 0; runtime remains guarded by persisted daily limits.
- `SCANNER_ENABLED=true`; `PUBLISH_ENABLED=false`. Existing private control-token and Supabase publishable-key bindings are still present. No signal-writing service-role key was introduced.
- Local tests: `npm test` 26/26 passed. Node syntax checks passed. On PR head `df4f745df3c84d9444257ab4f7009d9feee0d1fa`, GitHub Actions passed: run `49100538766` (six-exchange) and run `49100538770` (existing five-minute scanner regression).

The scanner implements Binance, Bitget, Gate, KuCoin, MEXC and OKX discovery/trade adapters, untruncated market subscription batching, directional-flow candles, gap-aware candle checkpoints, reconnection, global candidate ranking/deduplication, strict quality gates and Supabase publication fail-closed behavior. No order endpoint exists.

## Live feed and candle results

Authenticated SQLite status snapshot at **2026-12-13 10:49:35 UTC** (the last captured full feed snapshot):

| Exchange | Eligible markets discovered | Inventory result | Live socket | Subscription / data |
|---|---:|---|---|---|
| Binance | 0 | HTTP 403 | disconnected | unavailable |
| Bitget | 0 | HTTP 403 | disconnected | unavailable |
| Gate | 1,019 | OK | connected | 1,019 acknowledged, but only 50 subscribed; 21 subscription messages expected; completion false |
| KuCoin | 0 at latest refresh (709 earlier) | HTTP 429 | disconnected | close 1011 and 7 reconnect attempts observed in the earlier snapshot; latest inventory is unavailable |
| MEXC | 1,103 | OK | connected | latest snapshot: 94 acknowledged, only 1 subscribed; 1,103 messages expected; completion false |
| OKX | 542 | OK | connected | 542 acknowledged, but only 50 subscribed; 11 subscription messages expected; completion false |

The market totals are per-exchange inventory counts and can include the same underlying coin on multiple venues. They are not a count of globally deduplicated coins. Three of six sockets were connected at snapshot time, but their subscription-completion fields were false/inconsistent; therefore full feed coverage is **not verified**. Binance, Bitget and KuCoin remain blocked by the observed 403/429/socket failure. Do not promote the canary or stop the legacy Binance scanner.

The SQLite candle cache contained **996 series / 781,088 bytes** at 10:49 UTC: Gate 538,796 bytes and OKX 242,284 bytes; KuCoin held 2 bytes, while Binance, Bitget and MEXC also held 2-byte empty payloads. Persisted market data was observed for Gate and OKX; the other exchanges did not show a meaningful candle cache. Cache data remained populated across live snapshots, but a controlled restart-and-restore check of the complete cache has not yet been verified.

The RLS-limited Supabase read succeeded; `supabase_shadow_read_at` was populated at 10:48:34 UTC. It only confirms the existing publishable-key read path and exposed RLS data. Supabase signal writes are disabled, and no signal was published.

## Actual resource use and safeguards

Cloudflare Durable Object Metrics for this namespace (Dec 13, last-24-hour view) showed:

- 131 requests, 0 errors: 103 alarms, 21 HTTP and 7 RPC.
- 220 GB-sec billable duration.
- 253k inbound non-hibernatable WebSocket messages and 1k outbound messages.
- P99 memory 47.81 MB (P50 18.72 MB); P99 CPU time 607 microseconds.
- 289 SQLite rows read and 833 written. The dashboard displayed 0 B total storage while the private SQLite snapshot measured 641,788 bytes of candle payload; the storage figures do not reconcile, so use the SQL payload count as the observed application-cache footprint and investigate the dashboard discrepancy before scaling.
- The Workers observability usage endpoint recorded 115 canary Worker events through 10:49 UTC. These are telemetry event counts, not the Durable Object request total above.

At 10:49 UTC the persisted scanner guard reported 1,875,987 active milliseconds today (31.3 minutes), 306,049 counted incoming messages, 111 alarms and 781,088 cache bytes. Cloudflare's separate chart showed 253k inbound non-hibernatable messages at its last refresh; the measurements are sampled differently. The deployment enforces 2 active hours/day, automatic message stop at 900,000 (hard ceiling 1,000,000), 4,000 alarms/day and a 256 MiB cache ceiling. At that snapshot, its request-planning proxy estimated 16,854 request-equivalents/day (306,049/20 + 111 alarms + 1,440 scheduled invocations); at the configured caps it tops out near 50,440/day. This is a local planning estimate, not Cloudflare's billed request count. The 2-hour guard corresponds to 921.6 GB-sec at a 128 MiB allocation, below the documented 13,000 GB-sec/day Free DO allowance, and reserves the rest for existing account services. The temporary minutely trigger used during startup verification has been returned to the hourly schedule.

The API cannot inspect account billing subscriptions (HTTP 403), but the owner-provided dashboard screenshots establish Free/no payment method. Shared account usage was not treated as a guaranteed quota forecast. Do not enable paid services or add billing details.

## Remaining blockers and next steps

1. Diagnose exchange HTTP 403/429 causes and KuCoin 1011 reconnect failures without bypassing exchange controls.
2. Fix subscription state reporting/progression and prove every eligible instrument is acknowledged on every supported feed. Add bounded, exchange-specific subscription pacing where necessary.
3. Reconcile the SQLite namespace dashboard's 0 B storage display with the measured 641,788-byte payload.
4. Run a controlled object restart and verify restored candle coverage, then observe reconnection and all six feeds under Free limits.
5. Keep `PUBLISH_ENABLED=false`; current RLS does not expose protected scanner configuration, and publication requires the already-reviewed additive migration and an authorized service-role binding. Do not broaden RLS or publish signals during shadow verification.
6. Keep the existing Binance scanner and workflow enabled until complete shadow verification (feed completeness, reconnects, cache restore, ranking/dedup and shared resource use) succeeds.

No paid service or payment method was activated. No real signal or trade was submitted.

## Continuation check — 2026-12-13 11:17 UTC

Read-only Cloudflare Durable Object SQL query against the existing canary object (namespace `31529c5b1e4b4ba9bc78a208aa34322e`) returned status and cache rows last updated at **2026-12-13 11:17:20 UTC**. The object had already auto-stopped under its configured message guard; it was not restarted.

- Runtime: `enabled=false`, `stopped=true`, `publish_enabled=false`; stop reason `daily_websocket_message_limit`.
- Guard counters: 3,585,654 active ms today (59.8 minutes); 900,033 inbound messages; 226 alarms; 46,668 request-equivalent planning units. This is the scanner's local estimate, not a Cloudflare billing count. The 900,000 stop threshold was crossed by 33 messages before the snapshot was persisted.
- SQLite candle cache: 1,132 series / 1,595,980 payload bytes. Per exchange: Binance 2 bytes, Bitget 2, Gate 916,070, KuCoin 216, MEXC 2, OKX 679,688. Thus meaningful candle data remained only for Gate and OKX; this read does not prove restore after restart.
- Feed status remains incomplete: Binance and Bitget discovery HTTP 403; KuCoin discovery HTTP 429, 27 reconnects, close 1006; Gate 1,019 markets, 50 subscribed with 1,019 acknowledgements; MEXC 1,103 markets, 1 subscribed with 137 acknowledgements before close; OKX 542 markets, 50 subscribed with 542 acknowledgements. All sockets were disconnected at the stopped snapshot.
- Account billing usage API still returns 403 for missing `billing:read`; the owner-confirmed Free/no-payment-method state remains the plan evidence. No paid service was activated.
- PR head `13953bb5c469d306a53a06c5de89fbf0bbaf5ae2`: six-exchange Actions run `49100703792` and legacy five-minute scanner regression `49100703795` both completed successfully.

No restart, exchange restriction workaround, production-scanner change, Supabase write, signal publication, or deployment was attempted. Continuous five-minute full-universe coverage is **not sustainable or verified** under observed Free-plan traffic and the current per-day scanner runtime/message caps. A controlled restore test and all feed blockers remain open.

## Follow-up source work

The branch now consumes final Binance five-minute kline bars with native total and taker-buy volume; malformed or provisional bars fail closed. Inventory HTTP 403 backs off for one hour; HTTP 429 honors bounded Retry-After (or 15 minutes). KuCoin public-token 429 also delays reconnection. Messages from replaced sockets no longer update live feed state. The new focused cooldown regression and prior scanner suite pass locally (28 tests). These changes are **source only** and have not been deployed.

The previously measured 900,033 messages in 59.8 active minutes imply approximately 21.7 million messages per 24 hours if that earlier trade-stream load continued. This is a scenario projection, not a post-change benchmark or a Cloudflare billed request total. Binance inventory was unavailable during that run, so its candle optimization has no measured reduction yet. The remaining five venues' documented candle feeds do not establish a trustworthy taker-buy volume field; their native trade data remains necessary for the current directional quality rule. Do not increase daily guards or promote the canary based on this projection. Discovery 403, complete subscriptions and continuous Free-plan feasibility remain unresolved.

### Per-exchange guard increment

Each venue now has a persisted 150,000-message-per-UTC-day stop, including heartbeats and subscription replies. At the limit its socket closes normally, its subscription readiness fails closed, and reconnect attempts pause until the next UTC day. The existing 900,000-message global guard remains in effect. This bounds one noisy venue without replacing genuine directional volume with incomplete samples. Local regression: 29/29 tests passed, including counter restoration after a simulated object restart. The six-venue message ceiling is 900,000/day; at the scanner's existing planning conversion that is 45,000 message request-equivalents plus up to 4,000 alarms and 1,440 control invocations. These are upper-bound planning figures, not measured Cloudflare billing or proof of five-minute coverage. No live deployment or new market-feed measurements were made while the existing canary's daily guard was exhausted.

### Feed correctness and acquisition review

Gate trade frames now retain every trade in the exchange batch. KuCoin requests the acknowledgements its subscription loop waits for. Bitget accepts successful subscribe frames with an omitted or zero code. Obsolete connections cannot overwrite current feed status on close. SQLite checkpoint serialization now runs once per venue per flush, down from twice. Local regressions passed 31/31.

Gate documents per-contract REST taker totals and Bitget documents a futures taker buy/sell endpoint. Gate's published WebSocket contract stats schema illustrates a taker ratio without the two raw totals. A Gate REST sweep of 1,019 markets once per closed five-minute bucket would require 293,472 stats calls/day, or 586,944 with separate OHLC calls, before retries and inventory. The prior live partial feed measured 900,033 inbound messages in 59.8 minutes, giving about 21.7 million/day at that observed rate. The revised source has no live traffic measurements. The published aggregates require validation of interval boundaries, volume units, freshness and universe coverage before they can feed the existing quality filter.

### Two-stage evaluation

The deployed entrypoint's source now runs a pure OHLCV shortlist before reading directional volume from the existing candle cache, then applies quote freshness and global ranking. Confirmation requires a matching bucket and finite buy and sell volumes that reconcile to the OHLCV total. The synthetic six-venue regression reproduced all 753 original candidates over 3,000 markets with 1,129 directional reads, down 62.4% from reading every market. All 32 local tests passed. Different exchange candle feeds still need parity checks before Stage 1 can rely on them. Acquisition still uses the existing streams, so the shortlist benchmark does not establish a live resource saving. Discovery 403s and complete five-minute Free-plan feasibility remain open.

### Bounded Gate HTTP acquisition probe

Run the read-only probe with `node cloudflare/six-exchange-scanner/scripts/gate-rest-shadow.mjs BTC_USDT ETH_USDT`. It uses the two-stage evaluator with Gate OHLCV and taker stats callbacks and reports requests, decoded payload bytes and timing. A live BTC parity check retrieved 24 closed bars. For bucket 1797169800000, candle volume was 5,455,770 contracts and directional stats summed to 4,977,253, so these inputs cannot confirm that bucket. Two requests transferred 3,795 decoded body bytes in 9.85 seconds from the executor. The official Binance and Bitget discovery URLs returned HTTP 200 from that same executor. Earlier Cloudflare HTTP 403 results still require a Cloudflare-side check. Existing Worker acquisition and publication settings were preserved. The 32 scanner regression tests passed.


## December 14 — hybrid acquisition continuation
Gemini commits 20d7f7f8c76ddddda0f2a62c193dbf29b8360ab9 and 68175cb8f437448eacb9d1f6e445d14e6ba434ea add hybrid venue clients and an explicit read-only parity/shadow runner. Source is not live validated. Restore npm test to offline-only; run shadow:parity and shadow:scan explicitly within verified limits. Root HANDOFF.md is reconciled to main without losing scanner-specific history here. Remaining tasks: connect hybrid acquisition to actual scheduled runtime, add adapter unit tests, validate real candle boundaries and directional completeness for all venues, measure live coverage and request/byte/time/free-tier use. Do not bypass 403/451 or 429; use only legitimately authorized venue access. Existing production top-50 and disabled shadow publication remain unchanged. Gemini reported Cloudflare account authorization and workflow-edit permission blockers; those reports are not independent verification of current ChatGPT access.


## December 14 — adapter safety and regression increment
Read PR head `7c816a1c91a33abf9f41c8dba3b732bdf95e2c82` and all three handoffs. Cloudflare control-plane settings independently confirmed `PUBLISH_ENABLED=false`, `SCANNER_ENABLED=true`, and no active cron triggers. The previous hourly schedule is obsolete. No deployment or schedule change was made.
- Hybrid client now stops a venue on 403/451/418/429 rather than retrying through a proxy or alternate endpoint. Retry-After is retained without shortening; subsequent stages in the same client session fail closed. Explicit request ceilings are available; live CLI requires `--max-requests`. Quotes with no verified source timestamp cannot pass the freshness check. OKX parity no longer substitutes an unrelated bucket. Legacy acknowledgement readiness is set only after every batch finishes; stale socket errors cannot overwrite replacement state.
- Dedicated adapter regressions added (mocked, not live). CI results are not yet observed. No claim of directional completeness, continuous Free-tier feasibility, or actual resource savings. The local execution environment cannot resolve github.com, so a fresh local checkout/live parity run was not available. Existing production top-50 and disabled shadow publication are untouched.


## December 14 — actual runtime hybrid integration (source only)
Opt-in `HYBRID_SHADOW_ENABLED=true` routes the real ScannerDO start/alarm path to a one-shot, fixed closed-bucket hybrid scan, with no legacy continuous socket subscriptions or publication. Default false; no deployment or scheduling change. Discovery is all six venues; Stage 1 is interleaved in 36-market batches (six concurrent calls); Stage 2 is shortlist-only and checks exact directional reconciliation and timestamped quotes. Each alarm has an explicit 40 external request cap (maximum 50 Free) and deadline at the next bucket; existing daily runtime/alarm guards retained. Status records per-venue attempted/covered/shortlisted/reconciled/rejected counts, requests and decoded body bytes, with incomplete deadline or restart status. Hybrid cache is in memory only and does not overwrite prior stream cache. Additional offline cycle and DO tests added; CI not yet observed.

Free feasibility lower bound: the previously observed three accessible venue inventories alone (Gate 1019, MEXC 1103, OKX 542 = 2664) need at least 54 invocations per 5-minute cycle with one REST candle request per market and 50 external requests/invocation. At 288 cycles/day this is at least 15,552 invocations, before discovery/confirmation/quotes, exceeding the existing 4,000 alarms/day guard. This is an architecture lower bound, not measured new usage. Reference: https://developers.cloudflare.com/workers/platform/limits/. A bulk candle acquisition redesign or other legitimately available bounded runtime is required before continuous full-universe operation. Do not lift guards or deploy this unvalidated source.


### Verified GitHub CI and bounded live-probe readiness
Commit `360ad7de50444db1fb34a3fdbbe12fa69a995637`: scanner CI [49198044768](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49198044768) passed 40/40. Commit `eec952362d88c1cb26ce4ca644d19cc2b3d8fcfd`: scanner CI [49198271125](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49198271125) passed 45/45; legacy CI [49198271092](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49198271092) passed 56 Python and 45 Node tests. These are offline, not live results. CLI now enforces a wall deadline as well as request cap and reports peak RSS, pinned bucket, and known Content-Length separately from decoded body bytes. No deployment or publication changes. The repository is public and a standard GitHub-hosted runner is free according to GitHub documentation; a one-shot live workflow requires native workflow-write permission. Do not use another mechanism to bypass a refused write.


### One-shot live verification submission
Native GitHub workflow-write succeeded at commit `9b46c0032242aef35db3bab38c84e534eaf315a9`, adding `.github/workflows/hybrid-scanner-one-shot.yml`. It is restricted to PR #25 and the exact preceding head `fb26f42ca26250af6b1966456ed181098f25372d`, uses a standard public-repository free runner, no secrets, no publication, and strict request/wall-time limits. Parity refuses access/rate-limit fallback; whole-universe shadow is skipped if parity reports an access/rate-limit or discovery refusal to avoid an immediate retry. GitHub Actions run listings and the direct head-SHA endpoint returned zero runs at the last check; execution and live measurements are not yet verified. No manual rerun, deployment or cron enablement was attempted. Latest independently verified code tests remain 45/45 scanner and 56/56 legacy Python at `eec9523`; the subsequent wall-time test has not been observed in CI. Do not assume this one-shot workflow will run after a subsequent unrelated push, and do not duplicate a run if one appears.


### December 14 — conflict resolution and incremental cache
Merged current main `1b038b36` into this draft branch at `626a142`. GitHub reported mergeable=true and behind=0; production files preserved and both regression suites combined. Prior one-shot run 49199435858 skipped (obsolete gate). A new one-shot workflow at `199520c873f97c310f6aef9f314430e848832866` runs combined parity/shadow with shared venue refusal state and a single pinned bucket/request budget. The latest live result must be read from its actual Actions logs, not inferred from workflow existence.
Hybrid runtime now has versioned per-venue hash-sharded SQLite cache, separate from trade cache. Restores only exact contiguous closed 24-bar windows; writes dirty shards only; prunes stale entries; applies the existing combined cache byte guard. Repeated same-bucket reads avoid network; near-next-bucket REST reads request four bars, cold reads 26. No claim of whole-universe request reduction or verified live cache restart. No deployment, schedule, or production change.


### Live baseline and stream candidate implementation
Live run [49199661465](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49199661465) completed against `199520c`: 5/6 venues, Binance HTTP 451 (no retry); 4150/4283 markets scanned; 105 shortlisted, 18 confirmed, 17 deduplicated. Shadow 96.719s, CPU 8.257s, peak RSS 154.1 MiB; combined parity+shadow 4464 HTTP requests, 18,326,872 decoded bytes. These are GitHub runner results, not continuous Cloudflare measurements. OKX unit=1 matches native contract volumes for both parity samples; unit=2 did not. Gate reported zero directional trades for nonzero bars; deprecated last_id removed in favor of bounded time-range bisection, and Gate quote now requests timestamped latest trade rather than inventing freshness. No Binance alternate route. Cache CI at b4971f7: 50/50 Node, 56/56 legacy Python (49199812379,49199812384).
Added strict explicit-final candle stream decoder/collector for Binance, Gate and OKX, with opt-in verified-market-only warm-cache integration in ScannerDO. Each stream opens a bounded single connection for at most 32 eligible cached markets; DO reserves existing daily message budget before connecting, uses at most 8s, and never accepts an unverified/partial candle. No default enablement or change to guard values. KuCoin classic WS documentation warns candle volume is incorrect; Bitget closure semantics and MEXC protobuf migration are not verified, so their REST remains. Sample live probe only Gate/OKX; actual results must be read before any stream activation. No claim of full-universe sustainable scanning.


## December 14 — recovered candle stream verification and follow-up
Recovered [run 49200380438](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49200380438), job 151356324909, source 4cc17d3. 57/57 offline tests passed. Immutable parsed report: cloudflare/six-exchange-scanner/evidence/live-candle-stream-49200380438.json. Gate ETH/AAVE final candles matched REST 2/2; OKX AAVE matched, ETH REST was missing (1/2); directional reconciliation 0/4. Both WS connections succeeded (43 frames, 7903 decoded bytes); active wall 16410 ms, CPU 196.734 ms, peak RSS 74.59 MiB. These are runner measurements, not continuous Cloudflare usage. Gate quotes returned fractional epoch seconds in create_time_ms; 8f2398b normalizes them and 962984d adds regression for exact bucket boundary. dd0b4cb adds bounded OKX observations at close, +10s and +30s for delayed REST/aggregate readiness; no threshold or refusal policy change. 923ec6d/a3343e7 improve directional alarm packing for non-Gate venues (four request slots reserved, Gate retains 21, batch cap 40 unchanged) with offline regression. Evidence commit a27334e. New code must pass CI and a new targeted probe before live correctness is claimed. Prior coverage remains 4150/4283 across five venues, Binance HTTP 451 not retried. At 288 cycles/day and 40 calls/alarm, REST-only full coverage cannot meet 4000 alarms/day; 4283 markets alone imply at least 31104 alarms/day. Actual all-market bulk candle coverage, directional parity, live cache restore and continuous Free-tier viability remain open. No deployment, cron activation, shadow publication, production top-50 modification or paid services. Keep the PR draft. Next: recover new bounded probe logs before any further execution; if incomplete, investigate exact source limitations rather than accepting partial volume.

CI verified on a3343e7: [49200822672](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49200822672) 59/59 Node; [49200822696](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49200822696) 56/56 Python and 59/59 Node. One-shot 49200822652 skipped as intended (not a live result). New targeted probe was submitted at f7b6c64, [49200896215](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49200896215), job 151357970464. Latest observed status: offline regression gate passed, live step in progress. Recover this exact run's logs before any new live submission; no duplicate run. The workflow gate is tied to f7b6c64's commit message. Later documentation commits do not authorize live execution.

## December 14 — checkpoint d20abbd recovery, exact directional recovery and real SQLite persistence

Recovered [49200896215](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49200896215), job 151357970464, source f7b6c64, before any new live submission. 59/59 offline tests; Gate and OKX final-candle OHLCV match REST 4/4 (previously 3/4). Directional 1/4 (previously 0/4): Gate AAVE 11,958 + 60,766 = 72,724 contracts, 144 trades; Gate ETH remains unavailable; OKX ETH 106,757.36 vs 120,424.85 contracts and AAVE 2,627 vs 3,505.3 after the delayed observations. Both streams connected: 38 frames / 7,005 decoded stream bytes; 18 HTTP requests / 407,152 decoded HTTP bytes; active wall 43,479 ms, CPU 259.918 ms, peak RSS 74.625 MiB. This is a bounded runner result, not Cloudflare production capacity. Immutable raw parsed evidence: cloudflare/six-exchange-scanner/evidence/live-candle-stream-49200896215.json (commit 4c0ba12).

Implementation: 3150ec4 adds an exact bounded OKX native trade recovery path and Gate microsecond timestamp requests; no direction is inferred from incomplete totals, and existing exchange access/refusal, volume, and resource controls remain intact. 392e396 adds regression coverage. 2431eb5 adds actual SQLite file close/reopen testing for all six venue caches. [Scanner CI 49201436724](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49201436724) 67/67 Node and [legacy CI 49201436730](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49201436730) 56/56 Python plus 67/67 Node passed on 2431eb5. SQLite persistence is verified locally in the runner, not a live Cloudflare Durable Object restart. No production scanner, guard, publication, deployment or schedule change.

45759e5 adds a targeted directional-only probe, avoiding another stream-parity acquisition. adf888c gates exactly one run [49201568944](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49201568944), job 151360120790; offline gate passed and bounded live step was observed in progress. Recover this run's actual logs before any new live submission, do not duplicate it. One-shot commit gate will not authorize later documentation commits.

Still open: complete directional reconciliation, actual all-exchange bulk candle acquisition, deployed cache restart verification and sustainable five-minute whole-universe operation. Prior 4,150/4,283 covered across five accessible venues remains the latest whole-universe evidence; do not retry Binance HTTP 451 via alternate access. The existing 40-request/alarm and 4,000-alarm/day guards cannot support a REST-only sweep (at least 31,104 alarms/day at 4,283 markets, before discovery or direction). No guard increases, paid services, cron activation, publication, production top-50 changes or PR merge. Continue in draft PR #25 from latest branch head.

### Recovered directional-only run 49201568944

[Run 49201568944](https://github.com/ahmednabeelshah/Rupaiyya/actions/runs/49201568944), job 151360120790, source adf888c, completed successfully at the process level, but the data gate did NOT pass. Offline regression gate passed 67/67. On bucket 1797216600000, Gate AAVE reconciled exactly (8,060 + 23,646 = 31,706 contracts, 105 trades); Gate ETH returned no valid directional result despite its 1,019,095-contract final candle. OKX ETH and AAVE closed REST candles were unavailable at the +1s probe, so the new directional recovery path was not exercised live. This is a timing/availability blocker, not proof that the new recovery path succeeded or failed. Total 9 HTTP requests, 614,895 decoded HTTP bytes, 3,440 ms active wall, 172.797 ms CPU, 76.949 MiB peak RSS. Evidence archived at cloudflare/six-exchange-scanner/evidence/live-directional-recovery-49201568944.json, commit 854838a.

Next: for OKX, verify the exact recovery path after explicit closed candle availability (bounded, same-bucket confirmation; do not re-run established candle stream parity); for Gate ETH identify the specific saturation/validation exit before changing acquisition, never use partial volume. All-exchange bulk acquisition, live DO restart, and sustained five-minute operation remain unverified. No new live run is pending from this session. Maintain all current resource/access controls, production top-50, draft PR and disabled publication.


## December 14 — bulk group acquisition and directional recovery continuation
Resumed verified PR #25 checkpoint 2a4f236; both handoffs and AGENTS.md read. Recovered prior evidence from 49201568944 (Gate AAVE exact; Gate ETH no valid result; OKX closed REST candles unavailable), no duplicate parity probe. This change plans all allowlisted warm markets in successive <=32-symbol groups rather than silently truncating each venue to 32, advances the existing hybrid stream-prefetch phase across alarms, and records Gate/OKX directional failure reasons. The targeted one-shot probe polls the same OKX closed bucket at +1/+10/+30/+45 seconds, with the existing 60s active deadline and 48 requests per venue. Offline group/phase/fail-closed tests added. No change to exchange refusal handling, quality filters, daily guards, production top-50, publication, deployment or schedules. Only existing explicit-closure allowlisted feeds are eligible; Bitget, KuCoin and MEXC stay on REST pending verified native closure/volume semantics. Full-universe sustainable five-minute operation and deployed cache restore remain unverified; grouped acquisition is not proof of Free-tier capacity. Recover CI and the one-shot report for this commit before new submissions. Do not repeat prior parity runs.
