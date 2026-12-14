# GitHub-first five-minute scanner — operating decision (2026-12-14)

## Architecture and status

Preserve the existing cron-job.org trigger and production top-50 scanner. Candidate architecture is one bounded workflow per closed five-minute bucket, using the existing distributed-cycle.mjs acquisition, strategy and directional verification. No activity ranking/filtering, no cross-IP quota sharding, no Binance refusal retry. Keep all accessible eligible markets in Stage 1, current strategy/ranking in Stage 2, only shortlisted directional checks and selected quote in Stage 3. Supabase existing scoped incremental checkpoint journal, TLS verify-full and exact checksums/CAS remain; Cloudflare MCP management, Databricks non-commercial research, no new host or card. No live credentials in public cache. No production or recurring trigger changes.

## Evidence-based sizing

Run 49214198486: 4,282 accessible listings (Binance unavailable), 4,136 valid rolling windows, 59 shortlisted, 55 reconciled. Stage1 4,287 calls, Stage3 63 directional + 1 quote. At 288 equal cycles/day: 1,234,656 acquisition calls + 18,432 direction/quote = 1,253,088 total. Observed stage wall 93.903s, 0.127s, 12.590s; roughly 511.8 runner-min/day excluding checkout/queue/checkpoint overhead, not an entitlement or sustained measurement. Existing 4,800/600 per-cycle bounded GitHub research caps differ from Cloudflare internal frame/alarm budgets. Never raise deployed guards solely on theoretical throughput. No requirement to fetch directional trades for nonshortlisted markets. Existing acquisition gaps and failed verification still block complete=true.

GitHub official https://docs.github.com/en/site-policy/github-terms/github-terms-for-additional-products-and-features restricts hosted runner activities unrelated to producing/testing/deploying/publishing repository software. Public standard runner billing is free per https://docs.github.com/en/actions/concepts/billing-and-usage but no permission for indefinite live operations inferred. External dispatch and caps do not resolve this. Existing recurring workflow remains unchanged; the new workflow is offline push-triggered software testing only.

Cloudflare https://developers.cloudflare.com/workers/platform/limits/ and https://developers.cloudflare.com/changelog/post/2026-02-11-subrequests-limit/ document 50 external subrequests per Free invocation. Supabase https://supabase.com/docs/guides/platform/billing-on-supabase includes 5 GB uncached monthly egress and 500 MB database. See https://supabase.com/docs/guides/platform/manage-your-usage/egress for shared pooler attribution. Actual remaining shared quota must be checked before production. Journal 48-cycle segments, 2MiB snapshot, 128KiB delta; model warm consumer and cold restore each run separately via github-operating-preflight.mjs. A fresh GitHub runner does not guarantee a persistent cursor. Cache misses and retention are real; do not assume the warm estimate, make private checkpoint data public, use privileged credentials, or create a new generation without authorization.

## Pending release acceptance

Provider permission for the actual recurring scanner scope (not CI-only); verified current remaining free compute/egress incl other project use; approved private durable cursor/recovery path for fresh runners; full accessible universe exact 24-bar rolling windows, no missing/stale data; native directional proof per candidate in correct volume units; no Binance retry on refusal; persistent per-venue access/rate-limit circuit across runners; delayed/duplicate trigger safety, contiguous candle recovery, exact parity to legacy strategy, publication authorization. Until these are evidenced, release HOLD, no operational trigger or new live validation. A fixture integration test is not production readiness. No activity gating or guessed KuCoin conversion. Existing production unaffected.

## Support request — owner submission required

Subject: Clarification on GitHub-hosted Actions for bounded recurring market-data workflow

Hello GitHub Support,

I maintain Rupaiyya, a public Android/market-analysis software project. I want to clarify whether a recurring five-minute workflow on standard hosted runners is permitted under the GitHub Actions Additional Product Terms. The workflow would fetch public exchange candle data (subject to exchange rate limits), calculate strategy candidates, verify directional data for shortlisted candidates, and update the application's private rolling checkpoint and outputs. It would run up to 288 times daily, with a single bounded job per cycle, no continuous sockets, no keepalive, no IP/limit circumvention, no mining or real trading orders. A one-shot development test measured about 107 seconds of stage work for approximately 4,282 accessible contracts (roughly 512 runner-min/day before workflow overhead; 1.25M exchange requests/day). We will not expand operational usage until policy and free capacity are confirmed.

Is this recurring application-operation workload permitted on GitHub-hosted standard runners for a public repository? If so, what usage or operational conditions apply? If not, please clarify the permissible scope for repository validation and publication.

Thank you.

This draft has NOT been sent; use https://support.github.com/ . A support reply is not assumed. No connector provides ticket submission.
