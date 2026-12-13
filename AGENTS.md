# AGENTS.md — Rupaiyya standing engineering workflow

Owner-approved working standard for ChatGPT, Codex, Claude Code, Gemini and other engineering agents.
This is a persistent operating preference, not an unrestricted grant of provider permissions.

## Start here
- Read this file and the applicable HANDOFF.md before editing or running anything. Recover the current task branch, open PRs and live production/shadow state; for the six-exchange scanner, resume PR #25 on `feat/cloudflare-do-six-exchange-scanner-20261213` or its verified successor. GitHub is the source of truth, not a stale chat summary.
- Recover the latest commits, execution receipts, existing run IDs, checkpoints and unfinished tasks. Check live state only where necessary. Reuse completed work; do not restart from scratch or duplicate jobs.
- Follow the owner's actual requested outcome and existing standing authorization. State a short plan for substantial work, then execute it.

## Outcome-first execution
- Prefer completing the requested outcome to a plan, explanation, isolated component, or another diagnostic report. When implementation is requested, implement, integrate, test, deploy and verify the real result where tools, permissions and prerequisites permit.
- Work through dependent steps in one coordinated session; batch independent work where safe. When an ordinary error occurs, inspect the concrete cause, repair it, rerun the relevant tests and continue. Avoid repetitive audits, redundant guards and unnecessary handoffs to another agent.
- Never repeatedly ask for approval already granted. Make sensible reversible implementation decisions within scope, and disclose material assumptions. Ask the owner only when a genuinely necessary decision, missing credential, new authorization or administrator-only restriction cannot be resolved with existing access.
- If a real blocker prevents the final outcome, complete all independent safe work first. Report the exact failed operation, evidence, what remains unfinished, and the smallest necessary next action. Do not pretend a blocker was fixed, invent provider evidence, or promise background work.
- Do not spend time merely proving known blockers again. Reconcile ambiguous submissions before any retry; never bypass security, authorization, provider quotas or isolation to achieve a result.

## Resource and safety boundaries
- For Rupaiyya, use existing authorized project infrastructure and Databricks Serverless CPU by default for research where supported. Keep compute within verified free-tier entitlements and native quotas. No paid compute, paid upgrades, new paid services, quota circumvention or paid fallback without explicit authorization. Do not request redundant approval for already authorized eligible free workloads. Verify account/workspace and job scope; if provider limits refuse execution, respect the refusal.
- Use existing Rupaiyya credentials, account-specific identities, Supabase and Cloudflare infrastructure. Preserve checkpoints, research, active jobs, branch history, scopes, bindings and account isolation. Never use Vincent credentials/executors for Rupaiyya. Never publish secrets, trading account information or private records.
- Review immutable source and workload settings; enforce appropriate operation-specific permissions, runtime/storage constraints, idempotency and shared coordination. Preflight is not full training; use workload-specific requirements. Do not weaken existing controls or falsely attest full capacity, entitlement, data rights or complete inventory.
- Preserve main: do work on an appropriate development/integration branch; do not merge production changes into main without explicit authorization. Use reversible deployments with verification and rollback information when deployment is in scope.

## Evidence and continuity
- Distinguish code implemented, tested, deployed, submitted, running and completed. Tests with mocks are not live execution; provider SUCCESS is not necessarily a passing notebook/model quality gate. Verify provider-side state and outputs, actual data, scanner, APK, checkpoint or quality evidence as applicable.
- Commit and push coherent changes incrementally. Update HANDOFF.md with authoritative branch/commit, completed work, test and deployment results, run IDs, artifact/checkpoint references, limitations and the next concrete action. Keep the latest result easy to find; another agent must be able to resume without redoing work.
- For Rupaiyya research, distinguish backtest, shadow, paper and production results; verify data completeness, closed intervals, timestamps, directional volume reconciliation, transaction costs, out-of-sample integrity and candidate equivalence where applicable. Never present synthetic tests or projected resource savings as measured live performance. No real orders or real capital; preserve paper-only safeguards. Preserve the existing production Binance scanner and disabled shadow publication until replacement is independently verified and authorized.
- Communicate in concise English even when the owner speaks Hindi. Give meaningful progress and a concise evidence-backed final result. No superficial progress claims, unnecessary questionnaires or repeated prompts for the same task.

## Definition of done
The requested result is verified in the real environment when available, with durable evidence and a synchronized handoff. If only partial work is possible, say exactly which acceptance criteria are unmet. A commit, a plan, a passing unit test or a deployed but disconnected module alone is not a completed operational task.
