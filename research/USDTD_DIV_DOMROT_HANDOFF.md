# USDT.D Div and DomRot — independent reconstruction research

Owner request, 2026-12-15: independently reconstruct and test BOTH signal families from TheBitcoin537's publicly shared performance screenshots; integrate only validated research candidates into Rupaiyya's isolated paper scanner. No premium subscription, real funds, real orders, paid compute, or production changes. This is a research handoff, not a claimed implementation or a recovered proprietary formula.

## Evidence and limitations
Source: five owner-provided screenshots in the originating chat. These are self-reported Cornix/Telegram results, not independently authenticated executions or proof of profitability. The original indicator source, parameters, market-data vendor and divergence definition are unavailable. Do not infer exact proprietary logic from the name alone. The screenshot labels are USDT.D Div and DomRot; the latter may mean dominance rotation, but this is unconfirmed. Both weekly strategy tables show 30-minute timeframe in signal screenshots. Candlestick confirmation is a candidate hypothesis, not a verified universal rule. Recover any further public descriptions only through permissible sources, with documented provenance and licensing; no premium purchase, restricted scraping or access bypass.

Reported Nov 1–28: 77 signals, 2 not entered, 75 executed, 51 wins/24 losses, 68% win rate, 13 all-target, 11 partial, 29 manual, 22 stopped. Sum of leveraged trade ROI +895.93%, PF 1.88. Nov 23–28 overlaps that month: 19 signals, 13 wins/5 losses/1 BE; 72% excluding BE; USDT.D Div 14 (10W/3L/1BE), +9.22R; DomRot 5 (3W/2L), +1.29R. Reported combined +509.34% uses price move × leverage and full-target convention, unlike partial-exit Cornix ROI. Nov 30–Dec 5 premium: six reported wins, +6.2R and +303.56% summed leveraged ROI; free channel three reported wins, +4.5R, +226.71%. These returns are not account returns. Same BTC short setup is duplicated in premium; free overlaps premium. Nov 24 ZBT short is shown as stop loss in weekly table but profitable all-target trade in monthly export; Nov 28 weekly SXT vs monthly SUI also needs reconciliation. Do not treat overlapping/contradictory signals as independent ground truth. Time stamps marked PKT = UTC+5, but weekly screenshots may use device-local time; verify before matching and do not assume matching exchange or time of actual fill. Confirm data against licensed point-in-time candles, not promotional screenshots alone.

### Transcribed weak labels for forensic matching
Weekly 23–28 Nov strategy table, dates only (no invented timestamps; obtain more precise times from original permissible evidence if available). TP labels are reported, not verified. Columns: date,pair,side,leverage,result.
```csv
date,pair,side,leverage,result,family
2026-11-23,BNB/USDT,long,77,TP1,USDTD_DIV
2026-11-23,ETH/USDT,short,12,manual_positive,USDTD_DIV
2026-11-23,BNB/USDT,short,17,manual_positive,USDTD_DIV
2026-11-23,LINK/USDT,short,16,manual_positive,USDTD_DIV
2026-11-23,SOL/USDT,short,17,manual_positive,USDTD_DIV
2026-11-26,BNB/USDT,long,22,TP2,USDTD_DIV
2026-11-26,SOL/USDT,long,16,TP2,USDTD_DIV
2026-11-26,ETH/USDT,long,19,TP2,USDTD_DIV
2026-11-26,BTC/USDT,long,24,TP2,USDTD_DIV
2026-11-26,XRP/USDT,short,49,SL,USDTD_DIV
2026-11-26,SXT/USDT,short,46,BE,USDTD_DIV
2026-11-27,BNB/USDT,short,56,TP2,USDTD_DIV
2026-11-28,PENDLE/USDT,long,57,SL,USDTD_DIV
2026-11-28,SXT/USDT,long,57,SL,USDTD_DIV
2026-11-23,NMR/USDT,short,38,SL,DOMROT
2026-11-24,LA/USDT,short,24,TP1,DOMROT
2026-11-24,ZBT/USDT,short,28,SL,DOMROT
2026-11-25,LA/USDT,short,17,manual_positive,DOMROT
2026-11-25,NMR/USDT,short,20,TP2_adjusted,DOMROT
```
Dec 2–5 premium signal examples (family unlabelled, never assign family as known; time PKT where visible):
```csv
date,time_pkt,pair,side,leverage,entry,tp1,tp2,sl,reported_result
2026-12-02,15:30,BTC/USDT,short,37,59443.2,58647.8,57852.5,60238.6,all_targets
2026-12-03,13:30,BTC/USDT,long,22,51865.8,53014.3,54162.9,50717.3,all_targets
2026-12-03,13:30,TAO/USDT,long,10,169.44,177.20,184.97,161.68,partial
2026-12-03,13:30,MANA/USDT,long,17,0.05179,0.05326,0.05473,0.05032,partial
2026-12-05,,SUI/USDT,long,4,0.5550,0.5996,0.6764,0.4943,partial_manual
```
First BTC short counted twice in original premium report; retain duplicate-count anomaly rather than treat it as two independent entries. Free report also includes a BTC long at 51606.3 with SL 50717.3, TP1 52495.2, TP2 53384.2, 29x at Dec 3 13:30 PKT. Do not infer outcome timestamps.

## Candidate A: USDTD_DIV_30M
Hypotheses, not copied source:
- Point-in-time USDT market cap / total crypto market cap × 100, or verified licensed native USDT dominance series. Stablecoin issuance, supply and denominator changes matter. No OHLCV-only proxy may be labelled true USDT.D.
- Closed 30m bars; test causal rolling correlations/residuals between coin return and negative dominance return, opposite direction confirmation, and confirmed swing divergence (including failure of expected inverse relationship). A pivot becomes observable only after right-side confirmation bars; never backdate a signal. Test dominance direction change and residual reversal separately; bull/bear symmetry. Normalize by lagged volatility.
- Candlestick variants: no candle filter baseline versus bullish/bearish real-body engulfing at closed bar, optionally swing break or volatility filter. Register limited parameter grids and every attempt before holdout.
- Determine stop from already-confirmed swing or ATR; test 1R and 2R target with 50/50 exits and optional break-even after TP1. Explicit next-executable entry.

## Candidate B: DOMROT_30M
Exact DomRot formula unknown. Independently test competing dominance-rotation interpretations: changes in BTC.D, USDT.D and altcoin market cap share (clearly defined denominator), cross-sectional relative strength vs BTC and market breadth, rotation regime shifts confirmed by lagged momentum/volatility, and coin-level direction confirmation. Test a simple relative-strength baseline with no dominance features; isolate marginal feature contribution. Distinguish direct licensed dominance from clearly named OHLCV proxies, never substitute silently. Register independent variants and do not select only the one reproducing promotional dates.

## Risk and execution
Many reported leverage settings approximate floor(0.5 / (abs(entry-SL)/entry)); examples BTC short 37x, BTC long 22x. This targets ~50% loss on position margin at SL before costs, not 50% of account. Some signals differ; no claim exact formula. Reproduce only in a separate historical sensitivity study; no high leverage default or exchange leverage change. Base paper testing on existing account risk controls, conservative position sizing, portfolio exposure caps, mark-price liquidation checks, funding, fees, spread/slippage, pessimistic intrabar TP/SL ordering, gaps, next-bar execution and partial fills. Report realized R and account-level net return separately from summed per-position leveraged ROI. Use actual venue limits and available point-in-time funding/margin data; missing inputs block the relevant candidate. Correlated entries and duplicate setups must not inflate sample independence.

## Execution contract
1. Read main AGENTS.md, RESEARCH_POLICY.md, CPU_EXECUTION_RUNBOOK.md, relevant current research/aqre-state, draft PR #32 and MCP PR #16; recover existing inventory and authorized CPU route, no duplicate jobs. Start from top 50 liquid perpetuals point-in-time, preserve active production Binance scanner and disabled shadow publication.
2. Inventory existing historical price and licensed dominance inputs (target 2+ years where actually available). Record coverage, venue, series/version hashes, timestamp basis, release latency, missingness and licensing. If dominance input unavailable, report BLOCKED for true-dominance variants and independently test labelled proxy variants only if data permit. Do not scrape TradingView or paid/restricted sources. Reconcile contradictions; screenshot period is exploratory/development evidence, never untouched holdout.
3. Implement independent causal reference functions and optimized cached incremental features, with deterministic synthetic tests for no lookahead, pivot lag, missing bars, interval alignment, sign symmetry, duplicate entries, TP/SL collisions, partial exits and conservative net costs. Freeze candidate identities and bounded grid before trials; record every trial and negative result. Compare baseline trend/momentum, simple candle and relative-strength models. Use chronological purged/embargoed walk-forward, locked candidates and fresh holdout, account for multiple testing and cross-asset/time dependence, regime/venue stability and cost stress.
4. Use only authorized Rupaiyya primary Databricks Free Edition Serverless CPU, secondary authorized read shares only, no paid fallback or quota evasion. Reuse existing notebooks/checkpoints and cache features; follow exact registered workload release and one coordinated active run. Provide downloadable ipynb when owner requests; final consolidated outputs. Do not use Vincent resources.
5. Evaluate both families independently with sample size, win rate, net PF, R expectancy, drawdown, exposure, cost-adjusted return, confidence intervals, all trials, paired baselines and robustness. Pre-register acceptance criteria and prospective paper duration/trade count under policy; insufficient evidence = rejection or blocked. Only candidates satisfying independent validation enter isolated prospective paper scanner behind disabled-by-default strategy-specific flags; no production publication, real orders or funds. Verify paper lifecycle, dedupe, virtual ledger, no side effects on current strategies, rollback.
6. Commit research implementation/tests/receipts on isolated branches, update relevant handoffs and report evidence. No merging main without explicit authorization. The present handoff itself adds no executable strategy, performs no backtest and authorizes no deployment.

Fresh chat prompt: "Continue Rupaiyya USDT.D Div and DomRot research from branch research/usdtd-div-domrot-20261215, read research/USDTD_DIV_DOMROT_HANDOFF.md plus main AGENTS.md and RESEARCH_POLICY.md. Independently implement and test BOTH hypotheses using authorized free CPU and the paper-only gates. Recover existing work first, execute all safe steps, report actual evidence and synchronize handoffs."


## 2026-12-15 — prior CPU inventory recovered
Owner supplied native Termux get-run output for 820523923143617: TERMINATED/SUCCESS at run and task level (task 949868947835239, execution 603000 ms, total 738874 ms). Independently retrieved the previously missing primary result alias exports/mcp_published_v1/a4282026121300000000000000000000000000000025.result.json: SERIES_INVENTORY_COMPLETE; research ID, notebook SHA 1d98ce46215950b8056196154f91b14d3d74bf7c6b426e80d01c21235e4c6c26 and plan SHA 26b5bdcb90ede27171819f913590ef041e31ecf7b99bcf3a96d7d074502e7caf match recorded identifiers. 2,567,262,696 native candles, 28,914 native series, 48 groups, 16,161 prior configurations; 3,007 30m perpetual series across Binance/Bitget/Gate/KuCoin/MEXC/OKX by listed group counts, not point-in-time top50. promotion_authorized=false. Group receipt payload digests have not yet been independently recomputed; lifecycle is owner-supplied, result readback independent. Not strategy backtest evidence. Earlier catalog listing via Cloudflare returned HTTP403; native Termux catalog output and dominance/funding/mark-price data availability remain missing. No new compute, delta launch, strategy promotion or scanner changes. Next: obtain catalog metadata and assess verified dominance/cost input sources, then build and review independent strategy notebook.


## 2026-12-15 — Cloudflare primary CPU readiness checkpoint
Owner supplied native primary catalog metadata: workspace managed catalog and account2_data Delta Sharing catalog accessible; vincent_shared excluded entirely. Cloudflare research_data_capabilities live: approved research/clean archive/MCP runs volumes, SQL sampling disabled. Both workspace and account2_data schema enumeration via Cloudflare returned HTTP403; approved clean-volume directory listing succeeded. The owner stopped the ChatGPT hourly monitor; do not recreate it. Use Cloudflare receipt-bound status and approved artifact reads, no claim of a newly installed autonomous Cloudflare scheduler.
Readiness notebook research/USDTD_DomRot_Readiness_V1.ipynb committed at d94a172b1d82b6ff66363eb88d2b091cf0df7a0d. Contains preliminary independently written 48-return lagged regression residual reversal and 12-bar dominance rotation hypotheses, seven synthetic assertions, read-only bounded metadata discovery in workspace.default and account2_data.default, and immutable result/checkpoint aliases. Metadata leads are not verified coverage or license evidence; no historical strategy backtest, no paper integration. Cloudflare prepare_published_research returned enabled=true, standing_cpu_eligible=false, automatic_cpu_eligible=false for primary, research_id a4282026121500000000000000000027, notebook_sha 33ceccefeaaf761405434af3538297655ced43923d55a4849e8993d63168b0cd, timeout_seconds 300. Exact artifact aliases exports/mcp_published_v1/a4282026121500000000000000000027.checkpoint.json and .result.json. Not launched; no run ID, no signed approval or exact standing grant, no verified full published-run inventory. No attempt to self-authorize, use AUTO, or circumvent prior access refusal. Existing inventory result correct alias: exports/mcp_published_v1/a4282026121300000000000000000025.result.json (corrects earlier typographical extra zeroes). Next legitimate step is independent owner/operator review of exact notebook digest, free-only capacity, active-run reconciliation and scoped approval, then one Cloudflare primary submission and receipt-bound status. No paid resources, scanner change or production publication.


## 2026-12-15 — Termux readiness submission
Owner supplied native primary Databricks submission run ID 681351200277390 for the reviewed USDTD_DomRot_Readiness_V1 notebook (source commit d94a172b1d82b6ff66363eb88d2b091cf0df7a0d), research ID a4282026121500000000000000000027, prepared notebook SHA 33ceccefeaaf761405434af3538297655ced43923d55a4849e8993d63168b0cd, requested 300-second Serverless CPU timeout. Native submission receipt supplied by owner; no independent lifecycle verification or run settings readback yet. Cloudflare read_research_json returned HTTP404 for both exports/mcp_published_v1/a4282026121500000000000000000027.checkpoint.json and .result.json immediately after submission. This means artifacts not presently accessible, not a failed or successful run. Native run has no MCP-issued receipt; do not use the saved-job-only status surface for it. Reconcile artifacts through Cloudflare and native get-run if necessary. No duplicate submit, no actual backtest or paper activation, no ChatGPT monitor reactivation.


## 2026-12-15 — Cloudflare readiness result verified
Native submission run 681351200277390. Cloudflare independently read both result and checkpoint aliases for research ID a4282026121500000000000000000027; both match prepared notebook SHA 33ceccefeaaf761405434af3538297655ced43923d55a4849e8993d63168b0cd and READINESS_TEST_COMPLETE. Notebook reports 31.21 seconds elapsed, 7/7 synthetic checks, 35 tables inspected, zero metadata errors, not truncated. Sole metadata lead workspace.default.rupaiyya_ml_outcomes (fee_r, funding_r), not verified raw point-in-time funding data. No dominance lead in inspected scope; dominance_verified=false, funding_verified=false, historical_backtest_executed=false, paper_integration=false, promotion_authorized=false. No native terminal lifecycle independently verified; artifact evidence proves notebook reached result-writing stage. Next step licensed dominance and actual funding/margin/mark data inventory or clearly labeled proxy exploratory study. No additional launch or production change.
