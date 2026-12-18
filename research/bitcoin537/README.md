# Bitcoin537-inspired Rupaiyya research integration

**Status: source added on isolated PR branch; OFF for live and paper. Not a clone of the provider's private indicator. No backtest or deployment performed.**

## What is in the repository?

- \`research/bitcoin537/catalogue.py\`: 27 attributed strategy families. Every family has source message IDs, timeframe, an evidence label and explicit disabled execution flags.
- \`research/bitcoin537/engine.py\`: 18 independently coded *hypothesis* families. They make deterministic research candidate records; these are not validated models.
- \`research/bitcoin537/bridge.py\`: opt-in read-only observation of currently available Binance 5m candles from the original scanner. Not a new production signal.
- \`research/bitcoin537/__main__.py\`: offline/full-input multi-timeframe evaluator; data supplied by a separately authorized and timestamped research-data adapter.
- \`tests/test_bitcoin537_engine.py\`: purely synthetic causality, identity, time, geometry and blocked-feed tests.
- \`.github/workflows/bitcoin537-research-regression.yml\`: offline tests on PR. No secrets or market API calls.

Catalogue coverage is not equivalent to exact reconstruction. The nine unresolved families (BTC.D Div v4, trendline, double/triple pattern, flags/triangles, Fibonacci swing selection, Wyckoff, PO3, CME gaps and legacy multi-entry as a generator) are represented as *NONDETERMINISTIC/UNKNOWN*; no fabricated triggers. Even the 18 coded families contain explicit independent assumptions and do not reproduce the original private source code.

## Safety and lifecycle
1. Main scanner behaviour is unchanged unless \`BITCOIN537_RESEARCH_SHADOW=true\`. Default is **false**. Turning on writes bounded **GitHub Actions log evidence only**, not Supabase, Firestore, Android, FCM, Telegram, Binance orders or Databricks jobs.
2. The existing \`SCALP_5M_LIVE\` and quality policy gate are untouched. No new strategy may enter a validated signal path from this package.
3. Full 30m DomRot and USDT.D Div **cannot** be evaluated from the scanner's existing 24×5m kline feed. The shadow bridge explicitly marks them blocked. Calling absence a bearish/bullish vote is forbidden.
4. Full evaluation reads a synchronized input bundle; it does not fetch dominance, backfill unknown bars, or silently convert symbols/venues.
5. Implemented 30m rules keep 30m bar identity even though the orchestration scanner executes every 5 minutes. Signal keys contain model, symbol, side and source close time; downstream consumers must persist idempotency across scans.

## Explicit evidence versus independent hypotheses

| Family | Status | Inputs and mechanical hypothesis | Source message IDs |
|---|---|---|---|
| DomRot 30m | INFERRED | sticky confirmed USDT.D structural state, coin EMA50, RSI14, 12h relative coin/BTC strength; 10-bar extreme + 0.3 ATR14 stop | 18999,19018,18926 |
| USDT.D divergence 30m | EXPLICIT concept, H implementation | coin and USDT.D opposite 3/6-window swing expansions, engulf candle, dominance candle direction; 0.2% buffered 3-bar stop | 18869,18876,18896 |
| CRT daily/5m | INFERRED | prior **completed** daily high/low swept and reclaimed on 5m; midpoint/opposite boundary candidate targets | 19253,19272,19276,19277 |
| SMC strict/flexible | EXPLICIT general pattern, H formulas | 1h EMA bias, 15m sweep, 5m closed confirmation; does *not* reproduce vendor OB/FVG/CHoCH detector | 18055,18064,18296 |
| Price-only families | EXPLICIT concepts/H numerical definitions | sweep/reclaim, FVG retest, supplied-zone engulf, VSA, balanced wick, hammer, inside-bar, two EMA crossing examples | See catalogue |
| Oscillator families | INFERRED | RSI, StochRSI or MACD divergence on **confirmed** pivots with engulf | 19095,19315,19391,16082 |
| Relative strength + volume | INFERRED | coin/BTC 24×30m relative return zero crossing plus prebar-volume gate | 18689,18690 |

These rules are independent baseline analogues. Exact private lookbacks, indicator settings, provider watchlist selection, manual alert switches and CRT M1/KOD rules remain unknown. Historical fits to published profitable signals are **not** proof of precision or profitable expectancy.

Prior independent research reported that unfiltered USDT.D analogues failed (PF ~0.55–0.68), and a frozen DomRot model that looked good in discovery lost money in a later period (PF ~0.72–0.77). Those are historical records, not tests executed in this PR. See the frozen \`research/USDTD_DIV_DOMROT_HANDOFF.md\` on the earlier research branch; do not overwrite the frozen model with this version.

## As-of data contract for full scan

\`\`\`json
{
  "symbol": "ETHUSDT",
  "asof_ms": 1790000000000,
  "feeds": {
    "5m": {"ETHUSDT": [[0, "100", "101", "99", "100", "123", 299999, "0", 0, "60"]]},
    "30m": {"ETHUSDT": [], "BTCUSDT": [], "USDT.D": []},
    "1d": {"ETHUSDT": []}
  },
  "provenance": {
    "USDT.D": {
      "source": "CRYPTOCAP:USDT.D",
      "authorized": true,
      "last_available_ms": 1790000000000
    }
  },
  "zones": []
}
\`\`\`

**Example is a shape illustration, not a runnable dataset.** Each feed needs contiguous, UTC-aligned **completed** bars with sufficient warmup and real prices. A 30m dominance bar must be available before the scan time. The input provenance claim must be independently audited upstream: declaring \`authorized=true\` is not itself a license. For a licensed alternative market-cap feed use \`LICENSED_MARKET_CAP_DOMINANCE\` with the verified series mapped to the same numeric definition. BTC price ratio, exchange price, turnover share and synthetic alt-basket are not USDT dominance. If incomplete or unverified, the engine blocks dependent families.

\`\`\`bash
python -m research.bitcoin537 < signed_synced_research_bundle.json
python -m unittest tests.test_bitcoin537_engine -v
\`\`\`

## Required work before any paper or production use

1. Acquire licensed point-in-time USDT.D/BTC.D market-cap data with actual availability timestamps; retain source rights, revision hashes, market-cap methodology, any observed lag and coverage.
2. Confirm explicit provider sources and unknown proprietary settings. Freeze model/version IDs, lookbacks, conditions and rule order independently from the Telegram promotional win subset.
3. Full reference and optimized implementation parity, 5m aggregation, time-release and duplicate tests. Fill/partial/SL/time-stop simulator must stay separate from candidate extraction.
4. Validate complete opportunity sets (not only posted winners), risk-off/all-coin and price-only baselines, frozen point-in-time universe and watchlist selection, realistic execution and costs, multiple trials and genuinely prospective/untouched data.
5. Integrate approved models into isolated paper ledger behind a new separate owner-controlled activation gate only after independent review. Never use the promotional 50×/80× leverage as account sizing. No automatic live activation.

## Operator note

The five-minute scanner's current kline request loads 24 completed bars only. This is deliberately not expanded in the production path: fetching 75+ extra 30m/daily/dominance histories for dozens of markets could exhaust quotas or break its current deadline. Implement a separately budgeted, authorized cached multi-timeframe research-data adapter before promoting these candidates. Current integration is **real repository code but diagnostic-only**.
