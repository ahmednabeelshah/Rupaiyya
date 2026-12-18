"""Versioned Bitcoin537-inspired research catalogue.

Every entry is a separately attributable hypothesis.  None is the original
proprietary indicator, and catalogue presence never implies a validated edge.
"""
from dataclasses import dataclass

@dataclass(frozen=True)
class Family:
    id: str
    source_tf: str
    algorithm: str | None
    evidence: str
    sources: tuple[int, ...]
    note: str = ""

# "INFERRED" means independently reimplemented, not vendor-verified.
# "EXPLICIT" means the general pattern is documented; parameters may still be hypotheses.
# "UNKNOWN" means an exact executable interpretation cannot be justified.
FAMILIES = (
    Family("DOMROT_30M", "30m", "domrot", "INFERRED", (18999, 19018, 18926), "USDT dominance state + EMA/RSI/relative-strength. Never require same-bar break."),
    Family("USDTD_DIV_30M", "30m", "usdtd_div", "EXPLICIT", (18869, 18876, 18896), "Divergence + engulfing; 3/6 window candidate, not proprietary pivot setting."),
    Family("BTCD_DIV_V4", "30m", None, "UNKNOWN", (18843,), "No authenticated V4 equation; separate from USDT.D Div."),
    Family("CRT_DAILY_5M", "5m", "crt", "INFERRED", (19253, 19272, 19276, 19277), "Completed daily range + 5m sweep; real M1/KOD inputs unknown."),
    Family("SMC_STRICT", "5m", "smc", "EXPLICIT", (18055, 18064, 18296), "Multitimeframe structure/sweep/CHoCH/engulf, independently operationalized."),
    Family("SMC_FLEXIBLE", "5m", "smc_flexible", "INFERRED", (18296, 15669), "Alternative confirmation is a separate hypothesis."),
    Family("ORDER_BLOCK_FVG", "5m", "fvg_retest", "INFERRED", (18012, 18022, 17401), "Fresh FVG retest; proprietary order-block detector unresolved."),
    Family("LIQUIDITY_SWEEP", "5m", "sweep", "EXPLICIT", (15514, 19291, 18006), "Sweep and close back inside prior range."),
    Family("SUPPLY_DEMAND_ENGULF", "5m", "zone_engulf", "EXPLICIT", (18923, 18931), "Requires externally specified and timestamped zone."),
    Family("VSA_POI", "15m", "vsa", "EXPLICIT", (16799, 17466), "Highest down-volume candle at provided POI; window hypothetical."),
    Family("BALANCED_WICK", "5m", "balanced_wick", "INFERRED", (15914, 16181, 16241), "Wick tolerance hypothetical; requires prior zone."),
    Family("HAMMER_CONFIRM", "5m", "hammer", "EXPLICIT", (17910,), "Wait for next candle confirmation at support."),
    Family("RSI_DIVERGENCE", "30m", "rsi_div", "INFERRED", (19095, 19315), "Confirmed pivot divergences with price confirmation."),
    Family("STOCHRSI_DIVERGENCE", "30m", "stoch_div", "INFERRED", (19391,), "Actual custom alert settings unknown."),
    Family("MACD_DIVERGENCE", "15m", "macd_div", "INFERRED", (16082,), "Standard 12/26/9 is a hypothesis."),
    Family("EMA_5_10", "3m", "ema_cross", "INFERRED", (2939, 2961), "Earlier 3m example, not automatically a 5m rule."),
    Family("EMA_10_21", "5m", "ema_cross", "INFERRED", (9943,), "Timeframe/adaptation separate from the illustrated pullback."),
    Family("INSIDE_BAR_SWEEP", "5m", "inside_bar", "INFERRED", (17576,), "Mother bar sweep/reclaim as candidate definition."),
    Family("TRENDLINE_BREAK_RETEST", "5m", None, "UNKNOWN", (7316, 7318), "Subjective anchored lines/retest tolerance unknown."),
    Family("DOUBLE_TRIPLE_PATTERN", "5m", None, "UNKNOWN", (), "No frozen pivot tolerance or neckline rule."),
    Family("FLAGS_TRIANGLES_WEDGES", "5m", None, "UNKNOWN", (), "Pattern-fitting boundaries not authenticated."),
    Family("FIB_PREMIUM_DISCOUNT", "15m", None, "UNKNOWN", (), "Major swing identity cannot be inferred deterministically."),
    Family("WYCKOFF_PHASES", "4h", None, "UNKNOWN", (18094,), "Discretionary phase labels unresolved."),
    Family("POWER_OF_THREE", "5m", None, "UNKNOWN", (13918,), "No confirmed setup-specific thresholds."),
    Family("RELATIVE_STRENGTH_VOLUME", "30m", "relative_strength", "INFERRED", (18689, 18690), "Coin/BTC returns and pre-trade volume."),
    Family("CME_GAP_CONFLUENCE", "1h", None, "UNKNOWN", (12020,), "Independent CME futures gap feed required."),
    Family("LEGACY_MULTIENTRY", "5m", None, "UNKNOWN", (11075,), "Execution/risk schedule, not a signal generator."),
)

BY_ID = {f.id: f for f in FAMILIES}
assert len(BY_ID) == len(FAMILIES) == 27

def catalogue():
    return [
        {"id": f.id, "timeframe": f.source_tf, "algorithm": f.algorithm,
         "status": f.evidence, "source_ids": list(f.sources), "note": f.note,
         "production_enabled": False, "paper_enabled": False}
        for f in FAMILIES
    ]
