"""Read-only adapter for the existing Rupaiyya five-minute diagnostic scanner."""
from .engine import evaluate

def shadow_review(symbol, closed_5m_rows, asof_ms):
    """No network, no state writes, no notifications; never promotes a candidate.

    The existing 24-bar scanner feed can only evaluate a subset of 5m
    research patterns.  30m/daily/HTF and dominance models remain BLOCKED
    until genuine synchronized external inputs are supplied to evaluate().
    """
    r = evaluate(symbol, {"5m": {symbol: closed_5m_rows}}, asof_ms)
    # Compact bounded log: never misrepresent missing 30m dominance as signal=FALSE.
    return {
        "symbol": symbol, "asof_ms": asof_ms,
        "strategy_count": r["catalogued_families"],
        "evaluated_count": r["evaluated_families"],
        "blocked_count": len(r["blocked"]),
        "research_candidates": r["candidates"],
        "blocked_domrot": r["blocked"].get("DOMROT_30M"),
        "blocked_usdtd": r["blocked"].get("USDTD_DIV_30M"),
        "orders_enabled": False,
    }
