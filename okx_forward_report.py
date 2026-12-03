"""Read forward OKX shadow results. This report cannot publish signals."""
import json
import math
import os
import time
from collections import Counter

from okx_taker_flow_probe import BAR_MS, HOLD_BARS, MARKETS, VERSION

DAY_MS = 86_400_000


def summarize(decisions, outcomes, now_ms):
    counts = Counter()
    returns = []
    for key, decision in decisions:
        counts["decisions"] += 1
        side = decision.get("side")
        if side not in ("LONG", "SHORT"):
            counts["no_entry"] += 1
            continue
        counts["signals"] += 1
        entry = decision["entry_bar_ms"]
        if entry + HOLD_BARS * BAR_MS > now_ms:
            counts["awaiting_exit"] += 1
            continue
        outcome = outcomes.get(key)
        value = outcome.get("net_return") if outcome else None
        if type(value) not in (int, float) or not math.isfinite(value):
            counts["mature_without_outcome"] += 1
            continue
        counts["scored"] += 1
        returns.append(value)
    gains = math.fsum(r for r in returns if r > 0)
    losses = -math.fsum(r for r in returns if r < 0)
    return {
        **{key: counts[key] for key in ("decisions", "no_entry", "signals", "awaiting_exit",
                                      "mature_without_outcome", "scored")},
        "mean_net_return": math.fsum(returns) / len(returns) if returns else None,
        "profit_factor": gains / losses if losses else None,
        "net_wins": sum(r > 0 for r in returns),
        "net_losses": sum(r < 0 for r in returns),
    }


def portfolio_check(records, outcomes, now_ms):
    # Diagnostic allocation: three equal fixed-notional slots, one per symbol.
    slots = 3
    held_until = {}
    realized = Counter()
    accepted = skipped = pending = missing = 0
    eligible = [(key, row) for key, row in records.items()
                if row.get("side") in ("LONG", "SHORT") and row["entry_bar_ms"] <= now_ms]
    for key, row in sorted(eligible, key=lambda item: (item[1]["entry_bar_ms"], item[1]["symbol"], item[0])):
        start, symbol = row["entry_bar_ms"], row["symbol"]
        held_until = {name: end for name, end in held_until.items() if end > start}
        if symbol in held_until or len(held_until) >= slots:
            skipped += 1
            continue
        end = start + HOLD_BARS * BAR_MS
        held_until[symbol] = end
        accepted += 1
        if end > now_ms:
            pending += 1
            continue
        outcome = outcomes.get(key) or {}
        net = outcome.get("net_return")
        if type(net) not in (int, float) or not math.isfinite(net):
            missing += 1
            continue
        realized[end] += net / slots

    equity = peak = 1.0
    drawdown = 0.0
    for end in sorted(realized):
        equity += realized[end]
        peak = max(peak, equity)
        drawdown = max(drawdown, 1 - equity / peak)
    complete = bool(realized) and missing == 0
    return {
        "slots": slots, "accepted": accepted, "skipped_capacity_or_overlap": skipped,
        "awaiting_exit": pending, "mature_without_outcome": missing,
        "realized_return": equity - 1 if complete else None,
        "closed_equity_drawdown": drawdown if complete else None,
        "scope": "Fixed notional and realized exits only. Funding and intratrade drawdown are unmeasured.",
    }


def main():
    import firebase_admin
    from firebase_admin import credentials, firestore
    from google.cloud.firestore_v1 import FieldFilter

    app = firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
    try:
        db = firestore.client(app=app)
        now_ms = time.time_ns() // 1_000_000
        start_ms = now_ms - 7 * DAY_MS
        rows = db.collection("okx_5m_shadow_decisions").where(
            filter=FieldFilter("bar_open_ms", ">=", start_ms)
        ).stream(timeout=45)
        records = {doc.id: row for doc in rows
                   if (row := doc.to_dict()).get("version") == VERSION
                   and row.get("symbol") in MARKETS and row["bar_open_ms"] < now_ms}
        maturity = [key for key, row in records.items() if row.get("side") in ("LONG", "SHORT")
                    and row["entry_bar_ms"] + HOLD_BARS * BAR_MS <= now_ms]
        outcomes = {}
        collection = db.collection("okx_5m_shadow_outcomes")
        for offset in range(0, len(maturity), 100):
            refs = [collection.document(key) for key in maturity[offset:offset + 100]]
            outcomes.update({snap.id: snap.to_dict() for snap in db.get_all(refs, timeout=30) if snap.exists})
        report = {
            "version": VERSION, "window_start_ms": start_ms, "as_of_ms": now_ms,
            "mode": "SHADOW_ONLY",
            "total": summarize(records.items(), outcomes, now_ms),
            "portfolio_check": portfolio_check(records, outcomes, now_ms),
            "markets": {symbol: summarize(
                ((key, row) for key, row in records.items() if row["symbol"] == symbol), outcomes, now_ms
            ) for symbol in MARKETS},
            "metric_scope": "Per-trade net returns; overlapping trades and funding are not modeled as portfolio results.",
        }
        print("FORWARD_REPORT", json.dumps(report, allow_nan=False, sort_keys=True))
    finally:
        firebase_admin.delete_app(app)


if __name__ == "__main__":
    main()
