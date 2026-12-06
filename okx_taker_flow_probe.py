"""Probe whether OKX supplies exact, contiguous closed five-minute taker flow."""
import json
import math
import os
import statistics
import time

import requests

BAR_MS = 300_000
COUNT = 24
MARKETS = (
    "BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP",
    "XRP-USDT-SWAP", "DOGE-USDT-SWAP", "ADA-USDT-SWAP",
    "AVAX-USDT-SWAP", "LINK-USDT-SWAP", "SUI-USDT-SWAP",
)
URL = "https://www.okx.com/api/v5/rubik/stat/taker-volume-contract"


def features(rows, latest):
    expected = set(range(latest - (COUNT - 1) * BAR_MS, latest + BAR_MS, BAR_MS))
    bars = {}
    for ts, sell, buy in rows:
        ts = int(ts)
        if ts not in expected:
            continue
        sell, buy = float(sell), float(buy)
        if ts in bars or not all(math.isfinite(v) and v >= 0 for v in (sell, buy)):
            raise ValueError("Invalid five-minute flow")
        bars[ts] = sell, buy
    if set(bars) != expected:
        return {"status": "INCOMPLETE", "closed_bars": len(bars)}
    sell, buy = bars[latest]
    history = [sum(bars[t]) for t in sorted(expected - {latest})]
    deviation = statistics.pstdev(history)
    if sell + buy <= 0 or deviation <= 0:
        return {"status": "INSUFFICIENT_VARIATION", "closed_bars": len(bars)}
    return {
        "status": "SHADOW_INPUT_READY", "closed_bars": len(bars),
        "taker_buy_ratio": buy / (sell + buy),
        "volume_z": (sell + buy - statistics.mean(history)) / deviation,
    }


CANDLE_URL = "https://www.okx.com/api/v5/market/candles"
HOLD_BARS = 12
COST = 0.0021
VERSION = "okx_5m_flow_v1"


def decision(row, observed_ms):
    if row["status"] != "SHADOW_INPUT_READY":
        return {"side": "UNOBSERVED"}
    ratio, z = row["taker_buy_ratio"], row["volume_z"]
    side = "LONG" if z >= 1.5 and ratio >= 0.56 else "SHORT" if z >= 1.5 and ratio <= 0.44 else "NONE"
    return {"side": side, "entry_bar_ms": (observed_ms // BAR_MS + 1) * BAR_MS}


def candles(rows):
    output = {}
    for row in rows:
        if len(row) < 9 or row[8] != "1":
            continue
        ts, entry, close = int(row[0]), float(row[1]), float(row[4])
        if ts % BAR_MS == 0 and all(math.isfinite(p) and p > 0 for p in (entry, close)):
            output[ts] = entry, close
    return output


def score(side, first, prices):
    expected = range(first, first + HOLD_BARS * BAR_MS, BAR_MS)
    if not all(ts in prices for ts in expected):
        return None
    last = first + (HOLD_BARS - 1) * BAR_MS
    entry, exit_price = prices[first][0], prices[last][1]
    gross = (exit_price / entry - 1) * (1 if side == "LONG" else -1)
    return {"entry": entry, "exit": exit_price, "gross_return": gross, "net_return": gross - COST,
            "assumed_round_trip_cost": COST, "funding_included": False,
            "entry_bar_ms": first, "exit_bar_ms": last}


SB_URL = "https://tzdttlynhakorlvremwt.supabase.co"
TABLE = "/rest/v1/rupaiyya_documents"


def sb_headers(extra=None):
    key = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
    headers = {"apikey": key, "Content-Type": "application/json", **(extra or {})}
    if not key.startswith("sb_secret_"):
        headers["Authorization"] = "Bearer " + key
    return headers


def sb_put(session, collection, doc_id, payload, replace=False):
    """Upsert one document. replace=False keeps an existing row (create semantics)."""
    prefer = "resolution=" + ("merge-duplicates" if replace else "ignore-duplicates") + ",return=minimal"
    response = session.post(SB_URL + TABLE + "?on_conflict=collection,document_id", timeout=15,
                            headers=sb_headers({"Prefer": prefer}),
                            data=json.dumps({"collection": collection, "document_id": doc_id, "payload": payload},
                                            allow_nan=False))
    response.raise_for_status()


def sb_range(session, collection, id_from, id_to):
    """All documents of a collection whose id sorts within [id_from, id_to]."""
    rows, offset = {}, 0
    while True:
        response = session.get(SB_URL + TABLE, timeout=20, headers=sb_headers(), params=[
            ("select", "document_id,payload"), ("collection", "eq." + collection),
            ("document_id", "gte." + id_from), ("document_id", "lte." + id_to),
            ("order", "document_id"), ("limit", "1000"), ("offset", str(offset))])
        response.raise_for_status()
        page = response.json()
        rows.update({r["document_id"]: r["payload"] for r in page})
        if len(page) < 1000:
            return rows
        offset += 1000


def record_shadow(session, latest, markets, observed_ms):
    for symbol, row in markets.items():
        if row["status"] != "SHADOW_INPUT_READY":
            continue
        sb_put(session, "okx_5m_shadow_decisions", f"{VERSION}_{latest}_{symbol}",
               {"version": VERSION, "bar_open_ms": latest, "observed_at_ms": observed_ms,
                "symbol": symbol, "features": row, **decision(row, observed_ms)})

    cutoff = observed_ms // BAR_MS * BAR_MS
    # Revisit three newly mature buckets; recover the full window every six hours.
    recovery = cutoff % (6 * 60 * 60 * 1000) < 3 * BAR_MS
    oldest = cutoff - (96 if recovery else HOLD_BARS + 3) * BAR_MS
    # Decision ids embed bar_open_ms (13 digits), so an id range bounds the window.
    id_from, id_to = f"{VERSION}_{oldest - 4 * BAR_MS}", f"{VERSION}_{cutoff}~"
    decided = sb_range(session, "okx_5m_shadow_decisions", id_from, id_to)
    pending = {k: r for k, r in decided.items()
               if r.get("version") == VERSION and r.get("side") in ("LONG", "SHORT")
               and oldest <= r["entry_bar_ms"] <= cutoff - HOLD_BARS * BAR_MS}
    done = set(sb_range(session, "okx_5m_shadow_outcomes", id_from, id_to)) if pending else set()
    results = 0
    for symbol in markets:
        needed = [(key, row) for key, row in pending.items() if key not in done and row["symbol"] == symbol]
        if not needed:
            continue
        try:
            response = session.get(CANDLE_URL, params={"instId": symbol, "bar": "5m", "limit": 100}, timeout=6)
            response.raise_for_status()
            body = response.json()
            if body.get("code") != "0":
                print("SHADOW_CANDLE_ERROR", symbol, body.get("code"))
                continue
            prices = candles(body["data"])
        except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
            print("SHADOW_CANDLE_ERROR", symbol, type(exc).__name__)
            continue
        for key, row in needed:
            outcome = score(row["side"], row["entry_bar_ms"], prices)
            if outcome is not None:
                sb_put(session, "okx_5m_shadow_outcomes", key,
                       {**outcome, "version": VERSION, "symbol": symbol, "side": row["side"], "mode": "SHADOW_ONLY"})
                results += 1
    return results


def main():
    # Leave one closed bar for publication latency.
    latest = (time.time_ns() // 1_000_000 // BAR_MS - 2) * BAR_MS
    result = {}
    with requests.Session() as session:
        for symbol in MARKETS:
            try:
                response = session.get(URL, params={"instId": symbol, "period": "5m", "unit": "0"}, timeout=6)
                if response.status_code != 200:
                    result[symbol] = {"status": "HTTP_ERROR", "http": response.status_code}
                    continue
                data = response.json()
                result[symbol] = (features(data["data"], latest) if data.get("code") == "0"
                                  else {"status": "PROVIDER_ERROR", "code": data.get("code")})
            except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
                result[symbol] = {"status": "ERROR", "type": type(exc).__name__}
        evidence = {"bar_open_ms": latest, "markets": result, "mode": "SHADOW_ONLY"}
        if os.environ.get("SUPABASE_SECRET_KEY"):
            try:
                sb_put(session, "okx_5m_shadow_features", str(latest), evidence, replace=True)
                evidence["shadow_outcomes_written"] = record_shadow(session, latest, result, time.time_ns() // 1_000_000)
            except requests.RequestException as exc:
                # Shadow-only telemetry must never fail the scanner job.
                evidence["storage_error"] = type(exc).__name__
                print("SHADOW_STORAGE_ERROR", type(exc).__name__, str(exc)[:200])
    print("TAKER_FLOW_PROBE", json.dumps(evidence, allow_nan=False))


if __name__ == "__main__":
    main()
