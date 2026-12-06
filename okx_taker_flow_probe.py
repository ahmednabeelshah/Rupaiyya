"""Probe whether OKX supplies exact, contiguous closed five-minute taker flow."""
import json
import math
import os
import statistics
import time

import requests

BAR_MS = 300_000
COUNT = 24
SCORE_EVERY = 6  # score matured shadow decisions every 30 minutes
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


def record_shadow(db, latest, markets, observed_ms):
    from google.api_core.exceptions import AlreadyExists
    from google.cloud.firestore_v1 import FieldFilter

    decisions = db.collection("okx_5m_shadow_decisions")
    outcomes = db.collection("okx_5m_shadow_outcomes")
    for symbol, row in markets.items():
        if row["status"] != "SHADOW_INPUT_READY":
            continue
        ref = decisions.document(f"{VERSION}_{latest}_{symbol}")
        try:
            ref.create({"version": VERSION, "bar_open_ms": latest,
                        "observed_at_ms": observed_ms, "symbol": symbol,
                        "features": row, **decision(row, observed_ms)})
        except AlreadyExists:
            pass

    cutoff = observed_ms // BAR_MS * BAR_MS
    # Scoring is the read-heavy part (queries + get_all): run it every SCORE_EVERY bars
    # to stay inside the Firestore free-tier quota. Outcomes are scored late, never lost.
    if (cutoff // BAR_MS) % SCORE_EVERY:
        return 0
    pending = {}
    # Revisit the buckets that matured since the last scoring run; recover the full window daily.
    recovery = cutoff % (24 * 60 * 60 * 1000) < SCORE_EVERY * BAR_MS
    oldest = cutoff - (96 if recovery else HOLD_BARS + SCORE_EVERY + 2) * BAR_MS
    recent = decisions.where(filter=FieldFilter("entry_bar_ms", ">=", oldest)).where(
        filter=FieldFilter("entry_bar_ms", "<=", cutoff - HOLD_BARS * BAR_MS))
    for doc in recent.stream(timeout=20):
        row = doc.to_dict()
        if row["version"] == VERSION and row["side"] in ("LONG", "SHORT") and row["entry_bar_ms"] + HOLD_BARS * BAR_MS <= cutoff:
            pending[doc.id] = row
    done = {doc.id for doc in db.get_all((outcomes.document(k) for k in pending), timeout=20) if doc.exists} if pending else set()
    results = 0
    with requests.Session() as session:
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
                    try:
                        outcomes.document(key).create({**outcome, "version": VERSION, "symbol": symbol,
                                                        "side": row["side"], "mode": "SHADOW_ONLY"})
                        results += 1
                    except AlreadyExists:
                        pass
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
    if os.environ.get("FIREBASE_SA_JSON"):
        import firebase_admin
        from firebase_admin import credentials, firestore
        from google.api_core.exceptions import GoogleAPICallError, RetryError

        app = firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
        try:
            db = firestore.client(app=app)
            db.collection("okx_5m_shadow_features").document(str(latest)).set(evidence)
            evidence["shadow_outcomes_written"] = record_shadow(db, latest, result, time.time_ns() // 1_000_000)
        except (GoogleAPICallError, RetryError) as exc:
            # Shadow-only telemetry must never fail the scanner job (e.g. Firestore 429 quota).
            evidence["firestore_error"] = type(exc).__name__
            print("SHADOW_FIRESTORE_ERROR", type(exc).__name__, str(exc)[:200])
        finally:
            firebase_admin.delete_app(app)
    print("TAKER_FLOW_PROBE", json.dumps(evidence, allow_nan=False))


if __name__ == "__main__":
    main()
