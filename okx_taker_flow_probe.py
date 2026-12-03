"""Probe whether OKX supplies exact, contiguous closed five-minute taker flow."""
import json
import math
import os
import statistics
import time

import requests

BAR_MS = 300_000
COUNT = 24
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


def main():
    # Leave one closed bar for publication latency.
    latest = (time.time_ns() // 1_000_000 // BAR_MS - 2) * BAR_MS
    result = {}
    with requests.Session() as session:
        for symbol in ("BTC-USDT-SWAP", "ETH-USDT-SWAP", "SOL-USDT-SWAP"):
            try:
                response = session.get(URL, params={"instId": symbol, "period": "5m", "unit": "0"}, timeout=12)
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

        app = firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
        try:
            firestore.client(app=app).collection("okx_5m_shadow_features").document(str(latest)).set(evidence)
        finally:
            firebase_admin.delete_app(app)
    print("TAKER_FLOW_PROBE", json.dumps(evidence, allow_nan=False))


if __name__ == "__main__":
    main()
