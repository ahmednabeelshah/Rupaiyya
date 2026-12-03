"""Publish cross-venue reference prices without contacting Binance or placing trades."""

import json
import math
import os
import statistics
import time

VENUES = {"BITGET", "GATE", "KUCOIN", "MEXC", "OKX", "BYBIT"}
MAX_AGE_MS = 15 * 60 * 1000
MIN_VENUES = 3
MAX_DEVIATION = 0.02


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def fresh(value, now_ms):
    return positive(value) and 0 <= now_ms - value <= MAX_AGE_MS


def common_prices(catalogue, now_ms):
    if catalogue.get("fresh") is not True or not fresh(catalogue.get("updated_at"), now_ms):
        return []
    groups = {}
    for row in catalogue.get("markets", []):
        venue = row.get("exchange")
        asset = row.get("canonical_asset")
        price = row.get("last_price")
        multiplier = row.get("price_multiplier")
        received = row.get("quote_received_at")
        exchange_time = row.get("exchange_timestamp")
        if (
            venue not in VENUES or not isinstance(asset, str) or not asset
            or row.get("market_type") != "FUTURES" or row.get("quote") != "USDT"
            or row.get("active") is not True or not positive(price) or not positive(multiplier)
            or not fresh(received, now_ms)
            or (exchange_time is not None and not fresh(exchange_time, now_ms))
        ):
            continue
        normalized = price / multiplier
        if not positive(normalized):
            continue
        venues = groups.setdefault(asset, {})
        if venue not in venues or received > venues[venue][1]:
            venues[venue] = (normalized, received)

    output = []
    for asset, quotes in sorted(groups.items()):
        if len(quotes) < MIN_VENUES:
            continue
        median = statistics.median(price for price, _ in quotes.values())
        inliers = {v: q for v, q in quotes.items() if abs(q[0] / median - 1) <= MAX_DEVIATION}
        if len(inliers) >= MIN_VENUES:
            output.append({
                "symbol": asset + "USDT", "market_type": "FUTURES",
                "price": statistics.median(price for price, _ in inliers.values()),
                "venues": sorted(inliers),
                "received_at": min(ts for _, ts in inliers.values()),
            })
    return output


def main():
    import firebase_admin
    from firebase_admin import credentials, firestore

    app = firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
    try:
        db = firestore.client(app=app)
        state = db.collection("app_state")
        doc = state.document("catalogue").get(timeout=20).to_dict() or {}
        now_ms = time.time_ns() // 1_000_000
        prices = common_prices(json.loads(doc.get("json") or "{}"), now_ms)
        status = "COMMON_PRICE_READY" if prices else "COMMON_PRICE_UNAVAILABLE"
        payload = {"mode": "REFERENCE_ONLY", "updated_at": now_ms, "prices": prices}
        batch = db.batch()
        batch.set(state.document("scanner_common_prices"), {
            "json": json.dumps(payload, allow_nan=False), "updated_at": now_ms // 1000,
        })
        batch.set(state.document("scanner_health"), {
            "status": status, "source": "MULTI_VENUE_MEDIAN", "last_attempt_at": now_ms // 1000,
            "quote_count": len(prices), "signal_generation": "PAUSED_PENDING_VALIDATION",
            **({"last_success_at": now_ms // 1000} if prices else {}),
        })
        batch.commit()
        print("FINAL", json.dumps({"status": status, "quote_count": len(prices), "signal_writes": 0}))
    finally:
        firebase_admin.delete_app(app)


if __name__ == "__main__":
    main()
