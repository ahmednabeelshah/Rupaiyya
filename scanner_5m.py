import os
import json
import time
import requests
import firebase_admin
from firebase_admin import credentials, firestore

sa_info = json.loads(os.environ["FIREBASE_SA_JSON"])
if not firebase_admin._apps:
    firebase_admin.initialize_app(credentials.Certificate(sa_info))
db = firestore.client()


def send_telegram(msg: str):
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if token and chat_id:
        requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": msg},
            timeout=10,
        )


def main():
    cfg_doc = db.collection("private_config").document("scalp_5m_params").get()
    params = cfg_doc.to_dict() or {"symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT"], "min_move_pct": 0.6}

    signals = []
    market_pulse = {}

    for sym in params.get("symbols", []):
        r = requests.get(
            "https://api.binance.com/api/v3/klines",
            params={"symbol": sym, "interval": "5m", "limit": 50},
            timeout=10,
        )
        if r.status_code != 200:
            continue
        klines = r.json()
        closes = [float(k[4]) for k in klines]
        last_close = closes[-1]
        prev_close = closes[-2]
        pct_5m = round(((last_close - prev_close) / prev_close) * 100, 3)

        market_pulse[sym] = {"price": last_close, "pct_5m": pct_5m}

        if abs(pct_5m) >= float(params.get("min_move_pct", 0.6)):
            side = "LONG" if pct_5m > 0 else "SHORT"
            signals.append({
                "symbol": sym,
                "side": side,
                "entry": last_close,
                "pct_5m": pct_5m,
                "ts": int(time.time()),
            })
            send_telegram(f"⚡ 5M SCALP [{side}] {sym} @ {last_close} ({pct_5m}%)")

    db.collection("app_state").document("scalp_5m").set({
        "updated_at": int(time.time()),
        "signals": signals,
    })
    db.collection("app_state").document("markets_pulse").set({
        "updated_at": int(time.time()),
        "markets": market_pulse,
    })


if __name__ == "__main__":
    main()
