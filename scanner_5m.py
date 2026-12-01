import os
import json
import time
import math
from datetime import datetime, timezone
import requests
import firebase_admin
from firebase_admin import credentials, firestore, messaging

# 1. Initialize Firebase Admin SDK
sa_json = json.loads(os.environ["FIREBASE_SA_JSON"])
if not firebase_admin._apps:
    firebase_admin.initialize_app(credentials.Certificate(sa_json))
db = firestore.client()

BINANCE_FAPI = "https://fapi.binance.com"
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

DEFAULT_PARAMS = {
    "symbols": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "AVAXUSDT", "LINKUSDT", "ADAUSDT", "SUIUSDT"],
    "tbr_long_min": 0.56,
    "tbr_short_max": 0.44,
    "vol_z_min": 1.5,
    "sl_pct": 0.006,
    "tp1_pct": 0.006,
    "tp2_pct": 0.012,
    "ttl_seconds": 900,
}

def load_promoted_params():
    doc = db.collection("private_config").document("scalp_5m_params").get()
    if doc.exists:
        cfg = DEFAULT_PARAMS.copy()
        cfg.update({k: v for k, v in (doc.to_dict() or {}).items() if v is not None})
        return cfg
    return DEFAULT_PARAMS

def send_telegram(text: str):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML"},
            timeout=8,
        )
    except Exception as e:
        print(f"Telegram warn: {e}")

def push_fcm_signal(sig_id: str, sym: str, side: str, entry: float):
    try:
        msg = messaging.Message(
            notification=messaging.Notification(
                title=f"{side} {sym} (5m Scalp)",
                body=f"Entry {entry} • Tap to review levels",
            ),
            data={"signal_id": sig_id, "symbol": sym, "side": side},
            topic="signals",
        )
        messaging.send(msg)
    except Exception as e:
        print(f"FCM warn: {e}")

# 2. Auto-Close Open Signals (Handles both S01..S30 and 5m Scalp schemas) & Mirror to User Trades
def manage_open_signals(tickers: dict):
    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    open_docs = list(db.collection("signals").where("global_status", "==", "OPEN").stream())

    for doc in open_docs:
        d = doc.to_dict() or {}
        sym = d.get("symbol", "")
        side = str(d.get("side", "LONG")).upper()
        entry = float(d.get("entry") or d.get("entry_price") or 0)
        sl = float(d.get("active_sl") or d.get("sl") or d.get("stop_loss") or 0)
        tp1 = float(d.get("tp1") or d.get("tp1_price") or 0)
        tp2 = float(d.get("tp2") or d.get("tp2_price") or 0)
        tp1_hit = bool(d.get("tp1_hit", False))
        ttl = float(d.get("ttl_seconds") or 900)
        created_ts = d.get("created_at")
        expires_at = d.get("expires_at")
        created_ms = int(created_ts.timestamp() * 1000) if hasattr(created_ts, "timestamp") else now_ms

        px = tickers.get(sym)
        if not px or entry <= 0 or sl <= 0:
            continue

        outcome = None
        exit_px = px
        update_fields = {}

        if side == "LONG":
            if px <= sl:
                outcome, exit_px = ("TP1_HIT" if tp1_hit else "SL_HIT"), sl
            elif tp2 > 0 and px >= tp2:
                outcome, exit_px = "TP2_HIT", tp2
            elif not tp1_hit and tp1 > 0 and px >= tp1:
                update_fields = {"tp1_hit": True, "active_sl": entry}
        else:
            if px >= sl:
                outcome, exit_px = ("TP1_HIT" if tp1_hit else "SL_HIT"), sl
            elif tp2 > 0 and px <= tp2:
                outcome, exit_px = "TP2_HIT", tp2
            elif not tp1_hit and tp1 > 0 and px <= tp1:
                update_fields = {"tp1_hit": True, "active_sl": entry}

        if not outcome:
            if hasattr(expires_at, "timestamp"):
                if now.timestamp() >= expires_at.timestamp():
                    outcome = "TP1_HIT" if tp1_hit else "EXPIRED"
            elif (now_ms - created_ms) > int(ttl * 1000):
                outcome = "TP1_HIT" if tp1_hit else "EXPIRED"

        if update_fields and not outcome:
            doc.reference.set(update_fields, merge=True)
            continue

        if not outcome:
            continue

        orig_sl = float(d.get("sl") or d.get("stop_loss") or sl)
        risk = abs(entry - orig_sl)
        move = (exit_px - entry) if side == "LONG" else (entry - exit_px)
        realized_r = round(move / risk, 3) if risk > 0 else 0.0

        doc.reference.set({
            "global_status": outcome,
            "shadow_status": outcome,
            "shadow_final": True,
            "exit_price": exit_px,
            "actual_outcome_r": realized_r,
            "shadow_outcome_r": realized_r,
            "closed_at": firestore.SERVER_TIMESTAMP,
        }, merge=True)

        for ut in db.collection_group("user_trades").where("signal_id", "==", doc.id).where("status", "==", "ACTIVE").stream():
            ut.reference.set({
                "status": "CLOSED",
                "close_reason": outcome,
                "exit_price": exit_px,
                "realized_r": realized_r,
                "closed_at": firestore.SERVER_TIMESTAMP,
            }, merge=True)
            user_doc = ut.reference.parent.parent
            if user_doc:
                user_doc.set({
                    "active_signal_ids": firestore.ArrayRemove([doc.id]),
                    "active_trade_count": firestore.Increment(-1),
                    "updated_at": firestore.SERVER_TIMESTAMP,
                }, merge=True)

# 3. Scan 5m Candles for New Setups
def scan_5m_signals(params: dict):
    bucket = int(time.time() // 300)
    for sym in params["symbols"]:
        sig_id = f"{sym}_{bucket}"
        if db.collection("signals").document(sig_id).get().exists:
            continue

        r = requests.get(f"{BINANCE_FAPI}/fapi/v1/klines", params={"symbol": sym, "interval": "5m", "limit": 25}, timeout=8)
        if r.status_code != 200:
            continue
        klines = r.json()
        if len(klines) < 21:
            continue

        closed = klines[:-1]
        last = closed[-1]
        vols = [float(k[5]) for k in closed[:-1]]
        mean_v = sum(vols) / len(vols)
        std_v = math.sqrt(sum((v - mean_v) ** 2 for v in vols) / len(vols)) or 1.0

        last_close = float(last[4])
        last_vol = float(last[5])
        taker_buy_vol = float(last[9])
        tbr = taker_buy_vol / last_vol if last_vol > 0 else 0.5
        vol_z = (last_vol - mean_v) / std_v

        side = None
        if vol_z >= params["vol_z_min"] and tbr >= params["tbr_long_min"]:
            side = "LONG"
        elif vol_z >= params["vol_z_min"] and tbr <= params["tbr_short_max"]:
            side = "SHORT"

        if not side:
            continue

        sl_pct, tp1_pct, tp2_pct = params["sl_pct"], params["tp1_pct"], params["tp2_pct"]
        sl = round(last_close * (1 - sl_pct if side == "LONG" else 1 + sl_pct), 6)
        tp1 = round(last_close * (1 + tp1_pct if side == "LONG" else 1 - tp1_pct), 6)
        tp2 = round(last_close * (1 + tp2_pct if side == "LONG" else 1 - tp2_pct), 6)

        db.collection("signals").document(sig_id).set({
            "signal_id": sig_id,
            "symbol": sym,
            "base": sym.replace("USDT", ""),
            "quote": "USDT",
            "side": side,
            "market_type": "FUTURES",
            "entry": last_close,
            "entry_price": last_close,
            "sl": sl,
            "active_sl": sl,
            "stop_loss": sl,
            "tp1": tp1,
            "tp1_price": tp1,
            "tp2": tp2,
            "tp2_price": tp2,
            "tp1_hit": False,
            "tbr": round(tbr, 4),
            "vol_z": round(vol_z, 2),
            "global_status": "OPEN",
            "ttl_seconds": params["ttl_seconds"],
            "created_at": firestore.SERVER_TIMESTAMP,
        }, merge=True)

        push_fcm_signal(sig_id, sym, side, last_close)
        send_telegram(f"⚡ <b>{side} {sym}</b> (5m)\nEntry: <code>{last_close}</code>\nSL: <code>{sl}</code> | TP1: <code>{tp1}</code> | TP2: <code>{tp2}</code>\nTBR: {tbr:.2f} | VolZ: {vol_z:.1f}")

# 4. Refresh app_state/{pulse, catalogue, news}
def refresh_app_state(tickers_24h: list):
    now_sec = int(time.time())
    now_ms = now_sec * 1000
    minute = datetime.now(timezone.utc).minute
    usdt = [t for t in tickers_24h if t["symbol"].endswith("USDT") and float(t.get("quoteVolume", 0)) > 1_000_000]

    gainers = sum(1 for t in usdt if float(t["priceChangePercent"]) > 0.25)
    decliners = sum(1 for t in usdt if float(t["priceChangePercent"]) < -0.25)
    flat = len(usdt) - gainers - decliners
    total = max(len(usdt), 1)
    by_sym = {t["symbol"]: t for t in usdt}

    majors = [
        {"base": b, "last_price": float(by_sym[f"{b}USDT"]["lastPrice"]), "change_24h_pct": float(by_sym[f"{b}USDT"]["priceChangePercent"])}
        for b in ["BTC", "ETH", "BNB", "SOL", "XRP"] if f"{b}USDT" in by_sym
    ]
    pulse_payload = {
        "updated_at": now_ms,
        "sentiment": "BULLISH" if gainers > decliners * 1.2 else ("BEARISH" if decliners > gainers * 1.2 else "NEUTRAL"),
        "total_tracked": len(usdt),
        "gainers": gainers,
        "decliners": decliners,
        "flat": flat,
        "gainer_pct": round(gainers * 100.0 / total, 1),
        "decliner_pct": round(decliners * 100.0 / total, 1),
        "majors": majors,
    }
    db.collection("app_state").document("pulse").set({"json": json.dumps(pulse_payload), "updated_at": now_sec})

    # Hourly catalogue refresh (or immediately if missing)
    cat_ref = db.collection("app_state").document("catalogue")
    if minute < 5 or not cat_ref.get().exists:
        top = sorted(usdt, key=lambda x: float(x.get("quoteVolume", 0)), reverse=True)[:250]
        markets = [{
            "id": f"BINANCE:FUTURES:{t['symbol']}",
            "exchange": "BINANCE",
            "market_type": "FUTURES",
            "symbol": t["symbol"],
            "pair": f"{t['symbol'][:-4]}/USDT",
            "contract_id": t["symbol"],
            "base": t["symbol"][:-4],
            "quote": "USDT",
            "last_price": float(t["lastPrice"]),
            "change_24h_pct": float(t["priceChangePercent"]),
            "volume_24h": float(t["quoteVolume"]),
            "high_24h": float(t["highPrice"]),
            "low_24h": float(t["lowPrice"]),
            "active": True,
        } for t in top]
        cat_payload = {
            "updated_at": now_ms,
            "count": len(markets),
            "exchange_status": {"BINANCE": {"futures": "OK"}},
            "markets": markets,
        }
        cat_ref.set({"json": json.dumps(cat_payload), "updated_at": now_sec})

    # 30-min news refresh (or immediately if missing)
    news_ref = db.collection("app_state").document("news")
    if minute < 5 or (30 <= minute < 35) or not news_ref.get().exists:
        nr = requests.get("https://min-api.cryptocompare.com/data/v2/news/?lang=EN", timeout=8)
        if nr.status_code == 200:
            items = nr.json().get("Data", [])[:25]
            stories = [{
                "id": str(it.get("id")),
                "headline": it.get("title"),
                "source": it.get("source"),
                "published_at": int(it.get("published_on", 0)) * 1000,
                "url": it.get("url"),
                "symbols": [c.strip().upper() for c in it.get("categories", "").split("|") if c.strip().isalpha()][:4],
                "impact": "NEUTRAL",
            } for it in items if it.get("title")]
            news_payload = {"updated_at": now_ms, "fresh": True, "count": len(stories), "stories": stories}
            news_ref.set({"json": json.dumps(news_payload), "updated_at": now_sec})

def main():
    params = load_promoted_params()
    r = requests.get(f"{BINANCE_FAPI}/fapi/v1/ticker/24hr", timeout=10)
    tickers_24h = r.json() if r.status_code == 200 else []
    price_map = {t["symbol"]: float(t["lastPrice"]) for t in tickers_24h if "symbol" in t and "lastPrice" in t}

    manage_open_signals(price_map)
    scan_5m_signals(params)
    if tickers_24h:
        refresh_app_state(tickers_24h)
    print(f"Done at {datetime.now(timezone.utc).isoformat()}")

if __name__ == "__main__":
    main()
