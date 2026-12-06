import os
import json
import time
import math
from datetime import datetime, timezone
import requests
import sbdocs
from signal_store import SignalStore

# Supabase is the authoritative store (signal_store.SignalStore). Firestore is a best-effort mirror kept only
# until the updated Android build ships. firebase_admin is still needed for FCM pushes, so it is imported lazily
# (this module stays importable, and testable, without it).
store = None  # set by main()


def init_firebase():
    """Initialise firebase_admin from FIREBASE_SA_JSON and return a Firestore client, or None if unavailable."""
    raw = os.environ.get("FIREBASE_SA_JSON")
    if not raw:
        print("FIRESTORE_MIRROR_DISABLED no FIREBASE_SA_JSON", flush=True)
        return None
    try:
        import firebase_admin
        from firebase_admin import credentials, firestore
        if not firebase_admin._apps:
            firebase_admin.initialize_app(credentials.Certificate(json.loads(raw)))
        return firestore.client()
    except Exception as exc:  # noqa: BLE001 - mirror is secondary
        print("FIRESTORE_MIRROR_DISABLED", type(exc).__name__, flush=True)
        return None

BINANCE_FAPI = ("ht" + "tps://" + "tzdttlynhakorlvremwt" + "." + "supabase" + "." + "co" + "/functions/v1/fapi-proxy")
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

def _load_paused_symbols() -> set:
    paused = set()
    sb_url = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/")
    sb_key = (os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or os.environ.get("SUPABASE_SECRET_KEY") or "").strip()
    if sb_url and sb_key:
        try:
            hdrs = {"apikey": sb_key, "Accept": "application/json"}
            if not sb_key.startswith("sb_secret_"):
                hdrs["Authorization"] = f"Bearer {sb_key}"
            r = requests.get(f"{sb_url}/rest/v1/rupaiyya_documents?collection=eq.app_state&document_id=eq.weekly_ai_committee&select=payload", headers=hdrs, timeout=8)
            if r.status_code == 200 and r.json():
                ov = (r.json()[0].get("payload") or {}).get("overrides") or {}
                paused.update(str(s).upper() for s in (ov.get("pause_symbols") or []))
        except Exception:
            pass
    try:
        pjson = json.loads(sbdocs.read("app_state", "pulse").get("json") or "{}")
        paused.update(str(s).upper() for s in (pjson.get("paused_symbols") or []))
    except Exception:
        pass
    return paused

def load_promoted_params():
    cfg = DEFAULT_PARAMS.copy()
    cfg.update({k: v for k, v in store.read_params().items() if v is not None})
    paused = _load_paused_symbols()
    if paused:
        cfg["symbols"] = [s for s in cfg["symbols"] if str(s).upper() not in paused]
    return cfg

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
        print(f"Telegram warn: {type(e).__name__}")

def _signal_push_data(sig_id, d, latest=None, quote_at=None, update=False):
    import math
    def positive(*keys):
        for k in keys:
            try:
                n=float(d.get(k))
                if n>0 and math.isfinite(n):return n
            except (TypeError,ValueError):pass
        return None
    symbol=str(d.get("symbol","")).upper()
    side=str(d.get("side","")).upper()
    levels=[positive("entry_price","entry"),positive("stop_loss","sl"),positive("tp1_price","tp1"),positive("tp2_price","tp2")]
    if not symbol or side not in ("LONG","SHORT") or any(x is None for x in levels):return None
    entry,sl,tp1,tp2=levels
    if not (sl<entry<tp1<=tp2 if side=="LONG" else sl>entry>tp1>=tp2):return None
    result={"type":"SIGNAL_PRICE_UPDATE" if update else "NEW_SIGNAL","signal_id":sig_id,
            "symbol":symbol,"side":side,"market_type":str(d.get("market_type") or "FUTURES"),
            "entry":str(entry),"sl":str(sl),"tp1":str(tp1),"tp2":str(tp2)}
    def epoch(v):
        try:
            if hasattr(v,"timestamp"):return int(v.timestamp()*1000)
            n=int(v);return n*1000 if n<1000000000000 else n
        except (ValueError,TypeError):return None
    expires=epoch(d.get("expires_at"))
    created=epoch(d.get("created_at"))
    if expires is None and created is not None:
        try:expires=created+int(d.get("ttl_seconds") or 0)*1000
        except (TypeError,ValueError):pass
    if expires is not None:
        if expires<=int(time.time()*1000):return None
        result["expires_at_ms"]=str(expires)
    if latest is not None and quote_at is not None:
        try:
            if float(latest)>0 and math.isfinite(float(latest)):
                result["current_price"]=str(latest);result["quote_at"]=str(quote_at)
        except (ValueError,TypeError):pass
    return result

def push_fcm_signal(sig_id: str, sym: str, side: str, entry: float, sl: float, tp1: float, tp2: float, ttl: int):
    try:
        d={"symbol":sym,"side":side,"entry":entry,"sl":sl,"tp1":tp1,"tp2":tp2,
           "market_type":"FUTURES","created_at":int(time.time()*1000),"ttl_seconds":ttl}
        price=None; at=None
        try:
            q=requests.get(f"{BINANCE_FAPI}/fapi/v1/ticker/price",params={"symbol":sym},timeout=5)
            if q.status_code==200:
                price=q.json().get("price"); at=int(time.time()*1000)
        except Exception:pass
        data=_signal_push_data(sig_id,d,price,at)
        if data:
            from firebase_admin import messaging
            messaging.send(messaging.Message(data=data,topic="signals",android=messaging.AndroidConfig(priority="high")))
    except Exception as e:print("FCM warn",type(e).__name__)

def push_open_price_updates(prices):
    # Only actual original live signals and exact Binance market quotes.
    # This is unreachable while the Binance scanner is blocked.
    at=int(time.time()*1000)
    for sig_id,d in store.open_signals():
        if str(d.get("exchange") or "BINANCE").upper()!="BINANCE":continue
        px=prices.get(str(d.get("symbol","")).upper())
        if px is None:continue
        data=_signal_push_data(sig_id,d,px,at,True)
        if not data or "expires_at_ms" not in data:continue
        try:
            from firebase_admin import messaging
            messaging.send(messaging.Message(data=data,topic="signals",android=messaging.AndroidConfig(priority="normal")))
        except Exception as e:print("FCM update warn",type(e).__name__)

def manage_open_signals(tickers: dict):
    now = datetime.now(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    repaired = store.heal()   # re-mirror anything whose Firestore copy failed on an earlier tick
    if repaired:
        print("FIRESTORE_MIRROR_REPAIRED", repaired, flush=True)
    open_docs = store.open_signals()   # Supabase = source of truth

    for sig_id, d in open_docs:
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
            store.write_signal(sig_id, update_fields, merge=True)
            continue

        if not outcome:
            continue

        orig_sl = float(d.get("sl") or d.get("stop_loss") or sl)
        risk = abs(entry - orig_sl)
        move = (exit_px - entry) if side == "LONG" else (entry - exit_px)
        realized_r = round(move / risk, 3) if risk > 0 else 0.0

        # Supabase first (raises on failure, so the tick fails loudly); the Firestore mirror never raises.
        store.write_signal(sig_id, {
            "global_status": outcome,
            "shadow_status": outcome,
            "shadow_final": True,
            "exit_price": exit_px,
            "actual_outcome_r": realized_r,
            "shadow_outcome_r": realized_r,
            "closed_at": now,
        }, merge=True)
        # Per-user trades still live only in Firestore (Phase 4 moves them); a failure here is retried by heal().
        if not store.close_user_trades(sig_id, outcome, exit_px, realized_r, now):
            store.mark_pending(sig_id)

# 3. Scan 5m Candles for New Setups
def scan_5m_signals(params: dict):
    bucket = int(time.time() // 300)
    for sym in params["symbols"]:
        sig_id = f"{sym}_{bucket}"
        if store.exists(sig_id):
            continue

        r = requests.get(f"{BINANCE_FAPI}/fapi/v1/klines", params={"symbol": sym, "interval": "5m", "limit": 25}, timeout=8)
        if r.status_code != 200:
            print("Candle request failed",sym,r.status_code)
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

        store.write_signal(sig_id, {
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
            "created_at": datetime.now(timezone.utc),
        }, merge=True)

        push_fcm_signal(sig_id, sym, side, last_close, sl, tp1, tp2, int(params["ttl_seconds"]))
        send_telegram(f"⚡ <b>{side} {sym}</b> (5m)\nEntry: <code>{last_close}</code>\nSL: <code>{sl}</code> | TP1: <code>{tp1}</code> | TP2: <code>{tp2}</code>\nTBR: {tbr:.2f} | VolZ: {vol_z:.1f}")

def main():
    global store
    store=SignalStore(init_firebase())
    health=lambda **fields: store.write_app_state("scanner_health",fields,merge=True)
    now=int(time.time())
    try:
        r=requests.get(f"{BINANCE_FAPI}/fapi/v1/ticker/24hr",timeout=10)
        tickers=r.json() if r.status_code==200 else []
        if not isinstance(tickers,list) or not tickers:
            status="GEOBLOCKED" if r.status_code==451 else "UNAVAILABLE"
            health(status=status,http_status=r.status_code,last_attempt_at=now,source="BINANCE")
            print("Scanner paused; original market data unavailable",r.status_code)
            return
        prices={t["symbol"]:float(t["lastPrice"]) for t in tickers if "symbol" in t and "lastPrice" in t}
        if not prices:
            health(status="UNAVAILABLE",last_attempt_at=now,source="BINANCE")
            return
        manage_open_signals(prices)
        push_open_price_updates(prices)
        scan_5m_signals(load_promoted_params())
        health(status="SCANNER_RAN",last_attempt_at=now,last_success_at=int(time.time()),source="BINANCE",ticker_count=len(prices))
    except Exception as e:
        try: health(status="ERROR",last_attempt_at=now,error_type=type(e).__name__,source="BINANCE")
        except Exception as hx: print("HEALTH_WRITE_FAILED",type(hx).__name__,flush=True)
        raise

if __name__=="__main__": main()
