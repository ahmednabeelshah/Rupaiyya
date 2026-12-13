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
    # Read authoritative controls. Backend errors must not silently unpause a symbol.
    committee = sbdocs.read("app_state", "weekly_ai_committee")
    overrides = committee.get("overrides") or {}
    pulse = json.loads(sbdocs.read("app_state", "pulse").get("json") or "{}")
    paused = (overrides.get("pause_symbols") or []) + (pulse.get("paused_symbols") or [])
    if any(not isinstance(sym, str) for sym in paused):
        raise ValueError("Invalid pause controls")
    return {sym.upper() for sym in paused}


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

# 3. Scan only the latest fully closed Binance five-minute bar.
STEP_MS = 300_000
PROXY_HEADERS = {"x-region": "ap-northeast-1"}
QUALITY_POLICY = "directional-confirmation-v1"
COOLDOWN_BUCKETS = 6  # at most one scanner publication in 30 minutes
MAX_ENTRY_DRIFT = 0.0015  # candidate policy, not calibrated profitability
MAX_QUOTE_AGE_MS = 30_000

def quality_confirmation(closed, side):
    """Conservative hypothesis for diagnostic testing; not an established trading edge."""
    o, h, l, c = map(float, closed[-1][1:5])
    prior = [float(k[4]) for k in closed[:-1]]
    sign = 1 if side == "LONG" else -1
    if h <= l or sign*(c-o) <= 0 or abs(c-o)/(h-l) < 0.35:
        return False
    recent = sum(prior[-6:])/6
    earlier = sum(prior[-12:-6])/6
    return (sign*(recent-earlier) > 0 and
            (c > max(prior[-6:]) if side == "LONG" else c < min(prior[-6:])))


def entry_quote(symbol, reference, now_ms):
    """Fail closed on unknown, stale or materially displaced execution references."""
    try:
        r = requests.get(f"{BINANCE_FAPI}/fapi/v1/ticker/price",
                         params={"symbol": symbol}, headers=PROXY_HEADERS, timeout=5)
        r.raise_for_status()
        q = r.json()
        px, ts = float(q["price"]), int(q["time"])
        if q.get("symbol") != symbol or not math.isfinite(px) or px <= 0:
            return None
        checked_ms = int(time.time()*1000)
        if not -5000 <= checked_ms-ts <= MAX_QUOTE_AGE_MS:
            return None
        if abs(px/reference-1) > MAX_ENTRY_DRIFT or checked_ms//STEP_MS != now_ms//STEP_MS:
            return None
        return px
    except (requests.RequestException, ValueError, TypeError, KeyError, OverflowError):
        return None


def reserve_publication(bucket, sig_id):
    """Persistent cross-tick throttle; scheduled workflow serializes invocations.
    Reserve before signal write so ambiguous write failures cannot cause a burst.
    """
    state = store.sb.read("app_state", "scanner_5m_quality_state")
    if state:
        last = state.get("last_reserved_bucket")
        if type(last) is not int or last < 0:
            raise RuntimeError("Invalid quality cooldown state")
        if bucket-last < COOLDOWN_BUCKETS:
            return False
    if store.open_signals():
        return False
    record = {"last_reserved_bucket": bucket, "signal_id": sig_id, "policy": QUALITY_POLICY}
    store.sb.write("app_state", "scanner_5m_quality_state", record, False)
    if store.sb.read("app_state", "scanner_5m_quality_state") != record:
        raise RuntimeError("Quality reservation readback failed")
    return True



def validate_params(params):
    symbols = params["symbols"]
    if not isinstance(symbols, list) or any(
        not isinstance(x, str) or not x.endswith("USDT") or not x.isalnum()
        or x != x.upper() for x in symbols
    ):
        raise ValueError("Invalid 5m symbol list")
    if len(set(symbols)) != len(symbols):
        raise ValueError("Duplicate 5m symbols")
    keys = ("tbr_long_min", "tbr_short_max", "vol_z_min", "sl_pct",
            "tp1_pct", "tp2_pct", "ttl_seconds")
    for k in keys:
        if isinstance(params[k], bool) or not isinstance(params[k], (int, float)) or not math.isfinite(params[k]):
            raise ValueError("Invalid 5m parameter: " + k)
    if not (0 <= params["tbr_short_max"] < params["tbr_long_min"] <= 1
            and params["vol_z_min"] >= 0
            and 0 < params["sl_pct"] < 1
            and 0 < params["tp1_pct"] <= params["tp2_pct"] < 1
            and 0 < params["ttl_seconds"] <= 86400):
        raise ValueError("Invalid 5m parameter ranges")


def closed_window(raw, now_ms):
    """Require 24 contiguous, finalized bars; do not blindly drop the last row."""
    if not isinstance(raw, list) or len(raw) < 24:
        return None
    try:
        expected = (now_ms // STEP_MS - 1) * STEP_MS
        rows = [k for k in raw if int(k[0]) + STEP_MS <= now_ms]
        rows = rows[-24:]
        if len(rows) != 24 or [int(k[0]) for k in rows] != [
            expected - (23-i)*STEP_MS for i in range(24)
        ]:
            return None
        for k in rows:
            o, h, l, close, volume, taker = map(float, (k[1], k[2], k[3], k[4], k[5], k[9]))
            if not all(map(math.isfinite, (o, h, l, close, volume, taker))) or not (0 < l <= min(o, close) <= max(o, close) <= h) or not 0 <= taker <= volume:
                return None
            if int(k[6]) != int(k[0]) + STEP_MS - 1:
                return None
        return rows
    except (TypeError, ValueError, IndexError, OverflowError, KeyError):
        return None


def scan_5m_signals(params: dict, publish=False, now_ms=None):
    validate_params(params)
    now_ms = int(time.time()*1000) if now_ms is None else now_ms
    bucket = now_ms // STEP_MS
    evidence = []
    candidates = []
    stats = dict(mode="LIVE" if publish else "DIAGNOSTIC", configured=len(params["symbols"]),
                 scanned=0, request_failed=0, invalid_or_stale=0, duplicate=0,
                 rejected_volume=0, rejected_taker_ratio=0, invalid_levels=0,
                 base_qualified=0, rejected_confirmation=0, qualified=0, ranked_out=0,
                 cooldown=0, rejected_quote=0, quality_policy=QUALITY_POLICY,
                 signal_writes=0, verified_writes=0)
    for sym in params["symbols"]:
        sig_id = f"{sym}_{bucket}"
        if store.exists(sig_id):
            stats["duplicate"] += 1
            continue
        try:
            r = requests.get(f"{BINANCE_FAPI}/fapi/v1/klines",
                             params={"symbol": sym, "interval": "5m", "limit": 25},
                             headers=PROXY_HEADERS, timeout=8)
            if r.status_code != 200:
                stats["request_failed"] += 1
                continue
            closed = closed_window(r.json(), now_ms)
        except (requests.RequestException, ValueError):
            stats["request_failed"] += 1
            continue
        if closed is None:
            stats["invalid_or_stale"] += 1
            continue
        stats["scanned"] += 1
        last = closed[-1]
        vols = [float(k[5]) for k in closed[:-1]]
        mean_v = sum(vols) / len(vols)
        std_v = math.sqrt(sum((v-mean_v)**2 for v in vols)/len(vols)) or 1.0
        last_close, last_vol, taker_buy_vol = map(float, (last[4], last[5], last[9]))
        tbr = taker_buy_vol / last_vol if last_vol > 0 else 0.5
        vol_z = (last_vol-mean_v)/std_v
        row = {"symbol": sym, "bar_open_ms": int(last[0]), "volume_z": round(vol_z, 6),
               "taker_buy_ratio": round(tbr, 6), "close": last_close}
        evidence.append(row)
        if vol_z < params["vol_z_min"]:
            row["decision"] = "REJECT_VOLUME"
            stats["rejected_volume"] += 1
            continue
        if tbr >= params["tbr_long_min"]:
            side = "LONG"
        elif tbr <= params["tbr_short_max"]:
            side = "SHORT"
        else:
            row["decision"] = "REJECT_TAKER_RATIO"
            stats["rejected_taker_ratio"] += 1
            continue
        stats["base_qualified"] += 1
        if not quality_confirmation(closed, side):
            row["decision"] = "REJECT_CONFIRMATION"
            stats["rejected_confirmation"] += 1
            continue
        row["decision"] = "QUALITY_CANDIDATE"
        row["side"] = side
        stats["qualified"] += 1
        # Ranking is a deterministic heuristic, not a probability of profit.
        score = min(vol_z, 6.0) * abs(tbr-0.5)
        candidates.append((score, sym, sig_id, side, last_close, tbr, vol_z, int(last[0]), row))
    candidates.sort(key=lambda x: (-x[0], x[1]))
    stats["ranked_out"] = max(0, len(candidates)-1)
    for candidate in candidates[1:]:
        candidate[-1]["decision"] = "RANKED_OUT"
    if candidates:
        _, sym, sig_id, side, last_close, tbr, vol_z, bar_open, row = candidates[0]
        row["decision"] = "TOP_CANDIDATE"
        if publish and (stats["request_failed"] or stats["invalid_or_stale"]):
            row["decision"] = "REJECT_PARTIAL_FEED"
        elif publish:
            # One candidate only. Do not fall through to weaker setups if blocked.
            if int(time.time()*1000)//STEP_MS != bucket:
                raise RuntimeError("5m scan exceeded closed-bar publication window")
            entry = entry_quote(sym, last_close, now_ms)
            if entry is None:
                stats["rejected_quote"] += 1
                row["decision"] = "REJECT_QUOTE"
            else:
                direction = 1 if side == "LONG" else -1
                sl = round(entry*(1-direction*params["sl_pct"]), 6)
                tp1 = round(entry*(1+direction*params["tp1_pct"]), 6)
                tp2 = round(entry*(1+direction*params["tp2_pct"]), 6)
                if not (0 < sl < entry < tp1 <= tp2 if side == "LONG" else
                        0 < tp2 <= tp1 < entry < sl):
                    stats["invalid_levels"] += 1
                    row["decision"] = "INVALID_LEVELS"
                elif not reserve_publication(bucket, sig_id):
                    stats["cooldown"] += 1
                    row["decision"] = "COOLDOWN_OR_OPEN_SIGNAL"
                else:
                    if int(time.time()*1000)//STEP_MS != bucket:
                        raise RuntimeError("5m reservation exceeded publication window")
                    created = datetime.now(timezone.utc)
                    payload = {
                        "signal_id": sig_id, "symbol": sym, "base": sym[:-4], "quote": "USDT",
                        "side": side, "market_type": "FUTURES", "exchange": "BINANCE",
                        "timeframe": "5m", "entry": entry, "entry_price": entry,
                        "sl": sl, "active_sl": sl, "stop_loss": sl,
                        "tp1": tp1, "tp1_price": tp1, "tp2": tp2, "tp2_price": tp2,
                        "tp1_hit": False, "tbr": round(tbr,4), "vol_z": round(vol_z,2),
                        "global_status": "OPEN", "ttl_seconds": params["ttl_seconds"],
                        "created_at": created, "expires_at": datetime.fromtimestamp(
                            created.timestamp()+params["ttl_seconds"], timezone.utc),
                        "signal_bar_open_ms": bar_open, "quality_policy": QUALITY_POLICY,
                    }
                    store.write_signal(sig_id, payload, merge=True)
                    stats["signal_writes"] += 1
                    stored = store.sb.read("signals", sig_id)
                    if stored.get("signal_id") != sig_id or stored.get("global_status") != "OPEN":
                        raise RuntimeError("5m signal readback failed")
                    stats["verified_writes"] += 1
                    row["decision"] = "PUBLISHED"
                    push_fcm_signal(sig_id,sym,side,entry,sl,tp1,tp2,int(params["ttl_seconds"]))
                    send_telegram(f"⚡ <b>{side} {sym}</b> (5m)\nEntry: <code>{entry}</code>\nSL: <code>{sl}</code> | TP1: <code>{tp1}</code> | TP2: <code>{tp2}</code>")
    # GitHub retains these per-bar observations; no trades or personal data in evidence.
    print("SCANNER_5M_EVIDENCE", json.dumps({"bucket": bucket, "params": {k:v for k,v in params.items() if k in DEFAULT_PARAMS and k != "symbols"}, "markets": evidence}, sort_keys=True, allow_nan=False), flush=True)
    print("SCANNER_5M_RESULT", json.dumps(stats, sort_keys=True), flush=True)
    return stats


def main():
    global store
    requested_live = os.environ.get("SCALP_5M_LIVE", "").strip().lower() == "true"
    # Existing activation switch stays off until the specific new candidate rule
    # is independently validated. Never implicitly promote from a diagnostic run.
    live = requested_live and os.environ.get("SCALP_5M_VALIDATED_POLICY", "") == QUALITY_POLICY
    # Do not initialize Firestore in diagnostic mode; health is Supabase-only.
    store = SignalStore(init_firebase() if requested_live else None)
    health = lambda **fields: store.write_app_state("scanner_5m_health", fields, merge=False)
    now = int(time.time())
    try:
        params = load_promoted_params()
        validate_params(params)
        if requested_live:
            r = requests.get(f"{BINANCE_FAPI}/fapi/v1/ticker/24hr", headers=PROXY_HEADERS, timeout=10)
            r.raise_for_status()
            prices = {t["symbol"]:float(t["lastPrice"]) for t in r.json() if "symbol" in t and "lastPrice" in t}
            if not prices:
                raise RuntimeError("Binance price feed unavailable")
            manage_open_signals(prices)
            push_open_price_updates(prices)
        stats = scan_5m_signals(params, publish=live)
        status = ("NO_ELIGIBLE_SYMBOLS" if stats["configured"] == 0 else
                  "NO_VALID_DATA" if stats["scanned"] == 0 and stats["duplicate"] == 0 else
                  "PARTIAL_DATA" if stats["request_failed"] or stats["invalid_or_stale"] else
                  "LIVE_SCAN_COMPLETE" if live else "DIAGNOSTIC_COMPLETE")
        health(status=status, last_attempt_at=now, completed_at=int(time.time()), source="BINANCE",
               publication_requested=requested_live, publication_enabled=live,
               **stats)
        if status in ("NO_VALID_DATA", "PARTIAL_DATA"):
            raise RuntimeError(status)
    except Exception as e:
        print("SCANNER_5M_ERROR", type(e).__name__, flush=True)
        # Preserve diagnostic counts when available, but never claim a successful tick.
        try:
            health(status="ERROR", last_attempt_at=now, source="BINANCE",
                   error_type=type(e).__name__, **locals().get("stats", {}))
        except Exception as hx:
            print("HEALTH_WRITE_FAILED", type(hx).__name__, flush=True)
        raise


if __name__ == "__main__":
    main()
