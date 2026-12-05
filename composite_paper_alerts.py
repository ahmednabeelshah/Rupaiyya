"""Notify on actual composite research candidates; never writes production signals or trades."""
import json
import math
import os
import re
import time

# Legacy 5m paper-display distances, not calibrated to the hourly composite.
# These hypothetical levels retain research provenance; no execution or promotion.
SL_PCT, TP1_PCT, TP2_PCT = .006, .006, .012
MAX_QUOTE_AGE_MS = 120_000

def positive(v):
    return type(v) in (int, float) and math.isfinite(v) and v > 0

def payload(candidate, quote, now_ms, previously_sent=False):
    if candidate.get("mode") != "PAPER_RESEARCH" or candidate.get("status") != "PAPER_UNVALIDATED":
        return None
    if candidate.get("execution_allowed") is not False or candidate.get("eligible") is not False:
        return None
    coin = candidate.get("coin", "")
    side = candidate.get("candidate_side")
    identifier = candidate.get("id", "")
    if not re.fullmatch(r"[A-Z0-9]{1,24}", coin) or not re.fullmatch(r"composite_shadow_v1_[0-9]+_[A-Z0-9]{1,24}", identifier):
        return None
    if side not in ("LONG", "SHORT") or candidate.get("venue_count", 0) < 3:
        return None
    if quote.get("symbol") != coin + "USDT" or quote.get("market_type") != "FUTURES":
        return None
    entry, current, at = candidate.get("reference_price"), quote.get("price"), quote.get("received_at")
    expires = candidate.get("expires_at")
    if not all(positive(v) for v in (entry, current, at, expires)):
        return None
    if not 0 <= now_ms - at <= MAX_QUOTE_AGE_MS or now_ms >= expires * 1000:
        return None
    if len(set(quote.get("venues", [])) & set(candidate.get("venues", []))) < 3:
        return None
    sign = 1 if side == "LONG" else -1
    return {"type": "SIGNAL_PRICE_UPDATE" if previously_sent else "NEW_SIGNAL",
            "signal_id": identifier, "symbol": coin+"USDT", "side": side,
            "market_type": "FUTURES", "source_mode": candidate["mode"],
            "source_status": candidate["status"], "execution_allowed": "false",
            "entry": str(entry), "sl": str(entry*(1-sign*SL_PCT)),
            "tp1": str(entry*(1+sign*TP1_PCT)), "tp2": str(entry*(1+sign*TP2_PCT)),
            "current_price": str(current), "quote_at": str(int(at)),
            "expires_at_ms": str(int(expires*1000))}

def self_test():
    now=1_800_000_000_000
    d={"mode":"PAPER_RESEARCH","status":"PAPER_UNVALIDATED","execution_allowed":False,
       "eligible":False,"coin":"BTC","candidate_side":"LONG","id":"composite_shadow_v1_1799996400_BTC",
       "venue_count":3,"venues":["A","B","C"],"reference_price":100.,"expires_at":now/1000+300}
    q={"symbol":"BTCUSDT","market_type":"FUTURES","price":101.,"received_at":now,
       "venues":["A","B","C"]}
    a=payload(d,q,now); assert a and a["type"]=="NEW_SIGNAL" and a["signal_id"]==d["id"] and a["source_status"]=="PAPER_UNVALIDATED"
    b=payload(d,q,now,True); assert b["type"]=="SIGNAL_PRICE_UPDATE" and a["signal_id"]==b["signal_id"]
    assert payload(d,{**q,"received_at":now-120001},now) is None
    assert payload(d,{**q,"venues":["A","B"]},now) is None
    assert payload({**d,"execution_allowed":True},q,now) is None
    assert float(a["sl"])<float(a["entry"])<float(a["tp1"])<float(a["tp2"])
    s=payload({**d,"candidate_side":"SHORT"},q,now); assert float(s["sl"])>float(s["entry"])>float(s["tp1"])>float(s["tp2"])
    print("COMPOSITE_ALERT_SELF_TEST_PASS")

def publish_plans(plans):
    if not plans: return
    from datetime import datetime, timezone
    from urllib.request import Request, urlopen
    key = os.environ.get("SUPABASE_SECRET_KEY", "")
    url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    if not key or url != "https://tzdttlynhakorlvremwt.supabase.co": return
    rows = [{"signal_id": d["signal_id"], "symbol": d["symbol"], "side": d["side"],
             **{k: d[k] for k in ("entry", "sl", "tp1", "tp2", "source_mode", "source_status")},
             "expires_at": datetime.fromtimestamp(int(d["expires_at_ms"]) / 1000, timezone.utc).isoformat()}
            for d in plans]
    headers = {"apikey": key, "Content-Type": "application/json",
               "Prefer": "resolution=ignore-duplicates,return=minimal"}
    if not key.startswith("sb_secret_"): headers["Authorization"] = "Bearer " + key
    try:
        with urlopen(Request(url+"/rest/v1/rupaiyya_paper_plans?on_conflict=signal_id",
                            data=json.dumps(rows).encode(), headers=headers), timeout=10) as response:
            print("PAPER_PLAN_PUBLISH_ACCEPTED", len(rows))
            return True
    except Exception as exc:
        print("PAPER_PLAN_PUBLISH_FAILED", type(exc).__name__)


def main():
    self_test()
    import firebase_admin
    from firebase_admin import credentials, firestore, messaging
    app=firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
    db=firestore.client(app=app)
    state=db.collection("app_state")
    try:
        public_ref = state.document("composite_paper_signals")
        current = json.loads((public_ref.get().to_dict() or {}).get("json") or "{}")
        staged = state.document("composite_paper_staging").get().to_dict() or {}
        feed = json.loads(staged.get("json") or "{}")
        prices=json.loads((state.document("scanner_common_prices").get().to_dict() or {}).get("json") or "{}")
        now=int(time.time()*1000)
        if feed.get("mode")!="PAPER_RESEARCH" or feed.get("execution_allowed") is not False or not positive(feed.get("expires_at")) or now>=feed["expires_at"]*1000:
            print("COMPOSITE_ALERTS skipped: no unexpired paper feed"); return
        if prices.get("mode")!="REFERENCE_ONLY":
            print("COMPOSITE_ALERTS skipped: no verified reference prices"); return
        candidates=list(feed.get("candidates") or [])
        for page_id in feed.get("page_ids", []):
            if not re.fullmatch(r"composite_paper_signals_[0-9]+_[0-9]+",page_id): continue
            page=json.loads((state.document(page_id).get().to_dict() or {}).get("json") or "{}")
            if page.get("mode")=="PAPER_RESEARCH" and page.get("completed_bar")==feed.get("completed_bar"):
                candidates.extend(page.get("candidates") or [])
        paused_syms=set()
        try:
            pdoc=state.document("pulse").get().to_dict() or {}
            paused_syms.update(str(s).upper() for s in (json.loads(pdoc.get("json") or "{}").get("paused_symbols") or []))
        except Exception:
            pass
        sb_u, sb_k = (os.environ.get("SUPABASE_URL") or "").strip().rstrip("/"), (os.environ.get("SUPABASE_SECRET_KEY") or os.environ.get("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
        if sb_u and sb_k:
            try:
                from urllib.request import Request, urlopen
                hdr={"apikey": sb_k, "Accept": "application/json"}
                if not sb_k.startswith("sb_secret_"): hdr["Authorization"]=f"Bearer {sb_k}"
                with urlopen(Request(f"{sb_u}/rest/v1/rupaiyya_documents?collection=eq.app_state&document_id=eq.weekly_ai_committee&select=payload", headers=hdr), timeout=8) as resp:
                    rows=json.loads(resp.read().decode("utf-8"))
                    if rows: paused_syms.update(str(s).upper() for s in ((rows[0].get("payload") or {}).get("overrides") or {}).get("pause_symbols") or [])
            except Exception:
                pass
        if paused_syms:
            candidates=[d for d in candidates if (str(d.get("coin","")).upper()+"USDT") not in paused_syms and str(d.get("coin","")).upper() not in paused_syms]
        quotes={q.get("symbol"):q for q in prices.get("prices", [])}
        ref=state.document("composite_paper_notification_checkpoint")
        prior=ref.get().to_dict() or {}
        bar=feed.get("completed_bar")
        seen=dict(prior.get("sent") or {}) if prior.get("completed_bar")==bar and prior.get("id_schema")==2 else {}
        plans = [data for d in candidates
                 if (data := payload(d, quotes.get(d.get("coin","")+"USDT") or {}, now))]
        ready = {d["signal_id"]: d for d in plans}
        released = current.get("candidates", []) if current.get("completed_bar") == bar and "release_slot" in current else []
        released_ids = {d["id"] for d in released}
        slot = now // 300_000
        if current.get("release_slot") != slot:
            batch = [d for d in candidates if d["id"] in ready and d["id"] not in released_ids][:2]
            if batch and publish_plans([ready[d["id"]] for d in batch]):
                released = released + batch
                public_feed = {**feed, "page_ids": [], "candidates": released,
                               "candidate_count": len(released), "release_slot": slot,
                               "updated_at": now // 1000}
                public_ref.set({"json": json.dumps(public_feed), "updated_at": now // 1000,
                                "completed_bar": bar, "candidate_count": len(released),
                                "mode": "PAPER_RESEARCH"})
                print("PAPER_RELEASE_NEW", len(batch), "VISIBLE", len(released))
        candidates = released
        new=updated=failed=0
        for d in candidates:
            coin=d.get("coin",""); q=quotes.get(coin+"USDT")
            if not q: continue
            key=d.get("id","")
            data=payload(d,q,now,key in seen)
            if not data or seen.get(key)==data["quote_at"]: continue
            try:
                # Existing opt-in signals topic and stable per-signal Android notification tags.
                ttl_seconds=max(1,min(3600,int((int(data["expires_at_ms"])-now)/1000)))
                import datetime
                messaging.send(messaging.Message(data=data,topic="signals",
                    android=messaging.AndroidConfig(priority="normal" if key in seen else "high",
                        ttl=datetime.timedelta(seconds=ttl_seconds))),app=app)
                if key in seen: updated+=1
                else: new+=1
                seen[key]=data["quote_at"]
            except Exception as e:
                failed+=1
                print("COMPOSITE_ALERT_SEND_ERROR",type(e).__name__)
        if new or updated:
            ref.set({"completed_bar":bar,"id_schema":2,"sent":seen,"updated_at":int(time.time())})
        print("COMPOSITE_ALERTS",json.dumps({"mode":"TEST_ONLY_PAPER","candidates":len(candidates),"new_fcm_accepted":new,"updated_fcm_accepted":updated,"failed":failed,"production_signal_writes":0}))
    finally:
        firebase_admin.delete_app(app)

if __name__=="__main__":
    import sys
    if "--self-test" in sys.argv: self_test()
    else: main()
