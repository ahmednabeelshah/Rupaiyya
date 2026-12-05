"""Closed-hour multi-venue research. No order execution, user trade or live signal writes."""
import json, math, os, time, statistics
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict

VERSION = "composite_shadow_v1"
HOUR = 3600
MAX_AGE = 900
MIN_VENUES = 3
VENUES = {"OKX":"okx","BITGET":"bitget","MEXC":"mexc","GATE":"gate","KUCOIN":"kucoinfutures", "BINANCE":"binanceusdm", "BYBIT":"bybit"}
HORIZONS = (1, 12, 24)
ENTRY_COST = .00045
EXIT_COST = .00165
MAX_COINS = 85

def finite(x):
    try: return math.isfinite(float(x))
    except (TypeError,ValueError): return False

def valid_candles(raw, latest):
    # Candle timestamps represent bar opens; exclude unfinished bars.
    rows={}
    for r in raw:
        if len(r)<6 or not all(finite(x) for x in r[:6]): continue
        t=int(r[0])//1000; o,h,l,c,v=map(float,r[1:6])
        if t%HOUR or t>latest or not (0<l<=o<=h and l<=c<=h and v>=0): continue
        rows[t]=(o,h,l,c,v)
    expected=list(range(latest-63*HOUR,latest+HOUR,HOUR))
    if not all(t in rows for t in expected): return {}
    return {t:rows[t] for t in expected}

def fetch_venue(v, assets, latest):
    import ccxt
    cls=VENUES[v]
    if v=="GATE" and not hasattr(ccxt,cls): cls="gateio"
    ex=getattr(ccxt,cls)({"enableRateLimit":True,"timeout":8000,
                         "options":{"defaultType":"swap","fetchCurrencies":False}})
    try:
        markets=ex.load_markets()
        by_id={str(m.get("id","")).upper():m for m in markets.values()
               if m.get("active") is True and m.get("swap") and m.get("linear") and m.get("settle")=="USDT"}
        result={}; errors=0
        for coin,row in assets.items():
            native=str(row.get("contract_id") or row.get("symbol",""))
            m=by_id.get(native.upper())
            if not m: errors+=1; continue
            try:
                raw=ex.fetch_ohlcv(m["symbol"],"1h",limit=70)
                bars=valid_candles(raw,latest)
                if not bars: errors+=1; continue
                multiplier=float(row.get("price_multiplier",1))
                if not finite(multiplier) or multiplier<=0: errors+=1; continue
                result[coin]={"native":native,"multiplier":multiplier,"bars":bars}
            except Exception as e:
                errors+=1
                message=str(e).lower()
                if "451" in message or "403" in message or "429" in message or "restricted" in message: break
        return v,result,errors
    except Exception as e:
        print(v,"unavailable",type(e).__name__,flush=True)
        return v,{},len(assets)

def consensus(instruments, latest):
    # A fixed set of exact instruments, normalized to per-coin units.
    if len(instruments)<MIN_VENUES: return None
    closes={v:x["bars"][latest][3]/x["multiplier"] for v,x in instruments.items()}
    mid=statistics.median(closes.values())
    good={v:x for v,x in instruments.items() if abs(closes[v]/mid-1)<=.02}
    if len(good)<MIN_VENUES: return None
    returns={}; scores={}
    for v,x in good.items():
        bars=x["bars"]; ts=sorted(bars)[-25:]
        tr=[max(bars[b][1]-bars[b][2],abs(bars[b][1]-bars[a][3]),abs(bars[b][2]-bars[a][3])) for a,b in zip(ts[:-1],ts[1:])]
        atr=statistics.mean(tr)
        close=bars[latest][3]; old=bars[latest-12*HOUR][3]
        returns[v]=close/old-1
        scores[v]=(close-old)/atr if atr>0 else 0.0
    score=statistics.median(scores.values())
    side="LONG" if score>=1.5 else "SHORT" if score<=-1.5 else "NONE"
    votes=sum((x>0 if side=="LONG" else x<0 if side=="SHORT" else False) for x in scores.values())
    if side!="NONE" and votes<math.ceil(.8*len(scores)): side="NONE"
    return {"reference_price":statistics.median(closes[v] for v in good),"score":score,
            "candidate_side":side,"venue_count":len(good),"votes":votes,
            "venue_scores":scores,"venue_returns_12h":returns,
            "venues":{v:{"native":x["native"],"multiplier":x["multiplier"],
                        "close":x["bars"][latest][3]} for v,x in good.items()},
            "execution":"NO_EXECUTION","status":"PAPER_UNVALIDATED"}

def label(venue, decision, current, horizon):
    # Decision at signal bar close. First possible entry is next bar open.
    old=int(decision["signal_bar_open"])
    first=old+HOUR; last=old+horizon*HOUR
    expected=list(range(first,last+HOUR,HOUR))
    bars=current["bars"]
    if not all(t in bars for t in expected): return None
    previous=decision.get("venues",{}).get(venue)
    if not previous or previous["native"]!=current["native"] or previous["multiplier"]!=current["multiplier"]: return None
    entry=bars[first][0]; exit=bars[last][3]
    cost=ENTRY_COST+EXIT_COST*exit/entry
    move=exit/entry-1
    return {"entry_open":entry,"exit_close":exit,"net_long_return":move-cost,
            "net_short_return":-move-cost,"native":current["native"],
            "entry_bar_open":first,"exit_bar_open":last,"horizon_hours":horizon,
            "funding_included":False,"fill_assumption":"NEXT_OPEN_TO_HORIZON_CLOSE",
            "status":"PAPER_COUNTERFACTUAL_ONLY"}

def self_test():
    latest=64*HOUR
    raw=[[i*HOUR*1000,100+i,101+i,99+i,100+i,1] for i in range(1,65)]
    bars=valid_candles(raw+[[65*HOUR*1000,200,201,199,200,1]],latest)
    assert len(bars)==64 and max(bars)==latest
    assert valid_candles(raw[:-1],latest)=={}
    x={"native":"BTCUSDT","multiplier":1.,"bars":bars}
    y={"native":"BTC_USDT","multiplier":1.,"bars":bars}
    z={"native":"BTC-USDT-SWAP","multiplier":1.,"bars":bars}
    assert consensus({"A":x,"B":y},latest) is None
    d=consensus({"A":x,"B":y,"C":z},latest)
    assert d["candidate_side"]=="LONG" and d["venue_count"]==3
    decision={"signal_bar_open":latest-12*HOUR,"venues":{"A":{"native":"BTCUSDT","multiplier":1.}}}
    assert label("A",decision,x,12)["entry_bar_open"]==latest-11*HOUR
    assert label("B",decision,x,12) is None
    print("SELF_TEST_PASS",flush=True)

def publish_app_paper_feed(db, latest, records=None):
    """Separate read-only app feed of experimental candidates, never production signals."""
    now=int(time.time())
    if now>=latest+2*HOUR: raise RuntimeError("Paper feed closed hour expired")
    if records is None:
        from google.cloud.firestore_v1.base_query import FieldFilter
        docs=db.collection("paper_composite_decisions").where(filter=FieldFilter("signal_bar_open","==",latest)).stream()
        records={d["coin"]:d for snap in docs if (d:=snap.to_dict()).get("version")==VERSION and d.get("mode")=="PAPER_RESEARCH"}
    rows=[]
    for coin,d in sorted(records.items()):
        side=d.get("candidate_side")
        if side not in ("LONG","SHORT"):continue
        if d.get("mode")!="PAPER_RESEARCH" or d.get("status")!="PAPER_UNVALIDATED" or d.get("signal_bar_open")!=latest:raise RuntimeError("Invalid decision provenance")
        if d.get("venue_count",0)<MIN_VENUES or len(d.get("venues",{}))<MIN_VENUES:raise RuntimeError("Candidate quorum failed")
        if not finite(d.get("reference_price")) or d["reference_price"]<=0 or not finite(d.get("score")):raise RuntimeError("Invalid candidate price/score")
        rows.append({"id":f"{VERSION}_{latest}_{coin}","coin":coin,"pair":f"{coin}/USDT","market_type":"FUTURES","candidate_side":side,"reference_price":d["reference_price"],"score":d["score"],"venue_count":d["venue_count"],"venues":sorted(d["venues"]),"signal_bar_open":latest,"decision_at":latest+HOUR,"expires_at":latest+2*HOUR,"mode":"PAPER_RESEARCH","status":"PAPER_UNVALIDATED","eligible":False,"execution_allowed":False,"source":"MULTI_EXCHANGE_COMPOSITE"})
    payload={"schema_version":1,"mode":"PAPER_RESEARCH","status":"PAPER_UNVALIDATED","execution_allowed":False,"updated_at":now,"completed_bar":latest,"expires_at":latest+2*HOUR,"candidate_count":len(rows),"covered_coins":len(records),"candidates":rows}
    # Existing public app_state single-document schema; page large future universes.
    raw=json.dumps(payload,separators=(",",":"),allow_nan=False)
    if len(raw.encode())>600000:
        page_ids=[]
        for first in range(0,len(rows),500):
            page_id=f"composite_paper_signals_{latest}_{first//500}"
            page={"mode":"PAPER_RESEARCH","completed_bar":latest,"candidates":rows[first:first+500]}
            page_raw=json.dumps(page,separators=(",",":"),allow_nan=False)
            if len(page_raw.encode())>800000:raise RuntimeError("Paper page too large")
            db.collection("app_state").document(page_id).set({"json":page_raw,"updated_at":now,"completed_bar":latest})
            page_ids.append(page_id)
        payload["candidates"]=[];payload["page_ids"]=page_ids
        raw=json.dumps(payload,separators=(",",":"),allow_nan=False)
    db.collection("app_state").document("composite_paper_staging").set({"json":raw,"updated_at":now,"completed_bar":latest,"candidate_count":len(rows),"mode":"PAPER_RESEARCH"})
    print("APP_PAPER_FEED",json.dumps({"candidates":len(rows),"bar":latest,"mode":"PAPER_RESEARCH","production_writes":0}),flush=True)
    return payload

def main():
    self_test()
    import firebase_admin
    from firebase_admin import credentials,firestore
    app=firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ["FIREBASE_SA_JSON"])))
    db=firestore.client(app=app)
    now=int(time.time()); latest=(now//HOUR-1)*HOUR
    health=db.collection("app_state").document("composite_scanner_health")
    prior=health.get().to_dict() or {}
    if prior.get("completed_bar")==latest and prior.get("status")=="PAPER_READY" and prior.get("release_schema")==1:
        print("Already completed closed hour",latest,flush=True); return
    cat=db.collection("app_state").document("catalogue").get().to_dict() or {}
    if not 0<=now-float(cat.get("updated_at",0))<=MAX_AGE:
        health.set({"status":"STALE_CATALOGUE","last_attempt_at":now,"version":VERSION},merge=True)
        raise RuntimeError("Catalogue unavailable or stale")
    data=json.loads(cat["json"])
    if data.get("fresh") is not True:
        health.set({"status":"STALE_CATALOGUE","last_attempt_at":now,"version":VERSION},merge=True)
        raise RuntimeError("Market catalogue marked stale")
    assets=defaultdict(dict); eligible={}
    for row in data.get("markets",[]):
        v=row.get("exchange"); coin=row.get("canonical_asset")
        if v not in VENUES or not coin or row.get("market_type")!="FUTURES" or row.get("active") is not True or row.get("quote")!="USDT": continue
        if data.get("exchange_status",{}).get(v,{}).get("futures")!="OK": continue
        if not finite(row.get("quote_received_at")) or not 0<=now-float(row["quote_received_at"])/1000<=MAX_AGE: continue
        old=eligible.setdefault(coin,{}).get(v)
        if old is None or float(row.get("volume_24h") or 0)>float(old.get("volume_24h") or 0): eligible[coin][v]=row
    coins=[c for c in sorted(eligible) if len(eligible[c])>=MIN_VENUES]
    active_venues = sorted({v for c in coins for v in eligible[c]})
    print("VERIFIED_VENUES", json.dumps(active_venues), flush=True)
    for c in coins:
        for v,r in eligible[c].items(): assets[v][c]=r
    if not coins: raise RuntimeError("No coins with three verified venues")
    with ThreadPoolExecutor(max_workers=5) as pool:
        results=list(pool.map(lambda item:fetch_venue(item[0],item[1],latest),assets.items()))
    instruments=defaultdict(dict); counts={}
    for v,rows,errors in results:
        counts[v]={"valid_coins":len(rows),"errors":errors}
        for coin,x in rows.items(): instruments[coin][v]=x
    records={}
    for coin,rows in instruments.items():
        d=consensus(rows,latest)
        if d:
            d.update({"coin":coin,"signal_bar_open":latest,"decision_at":latest+HOUR,
                      "version":VERSION,"mode":"PAPER_RESEARCH","observed_at":now})
            records[coin]=d
    if len(records)<max(1,math.ceil(len(coins)*.6)):
        health.set({"status":"INSUFFICIENT_COVERAGE","last_attempt_at":now,"eligible_coins":len(coins),
                    "covered_coins":len(records),"venue_counts":counts,"version":VERSION},merge=True)
        raise RuntimeError("Insufficient verified composite coverage")
    decisions=db.collection("paper_composite_decisions")
    outcomes=db.collection("paper_composite_outcome_batches")
    labels=[]
    writes=[]
    for coin,d in records.items():
        writes.append((decisions.document(f"{VERSION}_{latest}_{coin}"),d))
    refs=[decisions.document(f"{VERSION}_{latest-h*HOUR}_{coin}") for coin in instruments for h in HORIZONS]
    label_count=0
    for snap in db.get_all(refs):
        if not snap.exists: continue
        d=snap.to_dict(); coin=d["coin"]; horizon=(latest-int(d["signal_bar_open"]))//HOUR
        if horizon not in HORIZONS: continue
        for v,x in instruments.get(coin,{}).items():
            value=label(v,d,x,horizon)
            if value is None: continue
            value.update({"coin":coin,"venue":v,"decision_id":snap.id,"version":VERSION,
                          "candidate_side":d["candidate_side"],"mode":"PAPER_RESEARCH"})
            labels.append({"id":f"{snap.id}_{v}_{horizon}h",**value}); label_count+=1
    # Preserve every venue-level outcome in bounded JSON shards; legacy documents remain.
    labels.sort(key=lambda x:x["id"])
    shards=[]; chunk=[]; size=2
    for row in labels:
        encoded=json.dumps(row,allow_nan=False,separators=(",",":"))
        length=len(encoded.encode("utf-8"))+1
        if chunk and size+length>400000:
            shards.append(chunk); chunk=[]; size=2
        chunk.append(row); size+=length
    if chunk: shards.append(chunk)
    for i,chunk in enumerate(shards):
        writes.append((outcomes.document(f"{VERSION}_{latest}_{i}"),
                       {"version":VERSION,"closed_bar":latest,"part":i,"parts":len(shards),
                        "count":len(chunk),"json":json.dumps(chunk,allow_nan=False,separators=(",",":"))}))
    # Deterministic IDs; repeated run does not create duplicate observations.
    for offset in range(0,len(writes),350):
        b=db.batch()
        for ref,value in writes[offset:offset+350]: b.set(ref,value)
        b.commit()
    summary={"release_schema":1,"status":"PAPER_READY","version":VERSION,"completed_bar":latest,"last_attempt_at":now,
             "updated_at":int(time.time()),"covered_coins":len(records),"eligible_coins":len(coins),
             "candidate_count":sum(d["candidate_side"]!="NONE" for d in records.values()),
             "outcome_labels":label_count,"outcome_shards":len(shards),"outcome_collection":"paper_composite_outcome_batches","venue_counts":counts,"live_deployments":0}
    publish_app_paper_feed(db,latest,records)
    health.set(summary,merge=True)
    print("FINAL",json.dumps(summary),flush=True)

if __name__=="__main__":
    import sys
    if "--self-test" in sys.argv: self_test()
    else: main()
