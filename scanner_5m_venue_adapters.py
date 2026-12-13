"""Venue-native 5m coverage diagnostics. Never publishes trading signals.

OKX and Bitget expose instrument-level directional flow. Other venues and
market types are inventoried but not evaluated until exact flow is available.
No inference from aggregate volume, no alias matching or arbitrary top-N.
"""
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor

import requests
from okx_taker_flow_probe import features, BAR_MS
from scanner_5m import quality_confirmation

VENUES = {"OKX": "okx", "BITGET": "bitget", "GATE": "gateio",
          "KUCOIN": "kucoinfutures", "MEXC": "mexc"}
FLOW_ADAPTERS = {"OKX", "BITGET"}
BUDGET = 150
# Bitget documents one flow request/sec/IP. Never try to bypass its quota.
FLOW_DELAY = {"OKX": 0.25, "BITGET": 1.1}


def inventory(venue, markets):
    out = {}
    for m in markets.values():
        if m.get("active") is not True or m.get("quote") != "USDT":
            continue
        if not (m.get("swap") and m.get("linear") and m.get("settle") == "USDT"):
            continue
        native = m.get("id")
        if not isinstance(native, str) or not native:
            continue
        if native in out:
            raise ValueError("Duplicate native contract")
        out[native] = m["symbol"]
    return out


def discover(venue):
    import ccxt
    cls = VENUES[venue]
    if cls == "gateio" and hasattr(ccxt, "gate"):
        cls = "gate"
    ex = getattr(ccxt, cls)({"enableRateLimit": True, "timeout": 8000,
                           "options": {"defaultType": "swap"}})
    return inventory(venue, ex.load_markets())


def flow_rows(venue, body):
    if venue == "OKX" and body.get("code") == "0":
        return body["data"]
    if venue == "BITGET" and body.get("code") == "00000":
        return [(x["ts"], x["sellVolume"], x["buyVolume"]) for x in body["data"]]
    raise ValueError("Directional flow unavailable")


def closed_prices(venue, body, latest):
    if body.get("code") != ("0" if venue == "OKX" else "00000"):
        raise ValueError("Candle provider error")
    expected = set(range(latest-23*BAR_MS, latest+BAR_MS, BAR_MS))
    rows = {}
    for row in body["data"]:
        ts = int(row[0])
        if ts not in expected:
            continue
        if venue == "OKX" and (len(row) < 9 or row[8] != "1"):
            continue
        o,h,l,c = map(float, row[1:5])
        if ts in rows or not all(math.isfinite(x) for x in (o,h,l,c)) or not 0<l<=min(o,c)<=max(o,c)<=h:
            raise ValueError("Invalid candle")
        rows[ts] = [ts,o,h,l,c]
    if set(rows) != expected:
        raise ValueError("Incomplete closed candles")
    return [rows[t] for t in sorted(rows)]


def get_json(session, url, params):
    r = session.get(url, params=params, timeout=6)
    if r.status_code in (418,429):
        raise RuntimeError("RATE_LIMIT")
    r.raise_for_status()
    return r.json()


def evaluate(venue, session, native, latest, params):
    if venue == "OKX":
        flow = get_json(session, "https://www.okx.com/api/v5/rubik/stat/taker-volume-contract",
                        {"instId":native,"period":"5m","unit":"0"})
    else:
        flow = get_json(session, "https://api.bitget.com/api/v3/market/futures-active-buy-sell",
                        {"symbol":native,"period":"5m"})
    f = features(flow_rows(venue,flow),latest)
    if f["status"] != "SHADOW_INPUT_READY":
        return f
    ratio,z = f["taker_buy_ratio"],f["volume_z"]
    side = ("LONG" if ratio>=params["tbr_long_min"] else
            "SHORT" if ratio<=params["tbr_short_max"] else None)
    if z<params["vol_z_min"] or side is None:
        return {**f,"status":"REJECT_FLOW"}
    if venue == "OKX":
        body=get_json(session,"https://www.okx.com/api/v5/market/candles",
                      {"instId":native,"bar":"5m","limit":30})
    else:
        body=get_json(session,"https://api.bitget.com/api/v3/market/candles",
                      {"category":"USDT-FUTURES","symbol":native,"interval":"5m","limit":30})
    rows=closed_prices(venue,body,latest)
    return {**f,"status":"CANDIDATE_DIAGNOSTIC" if quality_confirmation(rows,side)
            else "REJECT_CONFIRMATION","side":side}


def scan_venue(venue, params, now_ms, previous, paused):
    try:
        markets=discover(venue)
    except Exception as exc:
        return {"status":"INVENTORY_ERROR","error":type(exc).__name__,"eligible":None}
    # All native IDs are retained, including those without a supported adapter.
    ids=sorted(markets)
    # Pause controls use exact native/base-USDT identities only, not fuzzy matching.
    eligible=[k for k in ids if k not in paused and k.replace("-","").replace("SWAP","") not in paused]
    result={"inventory":ids,"eligible":len(eligible),"paused":len(ids)-len(eligible),
            "scanned":0,"candidates":0,"deferred":0,"counts":{}}
    if venue not in FLOW_ADAPTERS:
        return {**result,"status":"INVENTORIED_FLOW_ADAPTER_REQUIRED","unsupported":len(eligible)}
    # Provider latency allowance: one complete bar behind the newest closed bar.
    latest=(now_ms//BAR_MS-2)*BAR_MS
    if not eligible:
        return {**result,"status":"NO_ELIGIBLE_MARKETS"}
    cursor=previous.get("next_native")
    start=next((i for i,k in enumerate(eligible) if k>=cursor),0) if isinstance(cursor,str) else 0
    ordered=eligible[start:]+eligible[:start]
    deadline=time.monotonic()+BUDGET
    attempted=0
    evidence=[]
    with requests.Session() as session:
        for native in ordered:
            if time.monotonic()+15>=deadline:
                break
            started=time.monotonic()
            try:
                row=evaluate(venue,session,native,latest,params)
            except RuntimeError as exc:
                if str(exc)=="RATE_LIMIT":
                    result["rate_limited"]=True
                    break
                row={"status":"ERROR","error":type(exc).__name__}
            except (ValueError,TypeError,KeyError,requests.RequestException) as exc:
                row={"status":"ERROR","error":type(exc).__name__}
            attempted+=1
            state=row["status"]
            result["counts"][state]=result["counts"].get(state,0)+1
            result["scanned"]+=int(state in ("REJECT_FLOW","REJECT_CONFIRMATION","CANDIDATE_DIAGNOSTIC"))
            result["candidates"]+=int(state=="CANDIDATE_DIAGNOSTIC")
            evidence.append({"native_id":native,**row})
            time.sleep(max(0,FLOW_DELAY[venue]-(time.monotonic()-started)))
    result["deferred"]=len(eligible)-attempted
    result["next_native"]=ordered[attempted%len(ordered)]
    result["bar_open_ms"]=latest
    result["status"]="DIAGNOSTIC_PARTIAL" if result["deferred"] else "DIAGNOSTIC_COMPLETE"
    result["evidence"]=evidence
    return result


def main():
    import sbdocs
    from scanner_5m import DEFAULT_PARAMS, _load_paused_symbols, validate_params
    now=int(time.time()*1000)
    params={**DEFAULT_PARAMS,**{k:v for k,v in sbdocs.read("app_state","scalp_5m_params").items()
                              if k!="symbols" and v is not None}}
    validate_params(params)
    paused=_load_paused_symbols()
    prior=sbdocs.read("app_state","scanner_5m_venue_coverage")
    previous=prior.get("venues",{})
    with ThreadPoolExecutor(max_workers=5) as pool:
        results=dict(zip(VENUES,pool.map(lambda venue:scan_venue(
            venue,params,now,previous.get(venue,{}),paused),VENUES)))
    # Store the complete native inventory and current coverage, no live signals.
    for venue,result in results.items():
        evidence=result.pop("evidence",[])
        if evidence:
            sbdocs.write("app_state",f"scanner_5m_venue_diagnostics_{venue.lower()}",
                         {"venue":venue,"mode":"DIAGNOSTIC_ONLY","bar_bucket":now//BAR_MS,"evidence":evidence},False)
    payload={"mode":"DIAGNOSTIC_ONLY","updated_at":int(time.time()),"venues":results}
    sbdocs.write("app_state","scanner_5m_venue_coverage",payload,False)
    print("VENUE_COVERAGE",json.dumps({v:{k:x for k,x in r.items() if k!="inventory"} for v,r in results.items()},allow_nan=False))


if __name__=="__main__":
    main()
