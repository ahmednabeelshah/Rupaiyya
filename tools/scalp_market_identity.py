"""Read-only market identity check. No keys, orders, signal publishing or substitute venues."""
import collections
import hashlib
import json
import time
from concurrent.futures import ThreadPoolExecutor
import ccxt

COHORT_HASH="0ca7a041633af1d2be21147b09bf570a42645d095b68149f1c64e8e918da0ebd"
VENUES={("binance","spot"):"binance",("binance","perpetual"):"binanceusdm",
        ("gate","spot"):"gateio",("kucoin","spot"):"kucoin"}


def check_group(item):
    (venue,kind), ids = item
    result=[]
    try:
        cls=VENUES[(venue,kind)]
        ex=getattr(ccxt,cls)({"enableRateLimit":True,"timeout":12000,
                            "options":{"defaultType":"spot" if kind=="spot" else "swap"}})
        markets=ex.load_markets()
    except Exception as exc:
        return [{"venue":venue,"kind":kind,"native_id":i,"status":"VENUE_UNAVAILABLE","error_type":type(exc).__name__} for i in ids]
    for native in sorted(ids):
        matches=[m for m in markets.values() if m.get("id")==native and
                 (m.get("spot") is True if kind=="spot" else m.get("swap") is True and m.get("linear") is True)]
        if len(matches)!=1:
            result.append({"venue":venue,"kind":kind,"native_id":native,"status":"MISSING_OR_AMBIGUOUS","matches":len(matches)})
            continue
        m=matches[0]
        result.append({"venue":venue,"kind":kind,"native_id":native,
                       "status":"ACTIVE_IDENTITY" if m.get("active") is True else "INACTIVE_OR_UNKNOWN",
                       "symbol":m.get("symbol"),"base":m.get("base"),"quote":m.get("quote"),
                       "settle":m.get("settle"),"contract_size":m.get("contractSize")})
    return result


def main():
    with open("scalp_research_cohort.json") as f:
        data=json.load(f)
    cohort=data["cohort"]
    sha=hashlib.sha256(json.dumps(cohort,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    if sha!=COHORT_HASH or data["deployment_authorized"] is not False:
        raise RuntimeError("Cohort drift")
    groups=collections.defaultdict(set)
    for c in cohort:
        tf,venue,kind=c["tag"].split("_",2)
        if tf!="5m" or (venue,kind) not in VENUES:
            raise RuntimeError("Unexpected market")
        groups[venue,kind].add(c["native_id"])
    with ThreadPoolExecutor(max_workers=3) as pool:
        rows=[r for rr in pool.map(check_group, sorted(groups.items())) for r in rr]
    idx={(r["venue"],r["kind"],r["native_id"]):r for r in rows}
    counts=collections.Counter()
    for c in cohort:
        _,venue,kind=c["tag"].split("_",2)
        counts[idx[venue,kind,c["native_id"]]["status"]]+=1
    result={"observed_at_ms":int(time.time()*1000),"cohort_sha256":sha,"candidate_status":dict(counts),
            "markets":rows,"deployment_authorized":False,
            "limitations":["Active metadata is not liquidity or fill verification","No substitution across venues or market types",
                           "Unreachable venues remain unknown, not inactive","No production change"]}
    with open("scalp_market_identity.json","w") as f:
        json.dump(result,f,sort_keys=True,indent=2,allow_nan=False)
    print("MARKET_IDENTITY_RESULT",json.dumps(result,sort_keys=True,allow_nan=False),flush=True)
    print("FROZEN_COHORT",json.dumps(cohort,sort_keys=True,allow_nan=False),flush=True)


if __name__=="__main__":
    main()
