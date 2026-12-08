"""Bounded secondary Databricks Files API GET-only audit. No execution or production promotion."""
import collections
import json
import math
from databricks_research_sync import Client, VOLUME, digest

FILES = (
    "master_research_v3/shortlist.json",
    "engine_batch01_v1/candidate_audit.json",
    "engine_batch04_v1/strategy_registry.json",
)
LIMIT = 64 * 1024 * 1024  # same hard ceiling as the existing research sync client


def rows(x):
    if isinstance(x, list):
        for y in x:
            yield from rows(y)
    elif isinstance(x, dict):
        tag = x.get("tag") or x.get("partition") or x.get("timeframe")
        if isinstance(tag,str) and (tag.startswith(("5m","15m","30m","1h"))):
            yield x, tag
        else:
            for y in x.values():
                if isinstance(y,(list,dict)):
                    yield from rows(y)


def summary(data):
    records=list(rows(data))
    by_tf=collections.Counter(t.split("_")[0] for _,t in records)
    fam=collections.Counter()
    markets=set()
    samples=[]
    for x,t in records:
        if t.split("_")[0] != "5m":
            continue
        config=x.get("config") if isinstance(x.get("config"),dict) else x
        family=config.get("family") or config.get("strategy") or config.get("model")
        if isinstance(family,str) and len(family)<=80:
            fam[family]+=1
        native=x.get("native_id") or x.get("symbol") or x.get("market")
        if isinstance(native,str) and len(native)<=80:
            markets.add((t,native))
        if len(samples)<8:
            item={"tag":t}
            for k in ("native_id","symbol","family","strategy","window","hold","side","diagnostic_pass","adjusted_pass","eligible","status"):
                v=x.get(k,config.get(k))
                if isinstance(v,(str,int,float,bool)) and (not isinstance(v,str) or len(v)<=100):
                    if not isinstance(v,float) or math.isfinite(v):
                        item[k]=v
            samples.append(item)
    root = {"type":type(data).__name__,"size":len(data) if isinstance(data,(dict,list)) else None}
    if isinstance(data,dict):
        root["keys"]=list(data)[:30]
    if records:
        root["record_keys"]=list(records[0][0])[:40]
    elif isinstance(data,list) and data and isinstance(data[0],dict):
        root["first_keys"]=list(data[0])[:40]
    return {"schema":root,"recognized_rows":len(records),"timeframes":dict(by_tf),
            "five_minute_unique_markets":len(markets),"five_minute_families":dict(fam),
            "examples_not_ranked":samples}


def candidate_key(x):
    return tuple(x[k] for k in ("tag", "native_id", "family", "side", "hold"))


def exact_index(data):
    index = {}
    for x in data:
        key = candidate_key(x)
        if key in index:
            raise ValueError("Duplicate candidate identity")
        index[key] = x
    return index


def cohort(shortlist, audit, registry):
    # Historical screen only: freeze a venue/market/setup-specific research cohort.
    # Freshness means the last archived bar is close to the historical cutoff,
    # NOT a live exchange identity verification or independent validation.
    a,b,c = map(exact_index,(shortlist,audit,registry))
    if set(a)!=set(b) or set(a)!=set(c):
        raise ValueError("Candidate identity mismatch across research artifacts")
    cutoff = 1796623200000
    fresh_after = cutoff - 7*86400000
    f = collections.Counter()
    market_types = collections.Counter()
    family = collections.Counter()
    selected = []
    for key in sorted(a):
        tag,native,method,side,hold=key
        if not tag.startswith("5m_"):
            continue
        x,y,z=a[key],b[key],c[key]
        f["total"] += 1
        market_types[tag] += 1
        if z.get("eligible") is True:
            f["registry_eligible"] += 1
        if z.get("independent_verified") is True:
            f["independent_verified"] += 1
        if z.get("identity_verified") is True:
            f["identity_verified"] += 1
        if z.get("cost_verified") is True:
            f["cost_verified"] += 1
        if y.get("conditional_screen") is True:
            f["conditional_screen"] += 1
        last=x.get("last_ms")
        if not isinstance(last,(int,float)) or not math.isfinite(last) or last < fresh_after or last > cutoff:
            f["stale_or_outside_cutoff"] += 1
            continue
        f["archive_recent"] += 1
        net,stress,n=y.get("net"),y.get("stress_net"),y.get("trades")
        if not all(isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v) for v in (net,stress,n)):
            f["unknown_metrics"] += 1
            continue
        if n<30 or net<=0 or stress<=0:
            f["insufficient_or_negative_stress"] += 1
            continue
        f["retrospective_cohort"] += 1
        family[method] += 1
        selected.append({"tag":tag,"native_id":native,"family":method,"side":side,"hold":hold,
                         "last_ms":last,"trades":n,"net_per_trade":round(net/n,8),
                         "stress_per_trade":round(stress/n,8),
                         "scanner_default_market":tag=="5m_binance_perpetual" and native in
                         {"BTCUSDT","ETHUSDT","SOLUSDT","BNBUSDT","XRPUSDT","DOGEUSDT","AVAXUSDT","LINKUSDT","ADAUSDT","SUIUSDT"}})
    selected.sort(key=lambda r:(r["tag"],r["native_id"],r["family"],r["side"],r["hold"]))
    return {"identity_join_count":len(a),"counts":dict(f),"market_types":dict(market_types),
            "cohort_families":dict(family),"default_scanner_matches":sum(r["scanner_default_market"] for r in selected),
            "cohort_sha256":digest(json.dumps(selected,sort_keys=True,separators=(",",":"),allow_nan=False).encode()),
            "cohort":selected,"deployment_authorized":False,
            "limitations":["Historical selection reused","Freshness relative to archived cutoff only",
                           "No verified current market identity, actual costs, or independent holdout",
                           "30-trade minimum and 7-day freshness are provisional audit filters, not promotion criteria"]}


def main():
    client=Client("SECONDARY")
    out={}
    inputs=[]
    for path in FILES:
        # Exact allowlist; no user-supplied paths, no writes, no jobs API.
        print("AUDIT_READING", path, flush=True)
        raw=client.call("files",VOLUME+"/exports/"+path,method="GET",limit=LIMIT)
        data=json.loads(raw)
        inputs.append(data)
        out[path]={"sha256":digest(raw),"bytes":len(raw),**summary(data)}
    result=cohort(*inputs)
    with open("scalp_research_cohort.json","w",encoding="utf-8") as f:
        json.dump(result,f,indent=2,sort_keys=True,allow_nan=False)
    print("COHORT_AUDIT_RESULT",json.dumps({k:v for k,v in result.items() if k!="cohort"},sort_keys=True),flush=True)
    print("CANDIDATE_AUDIT_RESULT",json.dumps({"status":"READ_ONLY_AUDIT","deployment_authorized":False,
        "artifacts":out},sort_keys=True,allow_nan=False),flush=True)


if __name__=="__main__":
    main()
