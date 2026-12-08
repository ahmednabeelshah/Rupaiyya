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


def main():
    client=Client("SECONDARY")
    out={}
    for path in FILES:
        # Exact allowlist; no user-supplied paths, no writes, no jobs API.
        print("AUDIT_READING", path, flush=True)
        raw=client.call("files",VOLUME+"/exports/"+path,method="GET",limit=LIMIT)
        data=json.loads(raw)
        out[path]={"sha256":digest(raw),"bytes":len(raw),**summary(data)}
    print("CANDIDATE_AUDIT_RESULT",json.dumps({"status":"READ_ONLY_AUDIT","deployment_authorized":False,
        "artifacts":out},sort_keys=True,allow_nan=False),flush=True)


if __name__=="__main__":
    main()
