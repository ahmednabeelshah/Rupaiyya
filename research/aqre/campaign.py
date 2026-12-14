"""Bounded reference campaigns: preregister, development lock, one sealed holdout.
No provider, broker, network, or production access. Data entitlement must be
verified outside this local reference runner; no result grants promotion.
"""
import argparse
import csv
import hashlib
import io
import json
import re
from pathlib import Path
from .engine import digest,hypotheses,walk_forward,evaluate_holdout,validate,MAX_ROWS
from .ledger import Ledger

HEX=re.compile(r"^[a-f0-9]{64}$")
SERIES=re.compile(r"^[A-Za-z0-9_.:|/-]{1,160}$")
MAX_BYTES=32*1024*1024
FIELDS={"version","series","data_version","source_commit","scope","step","base_bps","stress_bps","dev","holdout"}
def preflight(m):
    if set(m)!=FIELDS or m["version"]!="aqre-campaign-v1" or not SERIES.fullmatch(m["series"]) or not HEX.fullmatch(m["data_version"]) or not re.fullmatch(r"[a-f0-9]{40}",m["source_commit"]):
        raise ValueError("invalid campaign identity")
    if m["scope"] not in ("SYNTHETIC_FIXTURE","REVIEWED_HISTORICAL_REFERENCE") or type(m["step"]) is not int or m["step"]<=0 or not 0<m["base_bps"]<m["stress_bps"]<=500:
        raise ValueError("invalid scope or cost policy")
    for k in ("dev","holdout"):
        p=m[k]
        if set(p)!={"sha256","rows","start","end"} or not HEX.fullmatch(p["sha256"]) or not all(type(p[x]) is int for x in ("rows","start","end")) or not 80<=p["rows"]<=MAX_ROWS or p["start"]<0 or p["end"]!=p["start"]+(p["rows"]-1)*m["step"]:
            raise ValueError("invalid sealed partition")
    if m["holdout"]["start"]<=m["dev"]["end"]+6*m["step"]:
        raise ValueError("insufficient embargo")
    if m["dev"]["sha256"]==m["holdout"]["sha256"]:
        raise ValueError("identical partitions")
    return digest({"manifest":m,"trial_ids":[s["id"] for s in hypotheses()]})
def read_partition(path,p,step):
    with Path(path).open("rb") as f:raw=f.read(MAX_BYTES+1)
    if len(raw)>MAX_BYTES or hashlib.sha256(raw).hexdigest()!=p["sha256"]:
        raise ValueError("sealed partition hash mismatch")
    csvr=csv.reader(io.StringIO(raw.decode("utf-8"),newline=""))
    if next(csvr,None)!=["ts_ms","open","high","low","close","volume"]:
        raise ValueError("unexpected columns")
    rows=[]
    for r in csvr:
        if len(r)!=6 or len(rows)>=MAX_ROWS:raise ValueError("invalid row count")
        rows.append((int(r[0]),*(float(x) for x in r[1:])))
    validate(rows,step)
    if len(rows)!=p["rows"] or rows[0][0]!=p["start"] or rows[-1][0]!=p["end"]:
        raise ValueError("partition coverage mismatch")
    return rows
def develop(ledger,m,dev_path):
    cid=preflight(m);ledger.put("campaign",cid,m)
    old=ledger.get("development",cid)
    if old:return old
    dev=read_partition(dev_path,m["dev"],m["step"])
    lock=walk_forward(dev,m["step"],m["base_bps"],m["stress_bps"])
    for record in lock["records"]:
        ledger.put("trial",digest([cid,record["id"]]),record)
    result={"campaign_id":cid,"status":"LOCKED" if lock["locked_candidate"] else "DEVELOPMENT_REJECTED","scope":m["scope"],"lock":lock,"promotion_authorized":False}
    ledger.put("development",cid,result)
    return result
def holdout(ledger,m,dev_path,holdout_path):
    cid=preflight(m)
    if ledger.get("campaign",cid)!=m:raise ValueError("preregistered campaign required")
    dev_receipt=ledger.get("development",cid)
    if not dev_receipt:raise ValueError("development receipt required")
    old=ledger.get("holdout_result",cid)
    if old:return old
    if dev_receipt["status"]!="LOCKED":
        return {"campaign_id":cid,"status":"DEVELOPMENT_REJECTED","promotion_authorized":False}
    # A bad or missing sealed file after reservation consumes the interval:
    # operator review, never retry on the same historical outcome.
    dev=read_partition(dev_path,m["dev"],m["step"])
    ledger.reserve_interval(m["series"],m["holdout"]["start"],m["holdout"]["end"],cid)
    ledger.put("holdout_attempt",cid,{"partition":m["holdout"],"lock_digest":digest(dev_receipt)})
    test=read_partition(holdout_path,m["holdout"],m["step"])
    result={"campaign_id":cid,"scope":m["scope"],**evaluate_holdout(dev_receipt["lock"],dev,test)}
    # Synthetic fixtures and historical reference data cannot enter paper
    # trading; an independent policy review is always required.
    result["requires_independent_review"]=True
    ledger.put("holdout_result",cid,result)
    return result
def main():
    p=argparse.ArgumentParser()
    p.add_argument("phase",choices=["develop","holdout"])
    p.add_argument("--manifest",type=Path,required=True);p.add_argument("--ledger",type=Path,required=True)
    p.add_argument("--dev",type=Path,required=True);p.add_argument("--holdout",type=Path)
    a=p.parse_args();m=json.loads(a.manifest.read_text());l=Ledger(a.ledger)
    try:
        if a.phase=="develop":r=develop(l,m,a.dev)
        else:
            if a.holdout is None:raise ValueError("sealed holdout path required")
            r=holdout(l,m,a.dev,a.holdout)
        print("AQRE_CAMPAIGN_REPORT",json.dumps({"campaign_id":r["campaign_id"],"status":r["status"],"scope":r.get("scope"),"promotion_authorized":False}))
    finally:l.close()
if __name__=="__main__":main()
