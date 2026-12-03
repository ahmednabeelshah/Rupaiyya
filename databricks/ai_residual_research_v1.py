# Databricks notebook source
"""Independent research-only BTC residual dislocation screen, fixed development window."""
import numpy as np
import pandas as pd
import json, hashlib, re, csv, io, zipfile
from pathlib import Path
from pyspark.sql import functions as F

ROOT=Path("/Volumes/workspace/default/rupaiyya/ai_residual_v1")
ROOT.mkdir(parents=True,exist_ok=True)
CACHE=ROOT.parent/"independent_futures_v1"/"archive_cache"
TABLE="workspace.default.rupaiyya_hourly_candles"
START=pd.Timestamp("2021-01-01",tz="UTC")
CUT=pd.Timestamp("2024-01-01",tz="UTC")
END=pd.Timestamp("2026-01-01",tz="UTC")
IDX=pd.date_range(START,END,freq="h",inclusive="left")
H=3600000
FIELDS=["open","high","low","close","volume"]
dbutils.widgets.text("experiment_source_sha256","")
SOURCE=dbutils.widgets.get("experiment_source_sha256")
assert re.fullmatch(r"[0-9a-f]{64}",SOURCE)
def finish(report):
    dbutils.notebook.exit(json.dumps(dict(report,research_only=True),allow_nan=False))
def load_pilot():
    frames={}
    receipts=[]
    for sym in ("BTCUSDT","ETHUSDT","SOLUSDT"):
        parts=[]
        for p in sorted(CACHE.glob(sym+"-1h-????-??.zip")):
            month=p.stem[-7:]
            if not "2021-01"<=month<"2026-01": continue
            raw=p.read_bytes()
            digest=hashlib.sha256(raw).hexdigest()
            assert digest==(CACHE/(p.name+".sha256")).read_text().strip()
            receipts.append((p.name,digest))
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                with z.open(p.stem+".csv") as f:
                    for line in csv.reader(io.TextIOWrapper(f)):
                        if line[0] in ("open_time","open time"): continue
                        parts.append([int(line[0])]+list(map(float,line[1:6])))
        if parts:
            frames[sym]=pd.DataFrame(parts,columns=["ts_ms"]+FIELDS)
    return frames,hashlib.sha256(json.dumps(receipts).encode()).hexdigest()
def clean(df):
    assert not df.ts_ms.duplicated().any()
    assert (df.ts_ms%H==0).all()
    a=df[FIELDS].to_numpy(dtype=np.float64)
    assert np.isfinite(a).all()
    o,h,l,c,v=a.T
    assert ((l>0)&(l<=np.minimum(o,c))&(h>=np.maximum(o,c))&(v>=0)).all()
    return df.set_index(pd.to_datetime(df.ts_ms,unit="ms",utc=True))[FIELDS].reindex(IDX)
def eligible(x):
    return all(x.loc[lo:hi-pd.Timedelta(hours=1),"close"].notna().mean()>=.8
               for lo,hi in ((START,CUT),(CUT,END)))
# Freeze a broad campaign only once adequate history exists; otherwise run an explicitly limited pilot.
def broad():
    if not spark.catalog.tableExists(TABLE): return None
    version=int(spark.sql("DESCRIBE HISTORY "+TABLE).select("version").first()[0])
    rows=spark.read.format("delta").option("versionAsOf",version).table(TABLE).where(
        F.col("market_id").rlike(r"^binance\|usd_m\|[A-Z0-9]+USDT$") &
        (F.col("ts_ms")>=int(START.timestamp()*1000)) & (F.col("ts_ms")<int(END.timestamp()*1000)))
    cut=int(CUT.timestamp()*1000)
    quality=rows.groupBy("market_id").agg(F.countDistinct(F.when(F.col("ts_ms")<cut,F.col("ts_ms"))).alias("a"),
        F.countDistinct(F.when(F.col("ts_ms")>=cut,F.col("ts_ms"))).alias("b"))
    ids=[r.market_id for r in quality.where((F.col("a")>=.8*len(IDX[IDX<CUT])) &
         (F.col("b")>=.8*len(IDX[IDX>=CUT]))).collect()]
    if len(ids)<11 or "binance|usd_m|BTCUSDT" not in ids: return None
    frames={}
    for market in sorted(ids):
        frames[market.rsplit("|",1)[-1]]=rows.where(F.col("market_id")==market).select("ts_ms",*FIELDS).toPandas()
    return frames,"delta:"+str(version)
done=ROOT/"broad_campaign.json"
if done.exists():
    saved=json.loads(done.read_text())
    if saved["source"]==SOURCE: finish(saved)
full=broad()
raw,snapshot=full if full else load_pilot()
scope="BROAD" if full else "PILOT"
fingerprint=hashlib.sha256(json.dumps([SOURCE,scope,snapshot,str(START),str(CUT),str(END)]).encode()).hexdigest()
checkpoint=ROOT/(fingerprint+".json")
if checkpoint.exists(): finish(json.loads(checkpoint.read_text()))
if "BTCUSDT" not in raw: finish({"status":"DATA_UNAVAILABLE","scope":scope})
frames={k:clean(v) for k,v in raw.items()}
frames={k:v for k,v in frames.items() if eligible(v)}
if "BTCUSDT" not in frames or len(frames)<2: finish({"status":"INSUFFICIENT_HISTORY","scope":scope})
btc=np.log(frames["BTCUSDT"].close).diff()
# Prior-hour-only estimates; shock at t uses closed information. Next-open execution.
rules=[(window,z,hold,fade) for window in (72,168) for z in (2.,3.) for hold in (3,6) for fade in (True,False)]
trades={r:[] for r in rules}
for sym,df in frames.items():
    if sym=="BTCUSDT": continue
    ret=np.log(df.close).diff()
    for window in (72,168):
        beta=ret.rolling(window,min_periods=window).cov(btc).shift(1)/btc.rolling(window,min_periods=window).var().shift(1)
        residual=ret-beta*btc
        z=(residual-residual.rolling(window).mean().shift(1))/residual.rolling(window).std(ddof=0).shift(1)
        zz=z.to_numpy()
        op=df.open.to_numpy(); cl=df.close.to_numpy()
        for rule in rules:
            w,threshold,hold,fade=rule
            if w!=window: continue
            last=-1
            for i in np.flatnonzero(np.isfinite(zz)&(np.abs(zz)>=threshold)):
                j=i+hold
                if i<=last or j>=len(IDX): continue
                if (IDX[i]<CUT)!=(IDX[j]<CUT): continue
                if not np.isfinite(op[i+1:j+1]).all() or not np.isfinite(cl[i+1:j+1]).all(): continue
                side=(1 if zz[i]>0 else -1)*(-1 if fade else 1)
                gross=side*(cl[j]/op[i+1]-1)
                trades[rule].append((sym,IDX[j].floor("D"),gross,"IS" if IDX[i]<CUT else "VAL"))
                last=j
def metrics(rows,lo,hi):
    days=pd.date_range(lo,hi,freq="D",inclusive="left")
    if not rows: return dict(trades=0,markets=0,pf=None,lcb=None,mean=None)
    d=pd.DataFrame(rows,columns=["market","day","gross","split"])
    d["net"]=d.gross-.0042
    gain=d.net.clip(lower=0).sum(); loss=-d.net.clip(upper=0).sum()
    daily=d.assign(g=d.net.clip(lower=0),l=-d.net.clip(upper=0)).groupby("day")[["g","l"]].sum().reindex(days,fill_value=0).to_numpy()
    rng=np.random.default_rng(20261204)
    n=len(daily); block=7; k=int(np.ceil(n/block))
    starts=rng.integers(0,n,size=(1000,k))
    indexes=(starts[:,:,None]+np.arange(block))%n
    sums=daily[indexes.reshape(1000,-1)[:,:n]].sum(axis=1)
    ratios=np.divide(sums[:,0],sums[:,1],out=np.full(1000,np.inf),where=sums[:,1]>0)
    lcb=float(np.quantile(ratios,.025))
    return dict(trades=len(d),markets=d.market.nunique(),pf=float(gain/loss) if loss>0 else None,lcb=lcb if np.isfinite(lcb) else None,mean=float(d.net.mean()))
results=[]; candidates=[]
for rule,rows in trades.items():
    a=metrics([x for x in rows if x[3]=="IS"],START,CUT)
    b=metrics([x for x in rows if x[3]=="VAL"],CUT,END)
    record=dict(rule=list(rule),is_metrics=a,val_metrics=b)
    results.append(record)
    if scope=="BROAD" and all(m["trades"]>=100 and m["markets"]>=10 and (m["pf"] or 0)>1.35 and (m["lcb"] or 0)>1 and (m["mean"] or 0)>0 for m in (a,b)):
        candidates.append(record)
report=dict(status="BATCH_COMPLETE",scope=scope,source=SOURCE,snapshot=snapshot,fingerprint=fingerprint,
            snapshot_markets=len(frames),snapshot_rows=sum(int(x.close.notna().sum()) for x in frames.values()),
            rules_tested=len(rules),development_candidates=candidates,results=results,
            limitations="Development only; fixed chronological splits, 42bp cost stress, no funding, portfolio DD or fresh forward test. Pilot cannot pass breadth.")
payload=json.dumps(dict(report,research_only=True),allow_nan=False)
assert dbutils.fs.put(str(checkpoint),payload,False)
assert checkpoint.read_text()==payload
if scope=="BROAD":
    assert dbutils.fs.put(str(done),payload,True)
finish(report)
