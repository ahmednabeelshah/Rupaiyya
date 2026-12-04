# Databricks notebook source
"""Research-only liquidity sweep and reclaim pilot on checksum-verified hourly archives."""
import numpy as np
import pandas as pd
import json, hashlib, csv, io, zipfile
from pathlib import Path

ROOT=Path("/Volumes/workspace/default/rupaiyya/ai_sweep_reclaim_v1")
ROOT.mkdir(parents=True,exist_ok=True)
CACHE=ROOT.parent/"independent_futures_v1"/"archive_cache"
START=pd.Timestamp("2021-01-01",tz="UTC")
CUT=pd.Timestamp("2024-01-01",tz="UTC")
END=pd.Timestamp("2026-01-01",tz="UTC")
IDX=pd.date_range(START,END,freq="h",inclusive="left")
H=3600000
FIELDS=["open","high","low","close","volume"]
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

# Hypothesis: a 24-hour low break that closes back above that level
# and in the upper quarter of the candle has better follow-through
# than an unfiltered low break. Enter next open and exit six bars later.
dbutils.widgets.text("experiment_source_sha256", "")
source = dbutils.widgets.get("experiment_source_sha256")
raw, snapshot = load_pilot()
checkpoint = ROOT / (hashlib.sha256(f"{source}:{snapshot}".encode()).hexdigest() + ".json")
if source and checkpoint.is_file():
    finish(dict(json.loads(checkpoint.read_text()), checkpoint_replay=True))
frames = {symbol: clean(frame) for symbol, frame in raw.items()}
frames = {symbol: frame for symbol, frame in frames.items() if eligible(frame)}
if not frames:
    finish({"status": "INSUFFICIENT_HISTORY", "scope": "PILOT"})
end_index = int(IDX.searchsorted(CUT))
cost = .0042
hold = 6
variants = {"unfiltered_low_break": [], "reclaim_upper_quarter": []}
for symbol, frame in frames.items():
    prior_low = frame.low.shift(1).rolling(24, min_periods=24).min()
    sweep = frame.low < prior_low
    reclaim = sweep & (frame.close > prior_low) & (frame.close >= frame.low + .75 * (frame.high - frame.low))
    complete_future = frame.close.notna().rolling(hold + 1).sum().shift(-hold).eq(hold + 1)
    for name, signal in zip(variants, (sweep, reclaim)):
        for split, (lo, hi) in {"IS": (0, end_index), "VALIDATION": (end_index, len(frame))}.items():
            next_signal = lo
            for idx in np.flatnonzero((signal & complete_future).to_numpy()):
                if idx < next_signal or idx >= hi - hold:
                    continue
                entry, exit_price = frame.open.iat[idx + 1], frame.close.iat[idx + hold]
                if not np.isfinite(entry) or not np.isfinite(exit_price):
                    continue
                variants[name].append((split, symbol, float(exit_price / entry - 1 - cost)))
                next_signal = idx + hold

def metrics(rows):
    values = np.array([item[2] for item in rows], dtype=np.float64)
    if not len(values):
        return {"trades": 0, "markets": 0, "profit_factor": None, "mean_net": None, "win_rate": None}
    losses = -values[values < 0].sum()
    return {"trades": len(values), "markets": len({item[1] for item in rows}),
            "profit_factor": float(values[values > 0].sum() / losses) if losses else None,
            "mean_net": float(values.mean()), "win_rate": float((values > 0).mean())}

results = {name: {split: metrics([row for row in rows if row[0] == split])
                  for split in ("IS", "VALIDATION")} for name, rows in variants.items()}
report = {"status": "BATCH_COMPLETE", "scope": "PILOT", "snapshot": snapshot,
        "snapshot_rows": sum(int(frame.close.notna().sum()) for frame in frames.values()),
        "snapshot_markets": len(frames), "rules_tested": len(variants), "development_candidates": [],
        "round_trip_cost": cost, "results": results}
if source:
    dbutils.fs.put(str(checkpoint), json.dumps(report, allow_nan=False), False)
finish(report)
