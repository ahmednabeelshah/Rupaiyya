# Databricks notebook source
"""Read-only audit v2: why the backfill job fails, what the legacy parquet volume holds,
Binance archive size, and measured download throughput. Output goes to a Delta table."""
import json, time, io, zipfile, collections, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from xml.etree import ElementTree
from pyspark.sql import functions as F

out = {}
JOB = 135834287349456

# 1) Recent backfill runs: timing, state message, task error
try:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    res = []
    for r in list(w.jobs.list_runs(job_id=JOB, limit=5)):
        full = w.jobs.get_run(run_id=r.run_id)
        item = {"run": r.run_id, "start": full.start_time, "end": full.end_time,
                "life": str(full.state.life_cycle_state), "result": str(full.state.result_state),
                "msg": (full.state.state_message or "")[:300], "tasks": []}
        for t in full.tasks or []:
            ti = {"run": t.run_id, "life": str(t.state.life_cycle_state) if t.state else None,
                  "msg": ((t.state.state_message or "")[:250]) if t.state else None}
            try:
                o = w.jobs.get_run_output(run_id=t.run_id)
                ti["err"] = (o.error or "")[:300]
                ti["trace"] = (o.error_trace or "")[-600:]
                ti["result"] = str(o.notebook_output.result)[:300] if o.notebook_output else None
            except Exception as e:
                ti["out_err"] = str(e)[:120]
            item["tasks"].append(ti)
        res.append(item)
    out["runs"] = res
    out["job_settings"] = json.dumps(w.jobs.get(job_id=JOB).settings.as_dict())[:1500]
except Exception as e:
    out["runs_err"] = f"{type(e).__name__}: {str(e)[:200]}"

# 2) Legacy parquet volume: shape and whether venue/market can be verified
try:
    base = "/Volumes/workspace/default/crypto_6yr_clean/parquet"
    items = dbutils.fs.ls(base)
    out["vol_files"] = len(items)
    out["vol_gb"] = round(sum(i.size for i in items) / 1e9, 2)
    out["vol_tf"] = dict(collections.Counter(i.name.rsplit("_", 1)[-1] for i in items))
    out["vol_other"] = [i.name for i in items if not i.name.endswith(".parquet")][:10]
    pick = next((i.name for i in items if i.name == "BTCUSDT_5m.parquet"), items[0].name)
    df = spark.read.parquet(f"{base}/{pick}")
    cols = df.columns
    tcol = next((c for c in cols if c.lower() in ("open_time", "timestamp", "ts", "ts_ms", "time", "datetime", "date", "open_ts")), cols[0])
    mm = df.agg(F.min(tcol).alias("mn"), F.max(tcol).alias("mx"), F.count("*").alias("n")).collect()[0].asDict()
    out["vol_sample"] = {"file": pick, "dtypes": df.dtypes[:14], "agg": {k: str(v) for k, v in mm.items()},
                         "row0": {k: str(v) for k, v in df.limit(1).collect()[0].asDict().items()}}
except Exception as e:
    out["vol_err"] = f"{type(e).__name__}: {str(e)[:200]}"

# 3) Binance published archive size
BUCKET = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
def folders(prefix):
    params = {"list-type": "2", "prefix": prefix, "delimiter": "/"}
    found = []
    while True:
        root = ElementTree.fromstring(urllib.request.urlopen(BUCKET + "?" + urllib.parse.urlencode(params), timeout=25).read())
        found += [e.text for e in root.findall("{*}CommonPrefixes/{*}Prefix")]
        if root.findtext("{*}IsTruncated") != "true":
            return found
        params["continuation-token"] = root.findtext("{*}NextContinuationToken")
try:
    out["binance_symbols"] = {k: len(folders(p)) for k, p in
                              {"spot": "data/spot/monthly/klines/", "um": "data/futures/um/monthly/klines/",
                               "cm": "data/futures/cm/monthly/klines/"}.items()}
except Exception as e:
    out["binance_err"] = f"{type(e).__name__}: {str(e)[:160]}"

# 4) Download and parse throughput on 48 real archives
def grab(args):
    sym, month = args
    url = f"https://data.binance.vision/data/spot/monthly/klines/{sym}/5m/{sym}-5m-{month}.zip"
    try:
        t = time.time()
        data = urllib.request.urlopen(url, timeout=30).read()
        rows = zipfile.ZipFile(io.BytesIO(data)).read(f"{sym}-5m-{month}.csv").count(b"\n")
        return len(data), rows, time.time() - t
    except Exception as e:
        return 0, 0, -1
jobs = [(s, f"2021-{m:02d}") for s in ("BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT") for m in range(1, 13)]
t0 = time.time()
with ThreadPoolExecutor(max_workers=16) as pool:
    got = list(pool.map(grab, jobs))
el = time.time() - t0
out["throughput"] = {"files": len(jobs), "ok": sum(g[2] >= 0 for g in got), "seconds": round(el, 2),
                     "mb": round(sum(g[0] for g in got) / 1e6, 2), "rows": sum(g[1] for g in got)}

text = json.dumps(out, default=str)
OUT = "workspace.default.rupaiyya_bridge_outputs"
spark.sql(f"CREATE TABLE IF NOT EXISTS {OUT} (run_ts TIMESTAMP, tag STRING, part INT, payload STRING) USING DELTA")
chunks = [text[i:i + 3000] for i in range(0, len(text), 3000)]
spark.createDataFrame([(i, c) for i, c in enumerate(chunks)], "part INT, payload STRING") \
    .selectExpr("current_timestamp() AS run_ts", "'audit_v2' AS tag", "part", "payload") \
    .write.mode("append").saveAsTable(OUT)
dbutils.notebook.exit(f"audit_v2 written: {len(chunks)} parts")
