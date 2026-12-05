# Databricks notebook source
"""Read-only audit: jobs, run state, checkpoints, source connectivity.
Only write: one JSON payload row into a small output table (the bridge cannot return notebook output)."""
import json, time, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor

out = {}

def q(sql):
    try:
        return [r.asDict() for r in spark.sql(sql).collect()]
    except Exception as e:
        return f"{type(e).__name__}: {str(e)[:160]}"

# Jobs and recent runs
try:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    jobs = []
    for j in w.jobs.list(limit=100):
        s = j.settings
        sch = s.schedule if s else None
        row = {"id": j.job_id, "name": s.name if s else None,
               "cron": sch.quartz_cron_expression if sch else None,
               "paused": str(sch.pause_status) if sch else None}
        try:
            row["runs"] = [{"run": r.run_id,
                            "life": str(r.state.life_cycle_state) if r.state else None,
                            "result": str(r.state.result_state) if r.state else None,
                            "start": r.start_time, "url": r.run_page_url}
                           for r in w.jobs.list_runs(job_id=j.job_id, limit=3)]
        except Exception as e:
            row["runs_err"] = str(e)[:100]
        jobs.append(row)
    out["jobs"] = jobs
except Exception as e:
    out["jobs_err"] = f"{type(e).__name__}: {str(e)[:200]}"

# Checkpoints and table history
P = "workspace.default.rupaiyya_historical_archive_progress"
M = "workspace.default.rupaiyya_historical_archive_manifest"
H = "workspace.default.rupaiyya_historical_candles"
out["progress"] = q(f"SELECT state, COUNT(*) n, MIN(month) mn, MAX(month) mx FROM {P} GROUP BY state")
out["manifest"] = q(f"SELECT COUNT(*) n, MAX(observed_on) d FROM {M}")
out["hist_ops"] = q(f"SELECT version, timestamp, operation FROM (DESCRIBE HISTORY {H}) ORDER BY version DESC LIMIT 5")
out["hourly_files"] = q("SELECT COUNT(*) n FROM workspace.default.rupaiyya_hourly_archive_files")
try:
    base = "/Volumes/workspace/default/crypto_6yr_clean/parquet"
    items = dbutils.fs.ls(base)
    out["volume"] = {"entries": len(items), "sample": [(i.name, i.size) for i in items[:15]]}
except Exception as e:
    out["volume_err"] = str(e)[:160]

# Outbound connectivity to official sources
URLS = {
    "binance_vision": "https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/5m/BTCUSDT-5m-2021-01.zip.CHECKSUM",
    "binance_s3_list": "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?list-type=2&prefix=data/spot/monthly/klines/BTCUSDT/5m/&max-keys=2",
    "binance_spot_api": "https://api.binance.com/api/v3/time",
    "binance_fapi": "https://fapi.binance.com/fapi/v1/time",
    "bybit_api": "https://api.bybit.com/v5/market/time",
    "bybit_public": "https://public.bybit.com/spot/BTCUSDT/",
    "okx_api": "https://www.okx.com/api/v5/public/time",
    "okx_static": "https://static.okx.com/cdn/okex/traderecords/",
    "gate_api": "https://api.gateio.ws/api/v4/spot/time",
    "gate_archive": "https://download.gatedata.org/",
    "bitget_api": "https://api.bitget.com/api/v2/public/time",
    "mexc_api": "https://api.mexc.com/api/v3/time",
    "kucoin_api": "https://api.kucoin.com/api/v1/timestamp",
}

def probe(item):
    name, url = item
    t = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            return name, [r.status, round(time.time() - t, 2)]
    except urllib.error.HTTPError as e:
        return name, [e.code, round(time.time() - t, 2)]
    except Exception as e:
        return name, [f"{type(e).__name__}:{str(e)[:50]}", None]

with ThreadPoolExecutor(max_workers=13) as pool:
    out["net"] = dict(pool.map(probe, URLS.items()))

text = json.dumps(out, default=str)
OUT = "workspace.default.rupaiyya_bridge_outputs"
spark.sql(f"CREATE TABLE IF NOT EXISTS {OUT} (run_ts TIMESTAMP, tag STRING, part INT, payload STRING) USING DELTA")
chunks = [text[i:i + 3000] for i in range(0, len(text), 3000)]
spark.createDataFrame([(i, c) for i, c in enumerate(chunks)], "part INT, payload STRING") \
    .selectExpr("current_timestamp() AS run_ts", "'audit_v1' AS tag", "part", "payload") \
    .write.mode("append").saveAsTable(OUT)
dbutils.notebook.exit(f"audit_v1 written: {len(chunks)} parts")
