# Databricks notebook source
"""Idempotently create/update and launch one candle job per exchange. Records links in a table."""
from databricks.sdk import WorkspaceClient

COMMIT = "08f118eb5e70fe1c2452b6f7a6c73107d273f1ce"
SCHEMA = "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, timeframe STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, source STRING"
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.rupaiyya_staging")
w = WorkspaceClient()
api = w.api_client.do
host = w.config.host.rstrip("/")
out = []
for offset, venue in enumerate(["gate", "okx", "bitget", "kucoin", "mexc"]):
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS workspace.default.rupaiyya_candles_{venue} ({SCHEMA}) USING DELTA")
        name = f"Rupaiyya candles {venue} v1"
        settings = {
            "name": name, "max_concurrent_runs": 1, "queue": {"enabled": False},
            "tags": {"owner_marker": "rupaiyya-exchange-candles-v1"},
            "schedule": {"quartz_cron_expression": f"0 {4 + offset}/30 * * * ?", "timezone_id": "UTC", "pause_status": "UNPAUSED"},
            "git_source": {"git_url": "https://github.com/ahmednabeelshah/Rupaiyya", "git_provider": "gitHub", "git_commit": COMMIT},
            "tasks": [{"task_key": "collect", "timeout_seconds": 1750, "max_retries": 0,
                       "notebook_task": {"notebook_path": "databricks/collect_exchange_candles.py", "source": "GIT",
                                         "base_parameters": {"venue": venue}}}]}
        found = [j for j in api("GET", "/api/2.2/jobs/list", query={"name": name}).get("jobs", [])]
        if found:
            job_id = found[0]["job_id"]
            api("POST", "/api/2.2/jobs/reset", body={"job_id": job_id, "new_settings": settings})
        else:
            job_id = api("POST", "/api/2.2/jobs/create", body=settings)["job_id"]
        active = api("GET", "/api/2.2/jobs/runs/list", query={"job_id": job_id, "active_only": "true"}).get("runs", [])
        run_id = active[0]["run_id"] if active else api("POST", "/api/2.2/jobs/run-now", body={"job_id": job_id})["run_id"]
        out.append((venue, str(job_id), str(run_id), f"{host}/jobs/{job_id}/runs/{run_id}", "launched"))
    except Exception as exc:
        out.append((venue, "", "", "", f"{type(exc).__name__}: {str(exc)[:250]}"))
spark.createDataFrame(out, "venue STRING, job_id STRING, run_id STRING, url STRING, status STRING") \
    .write.mode("overwrite").saveAsTable("workspace.default.rupaiyya_exchange_jobs")
