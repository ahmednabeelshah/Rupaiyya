# Databricks notebook source
"""Create the KuCoin and MEXC candle jobs if absent (schedule starts them). Records outcome."""
from databricks.sdk import WorkspaceClient

COMMIT = "08f118eb5e70fe1c2452b6f7a6c73107d273f1ce"
SCHEMA = "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, timeframe STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, source STRING"
w = WorkspaceClient()
api = w.api_client.do
host = w.config.host.rstrip("/")


def record(venue, job_id, status):
    url = f"{host}/jobs/{job_id}" if job_id else ""
    spark.sql("DELETE FROM workspace.default.rupaiyya_exchange_jobs WHERE venue = :v", args={"v": venue})
    spark.createDataFrame([(venue, job_id, "", url, status)], "venue STRING, job_id STRING, run_id STRING, url STRING, status STRING") \
        .write.mode("append").saveAsTable("workspace.default.rupaiyya_exchange_jobs")


for venue, minute in (("kucoin", 12), ("mexc", 22)):
    try:
        spark.sql(f"CREATE TABLE IF NOT EXISTS workspace.default.rupaiyya_candles_{venue} ({SCHEMA}) USING DELTA")
        name = f"Rupaiyya candles {venue} v1"
        found = api("GET", "/api/2.2/jobs/list", query={"name": name}).get("jobs", [])
        if found:
            record(venue, str(found[0]["job_id"]), "exists_scheduled")
            continue
        job = api("POST", "/api/2.2/jobs/create", body={
            "name": name, "max_concurrent_runs": 1, "queue": {"enabled": True},
            "tags": {"owner_marker": "rupaiyya-exchange-candles-v1"},
            "schedule": {"quartz_cron_expression": f"0 {minute}/30 * * * ?", "timezone_id": "UTC", "pause_status": "UNPAUSED"},
            "git_source": {"git_url": "https://github.com/ahmednabeelshah/Rupaiyya", "git_provider": "gitHub", "git_commit": COMMIT},
            "tasks": [{"task_key": "collect", "timeout_seconds": 1750, "max_retries": 0,
                       "notebook_task": {"notebook_path": "databricks/collect_exchange_candles.py", "source": "GIT",
                                         "base_parameters": {"venue": venue}}}]})
        record(venue, str(job["job_id"]), "created_scheduled")
    except Exception as exc:
        record(venue, "", f"{type(exc).__name__}: {str(exc)[:300]}")
