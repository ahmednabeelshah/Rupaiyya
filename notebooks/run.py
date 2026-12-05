# Databricks notebook source
"""Read-only probe. No job changes, no writes to candle tables. Output: workspace.default.rupaiyya_bridge_probe."""
import json
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from databricks.sdk import WorkspaceClient

OUT = "workspace.default.rupaiyya_bridge_probe"
w = WorkspaceClient()
api = w.api_client.do
rows = []


def add(section, key, value):
    rows.append((section, str(key), str(value)[:3000]))


def when(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%m-%d %H:%M:%S") if ms else ""


def probe(url):
    try:
        with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=25) as r:
            return r.status, r.read()[:400].decode("utf8", "replace")
    except HTTPError as exc:
        return exc.code, exc.read()[:400].decode("utf8", "replace")
    except Exception as exc:
        return type(exc).__name__, str(exc)[:300]


def section(name, fn):
    try:
        fn()
    except Exception as exc:
        add(name, "probe_error", f"{type(exc).__name__}: {str(exc)[:500]}")


def jobs_and_runs():
    jobs, token = [], None
    while True:
        query = {"limit": 100}
        if token:
            query["page_token"] = token
        r = api("GET", "/api/2.2/jobs/list", query=query)
        jobs += r.get("jobs", [])
        token = r.get("next_page_token")
        if not token:
            break
    add("jobs", "total_jobs_in_workspace", len(jobs))
    for j in jobs:
        s = j.get("settings", {})
        name = s.get("name", "")
        if "upaiyya" not in name:
            continue
        sched = s.get("schedule") or {}
        add("job", f"{name} [{j['job_id']}]",
            f"max_concurrent={s.get('max_concurrent_runs')} cron={sched.get('quartz_cron_expression')} pause={sched.get('pause_status')}")
        runs = api("GET", "/api/2.2/jobs/runs/list", query={"job_id": j["job_id"], "limit": 5, "expand_tasks": "false"}).get("runs", [])
        for r in runs:
            st = r.get("state", {})
            add("run", f"{name} run {r['run_id']}",
                f"{st.get('life_cycle_state')}/{st.get('result_state')} start={when(r.get('start_time'))} end={when(r.get('end_time'))} "
                f"msg={st.get('state_message', '')[:300]} url={r.get('run_page_url')}")


def active_runs():
    runs = api("GET", "/api/2.2/jobs/runs/list", query={"active_only": "true", "limit": 25, "expand_tasks": "false"}).get("runs", [])
    add("active", "count", len(runs))
    for r in runs:
        add("active", r["run_id"], f"{r.get('run_name')} {r.get('state', {}).get('life_cycle_state')} start={when(r.get('start_time'))}")


def checkpoints():
    for venue in ("kucoin", "mexc"):
        for state, n in [(x.state, x.n) for x in spark.sql(f"SELECT state, COUNT(*) n FROM workspace.default.rupaiyya_ckpt_{venue} GROUP BY state").collect()]:
            add("ckpt_" + venue, state, n)
        add("rows_" + venue, "count", spark.table(f"workspace.default.rupaiyya_candles_{venue}").count())
    for x in spark.sql("SELECT market_type, state, COUNT(*) n FROM workspace.default.rupaiyya_ckpt_mexc GROUP BY ALL").collect():
        add("ckpt_mexc_by_type", f"{x.market_type}/{x.state}", x.n)


def mexc():
    now = int(datetime.now(timezone.utc).timestamp())
    day = 86400
    cases = {
        "spot_recent": f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime={(now - 3 * day) * 1000}&endTime={now * 1000}",
        "spot_2025": f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime=1735689600000&endTime=1735776000000",
        "spot_2021": f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime=1609459200000&endTime=1609545599999",
        "spot_no_range": "https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=5",
        "contract_recent": f"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start={now - day}&end={now}",
        "contract_2025": "https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start=1735689600&end=1735775999",
        "contract_2021": "https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start=1609459200&end=1609545599",
        "contract_detail": "https://contract.mexc.com/api/v1/contract/detail?symbol=BTC_USDT",
    }
    for key, url in cases.items():
        status, body = probe(url)
        add("mexc_probe", key, f"{status} {body}")


section("jobs", jobs_and_runs)
section("active", active_runs)
section("ckpt", checkpoints)
section("mexc", mexc)
spark.createDataFrame(rows, "section STRING, key STRING, value STRING").write.mode("overwrite").saveAsTable(OUT)
