# Databricks notebook source
"""v4: free run slots (workspace limit 5), then read-only probes. Output: workspace.default.rupaiyya_bridge_probe."""
import json
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from databricks.sdk import WorkspaceClient

OUT = "workspace.default.rupaiyya_bridge_probe"
w = WorkspaceClient()
api = w.api_client.do
rows = []


def save():
    spark.createDataFrame(rows, "section STRING, key STRING, value STRING").write.mode("overwrite").saveAsTable(OUT)


def add(section, key, value):
    rows.append((section, str(key), str(value)[:3000]))


def section(name, fn):
    try:
        fn()
    except Exception as exc:
        add(name, "probe_error", f"{type(exc).__name__}: {str(exc)[:500]}")
    save()


def set_schedule(job_id, label, cron=None, pause=None):
    settings = api("GET", "/api/2.2/jobs/get", query={"job_id": job_id})["settings"]
    sched = dict(settings.get("schedule") or {})
    before = f"{sched.get('quartz_cron_expression')} {sched.get('pause_status')}"
    if cron:
        sched["quartz_cron_expression"] = cron
    if pause:
        sched["pause_status"] = pause
    sched.setdefault("timezone_id", "UTC")
    api("POST", "/api/2.2/jobs/update", body={"job_id": job_id, "new_settings": {"schedule": sched}})
    add("action", label, f"before=[{before}] after=[{sched.get('quartz_cron_expression')} {sched.get('pause_status')}]")


def free_slots():
    # Limit 5 active runs. Binance (continuous) + gate + kucoin + one of okx/bitget leaves a slot for the bridge.
    set_schedule(103398777553245, "validation_agent_paused", pause="PAUSED")  # fails every 15 min, backtest-adjacent
    set_schedule(400929947972633, "mexc_paused", pause="PAUSED")  # 0 rows: API has no old 5m history
    set_schedule(417735199095274, "okx_hourly_at_05", cron="0 5 * * * ?")
    set_schedule(1042113931087060, "bitget_hourly_at_35", cron="0 35 * * * ?")


def fetch(url, head=160):
    time.sleep(0.2)
    try:
        with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=10) as r:
            body = r.read(200000)
            return r.status, r.headers.get("Content-Length", ""), len(body), body[:head]
    except HTTPError as exc:
        return exc.code, "", 0, exc.read()[:head]
    except Exception as exc:
        return type(exc).__name__, "", 0, str(exc)[:head].encode()


def epoch(y, m, d=1):
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp())


def count_json(s, body, path):
    try:
        data = json.loads(body)
        for p in path:
            data = data[p]
        return len(data)
    except Exception:
        return f"{s} {body[:60]!r}"


def depth():
    for y, m in [(2021, 1), (2022, 1), (2023, 1), (2024, 1), (2025, 1), (2025, 7), (2026, 1), (2026, 6), (2026, 9), (2026, 11)]:
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        out = {}
        s, _, _, body = fetch(f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime={a*1000}&endTime={b*1000-1}", 10**6)
        out["mexc_spot"] = count_json(s, body, [])
        s, _, _, body = fetch(f"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start={a}&end={b-1}", 10**6)
        out["mexc_perp"] = count_json(s, body, ["data", "time"])
        s, _, _, body = fetch(f"https://api.kucoin.com/api/v1/market/candles?type=5min&symbol=BTC-USDT&startAt={a}&endAt={b}", 10**6)
        out["kucoin_spot"] = count_json(s, body, ["data"])
        s, _, _, body = fetch(f"https://api-futures.kucoin.com/api/v1/kline/query?symbol=XBTUSDTM&granularity=5&from={a*1000}&to={b*1000}", 10**6)
        out["kucoin_perp"] = count_json(s, body, ["data"])
        add("depth", f"{y}-{m:02d}-10", json.dumps(out))


def gate_checkpoints():
    q = """SELECT market_type, substr(month,1,7) m,
             SUM(CASE WHEN state='saved' THEN 1 ELSE 0 END) saved,
             SUM(CASE WHEN state='no_archive' THEN 1 ELSE 0 END) no_archive,
             SUM(CASE WHEN state='pending_publication' THEN 1 ELSE 0 END) pending
           FROM workspace.default.rupaiyya_ckpt_gate WHERE month >= '2024-01-01' GROUP BY 1,2 ORDER BY 1,2"""
    for r in spark.sql(q).collect():
        add("gate_ckpt", f"{r.market_type}/{r.m}", f"saved={r.saved} no_archive={r.no_archive} pending={r.pending}")
    for r in spark.sql("SELECT market_type, state, COUNT(*) n FROM workspace.default.rupaiyya_ckpt_gate GROUP BY 1,2 ORDER BY 1,2").collect():
        add("gate_ckpt_totals", f"{r.market_type}/{r.state}", r.n)


def gate_sources():
    base = "https://download.gatedata.org"
    urls = {}
    for stamp in ("202404", "202405", "202406", "202501", "202606"):
        urls[f"spot_5m_{stamp}"] = f"{base}/spot/candlesticks_5m/{stamp}/BTC_USDT-{stamp}.csv.gz"
    for stamp in ("202406", "202606"):
        urls[f"perp_5m_{stamp}"] = f"{base}/futures_usdt/candlesticks_5m/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_1m_{stamp}"] = f"{base}/spot/candlesticks_1m/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_1h_{stamp}"] = f"{base}/spot/candlesticks_1h/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_deals_{stamp}"] = f"{base}/spot/deals/{stamp}/BTC_USDT-{stamp}.csv.gz"
    for key, url in urls.items():
        s, length, n, body = fetch(url, 80)
        add("gate_src", key, f"{s} len={length} read={n}")
    api_base = "https://api.gateio.ws/api/v4"
    for y, m in ((2021, 6), (2024, 6), (2025, 1), (2026, 6), (2026, 11)):
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        s, _, _, body = fetch(f"{api_base}/spot/candlesticks?currency_pair=BTC_USDT&interval=5m&from={a}&to={b-1}", 10**6)
        spot = count_json(s, body, [])
        s, _, _, body = fetch(f"{api_base}/futures/usdt/candlesticks?contract=BTC_USDT&interval=5m&from={a}&to={b-1}", 10**6)
        add("gate_api", f"{y}-{m:02d}-10", f"spot={spot} perp={count_json(s, body, [])}")


def bybit():
    base = "https://public.bybit.com"
    for key in ("kline_for_metatrader4/BTCUSDT/", "kline_for_metatrader4/BTCUSDT/2024/", "spot/BTCUSDT/"):
        s, length, n, body = fetch(f"{base}/{key}", 500)
        add("bybit_src", key, f"{s} len={length} read={n} {body[:500]!r}")


section("action", free_slots)
section("gate_ckpt", gate_checkpoints)
section("depth", depth)
section("gate_src", gate_sources)
section("bybit_src", bybit)
