# Databricks notebook source
"""Probe v2. Read-only except one step: pause MEXC job (0 rows, wastes a run slot). Output: workspace.default.rupaiyya_bridge_probe."""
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


def add(section, key, value):
    rows.append((section, str(key), str(value)[:3000]))


def section(name, fn):
    try:
        fn()
    except Exception as exc:
        add(name, "probe_error", f"{type(exc).__name__}: {str(exc)[:500]}")


def fetch(url, head=160):
    time.sleep(0.25)
    try:
        with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=25) as r:
            body = r.read(200000)
            return r.status, r.headers.get("Content-Length", ""), len(body), body[:head]
    except HTTPError as exc:
        return exc.code, "", 0, exc.read()[:head]
    except Exception as exc:
        return type(exc).__name__, "", 0, str(exc)[:head].encode()


def epoch(y, m, d=1):
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp())


def pause_mexc():
    job_id = 400929947972633
    settings = api("GET", "/api/2.2/jobs/get", query={"job_id": job_id})["settings"]
    sched = dict(settings.get("schedule") or {})
    if sched.get("pause_status") == "PAUSED":
        add("action", "mexc_job", "already_paused")
        return
    sched["pause_status"] = "PAUSED"
    api("POST", "/api/2.2/jobs/update", body={"job_id": job_id, "new_settings": {"schedule": sched}})
    add("action", "mexc_job", "paused: API returns no 5m history before the recent window; 0 rows saved in 683 tasks")


def depth():
    samples = [(2021, 1), (2021, 7), (2022, 1), (2022, 7), (2023, 1), (2023, 7), (2024, 1), (2024, 7), (2025, 1), (2025, 7), (2026, 1), (2026, 6), (2026, 9), (2026, 10), (2026, 11)]
    for y, m in samples:
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        out = {}
        s, _, _, body = fetch(f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime={a*1000}&endTime={b*1000-1}", 10**6)
        out["mexc_spot"] = len(json.loads(body)) if s == 200 and body[:1] == b"[" else s
        s, _, _, body = fetch(f"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start={a}&end={b-1}", 10**6)
        try:
            out["mexc_perp"] = len(json.loads(body)["data"]["time"])
        except Exception:
            out["mexc_perp"] = s
        s, _, _, body = fetch(f"https://api.kucoin.com/api/v1/market/candles?type=5min&symbol=BTC-USDT&startAt={a}&endAt={b}", 10**6)
        try:
            out["kucoin_spot"] = len(json.loads(body)["data"])
        except Exception:
            out["kucoin_spot"] = s
        s, _, _, body = fetch(f"https://api-futures.kucoin.com/api/v1/kline/query?symbol=XBTUSDTM&granularity=5&from={a*1000}&to={b*1000}", 10**6)
        try:
            out["kucoin_perp"] = len(json.loads(body)["data"])
        except Exception:
            out["kucoin_perp"] = s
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
    for stamp in ("202403", "202404", "202405", "202406", "202501", "202606"):
        urls[f"spot_5m_{stamp}"] = f"{base}/spot/candlesticks_5m/{stamp}/BTC_USDT-{stamp}.csv.gz"
    for stamp in ("202406", "202606"):
        urls[f"perp_5m_{stamp}"] = f"{base}/futures_usdt/candlesticks_5m/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_1m_{stamp}"] = f"{base}/spot/candlesticks_1m/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_1h_{stamp}"] = f"{base}/spot/candlesticks_1h/{stamp}/BTC_USDT-{stamp}.csv.gz"
        urls[f"spot_deals_{stamp}"] = f"{base}/spot/deals/{stamp}/BTC_USDT-{stamp}.csv.gz"
    urls["list_spot_root"] = f"{base}/spot/"
    urls["list_spot_5m"] = f"{base}/spot/candlesticks_5m/"
    urls["list_spot_5m_202406"] = f"{base}/spot/candlesticks_5m/202406/"
    for key, url in urls.items():
        s, length, n, body = fetch(url)
        add("gate_src", key, f"{s} len={length} read={n} {body[:120]!r}")
    api_base = "https://api.gateio.ws/api/v4"
    for y, m in ((2021, 6), (2024, 4), (2024, 6), (2025, 1), (2026, 6), (2026, 11)):
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        s, _, _, body = fetch(f"{api_base}/spot/candlesticks?currency_pair=BTC_USDT&interval=5m&from={a}&to={b-1}", 10**6)
        spot = len(json.loads(body)) if s == 200 and body[:1] == b"[" else f"{s} {body[:100]!r}"
        s, _, _, body = fetch(f"{api_base}/futures/usdt/candlesticks?contract=BTC_USDT&interval=5m&from={a}&to={b-1}", 10**6)
        perp = len(json.loads(body)) if s == 200 and body[:1] == b"[" else f"{s} {body[:100]!r}"
        add("gate_api", f"{y}-{m:02d}-10", f"spot={spot} perp={perp}")


def bybit():
    base = "https://public.bybit.com"
    for key in ("kline_for_metatrader4/", "kline_for_metatrader4/BTCUSDT/", "kline_for_metatrader4/BTCUSDT/2024/", "spot/BTCUSDT/", "trading/BTCUSDT/"):
        s, length, n, body = fetch(f"{base}/{key}", 700)
        add("bybit_src", key, f"{s} len={length} read={n} {body[:700]!r}")


section("action", pause_mexc)
section("depth", depth)
section("gate_ckpt", gate_checkpoints)
section("gate_src", gate_sources)
section("bybit_src", bybit)
spark.createDataFrame(rows, "section STRING, key STRING, value STRING").write.mode("overwrite").saveAsTable(OUT)
