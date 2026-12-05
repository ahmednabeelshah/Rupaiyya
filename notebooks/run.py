# Databricks notebook source
"""v5 read-only: verify Gate deals -> 5m candles against saved archive rows; narrow MEXC and KuCoin futures depth. Output: workspace.default.rupaiyya_bridge_probe."""
import gzip
import io
import json
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import numpy as np
import pandas as pd

OUT = "workspace.default.rupaiyya_bridge_probe"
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


def fetch(url, limit=200000, timeout=10):
    time.sleep(0.2)
    try:
        with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=timeout) as r:
            return r.status, r.read(limit)
    except HTTPError as exc:
        return exc.code, exc.read()[:200]
    except Exception as exc:
        return type(exc).__name__, str(exc)[:200].encode()


def epoch(y, m, d=1):
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp())


def count_json(s, body, path):
    try:
        data = json.loads(body)
        for p in path:
            data = data[p]
        return len(data)
    except Exception:
        return f"{s}"


def depth():
    for y, m in [(2025, 8), (2025, 9), (2025, 10), (2025, 11), (2025, 12)]:
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        s, body = fetch(f"https://api.mexc.com/api/v3/klines?symbol=BTCUSDT&interval=5m&limit=500&startTime={a*1000}&endTime={b*1000-1}", 10**6)
        spot = count_json(s, body, [])
        s, body = fetch(f"https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Min5&start={a}&end={b-1}", 10**6)
        add("depth2", f"mexc {y}-{m:02d}-10", f"spot={spot} perp={count_json(s, body, ['data', 'time'])}")
    for y, m in [(2024, 3), (2024, 6), (2024, 9), (2024, 12), (2025, 3)]:
        a, b = epoch(y, m, 10), epoch(y, m, 11)
        s, body = fetch(f"https://api-futures.kucoin.com/api/v1/kline/query?symbol=XBTUSDTM&granularity=5&from={a*1000}&to={b*1000}", 10**6)
        add("depth2", f"kucoin_perp {y}-{m:02d}-10", count_json(s, body, ["data"]))


def gate_deals_check():
    stamp, sym = "202405", "BTC_USDT"
    start, end = epoch(2024, 5), epoch(2024, 6)
    url = f"https://download.gatedata.org/spot/deals/{stamp}/{sym}-{stamp}.csv.gz"
    s, body = fetch(url, 10**9, 120)
    add("gate_deals", "status_bytes", f"{s} {len(body)}")
    d = pd.read_csv(io.BytesIO(gzip.decompress(body)), header=None, usecols=range(5), names=["ts", "id", "price", "amount", "side"])
    add("gate_deals", "rows", len(d))
    add("gate_deals", "ts_range", f"{d.ts.min()} {d.ts.max()} sorted_desc={bool((d.ts.diff().dropna() <= 0).all())}")
    d = d.sort_values(["ts", "id"], kind="stable")
    d["b"] = (d.ts // 300 * 300).astype("int64")
    d["q"] = d.price * d.amount
    g = d.groupby("b").agg(open=("price", "first"), high=("price", "max"), low=("price", "min"), close=("price", "last"), base=("amount", "sum"), quote=("q", "sum")).reset_index()
    add("gate_deals", "candles_built", len(g))
    saved = spark.sql(f"""SELECT ts_ms/1000 AS b, open o, high h, low l, close c, volume v FROM workspace.default.rupaiyya_candles_gate
                          WHERE market_type='spot' AND native_id='{sym}' AND timeframe='5m' AND ts_ms >= {start*1000} AND ts_ms < {end*1000}""").toPandas()
    saved["b"] = saved.b.astype("int64")
    add("gate_deals", "saved_rows", len(saved))
    j = g.merge(saved, on="b")
    add("gate_deals", "joined", len(j))
    if len(j):
        close = lambda a, b: np.isclose(a, b, rtol=1e-9, atol=0)
        add("gate_deals", "ohlc_match", f"open={close(j.open, j.o).mean():.4f} high={close(j.high, j.h).mean():.4f} low={close(j.low, j.l).mean():.4f} close={close(j.close, j.c).mean():.4f}")
        add("gate_deals", "volume_ratio_saved_over_base_median", float((j.v / j.base.replace(0, np.nan)).median()))
        add("gate_deals", "volume_ratio_saved_over_quote_median", float((j.v / j.quote.replace(0, np.nan)).median()))
        add("gate_deals", "volume_close_to_quote", f"{close(j.v, j.quote).mean():.4f}")
        add("gate_deals", "volume_close_to_base", f"{close(j.v, j.base).mean():.4f}")


section("depth2", depth)
section("gate_deals", gate_deals_check)
