# Databricks notebook source
"""One exchange per job: own table, checkpoint, workers and throttle. Merge first, checkpoint second."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import gzip, io, json, random, threading, time, uuid

import numpy as np
import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("venue", "gate")
VENUE = dbutils.widgets.get("venue")
RPS, WORKERS = {"gate": (12, 12), "okx": (8, 6), "bitget": (8, 6), "kucoin": (12, 8), "mexc": (6, 4)}[VENUE]
TABLE = f"workspace.default.rupaiyya_candles_{VENUE}"
CKPT = f"workspace.default.rupaiyya_ckpt_{VENUE}"
LOG = "workspace.default.rupaiyya_backfill_log"
SCHEMA = "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, timeframe STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, source STRING"
KEYS = ["venue", "market_type", "native_id", "timeframe", "ts_ms"]
STAGE = f"/Volumes/workspace/default/rupaiyya_staging/{VENUE}"
RUN_ID = uuid.uuid4().hex[:12]
NOW = int(time.time())
DEADLINE = time.monotonic() + 1400
MAJORS = ("BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "LTC")
# Verified 2026-12-05: first month in which the exchange API still serves 5m candles. Earlier months are final.
DEPTH_FLOOR = {("mexc", "spot"): "2025-12-01", ("mexc", "perp"): "2025-12-01", ("kucoin", "perp"): "2024-10-01"}
FINAL_STATES = ("saved", "no_archive", "no_data_returned", "no_valid_rows", "unavailable_depth")
lock, next_slot = threading.Lock(), [0.0]
stop = threading.Event()
REASONS = Counter()  # per-flush row counts by reason; written into the log's states JSON as rej_<reason>


def get(url, raw=False, timeout=25):
    for attempt in range(5):
        with lock:
            slot = max(next_slot[0], time.monotonic())
            next_slot[0] = slot + 1.0 / RPS
        time.sleep(max(0, slot - time.monotonic()))
        try:
            with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=timeout) as r:
                body = r.read()
            if raw:
                return body
            data = json.loads(body)
            if isinstance(data, dict) and str(data.get("code")) in ("50011", "429", "429000", "510"):
                raise TimeoutError("rate limited")
            return data
        except HTTPError as exc:
            if exc.code == 404 and raw:
                return None
            if exc.code in (400, 404) or attempt == 4:
                raise
            if exc.code in (403, 418, 429):
                with lock:
                    next_slot[0] = time.monotonic() + 5 * (attempt + 1)
        except Exception:
            if attempt == 4:
                raise
        time.sleep(1.5 ** attempt + random.random())


def markets():
    """(market_type, native_id, base, listed_epoch_seconds)"""
    out = []
    if VENUE == "gate":
        for m in get("https://api.gateio.ws/api/v4/spot/currency_pairs"):
            out.append(("spot", m["id"], m["base"], int(m.get("buy_start") or 0)))
        for settle, kind in (("usdt", "perpetual"), ("btc", "inverse_perpetual")):
            for m in get(f"https://api.gateio.ws/api/v4/futures/{settle}/contracts"):
                out.append((kind, m["name"], m["name"].split("_")[0], int(m.get("create_time") or 0)))
    elif VENUE == "okx":
        for inst, kind in (("SPOT", "spot"), ("SWAP", "perpetual")):
            for m in get(f"https://www.okx.com/api/v5/public/instruments?instType={inst}")["data"]:
                k = "inverse_perpetual" if m.get("ctType") == "inverse" else kind
                out.append((k, m["instId"], m["instId"].split("-")[0], int(m.get("listTime") or 0) // 1000))
    elif VENUE == "bitget":
        for m in get("https://api.bitget.com/api/v2/spot/public/symbols")["data"]:
            out.append(("spot", m["symbol"], m["baseCoin"], 0))
        for product, kind in (("USDT-FUTURES", "perpetual"), ("USDC-FUTURES", "usdc_perpetual"), ("COIN-FUTURES", "inverse_perpetual")):
            for m in get(f"https://api.bitget.com/api/v2/mix/market/contracts?productType={product}")["data"]:
                out.append((kind, m["symbol"], m["baseCoin"], int(m.get("launchTime") or 0) // 1000))
    elif VENUE == "kucoin":
        for m in get("https://api.kucoin.com/api/v2/symbols")["data"]:
            out.append(("spot", m["symbol"], m["baseCurrency"], 0))
        for m in get("https://api-futures.kucoin.com/api/v1/contracts/active")["data"]:
            kind = "inverse_perpetual" if m.get("isInverse") else "perpetual"
            out.append((kind, m["symbol"], m["baseCurrency"], int(m.get("firstOpenDate") or 0) // 1000))
    elif VENUE == "mexc":
        for m in get("https://api.mexc.com/api/v3/exchangeInfo")["symbols"]:
            out.append(("spot", m["symbol"], m["baseAsset"], 0))
        for m in get("https://contract.mexc.com/api/v1/contract/detail")["data"]:
            out.append(("perpetual", m["symbol"], m["baseCoin"], int(m.get("createTime") or 0) // 1000))
    return out


def api_rows(kind, sym, start, end):
    """Rows of [ts_seconds, open, high, low, close, volume] for [start, end)."""
    rows = []
    if VENUE == "okx":
        cursor = end * 1000
        while cursor > start * 1000:
            data = get("https://www.okx.com/api/v5/market/history-candles?" + urlencode(
                {"instId": sym, "bar": "5m", "after": cursor, "limit": 100}))["data"]
            if not data:
                break
            rows += [[int(r[0]) // 1000, r[1], r[2], r[3], r[4], r[5]] for r in data if r[8] == "1"]
            cursor = int(data[-1][0])
        return rows
    if VENUE == "bitget":
        category = {"spot": "SPOT", "perpetual": "USDT-FUTURES", "usdc_perpetual": "USDC-FUTURES", "inverse_perpetual": "COIN-FUTURES"}[kind]
        def page(interval, a, b):
            return get("https://api.bitget.com/api/v3/market/history-candles?" + urlencode(
                {"category": category, "symbol": sym, "interval": interval, "limit": 100,
                 "startTime": a * 1000, "endTime": b * 1000}))["data"]
        if not page("1D", start, end):
            return rows
        step = 100 * 300
    elif VENUE == "kucoin":
        step = (1500 if kind == "spot" else 200) * 300
    elif VENUE == "mexc":
        step = (500 if kind == "spot" else 2000) * 300
    else:
        step = 900 * 300
    for a in range(start, end, step):
        b = min(a + step, end)
        if VENUE == "bitget":
            rows += [[int(r[0]) // 1000, *r[1:6]] for r in page("5m", a, b)]
        elif VENUE == "kucoin" and kind == "spot":
            data = get(f"https://api.kucoin.com/api/v1/market/candles?type=5min&symbol={sym}&startAt={a}&endAt={b}").get("data") or []
            rows += [[int(r[0]), r[1], r[3], r[4], r[2], r[5]] for r in data]
        elif VENUE == "kucoin":
            data = get(f"https://api-futures.kucoin.com/api/v1/kline/query?symbol={sym}&granularity=5&from={a*1000}&to={b*1000}").get("data") or []
            rows += [[int(r[0]) // 1000, *r[1:6]] for r in data]
        elif VENUE == "mexc" and kind == "spot":
            data = get(f"https://api.mexc.com/api/v3/klines?symbol={sym}&interval=5m&limit=500&startTime={a*1000}&endTime={b*1000-1}")
            rows += [[int(r[0]) // 1000, *r[1:6]] for r in data]
        elif VENUE == "mexc":
            d = get(f"https://contract.mexc.com/api/v1/contract/kline/{sym}?interval=Min5&start={a}&end={b-1}").get("data") or {}
            rows += [list(r) for r in zip(d.get("time", []), d.get("open", []), d.get("high", []), d.get("low", []), d.get("close", []), d.get("vol", []))]
        elif kind == "spot":
            data = get(f"https://api.gateio.ws/api/v4/spot/candlesticks?currency_pair={sym}&interval=5m&from={a}&to={b-1}")
            rows += [[int(r[0]), r[5], r[3], r[4], r[2], r[1]] for r in data]
        else:
            settle = "usdt" if kind == "perpetual" else "btc"
            data = get(f"https://api.gateio.ws/api/v4/futures/{settle}/candlesticks?contract={sym}&interval=5m&from={a}&to={b-1}")
            rows += [[int(r["t"]), r["o"], r["h"], r["l"], r["c"], r["v"]] for r in data]
    return rows


def gate_deals_5m(sym, stamp):
    """Official Gate spot deals file -> 5m candles. Verified on BTC_USDT 2024-05: OHLC match archive, volume = base amount.
    Columns: ts (float seconds), id, price, amount, side. Buckets without trades produce no candle."""
    body = get(f"https://download.gatedata.org/spot/deals/{stamp}/{sym}-{stamp}.csv.gz", raw=True, timeout=180)
    if body is None:
        return None
    d = pd.read_csv(io.BytesIO(gzip.decompress(body)), header=None, usecols=range(4), names=["ts", "id", "price", "amount"])
    if d.empty:
        return None
    d = d.sort_values(["ts", "id"], kind="stable")
    d["b"] = (d.ts // 300 * 300).astype("int64")
    g = d.groupby("b").agg(open=("price", "first"), high=("price", "max"), low=("price", "min"), close=("price", "last"), volume=("amount", "sum")).reset_index()
    return g[["b", "open", "high", "low", "close", "volume"]].to_numpy(float)


def month_bounds(month):
    start = datetime.fromisoformat(month).replace(tzinfo=timezone.utc)
    end = start.replace(year=start.year + start.month // 12, month=start.month % 12 + 1)
    return int(start.timestamp()), int(end.timestamp())


def run(task):
    kind, sym, base, month = task
    if stop.is_set():
        return task, None, "deferred", 0
    start, end = month_bounds(month)
    current = end > NOW
    floor = DEPTH_FLOOR.get((VENUE, "spot" if kind == "spot" else "perp"))
    if floor and month < floor:
        return task, None, "unavailable_depth", 0
    try:
        if VENUE == "gate" and not current:
            folder = {"spot": "spot", "perpetual": "futures_usdt", "inverse_perpetual": "futures_btc"}[kind]
            stamp = month[:7].replace("-", "")
            body = get(f"https://download.gatedata.org/{folder}/candlesticks_5m/{stamp}/{sym}-{stamp}.csv.gz", raw=True)
            if body is not None:
                # Gate archive column order: ts, volume, close, high, low, open
                v = pd.read_csv(io.BytesIO(gzip.decompress(body)), header=None, usecols=range(6)).to_numpy(float)[:, [0, 5, 3, 4, 2, 1]]
                source = "official_archive_5m"
            else:
                v = gate_deals_5m(sym, stamp) if kind == "spot" else None
                if v is None:
                    return task, None, "pending_publication" if NOW - end < 45 * 86400 else "no_archive", 0
                source = "official_deals_5m"
        else:
            rows = api_rows(kind, sym, start, min(end, NOW))
            v = np.asarray(rows, dtype=float).reshape(-1, 6)
            source = "official_api_5m"
        if not v.size:
            return task, None, "partial" if current else "no_data_returned", 0
        t = v[:, 0].astype(np.int64)
        o, h, l, c, vol = v[:, 1:6].T
        finite = np.isfinite(v).all(axis=1)
        ohlc = (l > 0) & (l <= np.minimum(o, c)) & (h >= np.maximum(o, c)) & (vol >= 0)
        aligned, in_month, closed = (t % 300 == 0), (t >= start) & (t < end), (t + 300 <= NOW)
        good = finite & ohlc & aligned & in_month & closed
        # Rows outside the month (page overshoot, inclusive range ends) are expected and belong to a neighbouring month's task:
        # they are counted as out_of_month, not as rejected. Same acceptance rule as before.
        rejected = int((in_month & ~good).sum())
        with lock:
            REASONS.update({"out_of_month": int((~in_month).sum()), "nonfinite": int((in_month & ~finite).sum()),
                            "ohlc": int((in_month & finite & ~ohlc).sum()),
                            "misaligned": int((in_month & finite & ohlc & ~aligned).sum()),
                            "unclosed": int((in_month & finite & ohlc & aligned & ~closed).sum())})
        t, idx = np.unique(t[good], return_index=True)
        if not t.size:
            return task, None, "partial" if current else "no_valid_rows", rejected
        five = pd.DataFrame(v[good, 1:6][idx], columns=["open", "high", "low", "close", "volume"])
        five["ts"] = t
        parts = []
        for name, width in (("5m", 1), ("15m", 3), ("30m", 6)):
            if width == 1:
                f = five.assign(source=source)
            else:
                g = five.groupby(five.ts // (300 * width) * (300 * width))
                f = g.agg(open=("open", "first"), high=("high", "max"), low=("low", "min"), close=("close", "last"), volume=("volume", "sum"), n=("ts", "size"))
                f = f[f.n == width].drop(columns="n").rename_axis("ts").reset_index().assign(source="resampled_from_5m")
            parts.append(f.assign(timeframe=name))
        d = pd.concat(parts, ignore_index=True)
        d["ts_ms"] = d.ts.astype(np.int64) * 1000
        d["venue"], d["market_type"], d["native_id"], d["symbol"], d["base"] = VENUE, kind, sym, sym, base
        return task, d[[c.split()[0] for c in SCHEMA.split(", ")]], "partial" if current else "saved", rejected
    except Exception as exc:
        return task, None, "error_" + type(exc).__name__, 0


spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.rupaiyya_staging")
dbutils.fs.mkdirs(STAGE)
spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({SCHEMA}) USING DELTA")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CKPT} (market_type STRING, native_id STRING, month STRING, state STRING) USING DELTA")

found = markets()
months = [f"{y}-{m:02d}-01" for y in range(2021, datetime.now(timezone.utc).year + 1) for m in range(1, 13)]
months = [m for m in months if month_bounds(m)[0] < NOW]
final = {(r.market_type, r.native_id, r.month) for r in
         spark.table(CKPT).where("state IN ({})".format(",".join(f"'{s}'" for s in FINAL_STATES))).collect()}
queue = [(k, s, b, m) for k, s, b, listed in found for m in months
         if month_bounds(m)[1] > listed and (k, s, m) not in final]
current_month = months[-1]
def priority(task):
    kind, sym, base, month = task
    quote_ok = "USDT" in sym
    return (0 if base in MAJORS + ("XBT",) and quote_ok else 1 if quote_ok else 2, month, sym)
queue.sort(key=priority)
print("markets", len(found), "pending tasks", len(queue))

position, buffer, progress, size, rejected, total = 0, [], [], 0, 0, 0
flushed_at, flushes, errors_in_a_row = time.monotonic(), 0, 0


def flush():
    global buffer, progress, size, rejected, total, flushed_at, flushes
    if not progress:
        return
    began = flushed_at
    flushes += 1
    rows = size
    if buffer:
        data = pd.concat(buffer, ignore_index=True)
        path = f"{STAGE}/{RUN_ID}_{flushes}.parquet"
        data.to_parquet(path, index=False)
        condition = " AND ".join(f"t.{k}=s.{k}" for k in KEYS) + f" AND t.ts_ms BETWEEN {int(data.ts_ms.min())} AND {int(data.ts_ms.max())}"
        DeltaTable.forName(spark, TABLE).alias("t").merge(spark.read.parquet(path).alias("s"), condition).whenNotMatchedInsertAll().execute()
        dbutils.fs.rm(path)
    p = pd.DataFrame(progress, columns=["market_type", "native_id", "month", "state"])
    DeltaTable.forName(spark, CKPT).alias("t").merge(spark.createDataFrame(p).alias("s"),
        "t.market_type=s.market_type AND t.native_id=s.native_id AND t.month=s.month"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    states = Counter(p.state)
    with lock:
        reasons = {f"rej_{k}": n for k, n in REASONS.items() if n}
        REASONS.clear()
    total += rows
    spark.createDataFrame([(VENUE, RUN_ID, len(p), int(states["saved"] + states["partial"]), rows, rejected, len(queue) - position,
                            time.monotonic() - began, json.dumps({**states, **reasons}))],
        "venue STRING, run_id STRING, files INT, saved INT, rows_in_batch LONG, rows_rejected LONG, remaining LONG, seconds DOUBLE, states STRING"
    ).withColumn("logged_at", F.current_timestamp()).select(*spark.table(LOG).columns).write.mode("append").saveAsTable(LOG)
    buffer, progress, size, rejected, flushed_at = [], [], 0, 0, time.monotonic()


pool = ThreadPoolExecutor(max_workers=WORKERS)
active = set()
while True:
    while position < len(queue) and len(active) < WORKERS * 2 and time.monotonic() < DEADLINE and not stop.is_set():
        active.add(pool.submit(run, queue[position]))
        position += 1
    if not active:
        break
    done, active = wait(active, return_when=FIRST_COMPLETED)
    for future in done:
        task, frame, state, bad = future.result()
        if state == "deferred":
            continue
        errors_in_a_row = errors_in_a_row + 1 if state.startswith("error_") else 0
        if errors_in_a_row >= 60:
            stop.set()
        progress.append((task[0], task[1], task[3], state))
        rejected += bad
        if frame is not None:
            buffer.append(frame)
            size += len(frame)
    if time.monotonic() > DEADLINE:
        stop.set()
    if size >= 1_500_000 or len(progress) >= 1500 or (progress and time.monotonic() - flushed_at > (60 if flushes == 0 else 150)):
        flush()
flush()
dbutils.notebook.exit(json.dumps({"venue": VENUE, "markets": len(found), "rows_in_batches": total, "remaining": len(queue) - position}))
