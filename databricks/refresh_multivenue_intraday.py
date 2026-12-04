# Databricks notebook source
# MAGIC %pip install ccxt==4.5.95 numba

# COMMAND ----------

"""Append venue-identified closed candles alongside the existing research files."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, urlopen
from xml.etree import ElementTree
from zipfile import ZipFile
import csv
import random
import re
import json
import time

import ccxt
import numpy as np
from numba import njit
from delta.tables import DeltaTable
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_multivenue_candles"
CATALOG = "workspace.default.rupaiyya_multivenue_markets"
VENUES = {"okx": "okx", "bybit": "bybit", "gate": "gate", "bitget": "bitget", "mexc": "mexc", "kucoin": "kucoin"}
BUCKETS = (
    "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision",
    "https://s3.ap-northeast-1.amazonaws.com/data.binance.vision",
)
DOWNLOAD = "https://data.binance.vision/"

INTERVALS = {"5m": 300000, "15m": 900000, "30m": 1800000}
START = int(datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp() * 1000)
AS_OF = int(datetime.now(timezone.utc).timestamp() * 1000)
DEADLINE = time.monotonic() + 840
dbutils.widgets.text("request_limit", "450")
REQUEST_LIMIT = min(900, max(1, int(dbutils.widgets.get("request_limit"))))
SCHEMA = "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, timeframe STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE"
KEYS = ("venue", "market_type", "native_id", "timeframe")

@njit(fastmath=False)
def valid_ohlcv(values):
    for row in values:
        t, o, h, l, c, v = row
        if (not np.isfinite(row).all() or l <= 0 or l > min(o, c)
                or h < max(o, c) or v < 0):
            return False
    return True

def venue_market(item):
    if item.get("active") is False or item.get("quote") != "USDT":
        return None
    if item.get("spot"):
        return "spot"
    if item.get("swap") and item.get("linear") and item.get("settle") == "USDT":
        return "perpetual"
    return None

def discover(venue, exchange_class):
    exchange = getattr(ccxt, exchange_class)({"enableRateLimit": True, "timeout": 9000})
    listings = {}
    for item in exchange.load_markets().values():
        kind = venue_market(item)
        if kind:
            listings[(kind, item["id"])] = (venue, kind, item["id"], item["symbol"], item["base"])
    return exchange, list(listings.values())

def fetch_bitget_history(market, frame, cursor):
    period = INTERVALS[frame]
    end = min(cursor + 100 * period, AS_OF // period * period)
    params = urlencode({"category": "SPOT" if market[1] == "spot" else "USDT-FUTURES",
                        "symbol": market[2], "interval": frame, "limit": 100,
                        "startTime": cursor, "endTime": end})
    request = Request("https://api.bitget.com/api/v3/market/history-candles?" + params)
    try:
        with urlopen(request, timeout=9) as response:
            payload = json.load(response)
    except HTTPError as exc:
        if exc.code in (403, 429, 451):
            raise ccxt.RateLimitExceeded(f"Bitget HTTP {exc.code}") from exc
        raise ccxt.BadRequest(f"Bitget HTTP {exc.code}") from exc
    except (URLError, TimeoutError) as exc:
        raise ccxt.NetworkError("Bitget history connection failed") from exc
    finally:
        time.sleep(0.10)
    if payload.get("code") != "00000":
        if str(payload.get("code")) in {"429", "40015", "40725"}:
            raise ccxt.RateLimitExceeded("Bitget history temporarily unavailable")
        raise ccxt.BadRequest("Bitget history returned an API error")
    return sorted([[int(row[0]), *map(float, row[1:6])] for row in payload["data"]], key=lambda row: row[0])


def fetch_venue(exchange, markets, last):
    rows, issues, processed, empty = [], Counter(), 0, 0
    requests = [(market, frame, last.get((*market[:3], frame), START - period) + period)
                for market in markets for frame, period in INTERVALS.items()
                if frame in exchange.timeframes]
    # Process never-seen markets first, then the oldest outstanding series.
    requests.sort(key=lambda item: (item[2], item[0][2], item[1]))
    day_number = AS_OF // 86400000
    # Rotate the start so permanently empty series cannot monopolize attempts.
    if len(requests) > REQUEST_LIMIT:
        offset = (day_number * REQUEST_LIMIT) % len(requests)
        requests = requests[offset:] + requests[:offset]
    for market, frame, cursor in requests:
        if time.monotonic() >= DEADLINE or processed >= REQUEST_LIMIT:
            break
        period = INTERVALS[frame]
        if cursor + period > AS_OF:
            continue
        processed += 1
        try:
            bars = (fetch_bitget_history(market, frame, cursor) if market[0] == "bitget"
                    else exchange.fetch_ohlcv(market[3], frame, since=cursor, limit=300))
        except (ccxt.PermissionDenied, ccxt.DDoSProtection, ccxt.RateLimitExceeded) as exc:
            issues[type(exc).__name__] += 1
            break
        except (ccxt.ExchangeError, ccxt.NetworkError) as exc:
            issues[type(exc).__name__] += 1
            continue
        if not bars:
            empty += 1
            continue
        good = [bar[:6] for bar in bars if cursor <= bar[0] and bar[0] + period <= AS_OF]
        if not good:
            empty += 1
            continue
        values = np.ascontiguousarray(good, dtype=np.float64)
        times = values[:, 0].astype(np.int64)
        if (not valid_ohlcv(values) or np.any(times % period)
                or np.any(times != values[:, 0]) or np.any(np.diff(times) <= 0)):
            issues["INVALID_OHLCV"] += 1
            continue
        if times[0] > cursor:
            issues["SOURCE_GAP"] += 1
        for timestamp, bar in zip(times, values):
            rows.append((*market, frame, int(timestamp), *map(float, bar[1:])))
    return rows, {"attempted": processed, "empty": empty, "issues": dict(issues)}

def fetch_bytes(urls, operation):
    retryable = {408, 429, 500, 502, 503, 504}
    for attempt in range(3):
        for url in urls:
            try:
                with urlopen(url, timeout=20) as response:
                    return response.read()
            except HTTPError as exc:
                if exc.code not in retryable:
                    raise RuntimeError(f"{operation} at {urlsplit(url).hostname}: HTTP {exc.code}") from exc
                error = f"HTTP {exc.code}"
            except (URLError, TimeoutError, ConnectionError) as exc:
                error = str(exc)
        if attempt < 2:
            time.sleep(2**attempt + random.random())
    raise RuntimeError(f"{operation} at {urlsplit(url).hostname}: {error}")


def listing(prefix, folders=False):
    params = {"list-type": "2", "prefix": prefix}
    if folders:
        params["delimiter"] = "/"
    path = "{*}CommonPrefixes/{*}Prefix" if folders else "{*}Contents/{*}Key"
    while True:
        urls = [bucket + "?" + urlencode(params) for bucket in BUCKETS]
        root = ElementTree.fromstring(fetch_bytes(urls, f"Listing archive prefix {prefix}"))
        yield from (item.text for item in root.findall(path))
        if root.findtext("{*}IsTruncated") != "true":
            break
        params["continuation-token"] = root.findtext("{*}NextContinuationToken")
        if not params["continuation-token"]:
            raise RuntimeError("Incomplete archive listing")

def archive_bars(kind, symbol, day):
    prefix = "data/spot" if kind == "spot" else "data/futures/um"
    period = "monthly" if day.day == 1 and day + timedelta(days=35) < datetime.now(timezone.utc).date() else "daily"
    stamp = day.strftime("%Y-%m" if period == "monthly" else "%Y-%m-%d")
    stem = f"{symbol}-5m-{stamp}"
    url = f"{DOWNLOAD}{prefix}/{period}/klines/{quote(symbol)}/5m/{quote(stem)}.zip"
    try:
        expected = fetch_bytes([url + ".CHECKSUM"], "Read Binance checksum").decode().split()[0]
        data = fetch_bytes([url], "Read Binance candle archive")
    except RuntimeError as exc:
        if isinstance(exc.__cause__, HTTPError) and exc.__cause__.code == 404:
            return None
        raise
    if sha256(data).hexdigest() != expected.lower():
        raise ValueError("Binance archive checksum mismatch")
    with ZipFile(BytesIO(data)) as archive, archive.open(stem + ".csv") as csvfile:
        raw = [line[:6] for line in csv.reader(row.decode("utf-8") for row in csvfile)
               if line and line[0] not in ("open_time", "open time")]
    if not raw:
        return None
    values = np.ascontiguousarray(raw, dtype=np.float64)
    times = values[:, 0].astype(np.int64)
    if np.any(times >= 10**14):
        if np.any(times < 10**14) or np.any(times % 1000):
            raise ValueError("Inconsistent Binance timestamp units")
        times //= 1000
    if not valid_ohlcv(values) or np.any(times % 300000) or np.any(np.diff(times) <= 0):
        raise ValueError("Invalid Binance OHLCV")
    return times, values[:, 1:]

@njit(fastmath=False)
def resample_archive(times, values, width):
    groups = times.size // width + 1
    out_times = np.empty(groups, dtype=np.int64)
    out_values = np.empty((groups, 5), dtype=np.float64)
    count = 0
    for i in range(times.size - width + 1):
        if times[i] % (width * 300000) or times[i + width - 1] - times[i] != (width - 1) * 300000:
            continue
        candles = values[i:i + width]
        out_times[count] = times[i]
        out_values[count, 0] = candles[0, 0]
        out_values[count, 1] = np.max(candles[:, 1])
        out_values[count, 2] = np.min(candles[:, 2])
        out_values[count, 3] = candles[-1, 3]
        out_values[count, 4] = np.sum(candles[:, 4])
        count += 1
    return out_times[:count], out_values[:count]

def collect_binance(last):
    today = datetime.now(timezone.utc).date()
    markets = []
    for kind, prefix in (("spot", "data/spot"), ("perpetual", "data/futures/um")):
        root = prefix + "/daily/klines/"
        for folder in listing(root, folders=True):
            symbol = folder[len(root):].rstrip("/")
            if re.fullmatch(r"[A-Z0-9]+USDT", symbol) and len(symbol) > 4:
                markets.append(("binance", kind, symbol, symbol, symbol[:-4]))
    jobs = []
    for market in markets:
        last_ms = last.get((*market[:3], "5m"), START - 300000)
        next_day = datetime.fromtimestamp((last_ms + 300000) / 1000, tz=timezone.utc).date()
        if next_day < today:
            jobs.append((next_day, market))
    jobs.sort()
    if len(jobs) > 64:
        start = (AS_OF // 86400000 * 64) % len(jobs)
        jobs = (jobs[start:] + jobs[:start])[:64]
    rows, issues = [], Counter()
    # Compile before parallel archive reads to avoid simultaneous JIT startup.
    resample_archive(np.empty(0, dtype=np.int64), np.empty((0, 5), dtype=np.float64), 3)
    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = [(m, pool.submit(archive_bars, m[1], m[2], day)) for day, m in jobs]
        for market, future in futures:
            try:
                result = future.result()
            except (RuntimeError, ValueError, URLError, TimeoutError) as exc:
                issues[type(exc).__name__] += 1
                continue
            if result is None:
                issues["ARCHIVE_NOT_PUBLISHED_OR_LISTING_INACTIVE"] += 1
                continue
            times, values = result
            for frame, period in INTERVALS.items():
                ts, data = (times, values) if frame == "5m" else resample_archive(times, values, period // 300000)
                cutoff = last.get((*market[:3], frame), START - period)
                rows.extend((*market, frame, int(t), *map(float, bar))
                            for t, bar in zip(ts, data) if cutoff < t and t + period <= AS_OF)
    return markets, rows, {"attempted_archives": len(jobs), "issues": dict(issues)}

spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({SCHEMA}) USING DELTA")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {CATALOG} (
    venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, observed_ms LONG
) USING DELTA""")
last = {tuple(row[key] for key in KEYS): row["last_ms"]
        for row in spark.table(TABLE).groupBy(*KEYS).agg(F.max("ts_ms").alias("last_ms")).collect()}
statuses = {}
wrote = 0
listed = 0
def store_candles(candles):
    incoming = spark.createDataFrame(candles, SCHEMA)
    condition = " AND ".join(f"t.{key}=s.{key}" for key in (*KEYS, "ts_ms"))
    DeltaTable.forName(spark, TABLE).alias("t").merge(
        incoming.alias("s"), condition
    ).whenNotMatchedInsertAll().execute()

with ThreadPoolExecutor(max_workers=len(VENUES) + 1) as pool:
    archive_future = pool.submit(collect_binance, last)
    discovering = {venue: pool.submit(discover, venue, cls) for venue, cls in VENUES.items()}
    fetching = {}
    for venue, future in discovering.items():
        try:
            exchange, markets = future.result()
        except (ccxt.ExchangeError, ccxt.NetworkError) as exc:
            statuses[venue] = {"discovery_error": type(exc).__name__}
            continue
        if not markets:
            statuses[venue] = {"discovery_error": "NO_ACTIVE_MARKETS"}
            continue
        listed += len(markets)
        fetching[pool.submit(fetch_venue, exchange, markets, last)] = (venue, markets)
    for future in as_completed(fetching):
        venue, markets = fetching[future]
        candles, status = future.result()
        status.update({"listed": len(markets), "incoming_rows": len(candles)})
        market_df = spark.createDataFrame([(*market, AS_OF) for market in markets],
            "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, observed_ms LONG")
        DeltaTable.forName(spark, CATALOG).alias("t").merge(
            market_df.alias("s"), "t.venue=s.venue AND t.market_type=s.market_type AND t.native_id=s.native_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        if candles:
            store_candles(candles)
            wrote += len(candles)
        statuses[venue] = status
    try:
        markets, candles, status = archive_future.result()
        listed += len(markets)
        if candles:
            store_candles(candles)
            wrote += len(candles)
        statuses["binance_archive"] = dict(status, listed=len(markets), incoming_rows=len(candles))
    except (RuntimeError, ValueError, URLError, TimeoutError) as exc:
        statuses["binance_archive"] = {"discovery_error": type(exc).__name__}
coverage = spark.table(TABLE).groupBy("timeframe").agg(
    F.max("ts_ms").alias("last_ms"), F.countDistinct("base").alias("base_symbols"),
    F.countDistinct("venue", "market_type", "native_id").alias("venue_markets")).collect()
dbutils.notebook.exit(json.dumps({"research_only": True,
    "status": "INCREMENTAL_REFRESH_COMPLETE" if wrote else "NO_NEW_CANDLES",
    "files": 0, "snapshot_rows": wrote, "snapshot_markets": listed,
    "results": {"as_of_utc_ms": AS_OF, "per_venue": statuses,
                "intervals": [row.asDict() for row in coverage]}}))
