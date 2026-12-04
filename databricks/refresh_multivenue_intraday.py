# Databricks notebook source
# MAGIC %pip install ccxt==4.5.95 numba

# COMMAND ----------

"""Append venue-identified closed candles alongside the existing research files."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import time

import ccxt
import numpy as np
from numba import njit
from delta.tables import DeltaTable
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_multivenue_candles"
CATALOG = "workspace.default.rupaiyya_multivenue_markets"
VENUES = {"binance": "binance", "okx": "okx", "bybit": "bybit", "gate": "gate", "bitget": "bitget"}
INTERVALS = {"5m": 300000, "15m": 900000, "30m": 1800000}
START = int(datetime(2026, 11, 1, tzinfo=timezone.utc).timestamp() * 1000)
AS_OF = int(datetime.now(timezone.utc).timestamp() * 1000)
DEADLINE = time.monotonic() + 840
dbutils.widgets.text("request_limit", "450")
REQUEST_LIMIT = min(450, max(1, int(dbutils.widgets.get("request_limit"))))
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

def fetch_venue(exchange, markets, last):
    rows, issues, processed, empty = [], Counter(), 0, 0
    requests = [(market, frame, last.get((*market[:3], frame), START - period) + period)
                for market in markets for frame, period in INTERVALS.items()
                if frame in exchange.timeframes]
    # Process never-seen markets first, then the oldest outstanding series.
    requests.sort(key=lambda item: ((*item[0][:3], item[1]) in last, item[2], item[0][2]))
    for market, frame, cursor in requests:
        if time.monotonic() >= DEADLINE or processed >= REQUEST_LIMIT:
            break
        period = INTERVALS[frame]
        if cursor + period > AS_OF:
            continue
        processed += 1
        try:
            bars = exchange.fetch_ohlcv(market[3], frame, since=cursor, limit=300)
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

spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({SCHEMA}) USING DELTA")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {CATALOG} (
    venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, observed_ms LONG
) USING DELTA""")
last = {tuple(row[key] for key in KEYS): row["last_ms"]
        for row in spark.table(TABLE).groupBy(*KEYS).agg(F.max("ts_ms").alias("last_ms")).collect()}
statuses = {}
wrote = 0
listed = 0
with ThreadPoolExecutor(max_workers=len(VENUES)) as pool:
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
        fetching[venue] = pool.submit(fetch_venue, exchange, markets, last), markets
    for venue, (future, markets) in fetching.items():
        candles, status = future.result()
        status.update({"listed": len(markets), "incoming_rows": len(candles)})
        market_df = spark.createDataFrame([(*market, AS_OF) for market in markets],
            "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, observed_ms LONG")
        DeltaTable.forName(spark, CATALOG).alias("t").merge(
            market_df.alias("s"), "t.venue=s.venue AND t.market_type=s.market_type AND t.native_id=s.native_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        if candles:
            incoming = spark.createDataFrame(candles, SCHEMA)
            condition = " AND ".join(f"t.{key}=s.{key}" for key in (*KEYS, "ts_ms"))
            DeltaTable.forName(spark, TABLE).alias("t").merge(
                incoming.alias("s"), condition
            ).whenNotMatchedInsertAll().execute()
            wrote += len(candles)
        statuses[venue] = status
coverage = spark.table(TABLE).groupBy("timeframe").agg(
    F.max("ts_ms").alias("last_ms"), F.countDistinct("base").alias("base_symbols"),
    F.countDistinct("venue", "market_type", "native_id").alias("venue_markets")).collect()
dbutils.notebook.exit(json.dumps({"research_only": True,
    "status": "INCREMENTAL_REFRESH_COMPLETE" if wrote else "NO_NEW_CANDLES",
    "files": 0, "snapshot_rows": wrote, "snapshot_markets": listed,
    "results": {"as_of_utc_ms": AS_OF, "per_venue": statuses,
                "intervals": [row.asDict() for row in coverage]}}))
