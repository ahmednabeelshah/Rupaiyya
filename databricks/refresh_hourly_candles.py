# Databricks notebook source
"""Refresh the independent hourly research tables from exchange archives."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import urlopen
from xml.etree import ElementTree
from zipfile import ZipFile
import csv
import json
import math
import re
import random
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

BUCKETS = (
    "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision",
    "https://s3.ap-northeast-1.amazonaws.com/data.binance.vision",
)
DOWNLOAD = "https://data.binance.vision/"
VOLUME = "/Volumes/workspace/default/rupaiyya"
CANDLES = "workspace.default.rupaiyya_hourly_candles"
FILES = "workspace.default.rupaiyya_hourly_archive_files"
CATALOG = VOLUME + "/research_coin_universe.json"
START = date(2021, 1, 1)
TODAY = datetime.now(timezone.utc).date()
HOUR = 3600000
SOURCES = {"spot": "data/spot", "usd_m": "data/futures/um", "coin_m": "data/futures/cm"}
SCHEMA = "market_id STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE"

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

def market_inventory(kind, source):
    markets = {}
    for period in ("daily", "monthly"):
        prefix = f"{source}/{period}/klines/"
        for folder in listing(prefix, folders=True):
            symbol = folder[len(prefix):].rstrip("/")
            if re.fullmatch(r"[\w-]+", symbol):
                markets.setdefault(symbol, set()).add(period)
    return [(kind, source, symbol, sorted(periods)) for symbol, periods in sorted(markets.items())]

def archives(market):
    kind, source, symbol, periods = market
    market_id = f"binance|{kind}|{symbol}"
    jobs = []
    latest_month = None
    for period in periods[::-1]:  # Establish monthly coverage before adding daily files.
        prefix = f"{source}/{period}/klines/{symbol}/1h/{symbol}-1h-"
        suffix = r"\d{4}-\d{2}" if period == "monthly" else r"\d{4}-\d{2}-\d{2}"
        listing_prefix = prefix
        if period == "daily":
            # Recently listed markets may only have daily archives.
            first_daily = (TODAY.replace(day=1) - timedelta(days=1)).replace(day=1)
            months = sorted({str(first_daily), str(TODAY.replace(day=1))})
            keys = (key for month in months for key in listing(prefix + month[:7]))
        else:
            keys = listing(listing_prefix)
        for key in keys:
            match = re.fullmatch(re.escape(prefix) + f"({suffix})" + r"\.zip", key)
            if not match:
                continue
            stamp = match.group(1)
            day = date.fromisoformat(stamp if period == "daily" else stamp + "-01")
            if not START <= day < TODAY:
                continue
            if period == "monthly":
                if day >= TODAY.replace(day=1):
                    continue
                latest_month = max(latest_month or day, day)
            elif latest_month and day.replace(day=1) <= latest_month:
                continue
            jobs.append((key, market_id, day, period))
    return jobs

def download(job):
    key, market_id, day, period = job
    url = DOWNLOAD + quote(key)
    expected = fetch_bytes([url + ".CHECKSUM"], f"Fetching checksum for {key}").decode().split()[0].lower()
    payload = fetch_bytes([url], f"Downloading archive {key}")
    if sha256(payload).hexdigest() != expected:
        raise RuntimeError(f"Checksum mismatch: {key}")
    start = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()) * 1000
    stop_day = day + timedelta(days=1) if period == "daily" else (
        day.replace(day=28) + timedelta(days=4)
    ).replace(day=1)
    stop = int(datetime(stop_day.year, stop_day.month, stop_day.day, tzinfo=timezone.utc).timestamp()) * 1000
    rows = []
    with ZipFile(BytesIO(payload)) as archive:
        with archive.open(key.rsplit("/", 1)[1].removesuffix(".zip") + ".csv") as stream:
            for row in csv.reader(line.decode("utf-8") for line in stream):
                if row[0] in ("open_time", "open time"):
                    continue
                ts = int(row[0])
                if ts >= 10**14:
                    if ts % 1000:
                        raise RuntimeError(f"Off-grid timestamp: {key}")
                    ts //= 1000
                o, h, l, c, v = map(float, row[1:6])
                if not (start <= ts < stop and ts % HOUR == 0 and
                        all(map(math.isfinite, (o, h, l, c, v))) and
                        0 < l <= min(o, c) <= max(o, c) <= h and v >= 0 and
                        (not rows or ts > rows[-1][1])):
                    raise RuntimeError(f"Invalid candle: {key}")
                rows.append((market_id, ts, o, h, l, c, v))
    if not rows:
        raise RuntimeError(f"Empty archive: {key}")
    return (key, expected), rows

inventory_path = VOLUME + "/research_archive_inventory.json"
try:
    with open(inventory_path, encoding="utf-8") as stream:
        inventory = json.load(stream)
except FileNotFoundError:
    inventory = {}
if inventory.get("as_of") != TODAY.isoformat():
    with ThreadPoolExecutor(max_workers=8) as pool:
        markets = [item for records in pool.map(lambda pair: market_inventory(*pair), SOURCES.items())
                   for item in records]
        jobs = [item for records in pool.map(archives, markets) for item in records]
    if not jobs:
        raise RuntimeError("No hourly archives discovered")
    inventory = {"as_of": TODAY.isoformat(),
                 "pairs": sorted({job[1] for job in jobs}),
                 "jobs": [(key, market, day.isoformat(), period) for key, market, day, period in jobs]}
    dbutils.fs.put(CATALOG, json.dumps({"as_of": inventory["as_of"], "market_ids": inventory["pairs"]}), True)
    dbutils.fs.put(inventory_path, json.dumps(inventory), True)

spark.sql(f"CREATE TABLE IF NOT EXISTS {CANDLES} ({SCHEMA}) USING DELTA")
spark.sql(f"CREATE TABLE IF NOT EXISTS {FILES} (archive STRING, sha256 STRING) USING DELTA")
completed = {row.archive for row in spark.table(FILES).select("archive").collect()}
pending = [job for job in inventory["jobs"] if job[0] not in completed]
pending.sort(key=lambda job: (job[3] != "daily", job[2], job[1]))
failures = []
processed = 0
session_started = datetime.now(timezone.utc)
with ThreadPoolExecutor(max_workers=8) as pool:
    for offset in range(0, min(len(pending), 4096), 256):
        if (datetime.now(timezone.utc) - session_started).total_seconds() > 720:
            break
        batch = pending[offset:offset + 256]
        futures = [(key, pool.submit(download, (key, market, date.fromisoformat(day), period)))
                   for key, market, day, period in batch]
        receipts, rows = [], []
        for key, future in futures:
            try:
                receipt, candles = future.result()
            except Exception as exc:
                failures.append((key, type(exc).__name__, str(exc)[:140]))
                continue
            receipts.append(receipt)
            rows.extend(candles)
        if rows:
            source = spark.createDataFrame(rows, SCHEMA).dropDuplicates(["market_id", "ts_ms"])
            DeltaTable.forName(spark, CANDLES).alias("target").merge(
                source.alias("source"), "target.market_id = source.market_id AND target.ts_ms = source.ts_ms"
            ).whenNotMatchedInsertAll().execute()
            ledger = spark.createDataFrame(receipts, "archive STRING, sha256 STRING")
            DeltaTable.forName(spark, FILES).alias("target").merge(
                ledger.alias("source"), "target.archive = source.archive"
            ).whenNotMatchedInsertAll().execute()
            processed += len(receipts)
coverage = spark.table(CANDLES).agg(F.countDistinct("market_id").alias("markets"),
    F.min("ts_ms").alias("first_ms"), F.max("ts_ms").alias("last_ms")).first().asDict()
outstanding = len(pending) - processed
dbutils.notebook.exit(json.dumps({"status": "CANDLES_REFRESHED", "research_only": True,
    "catalog_markets": len(inventory["pairs"]), "files_added": processed, "files_pending": outstanding,
    "archive_errors": len(failures), "error_examples": failures[:3], **coverage}))
