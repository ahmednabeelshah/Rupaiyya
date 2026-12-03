# Databricks notebook source
"""Read-only mass backtest of hourly OHLCV hypotheses on independent exchange archives."""
import hashlib
import re
import json
import time
from pathlib import Path

from pyspark.sql import functions as F, Window

START = time.monotonic()
HOUR = 3_600_000
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from io import BytesIO
from urllib.error import HTTPError
from urllib.request import urlopen
from zipfile import ZipFile
import calendar
import csv
import math

ROOT = Path("/Volumes/workspace/default/rupaiyya/independent_futures_v1")
CACHE = ROOT / "archive_cache"
CACHE.mkdir(parents=True, exist_ok=True)
SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
START_YEAR = 2021
EXPERIMENTS = [(family, lookback, hold)
               for lookback in (24, 48, 72, 96)
               for hold in (3, 6, 12)
               for family in ("trend_pullback", "breakout", "mean_reversion")]
dbutils.widgets.text("experiment_source_sha256", "")
source_hash = dbutils.widgets.get("experiment_source_sha256")
if not re.fullmatch(r"[0-9a-f]{64}", source_hash):
    raise RuntimeError("Missing notebook fingerprint")

def fetch(job):
    symbol, year, month, day = job
    period = "daily" if day else "monthly"
    stamp = f"{year:04d}-{month:02d}" + (f"-{day:02d}" if day else "")
    filename = f"{symbol}-1h-{stamp}.zip"
    archive = f"https://data.binance.vision/data/futures/um/{period}/klines/{symbol}/1h/{filename}"
    cache = CACHE / filename
    checksum = CACHE / (filename + ".sha256")
    if cache.is_file() and checksum.is_file():
        raw, expected = cache.read_bytes(), checksum.read_text()
    else:
        with urlopen(archive + ".CHECKSUM", timeout=20) as response:
            expected = response.read().decode().split()[0].lower()
        with urlopen(archive, timeout=20) as response:
            raw = response.read()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != expected:
        raise RuntimeError(f"Checksum mismatch: {filename}")
    start = int(datetime(year, month, day or 1, tzinfo=timezone.utc).timestamp()) * 1000
    hours = 24 if day else calendar.monthrange(year, month)[1] * 24
    records = []
    with ZipFile(BytesIO(raw)) as bundle:
        with bundle.open(filename.replace(".zip", ".csv")) as data:
            for row in csv.reader(line.decode("utf-8") for line in data):
                if row[0] in ("open_time", "open time"):
                    continue
                ts = int(row[0])
                o, h, l, close, volume = map(float, row[1:6])
                if not all(math.isfinite(x) for x in (o, h, l, close, volume)) or not (0 < l <= min(o, close) <= max(o, close) <= h and volume >= 0):
                    raise RuntimeError(f"Invalid OHLCV: {filename}")
                records.append((f"binance_archive|perp|{symbol}", ts, o, h, l, close, volume))
    timestamps = [row[1] for row in records]
    if not timestamps or timestamps != sorted(set(timestamps)) or any(
        ts < start or ts >= start + hours * HOUR or (ts - start) % HOUR for ts in timestamps
    ):
        raise RuntimeError(f"Missing, duplicate, or off-grid candles: {filename}")
    missing_hours = hours - len(timestamps)
    if not cache.exists() or not checksum.exists():
        cache.write_bytes(raw)
        checksum.write_text(digest)
    return filename, digest, records, missing_hours

now = datetime.now(timezone.utc)
# End at the month before last to allow publication time.
months = [(y, m) for y in range(START_YEAR, now.year + 1) for m in range(1, 13)
          if 12 * y + m < 12 * now.year + now.month - 1]
y, m = months[-1]
tail = datetime(y + (m == 12), m % 12 + 1, 1, tzinfo=timezone.utc).date()
days = [tail + timedelta(days=i) for i in range((now.date() - tail).days)]
jobs = [(symbol, y, m, 0) for symbol in SYMBOLS for y, m in months]
jobs += [(symbol, day.year, day.month, day.day) for symbol in SYMBOLS for day in days]

def fetch_available(job):
    try:
        return fetch(job)
    except HTTPError as exc:
        symbol, y, m, day = job
        if exc.code == 404 and day and (now.date() - datetime(y, m, day).date()).days <= 2:
            return (f"{symbol}-{y:04d}-{m:02d}-{day:02d}", "NOT_PUBLISHED", [], 24)
        raise

with ThreadPoolExecutor(max_workers=8) as pool:
    loaded = list(pool.map(fetch_available, jobs))
inventory = [(name, sha) for name, sha, _, _ in loaded]
snapshot = hashlib.sha256(json.dumps(inventory).encode()).hexdigest()
for family, LOOKBACK, HOLD in EXPERIMENTS:
    identity = json.dumps([snapshot, source_hash, family, LOOKBACK, HOLD])
    fingerprint = hashlib.sha256(identity.encode()).hexdigest()
    checkpoint_file = ROOT / f"{fingerprint}.json"
    if not checkpoint_file.is_file():
        break
    saved = json.loads(checkpoint_file.read_text())
    if saved.get("status") != "BATCH_COMPLETE" or saved.get("fingerprint") != fingerprint:
        raise RuntimeError("Invalid independent checkpoint")
else:
    dbutils.notebook.exit(json.dumps({"status": "ALL_BATCHES_COMPLETE", "research_only": True,
                                     "snapshot": snapshot, "snapshot_rows": sum(len(x[2]) for x in loaded)}))
records = [row for _, _, rows, _ in loaded for row in rows]
bars = spark.createDataFrame(records, "market_id STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE")
coverage = bars.agg(F.min("ts_ms").alias("first"), F.max("ts_ms").alias("last"),
                    F.count("*").alias("rows"), F.countDistinct("market_id").alias("markets")).first()
if (coverage.rows, coverage.markets) != (len(records), len(SYMBOLS)):
    raise RuntimeError("Independent snapshot count mismatch")
if not 0 < coverage.first < coverage.last:
    raise RuntimeError("Invalid snapshot time range")
venue = F.split("market_id", r"\|")[0]
bars = bars.withColumn("venue", venue).withColumn("market_type", F.split("market_id", r"\|")[1]).withColumn(
    "cohort", F.lit("BINANCE_ARCHIVE")
).where(~((F.col("venue") == "kucoin") & (F.col("market_type") == "perp")))
# Split each history cohort independently because recent venues have shorter histories.
periods = bars.groupBy("cohort", "market_type").agg(
    F.min("ts_ms").alias("first"), F.max("ts_ms").alias("last")
).withColumn("cut_a", (F.col("first") + .60 * (F.col("last") - F.col("first"))).cast("long")).withColumn(
    "cut_b", (F.col("first") + .80 * (F.col("last") - F.col("first"))).cast("long")
)

w = Window.partitionBy("market_id").orderBy("ts_ms")
prior = w.rowsBetween(-LOOKBACK, -1)
grid = bars.select(
    "*", F.lag("ts_ms", LOOKBACK).over(w).alias("lookback_ms"),
    F.lag("close", LOOKBACK).over(w).alias("trend_start"),
    F.lag("close").over(w).alias("previous_close"),
    F.max("high").over(prior).alias("prior_high"),
    F.min("low").over(prior).alias("prior_low"),
    F.avg("close").over(prior).alias("prior_mean"),
    F.stddev_pop("close").over(prior).alias("prior_std"),
    F.avg("volume").over(prior).alias("prior_volume"),
    F.lead("open").over(w).alias("entry"),
    F.lead("ts_ms", HOLD).over(w).alias("exit_ms"),
    F.lead("close", HOLD).over(w).alias("exit"),
).where(
    (F.col("ts_ms") - F.col("lookback_ms") == LOOKBACK * HOUR) &
    (F.col("exit_ms") - F.col("ts_ms") == HOLD * HOUR) &
    (F.pmod(F.col("ts_ms"), F.lit(HOLD * HOUR)) == 0) &
    (F.col("entry") > 0) & (F.col("exit") > 0)
)
grid = grid.join(F.broadcast(periods), ["cohort", "market_type"]).withColumn(
    "split", F.when(F.col("exit_ms") + HOUR <= F.col("cut_a"), "IS")
    .when((F.col("ts_ms") >= F.col("cut_a")) & (F.col("exit_ms") + HOUR <= F.col("cut_b")), "VALIDATION")
    .when(F.col("ts_ms") >= F.col("cut_b"), "HISTORICAL_OOS")
).where(F.col("split").isin("IS", "VALIDATION"))

def direction(long, short):
    return F.when(long, 1).when(short, -1).otherwise(0)

above = F.col("close") > F.col("prior_high")
below = F.col("close") < F.col("prior_low")
std = F.col("prior_std") > 0
rules = []
if family == "breakout":
    for multiplier in (1.0, 1.25, 1.5, 2.0):
        volume_ok = (F.col("prior_volume") > 0) & (F.col("volume") >= multiplier * F.col("prior_volume"))
        rules.append((f"VOLUME_BREAKOUT_{LOOKBACK}_{multiplier:g}", direction(above & volume_ok, below & volume_ok)))
elif family == "mean_reversion":
    for width in (1.0, 1.5, 2.0, 2.5):
        lower = F.col("close") < F.col("prior_mean") - width * F.col("prior_std")
        upper = F.col("close") > F.col("prior_mean") + width * F.col("prior_std")
        rules.append((f"MEAN_REVERSION_{LOOKBACK}_{width:g}", direction(lower & std, upper & std)))
else:
    trend = F.try_divide(F.col("previous_close"), F.col("trend_start")) - 1
    depth = F.try_divide(F.col("close") - F.col("prior_mean"), F.col("prior_std"))
    for floor in (.02, .04):
        for width in (.75, 1.25):
            rules.append((f"TREND_PULLBACK_{LOOKBACK}_{floor:g}_{width:g}",
                          direction((trend >= floor) & (depth <= -width), (trend <= -floor) & (depth >= width))))
signals = grid.select(
    "market_id", "cohort", "market_type", "split", "entry", "exit",
    F.explode(F.array(*[F.struct(F.lit(name).alias("rule"), side.alias("side"))
                        for name, side in rules])).alias("rule_signal"),
).select("*", "rule_signal.*").where((F.col("side") != 0) & ((F.col("market_type") != "spot") | (F.col("side") > 0)))
returns = signals.withColumn("gross", F.col("side") * (F.col("exit") / F.col("entry") - 1)).select(
    "market_id", "cohort", "market_type", "split", "rule", F.explode(F.array(
        F.struct(F.lit("BASE").alias("cost_case"), (F.col("gross") - .0021).alias("net")),
        F.struct(F.lit("STRESS").alias("cost_case"), (F.col("gross") - .0042).alias("net")),
    )).alias("scenario"),
).select("*", "scenario.*")

def metrics(groups):
    return returns.groupBy(*groups).agg(
        F.count("*").alias("trades"), F.countDistinct("market_id").alias("markets"),
        F.avg("net").alias("mean_net_return"),
        F.avg((F.col("net") > 0).cast("double")).alias("win_rate"),
        F.try_divide(F.sum(F.greatest(F.col("net"), F.lit(0))),
                     F.sum(-F.least(F.col("net"), F.lit(0)))).alias("profit_factor"),
    ).orderBy(*groups)

summary = [row.asDict() for row in metrics(["cohort", "market_type", "split", "rule", "cost_case"]).collect()]
if not summary:
    raise RuntimeError("No eligible signals in the committed snapshot")
grouped = {}
for row in summary:
    if row["cost_case"] == "STRESS":
        key = (row["cohort"], row["market_type"], row["rule"])
        grouped.setdefault(key, {})[row["split"]] = row

def development_pass(row):
    return (row is not None and row["trades"] >= 100 and row["markets"] >= 10
            and row["mean_net_return"] > 0 and (row["profit_factor"] or 0) > 1.35)

# Rank only on IS and validation; no OOS inspection.
candidates = []
for (cohort, market_type, rule), periods_by_name in grouped.items():
    dev = [periods_by_name.get(name) for name in ("IS", "VALIDATION")]
    if all(development_pass(row) for row in dev):
        candidates.append({
            "cohort": cohort, "market_type": market_type, "rule": rule,
            "development_min_pf": min(row["profit_factor"] for row in dev),
        })
candidates.sort(key=lambda row: (-row["development_min_pf"], row["rule"]))
report = json.dumps({
    "snapshot_rows": coverage.rows, "snapshot_markets": coverage.markets,
    "first_ms": coverage.first, "last_ms": coverage.last, "split_cutoffs_ms": [row.asDict() for row in periods.collect()],
    "status": "BATCH_COMPLETE", "research_only": True, "batch": {"family": family, "lookback": LOOKBACK, "hold": HOLD},
    "snapshot": snapshot, "fingerprint": fingerprint, "archive_files": len(inventory), "missing_hours": sum(missing for _, _, _, missing in loaded), "entry": "next hourly open", "exit": f"{HOLD}th hourly bar close",
    "validation_scope": "Development-only hourly OHLCV screen; historical OOS excluded. Independent verified Binance USD-M archive; pilot universe of BTC, ETH and SOL. Portfolio drawdown, actual funding and asset identity are unverified.",
    "seconds": round(time.monotonic() - START, 2), "rules_tested": len(rules),
    "development_candidates": candidates, "summary": summary,
}, allow_nan=False)
if not dbutils.fs.put(str(checkpoint_file), report, False):
    raise RuntimeError("Checkpoint write failed")
if checkpoint_file.read_text() != report:
    raise RuntimeError("Checkpoint readback mismatch")
print("RESEARCH_BATCH_COMPLETE", LOOKBACK, HOLD)
dbutils.notebook.exit(report)
