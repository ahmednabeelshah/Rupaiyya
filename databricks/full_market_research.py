# Databricks notebook source
"""Research-only strategy tests against the independent Delta candle store."""
import hashlib
import json
import re
import time
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F, Window

START = time.monotonic()
HOUR = 3600000
TABLE = "workspace.default.rupaiyya_hourly_candles"
FILES = "workspace.default.rupaiyya_hourly_archive_files"
VOLUME = Path("/Volumes/workspace/default/rupaiyya")
ROOT = VOLUME / "independent_full_market_research"
ROOT.mkdir(parents=True, exist_ok=True)
# Rotate distinct mechanisms before trying a second horizon.
EXPERIMENTS = [
    (family, lookback, hold)
    for lookback in (48, 24, 72, 36, 96, 120, 168, 240, 336, 504, 720, 18)
    for hold in (6, 3, 12, 1, 2, 4, 8, 16, 24, 36)
    for family in ("compression_breakout", "trend_pullback", "mean_reversion",
                   "momentum_acceleration", "breakout")
    if hold <= lookback // 2
]
dbutils.widgets.text("experiment_source_sha256", "")
source_hash = dbutils.widgets.get("experiment_source_sha256")
if not re.fullmatch(r"[0-9a-f]{64}", source_hash):
    raise RuntimeError("Missing notebook fingerprint")

dbutils.widgets.text("batch_number", "")
dbutils.widgets.text("allow_partial", "false")
selected = dbutils.widgets.get("batch_number")
partial_allowed = dbutils.widgets.get("allow_partial") == "true"
if selected and (not selected.isdecimal() or not 1 <= int(selected) <= len(EXPERIMENTS)):
    raise ValueError("Invalid batch number")
inventory_path = VOLUME / "research_archive_inventory.json"
if not inventory_path.is_file() or not spark.catalog.tableExists(TABLE) or not spark.catalog.tableExists(FILES):
    dbutils.notebook.exit(json.dumps({"status": "DATA_UNAVAILABLE", "research_only": True}))
inventory = json.loads(inventory_path.read_text())
completed = {row.archive for row in spark.table(FILES).select("archive").collect()}
pending = sum(job[0] not in completed for job in inventory["jobs"])
if pending and not partial_allowed:
    dbutils.notebook.exit(json.dumps({"status": "BACKFILL_PENDING", "files_pending": pending,
                                     "catalog_markets": len(inventory["pairs"]), "research_only": True}))
version = DeltaTable.forName(spark, TABLE).history(1).select("version").first().version
bars = spark.read.option("versionAsOf", version).table(TABLE)
snapshot = f"{TABLE}@{version}"
for batch_number, (family, LOOKBACK, HOLD) in enumerate(EXPERIMENTS, 1):
    if selected and batch_number != int(selected):
        continue
    identity = json.dumps([source_hash, family, LOOKBACK, HOLD])
    fingerprint = hashlib.sha256(identity.encode()).hexdigest()
    checkpoint_file = ROOT / f"{fingerprint}.json"
    if pending or not checkpoint_file.is_file():
        break
    saved = json.loads(checkpoint_file.read_text())
    if saved.get("status") != "BATCH_COMPLETE" or saved.get("fingerprint") != fingerprint:
        raise RuntimeError("Invalid research checkpoint")
    if selected:
        dbutils.notebook.exit(saved)
else:
    dbutils.notebook.exit(json.dumps({"status": "ALL_BATCHES_COMPLETE", "research_only": True,
                                     "snapshot": snapshot, "catalog_markets": len(inventory["pairs"])}))
coverage = bars.agg(F.min("ts_ms").alias("first"), F.max("ts_ms").alias("last"),
                    F.count("*").alias("rows"), F.countDistinct("market_id").alias("markets")).first()
if not coverage.rows:
    dbutils.notebook.exit(json.dumps({"status": "DATA_UNAVAILABLE", "research_only": True}))
if not 0 < coverage.first < coverage.last:
    raise RuntimeError("Invalid snapshot time range")
bars = bars.withColumn("market_type", F.split("market_id", r"\|").getItem(1)).withColumn(
    "cohort", F.lit("BINANCE_ARCHIVE")
)
# Split each history cohort independently because recent venues have shorter histories.
periods = bars.groupBy("cohort", "market_type").agg(
    F.min("ts_ms").alias("first"), F.max("ts_ms").alias("last")
).withColumn("cut_a", (F.col("first") + .60 * (F.col("last") - F.col("first"))).cast("long")).withColumn(
    "cut_b", (F.col("first") + .80 * (F.col("last") - F.col("first"))).cast("long")
)

w = Window.partitionBy("market_id").orderBy("ts_ms")
prior = w.rowsBetween(-LOOKBACK, -1)
recent = w.rowsBetween(-max(3, LOOKBACK // 4), -1)
grid = bars.select(
    "*", F.lag("ts_ms", LOOKBACK).over(w).alias("lookback_ms"),
    F.lag("close", LOOKBACK).over(w).alias("trend_start"),
    F.lag("close").over(w).alias("previous_close"),
    F.lag("close", max(3, LOOKBACK // 4)).over(w).alias("recent_start"),
    F.stddev_pop("close").over(recent).alias("recent_std"),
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
if family == "compression_breakout":
    squeeze = F.try_divide(F.col("recent_std"), F.col("prior_std"))
    rules.append(("BASELINE_UNFILTERED_BREAKOUT", direction(above, below)))
    for threshold in (.40, .55, .70):
        compressed = squeeze <= threshold
        rules.append((f"COMPRESSION_BREAKOUT_{threshold:g}",
                      direction(above & compressed, below & compressed)))
elif family == "momentum_acceleration":
    trend = F.try_divide(F.col("previous_close"), F.col("trend_start")) - 1
    impulse = F.try_divide(F.col("close"), F.col("recent_start")) - 1
    rules.append(("BASELINE_SIGNED_TREND", direction(trend > 0, trend < 0)))
    acceleration = F.abs(impulse)
    for threshold in (1.0, 1.5, 2.0):
        faster = acceleration >= threshold * F.abs(trend) / 4
        rules.append((f"MOMENTUM_ACCELERATION_{threshold:g}",
                      direction((trend > 0) & (impulse > 0) & faster,
                                (trend < 0) & (impulse < 0) & faster)))
elif family == "breakout":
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
    dbutils.notebook.exit(json.dumps({"status": "INSUFFICIENT_HISTORY",
        "batch_number": batch_number, "snapshot_markets": coverage.markets,
        "snapshot_rows": coverage.rows, "research_only": True}))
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
    if not pending and not rule.startswith("BASELINE_") and all(development_pass(row) for row in dev):
        candidates.append({
            "cohort": cohort, "market_type": market_type, "rule": rule,
            "development_min_pf": min(row["profit_factor"] for row in dev),
        })
candidates.sort(key=lambda row: (-row["development_min_pf"], row["rule"]))
report = json.dumps({
    "snapshot_rows": coverage.rows, "snapshot_markets": coverage.markets,
    "first_ms": coverage.first, "last_ms": coverage.last, "split_cutoffs_ms": [row.asDict() for row in periods.collect()],
    "status": "SMOKE_TEST_COMPLETE" if pending else "BATCH_COMPLETE",
    "batch_number": batch_number, "files_pending": pending, "research_only": True, "batch": {"family": family, "lookback": LOOKBACK, "hold": HOLD},
    "snapshot": snapshot, "fingerprint": fingerprint, "entry": "next hourly open", "exit": f"{HOLD}th hourly bar close",
    "validation_scope": "Development-only hourly OHLCV screen; historical OOS excluded. Independent verified Binance spot and futures archives. Portfolio drawdown, actual funding and asset identity are unverified.",
    "seconds": round(time.monotonic() - START, 2), "rules_tested": len(rules),
    "development_candidates": candidates, "summary": summary,
}, allow_nan=False)
if not pending:
    if not dbutils.fs.put(str(checkpoint_file), report, False):
        raise RuntimeError("Checkpoint write failed")
    if checkpoint_file.read_text() != report:
        raise RuntimeError("Checkpoint readback mismatch")
print("RESEARCH_BATCH_COMPLETE", LOOKBACK, HOLD)
dbutils.notebook.exit(report)
