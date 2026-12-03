# Databricks notebook source
"""Read-only mass backtest of hourly OHLCV hypotheses on the committed Quant V2 snapshot."""
import hashlib
import re
import json
import time
from pathlib import Path

from pyspark.sql import functions as F, Window

START = time.monotonic()
HOUR = 3_600_000
MANIFEST = Path(
    "/Volumes/workspace/default/rupaiyya/universal_quant_v1/compact_v2/"
    "a2a3c93c18928befc4d936c79a7580ebfe1700ca67839e870f574051e2c1be66.json"
)

VERSION = "v1"
BATCHES = [(12, 6), (12, 12), (24, 6), (48, 6), (48, 12), (48, 24), (96, 12), (96, 24)]
dbutils.widgets.text("experiment_source_sha256", "")
source_hash = dbutils.widgets.get("experiment_source_sha256")
if not re.fullmatch(r"[0-9a-f]{64}", source_hash):
    raise RuntimeError("Missing experiment notebook fingerprint")
fingerprint = hashlib.sha256(source_hash.encode() + MANIFEST.read_bytes()).hexdigest()
CHECKPOINT = MANIFEST.parent / "autonomous_research_v1" / fingerprint
dbutils.fs.mkdirs(str(CHECKPOINT))
existing = set()
for item in dbutils.fs.ls(str(CHECKPOINT)):
    if item.name.startswith(f"{VERSION}_{MANIFEST.stem}_") and item.name.endswith(".json"):
        saved = json.loads(Path(item.path.removeprefix("dbfs:")).read_text())
        if saved.get("status") != "BATCH_COMPLETE" or saved.get("snapshot") != MANIFEST.stem or saved.get("fingerprint") != fingerprint:
            raise RuntimeError("Invalid checkpoint")
        batch = saved["batch"]
        if item.name != f"{VERSION}_{MANIFEST.stem}_{batch['lookback']}_{batch['hold']}.json":
            raise RuntimeError("Checkpoint identity mismatch")
        existing.add(item.name)
pending = [(lookback, hold) for lookback, hold in BATCHES
           if f"{VERSION}_{MANIFEST.stem}_{lookback}_{hold}.json" not in existing]
if not pending:
    dbutils.notebook.exit(json.dumps({"status": "ALL_BATCHES_COMPLETE", "research_only": True}))
LOOKBACK, HOLD = pending[0]
checkpoint_file = CHECKPOINT / f"{VERSION}_{MANIFEST.stem}_{LOOKBACK}_{HOLD}.json"
receipt = json.loads(MANIFEST.read_text())
paths = [str(MANIFEST.parent / item["path"]) for item in receipt["parquet"]]
if not paths or len(set(paths)) != len(paths):
    raise RuntimeError("Invalid committed Parquet inventory")
bars = spark.read.option("basePath", str(MANIFEST.parent / receipt["parquet"][0]["path"].split("/bars/")[0] / "bars")).parquet(*paths).select(
    "market_id", "ts_ms", "open", "high", "low", "close", "volume"
)
coverage = bars.agg(F.min("ts_ms").alias("first"), F.max("ts_ms").alias("last"),
                    F.count("*").alias("rows"), F.countDistinct("market_id").alias("markets")).first()
if (coverage.rows, coverage.markets) != (receipt["rows"], receipt["markets"]):
    raise RuntimeError("Snapshot does not match the committed manifest")
if not 0 < coverage.first < coverage.last:
    raise RuntimeError("Invalid snapshot time range")
venue = F.split("market_id", r"\|")[0]
bars = bars.withColumn("venue", venue).withColumn("market_type", F.split("market_id", r"\|")[1]).withColumn(
    "cohort", F.when(F.col("venue") == "binance_legacy", "LEGACY").otherwise("OTHER_VENUES")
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
for multiplier in (1.0, 1.25, 1.5, 1.75, 2.0, 2.5):
    volume_ok = (F.col("prior_volume") > 0) & (F.col("volume") >= multiplier * F.col("prior_volume"))
    rules.append((f"VOLUME_BREAKOUT_{LOOKBACK}_{multiplier:g}", direction(above & volume_ok, below & volume_ok)))
for width in (1.0, 1.5, 2.0, 2.5, 3.0):
    lower = F.col("close") < F.col("prior_mean") - width * F.col("prior_std")
    upper = F.col("close") > F.col("prior_mean") + width * F.col("prior_std")
    rules.append((f"MEAN_REVERSION_{LOOKBACK}_{width:g}", direction(lower & std, upper & std)))
rules.append((f"BREAKOUT_{LOOKBACK}", direction(above, below)))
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
    "status": "BATCH_COMPLETE", "research_only": True, "batch": {"lookback": LOOKBACK, "hold": HOLD},
    "snapshot": MANIFEST.stem, "fingerprint": fingerprint, "entry": "next hourly open", "exit": f"{HOLD}th hourly bar close",
    "validation_scope": "Development-only hourly OHLCV screen; historical OOS excluded. Base snapshot only, not repair overlay. Portfolio drawdown, actual funding and asset identity are unverified.",
    "seconds": round(time.monotonic() - START, 2), "rules_tested": len(rules),
    "development_candidates": candidates, "summary": summary,
}, allow_nan=False)
if not dbutils.fs.put(str(checkpoint_file), report, False):
    raise RuntimeError("Checkpoint write failed")
if checkpoint_file.read_text() != report:
    raise RuntimeError("Checkpoint readback mismatch")
print("RESEARCH_BATCH_COMPLETE", LOOKBACK, HOLD)
dbutils.notebook.exit(report)
