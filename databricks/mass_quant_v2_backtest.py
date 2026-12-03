# Databricks notebook source
"""Read-only mass backtest of hourly OHLCV hypotheses on the committed Quant V2 snapshot."""
import json
import time
from pathlib import Path

from pyspark.sql import functions as F, Window

START = time.monotonic()
HOUR = 3_600_000
HOLD = 12
MANIFEST = Path(
    "/Volumes/workspace/default/rupaiyya/universal_quant_v1/compact_v2/"
    "a2a3c93c18928befc4d936c79a7580ebfe1700ca67839e870f574051e2c1be66.json"
)

# Confirm endpoint arithmetic on a fixed grid before reading the snapshot.
assert (24 + 1 + HOLD - 1) * HOUR == 36 * HOUR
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
prior = w.rowsBetween(-24, -1)
grid = bars.select(
    "*", F.lag("ts_ms", 24).over(w).alias("lookback_ms"),
    F.max("high").over(prior).alias("prior_high"),
    F.min("low").over(prior).alias("prior_low"),
    F.avg("close").over(prior).alias("prior_mean"),
    F.stddev_pop("close").over(prior).alias("prior_std"),
    F.avg("volume").over(prior).alias("prior_volume"),
    F.lead("open").over(w).alias("entry"),
    F.lead("ts_ms", HOLD).over(w).alias("exit_ms"),
    F.lead("close", HOLD).over(w).alias("exit"),
).where(
    (F.col("ts_ms") - F.col("lookback_ms") == 24 * HOUR) &
    (F.col("exit_ms") - F.col("ts_ms") == HOLD * HOUR) &
    (F.pmod(F.col("ts_ms"), F.lit(HOLD * HOUR)) == 0) &
    (F.col("entry") > 0) & (F.col("exit") > 0)
)
grid = grid.join(F.broadcast(periods), ["cohort", "market_type"]).withColumn(
    "split", F.when(F.col("exit_ms") + HOUR <= F.col("cut_a"), "IS")
    .when((F.col("ts_ms") >= F.col("cut_a")) & (F.col("exit_ms") + HOUR <= F.col("cut_b")), "VALIDATION")
    .when(F.col("ts_ms") >= F.col("cut_b"), "HISTORICAL_OOS")
).where(F.col("split").isNotNull())

def direction(long, short):
    return F.when(long, 1).when(short, -1).otherwise(0)

above = F.col("close") > F.col("prior_high")
below = F.col("close") < F.col("prior_low")
std = F.col("prior_std") > 0
rules = []
for multiplier in (1.0, 1.25, 1.5, 1.75, 2.0, 2.5):
    volume_ok = (F.col("prior_volume") > 0) & (F.col("volume") >= multiplier * F.col("prior_volume"))
    rules.append((f"VOLUME_BREAKOUT_24_{multiplier:g}", direction(above & volume_ok, below & volume_ok)))
for width in (1.0, 1.5, 2.0, 2.5, 3.0):
    lower = F.col("close") < F.col("prior_mean") - width * F.col("prior_std")
    upper = F.col("close") > F.col("prior_mean") + width * F.col("prior_std")
    rules.append((f"MEAN_REVERSION_24_{width:g}", direction(lower & std, upper & std)))
rules.append(("BREAKOUT_24", direction(above, below)))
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

# Rank solely on the weaker of IS and validation PF, then inspect the held-back historical slice.
candidates = []
for (cohort, market_type, rule), periods_by_name in grouped.items():
    dev = [periods_by_name.get(name) for name in ("IS", "VALIDATION")]
    if all(development_pass(row) for row in dev):
        historical = periods_by_name.get("HISTORICAL_OOS")
        candidates.append({
            "cohort": cohort, "market_type": market_type, "rule": rule,
            "development_min_pf": min(row["profit_factor"] for row in dev),
            "historical_stress": historical,
            "historical_screen_passed": development_pass(historical),
        })
candidates.sort(key=lambda row: (-row["development_min_pf"], row["rule"]))
report = json.dumps({
    "snapshot_rows": coverage.rows, "snapshot_markets": coverage.markets,
    "first_ms": coverage.first, "last_ms": coverage.last, "split_cutoffs_ms": [row.asDict() for row in periods.collect()],
    "entry": "next hourly open", "exit": "12th hourly bar close",
    "validation_scope": "Hourly OHLCV research. Historical OOS is previously exposed. Portfolio drawdown, funding and OKX 5m taker-flow parity are unverified.",
    "seconds": round(time.monotonic() - START, 2), "rules_tested": len(rules),
    "development_candidates": candidates, "summary": summary,
}, allow_nan=False)
print("FINAL", report)
dbutils.notebook.exit(report)
