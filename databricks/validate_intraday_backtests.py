# Databricks notebook source
"""Research-only fixed-rule benchmark on closed Binance and other venue candles."""
import json
from pathlib import Path
from pyspark.sql import Window, functions as F

TABLE = "workspace.default.rupaiyya_historical_candles"
ROOT = Path("/Volumes/workspace/default/rupaiyya/validation_agent_v1")
ROOT.mkdir(exist_ok=True)
dbutils.widgets.text("experiment_source_sha256", "")
source = dbutils.widgets.get("experiment_source_sha256")
if not spark.catalog.tableExists(TABLE):
    dbutils.notebook.exit(json.dumps({"status": "WAITING_FOR_DATA"}))
version = spark.sql("DESCRIBE HISTORY " + TABLE).select("version").first()[0]
target = ROOT / f"{source}-{version}.json"
if target.exists():
    dbutils.notebook.exit(target.read_text())
spark.conf.set("spark.sql.session.timeZone", "UTC")
keys = ["venue", "market_type", "native_id"]
period = 300000
bars = (spark.read.option("versionAsOf", version).table(TABLE)
    .where((F.col("timeframe") == "5m") & (F.col("market_type") == "perpetual"))
    .select(*keys, "ts_ms", "open", "high", "low", "close", "volume"))
quality = bars.agg(F.count("*").alias("rows"),
    F.countDistinct(F.struct(*keys, "ts_ms")).alias("unique_rows"),
    F.min("ts_ms").alias("first_ms"), F.max("ts_ms").alias("last_ms")).first().asDict()
if not quality["rows"]:
    dbutils.notebook.exit(json.dumps({"status": "WAITING_FOR_5M_PERPETUALS", "version": version}))
invalid = "ts_ms IS NULL OR ts_ms % 300000 <> 0 OR open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL OR volume IS NULL OR isnan(open) OR isnan(high) OR isnan(low) OR isnan(close) OR isnan(volume) OR greatest(abs(open),abs(high),abs(low),abs(close),abs(volume)) >= double('Infinity') OR low <= 0 OR low > least(open,close) OR high < greatest(open,close) OR volume < 0"
if quality["rows"] != quality["unique_rows"] or bars.where(invalid).take(1):
    dbutils.notebook.exit(json.dumps({"status": "DATA_QUALITY_BLOCK", "quality": quality}))
w = Window.partitionBy(*keys).orderBy("ts_ms")
prev = w.rowsBetween(-12, -1)
features = (bars.withColumn("past_hi", F.max("high").over(prev))
    .withColumn("past_lo", F.min("low").over(prev))
    .withColumn("past_n", F.count("*").over(prev))
    .withColumn("prev_ts", F.lag("ts_ms", 12).over(w))
    .withColumn("next_ts", F.lead("ts_ms").over(w))
    .withColumn("next_open", F.lead("open").over(w))
    .withColumn("next_close", F.lead("close").over(w))
    .withColumn("break_side", F.when(F.col("close") > F.col("past_hi"), 1)
                                  .when(F.col("close") < F.col("past_lo"), -1).otherwise(0))
    .withColumn("prior_side", F.lag("break_side").over(w))
    .withColumn("split", F.when(F.col("ts_ms") < 1704067200000, "in_sample")
                .when(F.col("ts_ms") < 1767225600000, "validation").otherwise("out_of_sample"))
    .where((F.col("next_ts") == F.col("ts_ms") + period) &
           (F.col("past_n") == 12) & (F.col("prev_ts") == F.col("ts_ms") - 12 * period) &
           ~F.col("next_ts").isin(1704067200000, 1767225600000) &
           (F.col("break_side") != 0) & (F.col("break_side") != F.col("prior_side")))

trades = (features.select(*keys, "ts_ms", "split", "next_open", "next_close", "break_side",
                          F.explode(F.array(F.lit("breakout"), F.lit("reversal"))).alias("rule"))
    .withColumn("net", F.col("break_side") *
        F.when(F.col("rule") == "breakout", 1).otherwise(-1) *
        (F.col("next_close") / F.col("next_open") - 1) - 0.0042))
metrics = trades.groupBy("rule", "split", "venue").agg(
    F.count("*").alias("trades"), F.countDistinct("native_id").alias("markets"),
    F.avg("net").alias("net_expectancy"), F.sum(F.when(F.col("net") > 0, F.col("net")).otherwise(0)).alias("gains"),
    F.sum(F.when(F.col("net") < 0, -F.col("net")).otherwise(0)).alias("losses")).collect()
results = [dict(r.asDict(), profit_factor=r.gains / r.losses if r.losses else None) for r in metrics]
status = "BENCHMARK_COMPLETE" if {r["split"] for r in results} == {"in_sample","validation","out_of_sample"} else "INSUFFICIENT_SPLIT_COVERAGE"
report = json.dumps({"status":status, "source": source, "table": TABLE, "delta_version":version,
                     "quality":quality, "results":results, "cost_round_trip":0.0042,
                     "limitations":"Fixed 5m benchmark. One-bar next-open to next-close fills; no funding or portfolio model. Historical OOS is not a fresh holdout."}, allow_nan=False)
dbutils.fs.put(str(target), report, False)
dbutils.notebook.exit(report)
