# Databricks notebook source
"""v6 read-only: interior gap detection on 5m candles per venue. Output: workspace.default.rupaiyya_gap_summary (per market) and rupaiyya_bridge_probe (totals)."""
from pyspark.sql import functions as F, Window

OUT_GAPS = "workspace.default.rupaiyya_gap_summary"
OUT = "workspace.default.rupaiyya_bridge_probe"
STEP = 300_000
parts, totals = [], []
for venue in ("kucoin", "okx", "bitget", "gate"):
    df = spark.table(f"workspace.default.rupaiyya_candles_{venue}").where("timeframe='5m'")
    w = Window.partitionBy("market_type", "native_id").orderBy("ts_ms")
    g = (df.select("market_type", "native_id", "ts_ms")
           .withColumn("prev", F.lag("ts_ms").over(w))
           .where(F.col("prev").isNotNull() & (F.col("ts_ms") - F.col("prev") > STEP))
           .withColumn("missing", (F.col("ts_ms") - F.col("prev")) / STEP - 1))
    s = (g.groupBy("market_type", "native_id")
           .agg(F.count("*").alias("gaps"), F.sum("missing").cast("long").alias("missing_slots"),
                F.max("missing").cast("long").alias("largest_gap_slots"),
                F.min("prev").alias("first_gap_after_ms"), F.max("ts_ms").alias("last_gap_end_ms"))
           .withColumn("venue", F.lit(venue)))
    parts.append(s)
allgaps = parts[0]
for p in parts[1:]:
    allgaps = allgaps.unionByName(p)
allgaps.write.mode("overwrite").saveAsTable(OUT_GAPS)
t = spark.table(OUT_GAPS).groupBy("venue").agg(
    F.count("*").alias("markets_with_gaps"), F.sum("gaps").alias("gaps"), F.sum("missing_slots").alias("missing_slots"),
    F.sum(F.when(F.col("largest_gap_slots") >= 288, 1).otherwise(0)).alias("markets_with_day_plus_gap")).collect()
rows = [("gap_totals", r.venue, f"markets_with_gaps={r.markets_with_gaps} gaps={r.gaps} missing_slots={r.missing_slots} day_plus={r.markets_with_day_plus_gap}") for r in t]
spark.createDataFrame(rows or [("gap_totals", "none", "no gaps")], "section STRING, key STRING, value STRING").write.mode("append").saveAsTable(OUT)
