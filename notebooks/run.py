# Databricks notebook source
"""v12: merge verified spot refetch candles (run 5818817e4a8f) into rupaiyya_candles_gate.
Only rows with valid OHLC and no existing 5m row are merged. Writes counts to rupaiyya_bridge_probe section 'merge'."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

RUN = "5818817e4a8f"
OUT = "workspace.default.rupaiyya_bridge_probe"
TABLE = "workspace.default.rupaiyya_candles_gate"
STAGE = "workspace.default.rupaiyya_refetch_stage"

s = (spark.table(STAGE).where((F.col("run_id") == RUN) & (F.col("market_type") == "spot"))
         .where((F.col("low") > 0) & (F.col("high") >= F.greatest("open", "close")) & (F.col("low") <= F.least("open", "close"))))
good = s.select(F.lit("gate").alias("venue"), "market_type", "native_id", F.col("native_id").alias("symbol"),
                F.split("native_id", "_").getItem(0).alias("base"), F.lit("5m").alias("timeframe"), "ts_ms",
                "open", "high", "low", "close", "volume", F.col("source")).dropDuplicates(["market_type", "native_id", "timeframe", "ts_ms"])
before = spark.table(TABLE).count()
t = spark.table(TABLE).select("market_type", "native_id", "timeframe", "ts_ms")
new = good.join(t, ["market_type", "native_id", "timeframe", "ts_ms"], "left_anti")
n_new = new.count()
DeltaTable.forName(spark, TABLE).alias("t").merge(new.alias("s"),
    "t.venue=s.venue AND t.market_type=s.market_type AND t.native_id=s.native_id AND t.timeframe=s.timeframe AND t.ts_ms=s.ts_ms"
).whenNotMatchedInsertAll().execute()
after = spark.table(TABLE).count()
spark.createDataFrame([("merge", "rows_to_insert", str(n_new)), ("merge", "count_before", str(before)), ("merge", "count_after", str(after))],
                      "section STRING, key STRING, value STRING").write.mode("append").saveAsTable(OUT)
