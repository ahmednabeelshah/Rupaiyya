# Databricks notebook source
"""v9: read-only Gate 5m gap classification. Does not touch jobs, checkpoints or candles.
Classes: unfilled_month (gap touches a month whose checkpoint is not 'saved' yet: the collector will fill it),
short_in_saved (< 288 slots inside saved months: most likely no-trade buckets, unavailable),
long_in_saved (>= 288 slots inside saved months: candidates for refetch/verification).
Output: workspace.default.rupaiyya_bridge_probe, section 'gap_class'."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

OUT = "workspace.default.rupaiyya_bridge_probe"
SLOT = 300000

c = spark.table("workspace.default.rupaiyya_candles_gate").where("timeframe = '5m'").select("market_type", "native_id", "ts_ms")
w = Window.partitionBy("market_type", "native_id").orderBy("ts_ms")
gaps = (c.withColumn("prev", F.lag("ts_ms").over(w))
         .where(F.col("ts_ms") - F.col("prev") > SLOT)
         .select("market_type", "native_id",
                 ((F.col("ts_ms") - F.col("prev")) / SLOT - 1).cast("long").alias("slots"),
                 F.date_format(F.to_timestamp(F.from_unixtime((F.col("prev") + SLOT) / 1000)), "yyyy-MM-01").alias("m_start"),
                 F.date_format(F.to_timestamp(F.from_unixtime((F.col("ts_ms") - SLOT) / 1000)), "yyyy-MM-01").alias("m_end")))
saved = spark.table("workspace.default.rupaiyya_ckpt_gate").where("state = 'saved'").select("market_type", "native_id", "month")
a = saved.withColumnRenamed("month", "m_start").withColumn("s_ok", F.lit(1))
b = saved.withColumnRenamed("month", "m_end").withColumn("e_ok", F.lit(1))
j = (gaps.join(a, ["market_type", "native_id", "m_start"], "left").join(b, ["market_type", "native_id", "m_end"], "left")
         .withColumn("cls", F.when(F.col("s_ok").isNull() | F.col("e_ok").isNull(), "unfilled_month")
                             .when(F.col("slots") < 288, "short_in_saved").otherwise("long_in_saved")))
res = (j.groupBy("market_type", "cls").agg(F.count("*").alias("gaps"), F.sum("slots").alias("slots"),
                                           F.countDistinct("native_id").alias("markets")).collect())
rows = [("gap_class", f"gate:{r.market_type}:{r.cls}", f"gaps={r.gaps} slots={r.slots} markets={r.markets}") for r in res]
spark.createDataFrame(rows or [("gap_class", "gate", "no gaps")], "section STRING, key STRING, value STRING").write.mode("append").saveAsTable(OUT)
