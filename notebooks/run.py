# Databricks notebook source
"""v11: refetch long Gate 5m gaps (>= 288 slots inside saved months) into STAGING ONLY.
No merge into rupaiyya_candles_gate, no checkpoint or job changes.
Writes a status row first, catches per-gap errors, and casts values to plain Python types."""
import gzip, io, traceback, uuid
from urllib.request import Request, urlopen
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.window import Window

OUT = "workspace.default.rupaiyya_bridge_probe"
STAGE = "workspace.default.rupaiyya_refetch_stage"
SLOT = 300000
RUN_ID = uuid.uuid4().hex[:12]


def report(key, value):
    spark.createDataFrame([("refetch", key, str(value)[:900])], "section STRING, key STRING, value STRING").write.mode("append").saveAsTable(OUT)


report("status", f"started run={RUN_ID}")
try:
    c = spark.table("workspace.default.rupaiyya_candles_gate").where("timeframe = '5m'").select("market_type", "native_id", "ts_ms")
    w = Window.partitionBy("market_type", "native_id").orderBy("ts_ms")
    gaps = (c.withColumn("prev", F.lag("ts_ms").over(w)).where(F.col("ts_ms") - F.col("prev") > SLOT)
             .select("market_type", "native_id", "prev", "ts_ms",
                     ((F.col("ts_ms") - F.col("prev")) / SLOT - 1).cast("long").alias("slots"),
                     F.date_format(F.to_timestamp(F.from_unixtime((F.col("prev") + SLOT) / 1000)), "yyyy-MM-01").alias("m_start"),
                     F.date_format(F.to_timestamp(F.from_unixtime((F.col("ts_ms") - SLOT) / 1000)), "yyyy-MM-01").alias("m_end")))
    saved = spark.table("workspace.default.rupaiyya_ckpt_gate").where("state = 'saved'").select("market_type", "native_id", "month")
    long_gaps = (gaps.where(F.col("slots") >= 288)
                     .join(saved.withColumnRenamed("month", "m_start"), ["market_type", "native_id", "m_start"])
                     .join(saved.withColumnRenamed("month", "m_end"), ["market_type", "native_id", "m_end"]))
    gl = [(r.market_type, r.native_id, int(r.prev), int(r.ts_ms), r.m_start) for r in long_gaps.collect()]
    report("long_gaps", len(gl))
except Exception:
    report("error_selecting_gaps", traceback.format_exc()[-800:])
    raise


def fetch(url, timeout=180):
    with urlopen(Request(url, headers={"User-Agent": "rupaiyya-research"}), timeout=timeout) as r:
        return r.read()


def month_5m(market_type, sym, month):
    stamp = month[:7].replace("-", "")
    if market_type == "spot":
        body = fetch(f"https://download.gatedata.org/spot/deals/{stamp}/{sym}-{stamp}.csv.gz")
        d = pd.read_csv(io.BytesIO(gzip.decompress(body)), header=None, usecols=range(4), names=["ts", "id", "price", "amount"])
        d = d.sort_values(["ts", "id"], kind="stable")
        d["b"] = (d.ts // 300 * 300).astype("int64")
        g = d.groupby("b").agg(open=("price", "first"), high=("price", "max"), low=("price", "min"),
                               close=("price", "last"), volume=("amount", "sum")).reset_index()
        g["ts"] = g.b
        g["src"] = "official_deals_5m"
        return g[["ts", "open", "high", "low", "close", "volume", "src"]]
    folder = {"perpetual": "futures_usdt", "inverse_perpetual": "futures_btc"}[market_type]
    body = fetch(f"https://download.gatedata.org/{folder}/candlesticks_5m/{stamp}/{sym}-{stamp}.csv.gz")
    v = pd.read_csv(io.BytesIO(gzip.decompress(body)), header=None, usecols=range(6)).to_numpy(float)[:, [0, 5, 3, 4, 2, 1]]
    g = pd.DataFrame(v, columns=["ts", "volume", "close", "high", "low", "open"])
    g["ts"] = g.ts.astype("int64")
    g["src"] = "official_archive_5m"
    return g[["ts", "open", "high", "low", "close", "volume", "src"]]


rows, stats, cache, errors = [], {}, {}, []
for mt, sym, prev, nxt, m_start in gl:
    key = (mt, sym, m_start)
    try:
        if key not in cache:
            if len(cache) > 40:
                cache.clear()
            cache[key] = month_5m(mt, sym, m_start)
        m = cache[key]
        hit = m[(m.ts > prev // 1000) & (m.ts < nxt // 1000)]
        rows += [(mt, sym, int(t) * 1000, float(o), float(h), float(l), float(cl), float(vo), s, RUN_ID)
                 for t, o, h, l, cl, vo, s in hit.itertuples(index=False)]
        k = f"{mt}:{'found' if len(hit) else 'empty_in_source'}"
    except Exception as exc:
        k = f"{mt}:error_{type(exc).__name__}"
        if len(errors) < 3:
            errors.append(f"{sym} {m_start}: {str(exc)[:200]}")
    stats[k] = stats.get(k, 0) + 1

for k, n in stats.items():
    report(k, f"gaps={n}")
for e in errors:
    report("sample_error", e)

schema = "market_type STRING, native_id STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, source STRING, run_id STRING"
spark.createDataFrame(rows, schema).write.mode("append").saveAsTable(STAGE)
report("staged_candles", len(rows))
report("status", f"done run={RUN_ID}")
