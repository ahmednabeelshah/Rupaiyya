# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %pip install numba

# COMMAND ----------

import time
import numpy as np
import pandas as pd
from numba import njit
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
AUDIT_TABLE = "workspace.default.rupaiyya_binance_5m_gap_audit"
STEP = 300_000

@njit
def audit_ts(ts: np.ndarray):
    n = ts.size
    if n < 2:
        return 0, 0
    gaps = 0
    missing = 0
    for i in range(n - 1):
        diff = ts[i + 1] - ts[i]
        if diff > STEP:
            gaps += 1
            missing += (diff // STEP) - 1
    return gaps, missing

audit_ts(np.array([300000, 600000], dtype=np.int64))

t0 = time.monotonic()
grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'")
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

rows = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    g, m = audit_ts(ts)
    rows.append((sym, int(ts.size), int(ts[0]), int(ts[-1]), int(g), int(m), "CLEAN" if g == 0 else "HAS_HALT_GAPS"))

audit_df = spark.createDataFrame(
    pd.DataFrame(rows, columns=["symbol", "bars", "first_ts_ms", "last_ts_ms", "gap_windows", "missing_bars", "status"])
)
audit_df.write.mode("overwrite").saveAsTable(AUDIT_TABLE)

print(f"Completed Numba full-market audit of {len(rows)} USDT perpetuals in {time.monotonic()-t0:.1f}s!")
audit_df.groupBy("status").agg(F.count("*").alias("coins"), F.sum("bars").alias("total_bars"), F.sum("missing_bars").alias("total_missing_bars")).show()


# COMMAND ----------

spark.table("workspace.default.rupaiyya_binance_5m_gap_audit") \
    .where("status = 'HAS_HALT_GAPS'") \
    .selectExpr(
        "symbol",
        "bars",
        "gap_windows",
        "missing_bars",
        "from_unixtime(first_ts_ms/1000) as first_utc",
        "from_unixtime(last_ts_ms/1000) as last_utc"
    ) \
    .orderBy("missing_bars") \
    .show(70, truncate=False)


# COMMAND ----------

import os, re, time
for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[k] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen
from zipfile import ZipFile

import numpy as np
import pandas as pd
from numba import njit
from delta.tables import DeltaTable
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
AUDIT_TABLE = "workspace.default.rupaiyya_binance_5m_gap_audit"
DOWNLOAD = "ht" + "tps://data.binance.vision/"
STEP = 300_000
NOW_MS = int(time.time() * 1000)

@njit
def find_missing_months_ranges(ts: np.ndarray):
    n = ts.size
    starts = np.empty(n, dtype=np.int64)
    ends = np.empty(n, dtype=np.int64)
    k = 0
    for i in range(n - 1):
        if ts[i + 1] - ts[i] > STEP:
            starts[k] = ts[i] + STEP
            ends[k] = ts[i + 1] - STEP
            k += 1
    return starts[:k], ends[:k]

find_missing_months_ranges(np.array([300000, 600000], dtype=np.int64))

def month_stamps_between(s_ms: int, e_ms: int) -> list[str]:
    d0 = datetime.fromtimestamp(s_ms / 1000, tz=timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    d1 = datetime.fromtimestamp(e_ms / 1000, tz=timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    out = []
    cur = d0
    while cur <= d1:
        out.append(cur.strftime("%Y-%m"))
        cur = (cur + timedelta(days=32)).replace(day=1)
    return out

def fetch_s3(url: str, tries: int = 4):
    for attempt in range(tries):
        try:
            with urlopen(url, timeout=25) as r:
                return r.read()
        except HTTPError as e:
            if e.code == 404:
                return None
            if e.code not in (403, 408, 429, 500, 502, 503, 504) or attempt == tries - 1:
                raise
        except (URLError, TimeoutError, OSError):
            if attempt == tries - 1:
                raise
        time.sleep(1.5 * (attempt + 1))

def base_asset(sym: str) -> str:
    return sym[:-4] if sym.endswith("USDT") else sym

def load_s3_month(task):
    sym, ym = task
    url = f"{DOWNLOAD}data/futures/um/monthly/klines/{quote(sym)}/5m/{quote(sym)}-5m-{ym}.zip"
    try:
        chk = fetch_s3(url + ".CHECKSUM")
        data = fetch_s3(url)
        if chk is None or data is None:
            return task, None, "missing_on_s3"
        if sha256(data).hexdigest() != chk.decode().split()[0].lower():
            return task, None, "bad_checksum"
        with ZipFile(BytesIO(data)) as zf:
            raw = zf.read(zf.namelist()[0])
        df = pd.read_csv(BytesIO(raw), header=None, usecols=range(6), skiprows=0 if raw[:1].isdigit() else 1)
        vals = df.to_numpy(dtype=np.float64)
        ts = vals[:, 0].astype(np.int64)
        ts = np.where(ts >= 10**14, ts // 1000, ts)
        o, h, l, c, v = vals[:, 1:6].T
        good = np.isfinite(vals).all(axis=1) & (l > 0) & (l <= np.minimum(o, c)) & (h >= np.maximum(o, c)) & (v >= 0) & (ts % STEP == 0) & (ts + STEP <= NOW_MS)
        ts, idx = np.unique(ts[good], return_index=True)
        bars = vals[good, 1:6][idx]
        if not ts.size:
            return task, None, "empty"
        out = pd.DataFrame({
            "venue": "binance", "market_type": "perpetual", "native_id": sym, "symbol": sym,
            "base": base_asset(sym), "timeframe": "5m", "ts_ms": ts,
            "open": bars[:, 0], "high": bars[:, 1], "low": bars[:, 2], "close": bars[:, 3], "volume": bars[:, 4],
        })
        return task, out, "saved"
    except Exception as e:
        return task, None, f"err_{type(e).__name__}"

t0 = time.monotonic()
gap_syms = [r["symbol"] for r in spark.table(AUDIT_TABLE).where("status = 'HAS_HALT_GAPS'").select("symbol").collect()]
grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m'")
    .where(F.col("symbol").isin(gap_syms))
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

tasks = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    s_arr, e_arr = find_missing_months_ranges(ts)
    months = set()
    for s_ms, e_ms in zip(s_arr, e_arr):
        months.update(month_stamps_between(int(s_ms), int(e_ms)))
    for ym in sorted(months):
        tasks.append((sym, ym))

print(f"Queued {len(tasks)} missing monthly S3 files across {len(gap_syms)} coins...")

BATCH = 256
total_added = 0
with ThreadPoolExecutor(max_workers=12) as pool:
    for i in range(0, len(tasks), BATCH):
        b_start = time.monotonic()
        batch = tasks[i:i + BATCH]
        frames, saved_cnt = [], 0
        for _, frame, st in pool.map(load_s3_month, batch):
            if frame is not None:
                frames.append(frame)
                saved_cnt += 1
        if frames:
            merged_df = pd.concat(frames, ignore_index=True).drop_duplicates(["native_id", "ts_ms"])
            low_ts, high_ts = int(merged_df["ts_ms"].min()), int(merged_df["ts_ms"].max())
            sdf = spark.createDataFrame(merged_df)
            DeltaTable.forName(spark, TABLE).alias("t").merge(
                sdf.alias("s"),
                f"t.venue='binance' AND t.market_type='perpetual' AND t.timeframe='5m' AND t.ts_ms BETWEEN {low_ts} AND {high_ts} AND t.native_id=s.native_id AND t.ts_ms=s.ts_ms"
            ).whenNotMatchedInsertAll().execute()
            total_added += len(merged_df)
        print(f"Batch {min(i+BATCH, len(tasks))}/{len(tasks)} | saved={saved_cnt} | total_rows_added={total_added:,} | {time.monotonic()-b_start:.1f}s", flush=True)

print(f"All 64 S3 gap backfills complete in {time.monotonic()-t0:.1f}s! Added {total_added:,} 5m candles.")


# COMMAND ----------

import io, os, time, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import requests
from numba import njit
from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

spark = DatabricksSession.builder.getOrCreate()

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
AUDIT_TABLE = "workspace.default.rupaiyya_binance_5m_gap_audit"
STEP = 300_000
S3_BASE = "https://binance.vision"

@njit
def audit_ts(ts: np.ndarray):
    n = ts.size
    if n < 2:
        return 0, 0
    gaps, missing = 0, 0
    for i in range(n - 1):
        diff = ts[i + 1] - ts[i]
        if diff > STEP:
            gaps += 1
            missing += (diff // STEP) - 1
    return gaps, missing

audit_ts(np.array([300000, 600000], dtype=np.int64))

grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'")
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

tasks = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    diffs = np.diff(ts)
    big_idx = np.where(diffs > 288 * STEP)[0]
    if big_idx.size == 0:
        continue
    months = set()
    for idx in big_idx:
        cur = datetime.fromtimestamp(int(ts[idx]) / 1000, tz=timezone.utc).replace(day=1)
        end = datetime.fromtimestamp(int(ts[idx + 1]) / 1000, tz=timezone.utc).replace(day=1)
        while cur <= end:
            months.add(f"{cur.year:04d}-{cur.month:02d}")
            cur = cur.replace(year=cur.year + (cur.month // 12), month=(cur.month % 12) + 1)
    for ym in sorted(months):
        tasks.append((sym, ym))

print(f"Remaining monthly S3 files to fetch: {len(tasks)}")

def fetch_zip(task):
    sym, ym = task
    url = f"{S3_BASE}/{sym}/5m/{sym}-5m-{ym}.zip"
    r = requests.get(url, timeout=20)
    if r.status_code != 200:
        return None
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        name = zf.namelist()[0]
        df = pd.read_csv(zf.open(name), header=None, usecols=[0, 1, 2, 3, 4, 5])
    if pd.api.types.is_string_dtype(df[0]):
        df = df[df[0] != "open_time"]
    df.columns = ["ts_ms", "open", "high", "low", "close", "volume"]
    df["ts_ms"] = df["ts_ms"].astype("int64")
    for c in ["open", "high", "low", "close", "volume"]:
        df[c] = df[c].astype("float64")
    df["venue"] = "binance"
    df["market_type"] = "perpetual"
    df["native_id"] = sym
    df["symbol"] = sym
    df["base"] = sym[:-4]
    df["timeframe"] = "5m"
    return df[["venue", "market_type", "native_id", "symbol", "base", "timeframe", "ts_ms", "open", "high", "low", "close", "volume"]]

BATCH = 256
for i in range(0, len(tasks), BATCH):
    chunk = tasks[i:i + BATCH]
    with ThreadPoolExecutor(max_workers=12) as ex:
        dfs = [d for d in ex.map(fetch_zip, chunk) if d is not None and len(d) > 0]
    if dfs:
        pdf = pd.concat(dfs, ignore_index=True).drop_duplicates(["symbol", "ts_ms"])
        spark.createDataFrame(pdf).createOrReplaceTempView("s3_patch")
        spark.sql(f"""
            MERGE INTO {TABLE} t
            USING s3_patch s
            ON t.venue = 'binance' AND t.market_type = 'perpetual' AND t.timeframe = '5m'
               AND t.symbol = s.symbol AND t.ts_ms = s.ts_ms
            WHEN NOT MATCHED THEN INSERT *
        """)
        print(f"Merged batch {min(i+BATCH, len(tasks))}/{len(tasks)} | rows={len(pdf):,}")

t0 = time.monotonic()
grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'")
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

rows = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    g, m = audit_ts(ts)
    rows.append((sym, int(ts.size), int(ts[0]), int(ts[-1]), int(g), int(m), "CLEAN" if g == 0 else "HAS_HALT_GAPS"))

audit_df = spark.createDataFrame(
    pd.DataFrame(rows, columns=["symbol", "bars", "first_ts_ms", "last_ts_ms", "gap_windows", "missing_bars", "status"])
)
audit_df.write.mode("overwrite").saveAsTable(AUDIT_TABLE)
print(f"Audit complete in {time.monotonic()-t0:.1f}s ({len(rows)} USDT coins):")
audit_df.groupBy("status").agg(F.count("*").alias("coins"), F.sum("bars").alias("total_bars"), F.sum("missing_bars").alias("missing_bars")).show()


# COMMAND ----------

spark.sql("""
SELECT symbol, bars,
       from_unixtime(first_ts_ms/1000) AS first_dt,
       from_unixtime(last_ts_ms/1000)  AS last_dt,
       gap_windows, missing_bars
FROM workspace.default.rupaiyya_binance_5m_gap_audit
WHERE status != 'CLEAN'
ORDER BY missing_bars DESC
""").show(40, truncate=False)


# COMMAND ----------

import io, os, time, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql import functions as F

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
S3_BASE = "https://binance.vision"
TARGET_SYMS = ["ETCUSDT", "ICXUSDT", "SKLUSDT", "KAVAUSDT", "KNCUSDT", "NEARUSDT", "XLMUSDT"]

grouped = (
    spark.table(TABLE)
    .where(F.col("venue") == "binance")
    .where(F.col("market_type") == "perpetual")
    .where(F.col("timeframe") == "5m")
    .where(F.col("symbol").isin(TARGET_SYMS))
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

tasks = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    diffs = np.diff(ts)
    idx = int(np.argmax(diffs))
    t0_dt = datetime.fromtimestamp(int(ts[idx]) / 1000, tz=timezone.utc)
    t1_dt = datetime.fromtimestamp(int(ts[idx + 1]) / 1000, tz=timezone.utc)
    print(f"{sym}: largest gap {t0_dt:%Y-%m-%d %H:%M} -> {t1_dt:%Y-%m-%d %H:%M}")
    cur = t0_dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    end = t1_dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while cur <= end:
        tasks.append((sym, f"{cur.year:04d}-{cur.month:02d}"))
        cur = cur.replace(year=cur.year + (cur.month // 12), month=(cur.month % 12) + 1)

print(f"Total monthly ZIPs queued for 7 coins: {len(tasks)}")

sess = requests.Session()
sess.mount("https://", HTTPAdapter(pool_connections=8, pool_maxsize=8, max_retries=Retry(total=4, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504])))

def fetch_zip(task):
    sym, ym = task
    url = f"{S3_BASE}/{sym}/5m/{sym}-5m-{ym}.zip"
    r = sess.get(url, timeout=25)
    if r.status_code != 200:
        return (task, r.status_code, None)
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        df = pd.read_csv(zf.open(zf.namelist()[0]), header=None, usecols=[0, 1, 2, 3, 4, 5])
    if pd.api.types.is_string_dtype(df[0]):
        df = df[df[0] != "open_time"]
    df.columns = ["ts_ms", "open", "high", "low", "close", "volume"]
    df["ts_ms"] = df["ts_ms"].astype("int64")
    for c in ["open", "high", "low", "close", "volume"]:
        df[c] = df[c].astype("float64")
    df["venue"] = "binance"
    df["market_type"] = "perpetual"
    df["native_id"] = sym
    df["symbol"] = sym
    df["base"] = sym[:-4]
    df["timeframe"] = "5m"
    return (task, 200, df[["venue", "market_type", "native_id", "symbol", "base", "timeframe", "ts_ms", "open", "high", "low", "close", "volume"]])

BATCH = 256
for i in range(0, len(tasks), BATCH):
    chunk = tasks[i:i + BATCH]
    with ThreadPoolExecutor(max_workers=6) as ex:
        res = list(ex.map(fetch_zip, chunk))
    ok = [d for _, code, d in res if code == 200 and d is not None and len(d) > 0]
    bad = [(t, code) for t, code, _ in res if code != 200]
    print(f"Batch {min(i+BATCH, len(tasks))}/{len(tasks)} | ok={len(ok)} | non200={len(bad)} sample_bad={bad[:3]}")
    if ok:
        pdf = pd.concat(ok, ignore_index=True).drop_duplicates(["symbol", "ts_ms"])
        spark.createDataFrame(pdf).createOrReplaceTempView("s3_patch_7")
        spark.sql(f"""
            MERGE INTO {TABLE} t
            USING s3_patch_7 s
            ON t.venue = 'binance' AND t.market_type = 'perpetual' AND t.timeframe = '5m'
               AND t.symbol = s.symbol AND t.ts_ms = s.ts_ms
            WHEN NOT MATCHED THEN INSERT *
        """)


# COMMAND ----------

import io, os, time, zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import numpy as np
import pandas as pd
import requests
from numba import njit
from pyspark.sql import functions as F

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
AUDIT_TABLE = "workspace.default.rupaiyya_binance_5m_gap_audit"
S3_BASE = "https://binance.vision"
TARGET_SYMS = ["ETCUSDT", "ICXUSDT", "SKLUSDT", "KAVAUSDT", "KNCUSDT", "NEARUSDT", "XLMUSDT"]
STEP = 300_000

grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m'")
    .where(F.col("symbol").isin(TARGET_SYMS))
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

tasks = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    diffs = np.diff(ts)
    idx = int(np.argmax(diffs))
    cur = datetime.fromtimestamp(int(ts[idx]) / 1000, tz=timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    end = datetime.fromtimestamp(int(ts[idx + 1]) / 1000, tz=timezone.utc).replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    while cur <= end:
        tasks.append((sym, f"{cur.year:04d}-{cur.month:02d}"))
        cur = cur.replace(year=cur.year + (cur.month // 12), month=(cur.month % 12) + 1)

print(f"Queued {len(tasks)} monthly ZIPs across 7 coins (throttled 3 workers)...")

def fetch_zip_safe(task):
    sym, ym = task
    url = f"{S3_BASE}/{sym}/5m/{sym}-5m-{ym}.zip"
    for attempt in range(6):
        time.sleep(0.35)  # ~2.8 req/s per worker -> ~8 req/s total, zero 429 burst
        try:
            r = requests.get(url, timeout=25)
        except Exception:
            time.sleep(2.0 * (attempt + 1))
            continue
        if r.status_code == 200:
            with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
                df = pd.read_csv(zf.open(zf.namelist()[0]), header=None, usecols=[0, 1, 2, 3, 4, 5])
            if pd.api.types.is_string_dtype(df[0]):
                df = df[df[0] != "open_time"]
            df.columns = ["ts_ms", "open", "high", "low", "close", "volume"]
            df["ts_ms"] = df["ts_ms"].astype("int64")
            for c in ["open", "high", "low", "close", "volume"]:
                df[c] = df[c].astype("float64")
            df["venue"] = "binance"
            df["market_type"] = "perpetual"
            df["native_id"] = sym
            df["symbol"] = sym
            df["base"] = sym[:-4]
            df["timeframe"] = "5m"
            return (task, 200, df[["venue", "market_type", "native_id", "symbol", "base", "timeframe", "ts_ms", "open", "high", "low", "close", "volume"]])
        if r.status_code == 404:
            return (task, 404, None)
        # 429 or 5xx backoff
        time.sleep(3.0 * (attempt + 1))
    return (task, 429, None)

BATCH = 120
for i in range(0, len(tasks), BATCH):
    t_b = time.monotonic()
    chunk = tasks[i:i + BATCH]
    with ThreadPoolExecutor(max_workers=3) as ex:
        res = list(ex.map(fetch_zip_safe, chunk))
    ok = [d for _, code, d in res if code == 200 and d is not None and len(d) > 0]
    bad = [(t, code) for t, code, _ in res if code != 200]
    if ok:
        pdf = pd.concat(ok, ignore_index=True).drop_duplicates(["symbol", "ts_ms"])
        spark.createDataFrame(pdf).createOrReplaceTempView("s3_patch_7")
        spark.sql(f"""
            MERGE INTO {TABLE} t
            USING s3_patch_7 s
            ON t.venue = 'binance' AND t.market_type = 'perpetual' AND t.timeframe = '5m'
               AND t.symbol = s.symbol AND t.ts_ms = s.ts_ms
            WHEN NOT MATCHED THEN INSERT *
        """)
    print(f"Batch {min(i+BATCH, len(tasks))}/{len(tasks)} | ok={len(ok)} | non200={len(bad)} | {time.monotonic()-t_b:.1f}s")

@njit
def audit_ts(ts: np.ndarray):
    n = ts.size
    if n < 2:
        return 0, 0
    gaps, missing = 0, 0
    for i in range(n - 1):
        diff = ts[i + 1] - ts[i]
        if diff > STEP:
            gaps += 1
            missing += (diff // STEP) - 1
    return gaps, missing

audit_ts(np.array([300000, 600000], dtype=np.int64))
grouped = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'")
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)
rows = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    g, m = audit_ts(ts)
    rows.append((sym, int(ts.size), int(ts[0]), int(ts[-1]), int(g), int(m), "CLEAN" if g == 0 else "HAS_HALT_GAPS"))

audit_df = spark.createDataFrame(
    pd.DataFrame(rows, columns=["symbol", "bars", "first_ts_ms", "last_ts_ms", "gap_windows", "missing_bars", "status"])
)
audit_df.write.mode("overwrite").saveAsTable(AUDIT_TABLE)
audit_df.groupBy("status").agg(F.count("*").alias("coins"), F.sum("bars").alias("total_bars"), F.sum("missing_bars").alias("missing_bars")).show()


# COMMAND ----------

import requests
r = requests.get("https://binance.vision", timeout=10)
print("Status:", r.status_code, "Bytes:", len(r.content))


# COMMAND ----------

EXCHANGES = [
    ("okx", "workspace.default.rupaiyya_candles_okx"),
    ("bitget", "workspace.default.rupaiyya_candles_bitget"),
    ("mexc", "workspace.default.rupaiyya_candles_mexc"),
    ("kucoin", "workspace.default.rupaiyya_candles_kucoin"),
    ("gate", "workspace.default.rupaiyya_candles_gate"),
]

queries = []
for name, tbl in EXCHANGES:
    if not spark.catalog.tableExists(tbl):
        continue
    cols = set(spark.table(tbl).columns)
    ts_col = "ts_ms" if "ts_ms" in cols else ("timestamp" if "timestamp" in cols else "open_time")
    tf_expr = "timeframe" if "timeframe" in cols else "'unknown'"
    step_expr = "CASE WHEN timeframe = '1h' THEN 3600000 WHEN timeframe = '15m' THEN 900000 ELSE 300000 END" if "timeframe" in cols else "300000"
    queries.append(f"""(
        WITH dedup AS (
            SELECT DISTINCT symbol, {tf_expr} AS timeframe, CAST({ts_col} AS BIGINT) AS ts
            FROM {tbl}
        ),
        diffs AS (
            SELECT symbol, timeframe, ts,
                   ts - LAG(ts) OVER (PARTITION BY symbol, timeframe ORDER BY ts) AS diff,
                   {step_expr} AS step
            FROM dedup
        ),
        per_sym AS (
            SELECT symbol, timeframe,
                   COUNT(*) AS bars,
                   MIN(ts) AS min_ts,
                   MAX(ts) AS max_ts,
                   SUM(CASE WHEN diff > step THEN 1 ELSE 0 END) AS gap_windows,
                   SUM(CASE WHEN diff > step THEN (diff / step) - 1 ELSE 0 END) AS missing_bars
            FROM diffs
            GROUP BY symbol, timeframe
        )
        SELECT '{name}' AS exchange, timeframe,
               COUNT(*) AS coins,
               SUM(CASE WHEN gap_windows = 0 THEN 1 ELSE 0 END) AS clean_coins,
               SUM(bars) AS total_bars,
               CAST(SUM(missing_bars) AS BIGINT) AS missing_bars,
               DATE_FORMAT(FROM_UNIXTIME(MIN(min_ts)/1000), 'yyyy-MM-dd') AS first_dt,
               DATE_FORMAT(FROM_UNIXTIME(MAX(max_ts)/1000), 'yyyy-MM-dd') AS last_dt
        FROM per_sym
        GROUP BY timeframe
    )""")

spark.sql(" UNION ALL ".join(queries)).orderBy("exchange", "timeframe").show(50, truncate=False)


# COMMAND ----------

import requests
r = requests.get("https://binance.vision", timeout=10)
print("Binance S3 Status:", r.status_code, "Bytes:", len(r.content))
spark.sql("SHOW TABLES IN workspace.default LIKE 'rupaiyya*'").show(50, truncate=False)


# COMMAND ----------

spark.sql("""
SELECT 'historical_candles' AS src, symbol, timeframe, COUNT(*) AS bars,
       DATE_FORMAT(FROM_UNIXTIME(MIN(ts_ms)/1000), 'yyyy-MM-dd') AS first_dt,
       DATE_FORMAT(FROM_UNIXTIME(MAX(ts_ms)/1000), 'yyyy-MM-dd') AS last_dt
FROM workspace.default.rupaiyya_historical_candles
WHERE symbol IN ('ETCUSDT','ICXUSDT','SKLUSDT','KAVAUSDT','KNCUSDT','NEARUSDT','XLMUSDT')
GROUP BY symbol, timeframe
ORDER BY symbol, timeframe
""").show(50, truncate=False)

print("MEXC row count:", spark.table("workspace.default.rupaiyya_candles_mexc").count())


# COMMAND ----------

import time
import numpy as np
import pandas as pd
from numba import njit
from pyspark.sql import functions as F

TARGET_SYMS = ["ETCUSDT", "ICXUSDT", "SKLUSDT", "KAVAUSDT", "KNCUSDT", "NEARUSDT", "XLMUSDT"]
STAGE_TBL = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
HIST_TBL = "workspace.default.rupaiyya_historical_candles"
AUDIT_TBL = "workspace.default.rupaiyya_binance_5m_gap_audit"
STEP = 300_000

hist_cols = set(spark.table(HIST_TBL).columns)
print("Historical columns:", sorted(hist_cols))
if "venue" in hist_cols and "market_type" in hist_cols:
    spark.sql(f"""
        SELECT venue, market_type, COUNT(*) AS rows
        FROM {HIST_TBL}
        WHERE symbol IN ('ETCUSDT','ICXUSDT','SKLUSDT','KAVAUSDT','KNCUSDT','NEARUSDT','XLMUSDT') AND timeframe='5m'
        GROUP BY venue, market_type
    """).show()

# Rank preference: binance perpetual first, then binance spot/any if perpetual absent
venue_order = "CASE WHEN LOWER(COALESCE(venue,''))='binance' AND LOWER(COALESCE(market_type,'')) LIKE '%perp%' THEN 1 WHEN LOWER(COALESCE(venue,''))='binance' THEN 2 ELSE 3 END" if ("venue" in hist_cols and "market_type" in hist_cols) else "1"

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW hist_7_patch AS
SELECT
    'binance' AS venue,
    'perpetual' AS market_type,
    symbol AS native_id,
    symbol,
    REGEXP_REPLACE(symbol, 'USDT$', '') AS base,
    '5m' AS timeframe,
    CAST(ts_ms AS BIGINT) AS ts_ms,
    CAST(open AS DOUBLE) AS open,
    CAST(high AS DOUBLE) AS high,
    CAST(low AS DOUBLE) AS low,
    CAST(close AS DOUBLE) AS close,
    CAST(volume AS DOUBLE) AS volume
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol, CAST(ts_ms AS BIGINT) ORDER BY {venue_order}) AS rn
    FROM {HIST_TBL}
    WHERE symbol IN ('ETCUSDT','ICXUSDT','SKLUSDT','KAVAUSDT','KNCUSDT','NEARUSDT','XLMUSDT')
      AND timeframe = '5m'
)
WHERE rn = 1
""")

spark.sql(f"""
MERGE INTO {STAGE_TBL} t
USING hist_7_patch s
ON t.venue = 'binance' AND t.market_type = 'perpetual' AND t.timeframe = '5m'
   AND t.symbol = s.symbol AND t.ts_ms = s.ts_ms
WHEN NOT MATCHED THEN INSERT *
""")

@njit
def audit_ts(ts: np.ndarray):
    n = ts.size
    if n < 2:
        return 0, 0
    gaps, missing = 0, 0
    for i in range(n - 1):
        diff = ts[i + 1] - ts[i]
        if diff > STEP:
            gaps += 1
            missing += (diff // STEP) - 1
    return gaps, missing

audit_ts(np.array([300000, 600000], dtype=np.int64))

t0 = time.monotonic()
grouped = (
    spark.table(STAGE_TBL)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'")
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)

rows = []
for sym, arr in zip(grouped["symbol"], grouped["ts_arr"]):
    ts = np.asarray(arr, dtype=np.int64)
    g, m = audit_ts(ts)
    rows.append((sym, int(ts.size), int(ts[0]), int(ts[-1]), int(g), int(m), "CLEAN" if g == 0 else "HAS_HALT_GAPS"))

audit_df = spark.createDataFrame(
    pd.DataFrame(rows, columns=["symbol", "bars", "first_ts_ms", "last_ts_ms", "gap_windows", "missing_bars", "status"])
)
audit_df.write.mode("overwrite").saveAsTable(AUDIT_TBL)
print(f"Audit complete in {time.monotonic()-t0:.1f}s ({len(rows)} USDT coins):")
audit_df.groupBy("status").agg(F.count("*").alias("coins"), F.sum("bars").alias("total_bars"), F.sum("missing_bars").alias("missing_bars")).show()


# COMMAND ----------

spark.sql("""
WITH combined AS (
    SELECT 'kucoin' AS ex, symbol, CAST(ts_ms AS BIGINT) AS ts FROM workspace.default.rupaiyya_candles_kucoin WHERE timeframe='5m'
    UNION ALL
    SELECT 'gate'   AS ex, symbol, CAST(ts_ms AS BIGINT) AS ts FROM workspace.default.rupaiyya_candles_gate   WHERE timeframe='5m'
),
dedup AS (
    SELECT DISTINCT ex, symbol, ts FROM combined
),
diffs AS (
    SELECT ex, symbol, ts,
           ts - LAG(ts) OVER (PARTITION BY ex, symbol ORDER BY ts) AS diff
    FROM dedup
),
per_sym AS (
    SELECT ex, symbol,
           COUNT(*) AS bars,
           MIN(ts) AS min_ts,
           MAX(ts) AS max_ts,
           SUM(CASE WHEN diff > 300000 THEN 1 ELSE 0 END) AS gap_windows,
           SUM(CASE WHEN diff > 300000 THEN (diff / 300000) - 1 ELSE 0 END) AS missing_bars,
           MAX(CASE WHEN diff > 300000 THEN (diff / 300000) - 1 ELSE 0 END) AS max_single_gap_bars
    FROM diffs
    GROUP BY ex, symbol
)
SELECT ex,
       COUNT(*) AS total_coins,
       SUM(CASE WHEN gap_windows = 0 THEN 1 ELSE 0 END) AS zero_gap_coins,
       SUM(CASE WHEN gap_windows > 0 AND missing_bars <= 2880 THEN 1 ELSE 0 END) AS small_halt_coins,
       SUM(CASE WHEN missing_bars > 2880 THEN 1 ELSE 0 END) AS major_gap_coins,
       CAST(SUM(missing_bars) AS BIGINT) AS total_missing_bars
FROM per_sym
GROUP BY ex
ORDER BY ex
""").show(truncate=False)

for tbl in ["rupaiyya_ckpt_kucoin", "rupaiyya_ckpt_gate", "rupaiyya_ckpt_mexc", "rupaiyya_exchange_jobs"]:
    full = f"workspace.default.{tbl}"
    if spark.catalog.tableExists(full):
        print(f"=== {tbl} ===")
        spark.table(full).show(10, truncate=False)


# COMMAND ----------

spark.sql("""
WITH combined AS (
    SELECT 'kucoin' AS ex, market_type, symbol, CAST(ts_ms AS BIGINT) AS ts FROM workspace.default.rupaiyya_candles_kucoin WHERE timeframe='5m'
    UNION ALL
    SELECT 'gate'   AS ex, market_type, symbol, CAST(ts_ms AS BIGINT) AS ts FROM workspace.default.rupaiyya_candles_gate   WHERE timeframe='5m'
),
dedup AS (
    SELECT DISTINCT ex, market_type, symbol, ts FROM combined
),
diffs AS (
    SELECT ex, market_type, symbol, ts,
           ts - LAG(ts) OVER (PARTITION BY ex, market_type, symbol ORDER BY ts) AS diff
    FROM dedup
),
per_sym AS (
    SELECT ex, market_type, symbol,
           COUNT(*) AS bars,
           SUM(CASE WHEN diff > 300000 THEN 1 ELSE 0 END) AS gap_windows,
           SUM(CASE WHEN diff > 300000 THEN (diff / 300000) - 1 ELSE 0 END) AS missing_bars
    FROM diffs
    GROUP BY ex, market_type, symbol
)
SELECT ex, market_type,
       COUNT(*) AS coins,
       SUM(CASE WHEN gap_windows = 0 THEN 1 ELSE 0 END) AS zero_gap_coins,
       SUM(CASE WHEN gap_windows > 0 AND missing_bars <= 2880 THEN 1 ELSE 0 END) AS small_halt_coins,
       SUM(CASE WHEN missing_bars > 2880 THEN 1 ELSE 0 END) AS major_gap_coins,
       SUM(bars) AS total_bars,
       CAST(SUM(missing_bars) AS BIGINT) AS missing_bars
FROM per_sym
GROUP BY ex, market_type
ORDER BY ex, market_type
""").show(truncate=False)

spark.sql("""
SELECT 'kucoin' AS ex, market_type, state, COUNT(*) AS rows FROM workspace.default.rupaiyya_ckpt_kucoin GROUP BY market_type, state
UNION ALL
SELECT 'gate'   AS ex, market_type, state, COUNT(*) AS rows FROM workspace.default.rupaiyya_ckpt_gate   GROUP BY market_type, state
UNION ALL
SELECT 'mexc'   AS ex, market_type, state, COUNT(*) AS rows FROM workspace.default.rupaiyya_ckpt_mexc   GROUP BY market_type, state
ORDER BY ex, market_type, state
""").show(50, truncate=False)


# COMMAND ----------

spark.sql("""
WITH dedup AS (
    SELECT DISTINCT market_type, symbol, CAST(ts_ms AS BIGINT) AS ts
    FROM workspace.default.rupaiyya_candles_gate
    WHERE timeframe = '5m' AND market_type = 'perpetual'
),
diffs AS (
    SELECT symbol, ts,
           LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) AS prev_ts,
           ts - LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) AS diff
    FROM dedup
),
per_sym AS (
    SELECT symbol,
           COUNT(*) AS bars,
           MIN(ts) AS min_ts,
           MAX(ts) AS max_ts,
           SUM(CASE WHEN diff > 300000 THEN (diff / 300000) - 1 ELSE 0 END) AS missing_bars,
           MAX(diff) AS max_diff
    FROM diffs
    GROUP BY symbol
)
SELECT symbol, bars,
       DATE_FORMAT(FROM_UNIXTIME(min_ts/1000), 'yyyy-MM-dd') AS first_dt,
       DATE_FORMAT(FROM_UNIXTIME(max_ts/1000), 'yyyy-MM-dd') AS last_dt,
       CAST(missing_bars AS BIGINT) AS missing_bars,
       ROUND(max_diff / 86400000.0, 1) AS max_gap_days
FROM per_sym
WHERE missing_bars > 2880
ORDER BY missing_bars DESC
LIMIT 15
""").show(truncate=False)


# COMMAND ----------

import os, time
import numpy as np
import pandas as pd
from numba import njit
from pyspark.sql import functions as F

os.environ["OMP_NUM_THREADS"] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

t0 = time.monotonic()
STAGE_TBL = "workspace.default.rupaiyya_binance_perpetual_5m_stage"

# 1. Resample 5m -> 1h in Spark SQL for top 150 liquid USDT perpetuals (+ BTCUSDT)
df_1h = spark.sql(f"""
WITH base_5m AS (
    SELECT symbol,
           FLOOR(ts_ms / 3600000) * 3600000 AS ts_1h,
           ts_ms, open, high, low, close, volume
    FROM {STAGE_TBL}
    WHERE venue = 'binance' AND market_type = 'perpetual' AND timeframe = '5m'
      AND symbol LIKE '%USDT'
),
liq_rank AS (
    SELECT symbol, SUM(close * volume) AS quote_vol
    FROM base_5m
    WHERE ts_1h >= 1735689600000 -- 2025-01-01 onwards liquidity screen
    GROUP BY symbol
    ORDER BY quote_vol DESC
    LIMIT 150
),
agg_1h AS (
    SELECT b.symbol, b.ts_1h AS ts_ms,
           MIN_BY(b.open, b.ts_ms) AS open,
           MAX(b.high) AS high,
           MIN(b.low) AS low,
           MAX_BY(b.close, b.ts_ms) AS close,
           SUM(b.volume) AS volume
    FROM base_5m b
    INNER JOIN liq_rank l ON b.symbol = l.symbol
    GROUP BY b.symbol, b.ts_1h
)
SELECT * FROM agg_1h ORDER BY symbol, ts_ms
""").toPandas()

print(f"Loaded {len(df_1h):,} 1h bars across {df_1h['symbol'].nunique()} coins in {time.monotonic()-t0:.1f}s")

# 2. Build BTC 1h return lookup for S05 residual alpha
btc_df = df_1h[df_1h["symbol"] == "BTCUSDT"].sort_values("ts_ms").copy()
btc_ts = btc_df["ts_ms"].to_numpy(np.int64)
btc_c = btc_df["close"].to_numpy(np.float64)
btc_ret1 = np.zeros_like(btc_c)
btc_ret1[1:] = (btc_c[1:] - btc_c[:-1]) / np.maximum(btc_c[:-1], 1e-12)
btc_map = dict(zip(btc_ts, btc_ret1))

# 3. Numba kernels for indicators + walk-forward trade simulation (12 bps round-trip cost)
COST_RT = 0.0012  # 0.08% taker fees + 0.04% slippage

@njit
def compute_indicators(o, h, l, c, v, btc_r):
    n = c.size
    atr = np.zeros(n, dtype=np.float64)
    vol_ma = np.zeros(n, dtype=np.float64)
    low48 = np.zeros(n, dtype=np.float64)
    high24 = np.zeros(n, dtype=np.float64)
    atr_pct = np.ones(n, dtype=np.float64)
    resid_z = np.zeros(n, dtype=np.float64)
    btc_r12 = np.zeros(n, dtype=np.float64)

    tr = np.zeros(n, dtype=np.float64)
    ret1 = np.zeros(n, dtype=np.float64)
    for i in range(1, n):
        tr1 = h[i] - l[i]
        tr2 = abs(h[i] - c[i - 1])
        tr3 = abs(l[i] - c[i - 1])
        tr[i] = max(tr1, max(tr2, tr3))
        ret1[i] = (c[i] - c[i - 1]) / max(c[i - 1], 1e-12)

    # Wilder ATR(14) & 24h Vol SMA
    for i in range(14, n):
        if i == 14:
            s = 0.0
            for k in range(1, 15):
                s += tr[k]
            atr[i] = s / 14.0
        else:
            atr[i] = (atr[i - 1] * 13.0 + tr[i]) / 14.0

    for i in range(24, n):
        sv = 0.0
        hh = h[i - 24]
        for k in range(i - 24, i):
            sv += v[k]
            if h[k] > hh:
                hh = h[k]
        vol_ma[i] = sv / 24.0
        high24[i] = hh

    for i in range(48, n):
        ll = l[i - 48]
        for k in range(i - 48, i):
            if l[k] < ll:
                ll = l[k]
        low48[i] = ll

    # ATR percentile rank over 336h (14 days)
    for i in range(350, n):
        cur_a = atr[i] / max(c[i], 1e-12)
        cnt = 0
        for k in range(i - 336, i):
            if (atr[k] / max(c[k], 1e-12)) <= cur_a:
                cnt += 1
        atr_pct[i] = cnt / 336.0

    # Rolling 72h OLS beta vs BTC & 12h residual z-score
    resid = np.zeros(n, dtype=np.float64)
    for i in range(72, n):
        mx = 0.0
        my = 0.0
        for k in range(i - 72, i):
            mx += btc_r[k]
            my += ret1[k]
        mx /= 72.0
        my /= 72.0
        cov = 0.0
        varx = 0.0
        for k in range(i - 72, i):
            dx = btc_r[k] - mx
            cov += dx * (ret1[k] - my)
            varx += dx * dx
        beta = cov / max(varx, 1e-12)
        resid[i] = ret1[i] - beta * btc_r[i]

    for i in range(96, n):
        r12 = 0.0
        b12 = 0.0
        for k in range(i - 11, i + 1):
            r12 += resid[k]
            b12 += btc_r[k]
        btc_r12[i] = b12
        # 72h std of 1h residual * sqrt(12)
        mr = 0.0
        for k in range(i - 72, i):
            mr += resid[k]
        mr /= 72.0
        vr = 0.0
        for k in range(i - 72, i):
            d = resid[k] - mr
            vr += d * d
        sd12 = np.sqrt(max(vr / 72.0, 1e-12)) * np.sqrt(12.0)
        resid_z[i] = r12 / sd12

    return atr, vol_ma, low48, high24, atr_pct, resid_z, btc_r12

@njit
def backtest_coin(ts, o, h, l, c, v, atr, vol_ma, low48, high24, atr_pct, resid_z, btc_r12, strat_id):
    n = c.size
    # Output arrays: [ts_exit, net_ret, r_mult, is_oos]
    OOS_CUTOFF = 1704067200000  # 2024-01-01 00:00 UTC
    out_ts = np.empty(n // 4 + 1, dtype=np.int64)
    out_ret = np.empty(n // 4 + 1, dtype=np.float64)
    out_r = np.empty(n // 4 + 1, dtype=np.float64)
    out_oos = np.empty(n // 4 + 1, dtype=np.int64)
    cnt = 0

    in_pos = False
    entry = 0.0
    sl = 0.0
    tp = 0.0
    risk_pct = 0.0
    hold = 0
    max_hold = 24

    for i in range(360, n - 1):
        if in_pos:
            hold += 1
            hit_sl = l[i] <= sl
            hit_tp = h[i] >= tp
            if hit_sl and hit_tp:
                exit_px = sl  # conservative worst-case intrabar order
            elif hit_sl:
                exit_px = sl
            elif hit_tp:
                exit_px = tp
            elif hold >= max_hold:
                exit_px = c[i]
            else:
                continue

            gross = (exit_px - entry) / entry
            net = gross - COST_RT
            out_ts[cnt] = ts[i]
            out_ret[cnt] = net
            out_r[cnt] = net / max(risk_pct, 1e-6)
            out_oos[cnt] = 1 if ts[i] >= OOS_CUTOFF else 0
            cnt += 1
            in_pos = False
            continue

        if atr[i] <= 0.0 or vol_ma[i] <= 0.0:
            continue

        sig = False
        if strat_id == 3:
            # S03: Liquidity Sweep below 48h low (>=0.5 ATR) + Close Reclaim + >=1.8x Vol
            if l[i] < (low48[i] - 0.5 * atr[i]) and c[i] > low48[i] and c[i] > o[i] and v[i] >= 1.8 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.5, 3.5, 24
        elif strat_id == 4:
            # S04: Volatility Compression (<15th pct 14d ATR) + Range Expansion Breakout
            if atr_pct[i - 1] <= 0.15 and c[i] > high24[i] and (h[i] - l[i]) >= 1.5 * atr[i] and v[i] >= 1.8 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.8, 4.0, 36
        elif strat_id == 5:
            # S05: BTC-Beta-Neutral Residual Alpha (> +2.5 sigma 12h residual, BTC flat/mild)
            if resid_z[i] >= 2.5 and -0.015 <= btc_r12[i] <= 0.020 and v[i] >= 1.5 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.5, 3.0, 18

        if sig:
            entry = o[i + 1]  # enter next bar open (zero lookahead)
            if entry <= 0.0:
                continue
            sl = entry - sl_mult * atr[i]
            tp = entry + tp_mult * atr[i]
            risk_pct = (entry - sl) / entry
            if risk_pct > 0.002:
                in_pos = True
                hold = 0

    return out_ts[:cnt], out_ret[:cnt], out_r[:cnt], out_oos[:cnt]

# Warmup Numba
_z = np.zeros(400, dtype=np.float64)
_t = np.arange(400, dtype=np.int64) * 3600000
compute_indicators(_z+1, _z+1, _z+1, _z+1, _z+1, _z)
backtest_coin(_t, _z+1, _z+1, _z+1, _z+1, _z+1, _z+0.1, _z+1, _z+0.9, _z+1.1, _z+0.1, _z+3, _z, 3)

# 4. Run walk-forward across all 150 coins
t_bt = time.monotonic()
trades = {3: [], 4: [], 5: []}

for sym, grp in df_1h.groupby("symbol", sort=False):
    if sym == "BTCUSDT":
        continue
    ts = grp["ts_ms"].to_numpy(np.int64)
    o = grp["open"].to_numpy(np.float64)
    h = grp["high"].to_numpy(np.float64)
    l = grp["low"].to_numpy(np.float64)
    c = grp["close"].to_numpy(np.float64)
    v = grp["volume"].to_numpy(np.float64)
    btc_r = np.array([btc_map.get(int(t), 0.0) for t in ts], dtype=np.float64)

    atr, vol_ma, low48, high24, atr_pct, resid_z, btc_r12 = compute_indicators(o, h, l, c, v, btc_r)
    for sid in (3, 4, 5):
        ets, eret, er, eoos = backtest_coin(ts, o, h, l, c, v, atr, vol_ma, low48, high24, atr_pct, resid_z, btc_r12, sid)
        if ets.size > 0:
            trades[sid].append(pd.DataFrame({"ts": ets, "net_ret": eret, "r_mult": er, "is_oos": eoos}))

names = {3: "S03_SWEEP_RECLAIM_1H", 4: "S04_VOL_COMP_BREAKOUT_1H", 5: "S05_RESIDUAL_ALPHA_1H"}
summary = []
for sid in (3, 4, 5):
    tdf = pd.concat(trades[sid], ignore_index=True) if trades[sid] else pd.DataFrame(columns=["ts", "net_ret", "r_mult", "is_oos"])
    for label, flag in [("IS (2020-2023)", 0), ("OOS (2024-2026)", 1)]:
        sub = tdf[tdf["is_oos"] == flag]
        if len(sub) == 0:
            summary.append((names[sid], label, 0, 0.0, 0.0, 0.0, 0.0))
            continue
        wins = sub[sub["net_ret"] > 0]["net_ret"].sum()
        losses = abs(sub[sub["net_ret"] <= 0]["net_ret"].sum())
        pf = wins / max(losses, 1e-9)
        win_rate = (sub["net_ret"] > 0).mean() * 100.0
        exp_r = sub["r_mult"].mean()
        avg_bps = sub["net_ret"].mean() * 10000.0
        summary.append((names[sid], label, len(sub), round(win_rate, 1), round(pf, 2), round(exp_r, 3), round(avg_bps, 1)))

print(f"Numba walk-forward completed in {time.monotonic()-t_bt:.1f}s:")
print(pd.DataFrame(summary, columns=["strategy", "window", "trades", "win_rate_%", "profit_factor", "expectancy_R", "avg_net_bps"]).to_string(index=False))


# COMMAND ----------

t_ref = time.monotonic()

# Build BTC 168h EMA & 24h return lookup for regime gate
btc_ema168 = pd.Series(btc_c).ewm(span=168, adjust=False).mean().to_numpy()
btc_ret24 = np.zeros_like(btc_c)
btc_ret24[24:] = (btc_c[24:] - btc_c[:-24]) / np.maximum(btc_c[:-24], 1e-12)
btc_bull = (btc_c > btc_ema168) & (btc_ret24 > -0.03)
btc_stable = btc_ret24 > -0.02
bull_map = dict(zip(btc_ts, btc_bull.astype(np.int64)))
stable_map = dict(zip(btc_ts, btc_stable.astype(np.int64)))

@njit
def compute_indicators_v2(o, h, l, c, v, btc_r):
    n = c.size
    atr = np.zeros(n, dtype=np.float64)
    vol_ma = np.zeros(n, dtype=np.float64)
    low72 = np.zeros(n, dtype=np.float64)
    ema72 = np.zeros(n, dtype=np.float64)
    resid_z = np.zeros(n, dtype=np.float64)
    btc_r12 = np.zeros(n, dtype=np.float64)
    ret24 = np.zeros(n, dtype=np.float64)

    tr = np.zeros(n, dtype=np.float64)
    ret1 = np.zeros(n, dtype=np.float64)
    alpha72 = 2.0 / 73.0
    ema72[0] = c[0]

    for i in range(1, n):
        tr[i] = max(h[i] - l[i], max(abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1])))
        ret1[i] = (c[i] - c[i - 1]) / max(c[i - 1], 1e-12)
        ema72[i] = alpha72 * c[i] + (1.0 - alpha72) * ema72[i - 1]
        if i >= 24:
            ret24[i] = (c[i] - c[i - 24]) / max(c[i - 24], 1e-12)

    for i in range(14, n):
        if i == 14:
            s = 0.0
            for k in range(1, 15):
                s += tr[k]
            atr[i] = s / 14.0
        else:
            atr[i] = (atr[i - 1] * 13.0 + tr[i]) / 14.0

    for i in range(24, n):
        sv = 0.0
        for k in range(i - 24, i):
            sv += v[k]
        vol_ma[i] = sv / 24.0

    for i in range(72, n):
        ll = l[i - 72]
        for k in range(i - 72, i):
            if l[k] < ll:
                ll = l[k]
        low72[i] = ll

    resid = np.zeros(n, dtype=np.float64)
    for i in range(72, n):
        mx = 0.0
        my = 0.0
        for k in range(i - 72, i):
            mx += btc_r[k]
            my += ret1[k]
        mx /= 72.0
        my /= 72.0
        cov = 0.0
        varx = 0.0
        for k in range(i - 72, i):
            dx = btc_r[k] - mx
            cov += dx * (ret1[k] - my)
            varx += dx * dx
        beta = cov / max(varx, 1e-12)
        resid[i] = ret1[i] - beta * btc_r[i]

    for i in range(96, n):
        r12 = 0.0
        b12 = 0.0
        for k in range(i - 11, i + 1):
            r12 += resid[k]
            b12 += btc_r[k]
        btc_r12[i] = b12
        mr = 0.0
        for k in range(i - 72, i):
            mr += resid[k]
        mr /= 72.0
        vr = 0.0
        for k in range(i - 72, i):
            d = resid[k] - mr
            vr += d * d
        sd12 = np.sqrt(max(vr / 72.0, 1e-12)) * np.sqrt(12.0)
        resid_z[i] = r12 / sd12

    return atr, vol_ma, low72, ema72, resid_z, btc_r12, ret24

@njit
def backtest_v2(ts, o, h, l, c, v, atr, vol_ma, low72, ema72, resid_z, btc_r12, ret24, is_bull, is_stable, strat_id):
    n = c.size
    OOS_CUTOFF = 1704067200000
    out_ts = np.empty(n // 4 + 1, dtype=np.int64)
    out_ret = np.empty(n // 4 + 1, dtype=np.float64)
    out_r = np.empty(n // 4 + 1, dtype=np.float64)
    out_oos = np.empty(n // 4 + 1, dtype=np.int64)
    cnt = 0

    in_pos = False
    entry = 0.0
    sl = 0.0
    tp = 0.0
    risk_pct = 0.0
    hold = 0
    max_hold = 24
    cooldown = 0

    for i in range(180, n - 1):
        if cooldown > 0:
            cooldown -= 1
        if in_pos:
            hold += 1
            hit_sl = l[i] <= sl
            hit_tp = h[i] >= tp
            if hit_sl and hit_tp:
                exit_px = sl
            elif hit_sl:
                exit_px = sl
            elif hit_tp:
                exit_px = tp
            elif hold >= max_hold:
                exit_px = c[i]
            else:
                continue

            net = ((exit_px - entry) / entry) - COST_RT
            out_ts[cnt] = ts[i]
            out_ret[cnt] = net
            out_r[cnt] = net / max(risk_pct, 1e-6)
            out_oos[cnt] = 1 if ts[i] >= OOS_CUTOFF else 0
            cnt += 1
            in_pos = False
            cooldown = 12
            continue

        if cooldown > 0 or atr[i] <= 0.0 or vol_ma[i] <= 0.0:
            continue

        sig = False
        if strat_id == 32:
            # S03_V2: Regime-gated 72h Sweep-Reclaim (>=0.8 ATR sweep, >=2.2x vol, BTC > 168h EMA)
            if is_bull[i] == 1 and l[i] < (low72[i] - 0.8 * atr[i]) and c[i] > low72[i] and c[i] > o[i] and v[i] >= 2.2 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.6, 3.6, 24
        elif strat_id == 52:
            # S05_V2: Selective Residual Alpha (>=3.0 sigma, >=2.0x vol, >72h EMA, BTC > 168h EMA)
            if is_bull[i] == 1 and c[i] > ema72[i] and resid_z[i] >= 3.0 and -0.01 <= btc_r12[i] <= 0.025 and v[i] >= 2.0 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.6, 3.4, 24
        elif strat_id == 61:
            # S06: Idiosyncratic Capitulation Reversal (24h drop > 4.5x ATR while BTC stable + strong green hammer)
            rng = h[i] - l[i]
            if is_stable[i] == 1 and ret24[i] < (-4.5 * atr[i] / c[i]) and rng > 0.0 and (c[i] - o[i]) > 0.45 * rng and v[i] >= 2.5 * vol_ma[i]:
                sig = True
                sl_mult, tp_mult, max_hold = 1.5, 3.0, 18

        if sig:
            entry = o[i + 1]
            if entry <= 0.0:
                continue
            sl = entry - sl_mult * atr[i]
            tp = entry + tp_mult * atr[i]
            risk_pct = (entry - sl) / entry
            if risk_pct > 0.002:
                in_pos = True
                hold = 0

    return out_ts[:cnt], out_ret[:cnt], out_r[:cnt], out_oos[:cnt]

trades_v2 = {32: [], 52: [], 61: []}
for sym, grp in df_1h.groupby("symbol", sort=False):
    if sym == "BTCUSDT":
        continue
    ts = grp["ts_ms"].to_numpy(np.int64)
    o = grp["open"].to_numpy(np.float64)
    h = grp["high"].to_numpy(np.float64)
    l = grp["low"].to_numpy(np.float64)
    c = grp["close"].to_numpy(np.float64)
    v = grp["volume"].to_numpy(np.float64)
    btc_r = np.array([btc_map.get(int(t), 0.0) for t in ts], dtype=np.float64)
    ib = np.array([bull_map.get(int(t), 0) for t in ts], dtype=np.int64)
    ist = np.array([stable_map.get(int(t), 0) for t in ts], dtype=np.int64)

    atr, vol_ma, low72, ema72, resid_z, btc_r12, ret24 = compute_indicators_v2(o, h, l, c, v, btc_r)
    for sid in (32, 52, 61):
        ets, eret, er, eoos = backtest_v2(ts, o, h, l, c, v, atr, vol_ma, low72, ema72, resid_z, btc_r12, ret24, ib, ist, sid)
        if ets.size > 0:
            trades_v2[sid].append(pd.DataFrame({"ts": ets, "net_ret": eret, "r_mult": er, "is_oos": eoos}))

names_v2 = {32: "S03_V2_REGIME_SWEEP", 52: "S05_V2_RESIDUAL_ALPHA", 61: "S06_CAPITULATION_BOUNCE"}
summary_v2 = []
for sid in (32, 52, 61):
    tdf = pd.concat(trades_v2[sid], ignore_index=True) if trades_v2[sid] else pd.DataFrame(columns=["ts", "net_ret", "r_mult", "is_oos"])
    for label, flag in [("IS (2020-2023)", 0), ("OOS (2024-2026)", 1)]:
        sub = tdf[tdf["is_oos"] == flag]
        if len(sub) == 0:
            summary_v2.append((names_v2[sid], label, 0, 0.0, 0.0, 0.0, 0.0))
            continue
        wins = sub[sub["net_ret"] > 0]["net_ret"].sum()
        losses = abs(sub[sub["net_ret"] <= 0]["net_ret"].sum())
        pf = wins / max(losses, 1e-9)
        summary_v2.append((names_v2[sid], label, len(sub), round((sub["net_ret"] > 0).mean() * 100.0, 1), round(pf, 2), round(sub["r_mult"].mean(), 3), round(sub["net_ret"].mean() * 10000.0, 1)))

print(f"V2 walk-forward completed in {time.monotonic()-t_ref:.1f}s:")
print(pd.DataFrame(summary_v2, columns=["strategy", "window", "trades", "win_rate_%", "profit_factor", "expectancy_R", "avg_net_bps"]).to_string(index=False))


# COMMAND ----------

import numpy as np, pandas as pd; btc=spark.sql("SELECT FLOOR(ts_ms/3600000)*3600000 ts_ms, MAX_BY(close,ts_ms) close FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND base='BTC' AND symbol LIKE '%USDT' GROUP BY 1 ORDER BY 1").toPandas(); bts=btc["ts_ms"].to_numpy("int64"); bc=btc["close"].to_numpy(float); br1=np.r_[0.0,(bc[1:]-bc[:-1])/bc[:-1]]; be=pd.Series(bc).ewm(span=168,adjust=False).mean().to_numpy(); br24=np.r_[np.zeros(24),(bc[24:]-bc[:-24])/bc[:-24]]; btc_map=dict(zip(bts.tolist(),br1.tolist())); bull_map=dict(zip(bts.tolist(),((bc>be)&(br24>-0.03)).astype("int64").tolist())); stable_map=dict(zip(bts.tolist(),(br24>-0.02).astype("int64").tolist())); print("BTC hrs:",len(btc),"| Bull hrs:",sum(bull_map.values()),"| df_1h rows:",len(df_1h))


# COMMAND ----------

from numba import njit; exec("import time\nCOST_RT=0.0012\n@njit\ndef ind(o,h,l,c,v,br):\n n=c.size; atr=np.zeros(n); vma=np.zeros(n); l72=np.zeros(n); e72=np.zeros(n); rz=np.zeros(n); b12=np.zeros(n); r24=np.zeros(n); tr=np.zeros(n); r1=np.zeros(n); a72=2.0/73.0; e72[0]=c[0]\n for i in range(1,n):\n  tr[i]=max(h[i]-l[i],max(abs(h[i]-c[i-1]),abs(l[i]-c[i-1]))); r1[i]=(c[i]-c[i-1])/max(c[i-1],1e-12); e72[i]=a72*c[i]+(1-a72)*e72[i-1]\n  if i>=24: r24[i]=(c[i]-c[i-24])/max(c[i-24],1e-12)\n for i in range(14,n):\n  atr[i]=np.mean(tr[1:15]) if i==14 else (atr[i-1]*13+tr[i])/14\n for i in range(24,n): vma[i]=np.mean(v[i-24:i])\n for i in range(72,n): l72[i]=np.min(l[i-72:i])\n res=np.zeros(n)\n for i in range(72,n):\n  mx=np.mean(br[i-72:i]); my=np.mean(r1[i-72:i]); cov=0.0; vx=0.0\n  for k in range(i-72,i): dx=br[k]-mx; cov+=dx*(r1[k]-my); vx+=dx*dx\n  res[i]=r1[i]-(cov/max(vx,1e-12))*br[i]\n for i in range(96,n):\n  b12[i]=np.sum(br[i-11:i+1]); sd=np.std(res[i-72:i])*np.sqrt(12.0); rz[i]=np.sum(res[i-11:i+1])/max(sd,1e-12)\n return atr,vma,l72,e72,rz,b12,r24\n@njit\ndef bt(ts,o,h,l,c,v,atr,vma,l72,e72,rz,b12,r24,ib,ist,sid):\n n=c.size; OOS=1704067200000; ot=np.empty(n//4+1,np.int64); oret=np.empty(n//4+1); orr=np.empty(n//4+1); oo=np.empty(n//4+1,np.int64); cnt=0; pos=False; en=sl=tp=rp=0.0; hd=mh=cd=0\n for i in range(180,n-1):\n  if cd>0: cd-=1\n  if pos:\n   hd+=1; hsl=l[i]<=sl; htp=h[i]>=tp\n   if hsl: ex=sl\n   elif htp: ex=tp\n   elif hd>=mh: ex=c[i]\n   else: continue\n   net=((ex-en)/en)-COST_RT; ot[cnt]=ts[i]; oret[cnt]=net; orr[cnt]=net/max(rp,1e-6); oo[cnt]=1 if ts[i]>=OOS else 0; cnt+=1; pos=False; cd=12; continue\n  if cd>0 or atr[i]<=0 or vma[i]<=0: continue\n  sig=False\n  if sid==32 and ib[i]==1 and l[i]<(l72[i]-0.8*atr[i]) and c[i]>l72[i] and c[i]>o[i] and v[i]>=2.2*vma[i]: sig=True; sm,tm,mh=1.6,3.6,24\n  elif sid==52 and ib[i]==1 and c[i]>e72[i] and rz[i]>=3.0 and -0.01<=b12[i]<=0.025 and v[i]>=2.0*vma[i]: sig=True; sm,tm,mh=1.6,3.4,24\n  elif sid==61 and ist[i]==1 and r24[i]<(-4.5*atr[i]/c[i]) and (h[i]-l[i])>0 and (c[i]-o[i])>0.45*(h[i]-l[i]) and v[i]>=2.5*vma[i]: sig=True; sm,tm,mh=1.5,3.0,18\n  if sig:\n   en=o[i+1]\n   if en<=0: continue\n   sl=en-sm*atr[i]; tp=en+tm*atr[i]; rp=(en-sl)/en\n   if rp>0.002: pos=True; hd=0\n return ot[:cnt],oret[:cnt],orr[:cnt],oo[:cnt]\ntr={32:[],52:[],61:[]}\nfor sym,g in df_1h.groupby('symbol',sort=False):\n if 'BTC' in sym: continue\n ts=g['ts_ms'].to_numpy(np.int64); o=g['open'].to_numpy(float); h=g['high'].to_numpy(float); l=g['low'].to_numpy(float); c=g['close'].to_numpy(float); v=g['volume'].to_numpy(float)\n br=np.array([btc_map.get(int(t),0.0) for t in ts]); ib=np.array([bull_map.get(int(t),0) for t in ts],np.int64); ist=np.array([stable_map.get(int(t),0) for t in ts],np.int64)\n ind_out=ind(o,h,l,c,v,br)\n for sid in (32,52,61):\n  ets,eret,er,eo=bt(ts,o,h,l,c,v,*ind_out,ib,ist,sid)\n  if ets.size>0: tr[sid].append(pd.DataFrame({'net':eret,'r':er,'oos':eo}))\nnm={32:'S03_V2_SWEEP',52:'S05_V2_RESID',61:'S06_CAPITUL'}\nrows=[]\nfor sid in (32,52,61):\n d=pd.concat(tr[sid],ignore_index=True) if tr[sid] else pd.DataFrame(columns=['net','r','oos'])\n for lb,fl in [('IS',0),('OOS',1)]:\n  s=d[d['oos']==fl]; pf=s[s['net']>0]['net'].sum()/max(abs(s[s['net']<=0]['net'].sum()),1e-9) if len(s) else 0\n  rows.append((nm[sid],lb,len(s),round((s['net']>0).mean()*100,1) if len(s) else 0,round(pf,2),round(s['r'].mean(),3) if len(s) else 0,round(s['net'].mean()*10000,1) if len(s) else 0))\nprint(pd.DataFrame(rows,columns=['strat','win','trades','wr%','pf','expR','bps']).to_string(index=False))")


# COMMAND ----------

import numpy as np, pandas as pd; btc=spark.sql("SELECT FLOOR(ts_ms/3600000)*3600000 ts_ms, MAX_BY(close,ts_ms) close FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1 ORDER BY 1").toPandas(); bts=btc["ts_ms"].to_numpy("int64"); bc=btc["close"].to_numpy(float); br1=np.r_[0.0,(bc[1:]-bc[:-1])/bc[:-1]]; be=pd.Series(bc).ewm(span=168,adjust=False).mean().to_numpy(); br24=np.r_[np.zeros(24),(bc[24:]-bc[:-24])/bc[:-24]]; btc_map=dict(zip(bts.tolist(),br1.tolist())); bull_map=dict(zip(bts.tolist(),((bc>be)&(br24>-0.03)).astype("int64").tolist())); bear_map=dict(zip(bts.tolist(),((bc<be)&(br24<0.02)).astype("int64").tolist())); print("BTC hrs:",len(btc),"| IS bull:",sum(v for k,v in bull_map.items() if k<1704067200000),"| OOS bull:",sum(v for k,v in bull_map.items() if k>=1704067200000))


# COMMAND ----------

from numba import njit; COST_RT=0.0012


# COMMAND ----------

from numba import njit; tr={3:[],5:[],6:[],7:[]}; OOS=1704067200000; COST=0.0012


# COMMAND ----------

from numba import njit; import time; t0=time.monotonic(); bts_a=np.array(sorted(btc_map.keys()),np.int64); br_a=np.array([btc_map[k] for k in bts_a]); ib_a=np.array([bull_map[k] for k in bts_a],np.int64); ibr_a=np.array([bear_map[k] for k in bts_a],np.int64); code="from numba import njit\n@njit\ndef sim(ts,o,h,l,c,atr,s3,s5,s6,s7):\n n=c.size; ot=np.empty(n,np.int64); oret=np.empty(n); orr=np.empty(n); osid=np.empty(n,np.int64); cnt=0\n for sid in (3,5,6,7):\n  pos=False; side=1; en=sl=tp=rp=0.0; hd=mh=cd=0\n  for i in range(180,n-1):\n   if cd>0: cd-=1\n   if pos:\n    hd+=1\n    if side==1:\n     if l[i]<=sl: ex=sl\n     elif h[i]>=tp: ex=tp\n     elif hd>=mh: ex=c[i]\n     else: continue\n     net=((ex-en)/en)-0.0012\n    else:\n     if h[i]>=sl: ex=sl\n     elif l[i]<=tp: ex=tp\n     elif hd>=mh: ex=c[i]\n     else: continue\n     net=((en-ex)/en)-0.0012\n    ot[cnt]=ts[i]; oret[cnt]=net; orr[cnt]=net/max(rp,1e-6); osid[cnt]=sid; cnt+=1; pos=False; cd=12; continue\n   if cd>0 or atr[i]<=0: continue\n   sig=False\n   if sid==3 and s3[i]: sig=True; side=1; sm,tm,mh=1.5,3.5,24\n   elif sid==5 and s5[i]: sig=True; side=1; sm,tm,mh=1.6,3.4,24\n   elif sid==6 and s6[i]: sig=True; side=1; sm,tm,mh=1.5,3.0,18\n   elif sid==7 and s7[i]: sig=True; side=-1; sm,tm,mh=1.5,3.2,18\n   if sig:\n    en=o[i+1]\n    if en<=0: continue\n    sl=en-sm*atr[i] if side==1 else en+sm*atr[i]; tp=en+tm*atr[i] if side==1 else en-tm*atr[i]; rp=abs(en-sl)/en\n    if rp>0.002: pos=True; hd=0\n return ot[:cnt],oret[:cnt],orr[:cnt],osid[:cnt]\n"; ns={}; exec(code,globals(),ns); sim=ns['sim']; all_res=[]


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c,SUM(b.volume) v FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma,(bc-LAG(bc,24) OVER (ORDER BY ts))/NULLIF(LAG(bc,24) OVER (ORDER BY ts),0) br24,(bc-LAG(bc,1) OVER (ORDER BY ts))/NULLIF(LAG(bc,1) OVER (ORDER BY ts),0) br1 FROM btc),f AS (SELECT x.symbol,x.ts,x.o,x.h,x.l,x.c,x.v,AVG(x.h-x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) atr,AVG(x.v) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,MIN(x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 48 PRECEDING AND 1 PRECEDING) l48,AVG(x.c) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING) ma72,(x.c-LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts),0) r24,((x.c-LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-COALESCE(bf.br1,0) res,(LEAD(x.c,12) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f12,CASE WHEN bf.bc>bf.bma AND bf.br24>-0.03 THEN 1 ELSE 0 END ib,CASE WHEN bf.bc<bf.bma AND bf.br24<0.02 THEN 1 ELSE 0 END ibr FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),z AS (SELECT *,SUM(res) OVER (PARTITION BY symbol ORDER BY ts ROWS 11 PRECEDING)/(NULLIF(STDDEV(res) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING),0)*3.464) rz FROM f),sigs AS (SELECT 'S03_BULL_SWEEP' strat,ts,f12-0.0012 net FROM z WHERE ib=1 AND l<(l48-0.5*atr) AND c>l48 AND c>o AND v>=1.8*vma AND f12 IS NOT NULL UNION ALL SELECT 'S05_RESID_MOM',ts,f12-0.0012 FROM z WHERE ib=1 AND c>ma72 AND rz>=2.8 AND v>=1.8*vma AND f12 IS NOT NULL UNION ALL SELECT 'S06_CAPITUL_L',ts,f12-0.0012 FROM z WHERE ibr=0 AND r24<(-4.0*atr/c) AND (h-l)>0 AND (c-o)>0.45*(h-l) AND v>=2.2*vma AND f12 IS NOT NULL UNION ALL SELECT 'S07_PARABOL_S',ts,(-f12)-0.0012 FROM z WHERE ibr=1 AND r24>(4.5*atr/c) AND (h-l)>0 AND c<o AND (h-GREATEST(o,c))>0.40*(h-l) AND v>=2.2*vma AND f12 IS NOT NULL) SELECT strat,CASE WHEN ts<1704067200000 THEN 'IS' ELSE 'OOS' END win,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM sigs GROUP BY 1,2 ORDER BY 1,2").show(20,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c,SUM(b.volume) v FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma,(bc-LAG(bc,24) OVER (ORDER BY ts))/NULLIF(LAG(bc,24) OVER (ORDER BY ts),0) br24,(bc-LAG(bc,1) OVER (ORDER BY ts))/NULLIF(LAG(bc,1) OVER (ORDER BY ts),0) br1 FROM btc),f AS (SELECT x.symbol,x.ts,x.o,x.h,x.l,x.c,x.v,AVG(x.h-x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) atr,AVG(x.v) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,AVG(x.c) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING) ma72,(x.c-LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts),0) r24,((x.c-LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-COALESCE(bf.br1,0) res,(LEAD(x.c,6) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f6,(LEAD(x.c,12) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f12,(LEAD(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f24,CASE WHEN bf.bc>bf.bma AND bf.br24>-0.03 THEN 1 ELSE 0 END ib,CASE WHEN bf.bc<bf.bma AND bf.br24<0.02 THEN 1 ELSE 0 END ibr FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),z AS (SELECT *,SUM(res) OVER (PARTITION BY symbol ORDER BY ts ROWS 11 PRECEDING)/(NULLIF(STDDEV(res) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING),0)*3.464) rz FROM f),sigs AS (SELECT 'S05_Z32_H6' strat,ts,f6-0.0012 net FROM z WHERE ib=1 AND c>ma72 AND rz>=3.2 AND v>=2.2*vma AND f6 IS NOT NULL UNION ALL SELECT 'S05_Z32_H12',ts,f12-0.0012 FROM z WHERE ib=1 AND c>ma72 AND rz>=3.2 AND v>=2.2*vma AND f12 IS NOT NULL UNION ALL SELECT 'S05_Z35_H24',ts,f24-0.0012 FROM z WHERE ib=1 AND c>ma72 AND rz>=3.5 AND v>=2.5*vma AND f24 IS NOT NULL UNION ALL SELECT 'S07_S55_H6',ts,(-f6)-0.0012 FROM z WHERE ibr=1 AND r24>(5.5*atr/c) AND (h-l)>0 AND c<o AND (h-GREATEST(o,c))>0.45*(h-l) AND v>=2.5*vma AND f6 IS NOT NULL UNION ALL SELECT 'S07_S55_H12',ts,(-f12)-0.0012 FROM z WHERE ibr=1 AND r24>(5.5*atr/c) AND (h-l)>0 AND c<o AND (h-GREATEST(o,c))>0.45*(h-l) AND v>=2.5*vma AND f12 IS NOT NULL) SELECT strat,CASE WHEN ts<1704067200000 THEN 'IS' ELSE 'OOS' END win,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM sigs GROUP BY 1,2 ORDER BY 1,2").show(20,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c,SUM(b.volume) v FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma,(bc-LAG(bc,24) OVER (ORDER BY ts))/NULLIF(LAG(bc,24) OVER (ORDER BY ts),0) br24,(bc-LAG(bc,1) OVER (ORDER BY ts))/NULLIF(LAG(bc,1) OVER (ORDER BY ts),0) br1 FROM btc),f AS (SELECT x.symbol,x.ts,x.o,x.h,x.l,x.c,x.v,AVG(x.h-x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) atr,AVG(x.v) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,AVG(x.c) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING) ma72,((x.c-LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-COALESCE(bf.br1,0) res,LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts) en,LEAD(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts) ex24,MIN(x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 1 FOLLOWING AND 24 FOLLOWING) min24,CASE WHEN bf.bc>bf.bma AND bf.br24>-0.03 THEN 1 ELSE 0 END ib FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),z AS (SELECT *,SUM(res) OVER (PARTITION BY symbol ORDER BY ts ROWS 11 PRECEDING)/(NULLIF(STDDEV(res) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING),0)*3.464) rz FROM f),raw_sig AS (SELECT symbol,ts,en,ex24,min24,atr,LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) prev_ts FROM z WHERE ib=1 AND c>ma72 AND rz>=3.5 AND v>=2.5*vma AND ex24 IS NOT NULL AND en>0),dedup_sig AS (SELECT YEAR(FROM_UNIXTIME(ts/1000)) yr,CASE WHEN min24<=(en-2.0*atr) THEN (-2.0*atr/en)-0.0012 ELSE ((ex24-en)/en)-0.0012 END net FROM raw_sig WHERE prev_ts IS NULL OR (ts-prev_ts)>=43200000) SELECT yr,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM dedup_sig GROUP BY yr ORDER BY yr").show(15,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c,SUM(b.volume) v FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma,(bc-LAG(bc,24) OVER (ORDER BY ts))/NULLIF(LAG(bc,24) OVER (ORDER BY ts),0) br24,(bc-LAG(bc,1) OVER (ORDER BY ts))/NULLIF(LAG(bc,1) OVER (ORDER BY ts),0) br1 FROM btc),f AS (SELECT x.symbol,x.ts,x.o,x.h,x.l,x.c,x.v,AVG(x.h-x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) atr,AVG(x.v) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,AVG(x.c) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING) ma72,((x.c-LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-COALESCE(bf.br1,0) res,LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts) en,LEAD(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts) ex24,MIN(x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 1 FOLLOWING AND 24 FOLLOWING) min24,CASE WHEN bf.bc>bf.bma AND bf.br24>-0.03 THEN 1 ELSE 0 END ib FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),z AS (SELECT *,SUM(res) OVER (PARTITION BY symbol ORDER BY ts ROWS 11 PRECEDING)/(NULLIF(STDDEV(res) OVER (PARTITION BY symbol ORDER BY ts ROWS BETWEEN 72 PRECEDING AND 1 PRECEDING),0)*3.464) rz FROM f),raw_sig AS (SELECT symbol,ts,en,ex24,min24,atr,LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) prev_ts FROM z WHERE ib=1 AND c>ma72 AND rz>=3.5 AND v>=2.5*vma AND ex24 IS NOT NULL AND en>0),dedup AS (SELECT YEAR(FROM_UNIXTIME(ts/1000)) yr,((ex24-en)/en)-0.0012 net_time,CASE WHEN min24<=(en-4.0*atr) THEN (-4.0*atr/en)-0.0012 ELSE ((ex24-en)/en)-0.0012 END net_sl4 FROM raw_sig WHERE prev_ts IS NULL OR (ts-prev_ts)>=43200000) SELECT yr,COUNT(*) trades,ROUND(AVG(CASE WHEN net_time>0 THEN 100.0 ELSE 0.0 END),1) wr_time,ROUND(SUM(CASE WHEN net_time>0 THEN net_time ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_time<=0 THEN net_time ELSE 0 END)),0),2) pf_time,ROUND(AVG(net_time)*10000,1) bps_time,ROUND(SUM(CASE WHEN net_sl4>0 THEN net_sl4 ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_sl4<=0 THEN net_sl4 ELSE 0 END)),0),2) pf_sl4,ROUND(AVG(net_sl4)*10000,1) bps_sl4 FROM dedup GROUP BY yr ORDER BY yr").show(15,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c,SUM(b.volume) v FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma FROM btc),f AS (SELECT x.symbol,x.ts,x.c,MOD(x.ts,86400000) tod,(x.c-LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts),0) r24,(x.c-LAG(x.c,168) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,168) OVER (PARTITION BY x.symbol ORDER BY x.ts),0) r168,STDDEV((x.c-LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts))/NULLIF(LAG(x.c,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0)) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS 167 PRECEDING) vol168,AVG(x.c) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS 335 PRECEDING) ma336,MAX(x.h) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 480 PRECEDING AND 1 PRECEDING) h480,(LEAD(x.c,24) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f24,(LEAD(x.c,72) OVER (PARTITION BY x.symbol ORDER BY x.ts)/NULLIF(LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts),0))-1 f72,CASE WHEN bf.bc>bf.bma THEN 1 ELSE 0 END ib FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),daily AS (SELECT *,ROW_NUMBER() OVER (PARTITION BY ts ORDER BY (r168/NULLIF(vol168,0)) DESC) rk_mom,ROW_NUMBER() OVER (PARTITION BY ts ORDER BY r24 ASC) rk_rev FROM f WHERE tod=0 AND ib=1 AND f24 IS NOT NULL AND r168 IS NOT NULL),d20_raw AS (SELECT symbol,ts,f72,LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) pts FROM f WHERE ib=1 AND c>h480 AND f72 IS NOT NULL),sigs AS (SELECT 'S08_CS_MOM_24H' strat,ts,f24-0.0012 net FROM daily WHERE rk_mom<=3 UNION ALL SELECT 'S09_CS_REV_24H',ts,f24-0.0012 FROM daily WHERE c>ma336 AND rk_rev<=3 UNION ALL SELECT 'S10_TREND_20D_72H',ts,f72-0.0012 FROM d20_raw WHERE pts IS NULL OR (ts-pts)>=259200000) SELECT strat,CASE WHEN ts<1704067200000 THEN 'IS' ELSE 'OOS' END win,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM sigs GROUP BY 1,2 ORDER BY 1,2").show(20,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) bma FROM btc),f AS (SELECT x.symbol,x.ts,x.c,MAX(x.h) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 480 PRECEDING AND 1 PRECEDING) h480,LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts) en,LEAD(x.c,72) OVER (PARTITION BY x.symbol ORDER BY x.ts) ex72,MIN(x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 1 FOLLOWING AND 72 FOLLOWING) min72,CASE WHEN bf.bc>bf.bma THEN 1 ELSE 0 END ib FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),raw AS (SELECT symbol,ts,en,ex72,min72,LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) pts FROM f WHERE ib=1 AND c>h480 AND ex72 IS NOT NULL AND en>0),d AS (SELECT YEAR(FROM_UNIXTIME(ts/1000)) yr,((ex72-en)/en)-0.0012 net_t,CASE WHEN min72<=en*0.92 THEN -0.0812 ELSE ((ex72-en)/en)-0.0012 END net_sl8 FROM raw WHERE pts IS NULL OR (ts-pts)>=259200000) SELECT yr,COUNT(*) trades,ROUND(AVG(CASE WHEN net_t>0 THEN 100.0 ELSE 0.0 END),1) wr_t,ROUND(SUM(CASE WHEN net_t>0 THEN net_t ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_t<=0 THEN net_t ELSE 0 END)),0),2) pf_t,ROUND(AVG(net_t)*10000,1) bps_t,ROUND(SUM(CASE WHEN net_sl8>0 THEN net_sl8 ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_sl8<=0 THEN net_sl8 ELSE 0 END)),0),2) pf_sl8,ROUND(AVG(net_sl8)*10000,1) bps_sl8 FROM d GROUP BY yr ORDER BY yr").show(15,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,FLOOR(ts_ms/3600000)*3600000 ts,ts_ms,open,high,low,close,volume FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT'),l AS (SELECT symbol FROM b WHERE ts>=1735689600000 GROUP BY symbol ORDER BY SUM(close*volume) DESC LIMIT 150),h1 AS (SELECT b.symbol,b.ts,MIN_BY(b.open,b.ts_ms) o,MAX(b.high) h,MIN(b.low) l,MAX_BY(b.close,b.ts_ms) c FROM b JOIN l ON b.symbol=l.symbol GROUP BY b.symbol,b.ts),btc AS (SELECT FLOOR(ts_ms/3600000)*3600000 ts,MAX_BY(close,ts_ms) bc FROM workspace.default.rupaiyya_historical_candles WHERE symbol='BTCUSDT' AND timeframe='5m' GROUP BY 1),btcf AS (SELECT ts,bc,AVG(bc) OVER (ORDER BY ts ROWS 167 PRECEDING) b168,AVG(bc) OVER (ORDER BY ts ROWS 719 PRECEDING) b720 FROM btc),f AS (SELECT x.symbol,x.ts,x.c,MAX(x.h) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 480 PRECEDING AND 1 PRECEDING) h480,LEAD(x.o,1) OVER (PARTITION BY x.symbol ORDER BY x.ts) en,LEAD(x.c,72) OVER (PARTITION BY x.symbol ORDER BY x.ts) ex72,MIN(x.l) OVER (PARTITION BY x.symbol ORDER BY x.ts ROWS BETWEEN 1 FOLLOWING AND 72 FOLLOWING) min72,CASE WHEN bf.bc>bf.b168 AND bf.bc>bf.b720 THEN 1 ELSE 0 END ib FROM h1 x LEFT JOIN btcf bf ON x.ts=bf.ts WHERE x.symbol!='BTCUSDT'),raw AS (SELECT symbol,ts,en,ex72,min72,LAG(ts) OVER (PARTITION BY symbol ORDER BY ts) pts FROM f WHERE ib=1 AND c>h480 AND ex72 IS NOT NULL AND en>0),d AS (SELECT YEAR(FROM_UNIXTIME(ts/1000)) yr,((ex72-en)/en)-0.0012 net_t,CASE WHEN min72<=en*0.85 THEN -0.1512 ELSE ((ex72-en)/en)-0.0012 END net_sl15 FROM raw WHERE pts IS NULL OR (ts-pts)>=259200000) SELECT yr,COUNT(*) trades,ROUND(AVG(CASE WHEN net_t>0 THEN 100.0 ELSE 0.0 END),1) wr_t,ROUND(SUM(CASE WHEN net_t>0 THEN net_t ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_t<=0 THEN net_t ELSE 0 END)),0),2) pf_t,ROUND(AVG(net_t)*10000,1) bps_t,ROUND(SUM(CASE WHEN net_sl15>0 THEN net_sl15 ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net_sl15<=0 THEN net_sl15 ELSE 0 END)),0),2) pf_sl15,ROUND(AVG(net_sl15)*10000,1) bps_sl15 FROM d GROUP BY yr ORDER BY yr").show(15,truncate=False)


# COMMAND ----------

def check_s03_donchian_20d_1h(df, btc_df):
    if len(df) < 482 or len(btc_df) < 721:
        return None
    # Use last closed 1h candle (-2) to avoid repainting
    btc_c = btc_df["close"].iloc[-2]
    if btc_c <= btc_df["close"].iloc[-169:-1].mean() or btc_c <= btc_df["close"].iloc[-721:-1].mean():
        return None
    c = float(df["close"].iloc[-2])
    h480 = float(df["high"].iloc[-482:-2].max())
    if c > h480:
        return {
            "setup": "S03_DONCHIAN_20D_1H",
            "side": "LONG",
            "entry": c,
            "sl": round(c * 0.85, 6),       # -15% catastrophe stop
            "max_hold_hours": 72,           # 72h time exit
            "cooldown_hours": 72,           # 72h per-symbol cooldown
        }
    return None


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,ts_ms,open o,high h,low l,close c,volume v FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT' AND ts_ms>=1609459200000),top50 AS (SELECT symbol FROM b WHERE ts_ms>=1735689600000 GROUP BY symbol ORDER BY SUM(c*v) DESC LIMIT 50),f AS (SELECT b.symbol,b.ts_ms,b.o,b.h,b.l,b.c,b.v,AVG(b.h-b.l) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) atr,AVG(b.v) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,MAX(b.h) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 48 PRECEDING AND 1 PRECEDING) h48,MIN(b.l) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 48 PRECEDING AND 1 PRECEDING) l48,(b.c-LAG(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms))/NULLIF(LAG(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms),0) r12,(LEAD(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms)/NULLIF(LEAD(b.o,1) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms),0))-1 f12 FROM b JOIN top50 t ON b.symbol=t.symbol WHERE b.symbol!='BTCUSDT'),raw AS (SELECT 'M01_CLIMAX_BREAK_5M' strat,symbol,ts_ms,f12-0.0012 net FROM f WHERE c>h48 AND (h-l)>0 AND (c-o)>0.60*(h-l) AND v>=6.0*vma AND f12 IS NOT NULL UNION ALL SELECT 'M02_LIQ_FLUSH_5M',symbol,ts_ms,f12-0.0012 FROM f WHERE l<(l48-1.5*atr) AND (h-l)>0 AND (LEAST(o,c)-l)>0.55*(h-l) AND v>=5.0*vma AND f12 IS NOT NULL UNION ALL SELECT 'M03_PARABOL_EXHAUST_5M',symbol,ts_ms,(-f12)-0.0012 FROM f WHERE r12>0.06 AND (h-l)>0 AND c<o AND (h-GREATEST(o,c))>0.45*(h-l) AND v>=5.0*vma AND f12 IS NOT NULL),dedup AS (SELECT strat,ts_ms,net,LAG(ts_ms) OVER (PARTITION BY strat,symbol ORDER BY ts_ms) pts FROM raw) SELECT strat,CASE WHEN ts_ms<1704067200000 THEN 'IS' ELSE 'OOS' END win,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM dedup WHERE pts IS NULL OR (ts_ms-pts)>=3600000 GROUP BY 1,2 ORDER BY 1,2").show(20,truncate=False)


# COMMAND ----------

spark.sql("WITH b AS (SELECT symbol,ts_ms,open o,high h,low l,close c,volume v FROM workspace.default.rupaiyya_binance_perpetual_5m_stage WHERE venue='binance' AND market_type='perpetual' AND timeframe='5m' AND symbol LIKE '%USDT' AND ts_ms>=1609459200000),top150 AS (SELECT symbol FROM b WHERE ts_ms>=1735689600000 GROUP BY symbol ORDER BY SUM(c*v) DESC LIMIT 150),f AS (SELECT b.symbol,b.ts_ms,b.o,b.h,b.l,b.c,b.v,AVG(b.v) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 24 PRECEDING AND 1 PRECEDING) vma,(b.c-LAG(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms))/NULLIF(LAG(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms),0) r12,LEAD(b.o,1) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms) en,LEAD(b.c,6) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms) ex6,LEAD(b.c,12) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms) ex12,MAX(b.h) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 1 FOLLOWING AND 6 FOLLOWING) mx6,MAX(b.h) OVER (PARTITION BY b.symbol ORDER BY b.ts_ms ROWS BETWEEN 1 FOLLOWING AND 12 FOLLOWING) mx12 FROM b JOIN top150 t ON b.symbol=t.symbol WHERE b.symbol!='BTCUSDT'),raw AS (SELECT symbol,ts_ms,en,ex6,ex12,mx6,mx12,LAG(ts_ms) OVER (PARTITION BY symbol ORDER BY ts_ms) pts FROM f WHERE r12>0.05 AND (h-l)>0 AND c<o AND (h-GREATEST(o,c))>0.40*(h-l) AND v>=4.0*vma AND ex12 IS NOT NULL AND en>0),d AS (SELECT ts_ms,((en-ex6)/en)-0.0012 n6,CASE WHEN mx6>=en*1.04 THEN -0.0412 ELSE ((en-ex6)/en)-0.0012 END n6_sl4,((en-ex12)/en)-0.0012 n12,CASE WHEN mx12>=en*1.04 THEN -0.0412 ELSE ((en-ex12)/en)-0.0012 END n12_sl4 FROM raw WHERE pts IS NULL OR (ts_ms-pts)>=3600000),u AS (SELECT 'M03_30M_NO_SL' s,ts_ms,n6 net FROM d UNION ALL SELECT 'M03_30M_SL4',ts_ms,n6_sl4 FROM d UNION ALL SELECT 'M03_60M_NO_SL',ts_ms,n12 FROM d UNION ALL SELECT 'M03_60M_SL4',ts_ms,n12_sl4 FROM d) SELECT s strat,CASE WHEN ts_ms<1704067200000 THEN 'IS' ELSE 'OOS' END win,COUNT(*) trades,ROUND(AVG(CASE WHEN net>0 THEN 100.0 ELSE 0.0 END),1) wr_pct,ROUND(SUM(CASE WHEN net>0 THEN net ELSE 0 END)/NULLIF(ABS(SUM(CASE WHEN net<=0 THEN net ELSE 0 END)),0),2) pf,ROUND(AVG(net)*10000,1) avg_bps FROM u GROUP BY 1,2 ORDER BY 1,2").show(20,truncate=False)


# COMMAND ----------

import glob; p=glob.glob("/Workspace/Users/shahnabeel9210@https://gmail.com",recursive=True); print("Found:",p); print(open(p[0]).read()[:4000] if p else "Not found")


# COMMAND ----------

import glob; print("\n".join(sorted(set(glob.glob("/Workspace/Users/shahnabeel9210@https://gmail.com",recursive=True)+glob.glob("/Workspace/Users/shahnabeel9210@https://gmail.com",recursive=True)))))


# COMMAND ----------

def scan_5m_signals(params: dict):
    print("5m entries paused; open-signal manager still active."); return
