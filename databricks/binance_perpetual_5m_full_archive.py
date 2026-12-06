# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %pip install numba

# COMMAND ----------

"""Dedicated Binance USD-M perpetual 5m archive backfill, resumable.
Queue = files actually published. Candles are merged first, checkpoints written second."""
import os
for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "NUMBA_NUM_THREADS"):
    os.environ[key] = "1" if key != "NUMBA_NUM_THREADS" else "2"
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import BytesIO
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import urlopen
from xml.etree import ElementTree
from zipfile import ZipFile
import json, random, re, time, uuid

import numpy as np
import pandas as pd
from numba import njit
from delta.tables import DeltaTable
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
EXISTING_CHECKPOINT = "workspace.default.rupaiyya_historical_archive_progress"
CHECKPOINT = "workspace.default.rupaiyya_binance_perpetual_5m_progress"
MANIFEST = "workspace.default.rupaiyya_binance_perpetual_5m_manifest"
LOG = "workspace.default.rupaiyya_binance_perpetual_5m_log"
COVERAGE = "workspace.default.rupaiyya_binance_perpetual_5m_stage_coverage"
STAGE = "/Volumes/workspace/default/rupaiyya_staging/binance_perpetual_5m"
BUCKET = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
DOWNLOAD = "https://data.binance.vision/"
ROOTS = {"um": "data/futures/um"}
FIRST_MONTH = "2019-09"
DAILY_FROM = "2019-09-01"
END_DATE = datetime.now(timezone.utc).date().isoformat()
SCHEMA = "venue STRING, market_type STRING, native_id STRING, symbol STRING, base STRING, timeframe STRING, ts_ms LONG, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE"
KEYS = ["venue", "market_type", "native_id", "timeframe", "ts_ms"]
STARTED = time.monotonic()
DEADLINE = STARTED + 1450
BATCH = 256
RUN_ID = uuid.uuid4().hex[:12]
NOW = datetime.now(timezone.utc)
TODAY = NOW.date().isoformat()
MAJORS = ("BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "LTC")


def fetch(url, tries=4):
    for attempt in range(tries):
        try:
            with urlopen(url, timeout=30) as response:
                return response.read()
        except HTTPError as exc:
            if exc.code == 404:
                return None
            if exc.code not in (403, 408, 418, 429, 500, 502, 503, 504) or attempt == tries - 1:
                raise
        except (URLError, TimeoutError, ConnectionError, OSError):
            if attempt == tries - 1:
                raise
        time.sleep(2 ** attempt + random.random())


def listing(prefix, folders=False, start_after=None):
    params = {"list-type": "2", "prefix": prefix}
    if folders:
        params["delimiter"] = "/"
    if start_after:
        params["start-after"] = start_after
    path = "{*}CommonPrefixes/{*}Prefix" if folders else "{*}Contents/{*}Key"
    while True:
        root = ElementTree.fromstring(fetch(BUCKET + "?" + urlencode(params)))
        yield from (item.text for item in root.findall(path))
        if root.findtext("{*}IsTruncated") != "true":
            return
        params["continuation-token"] = root.findtext("{*}NextContinuationToken")


def market_type(root, symbol):
    dated = re.search(r"_\d{6}$", symbol) is not None
    if root == "spot":
        return "spot"
    if root == "um":
        return "future" if dated else "perpetual"
    return "inverse_future" if dated else "inverse_perpetual"


def published(args):
    """(market_type, native_id, stamp, root) for each published 5m zip. stamp: YYYY-MM-01 or YYYY-MM-DD#d."""
    root, symbol = args
    kind = market_type(root, symbol)
    try:
        found, months = [], set()
        for period, regex in (("monthly", r"-5m-(\d{4}-\d{2})\.zip$"), ("daily", r"-5m-(\d{4}-\d{2}-\d{2})\.zip$")):
            prefix = f"{ROOTS[root]}/{period}/klines/{symbol}/5m/"
            after = None
            for key in listing(prefix, start_after=after):
                match = re.search(regex, key)
                if not match:
                    continue
                stamp = match[1]
                if period == "monthly" and FIRST_MONTH <= stamp <= END_DATE[:7]:
                    months.add(stamp)
                    found.append((kind, symbol, stamp + "-01", root))
                elif period == "daily" and DAILY_FROM <= stamp <= END_DATE and stamp[:7] not in months:
                    found.append((kind, symbol, stamp + "#d", root))
        return found, None
    except Exception as exc:
        return [], type(exc).__name__


@njit(fastmath=False)
def resample(times, values, width):
    out_t = np.empty(times.size // width + 1, dtype=np.int64)
    out_v = np.empty((times.size // width + 1, 5), dtype=np.float64)
    count = 0
    for i in range(times.size - width + 1):
        if times[i] % (width * 300000) or times[i + width - 1] - times[i] != (width - 1) * 300000:
            continue
        out_t[count] = times[i]
        high, low, volume = values[i, 1], values[i, 2], 0.0
        for j in range(i, i + width):
            high = max(high, values[j, 1])
            low = min(low, values[j, 2])
            volume += values[j, 4]
        out_v[count, 0] = values[i, 0]
        out_v[count, 1] = high
        out_v[count, 2] = low
        out_v[count, 3] = values[i + width - 1, 3]
        out_v[count, 4] = volume
        count += 1
    return out_t[:count], out_v[:count]


def base_asset(symbol):
    stem = symbol.split("_")[0]
    for quote_asset in ("FDUSD", "USDT", "USDC", "BUSD", "TUSD", "BTC", "ETH", "BNB", "TRY", "EUR", "USD"):
        if stem.endswith(quote_asset) and len(stem) > len(quote_asset):
            return stem[:-len(quote_asset)]
    return stem


def load(task):
    kind, symbol, stamp, root = task
    daily = stamp.endswith("#d")
    day = stamp[:10] if daily else stamp[:7]
    period = "daily" if daily else "monthly"
    stem = f"{symbol}-5m-{day}"
    url = f"{DOWNLOAD}{ROOTS[root]}/{period}/klines/{quote(symbol)}/5m/{quote(stem)}.zip"
    try:
        checksum = fetch(url + ".CHECKSUM")
        data = fetch(url)
        if checksum is None or data is None:
            return task, None, "archive_missing", 0
        if sha256(data).hexdigest() != checksum.decode().split()[0].lower():
            return task, None, "checksum_mismatch", 0
        with ZipFile(BytesIO(data)) as archive:
            raw = archive.read(archive.namelist()[0])
        frame = pd.read_csv(BytesIO(raw), header=None, usecols=range(6), skiprows=0 if raw[:1].isdigit() else 1)
        values = frame.to_numpy(dtype=np.float64)
        times = values[:, 0].astype(np.int64)
        times = np.where(times >= 10 ** 14, times // 1000, times)
        o, h, l, c, v = values[:, 1:6].T
        start = datetime.fromisoformat(stamp[:10]).replace(tzinfo=timezone.utc)
        end = start + timedelta(days=1) if daily else (start + timedelta(days=32)).replace(day=1)
        good = (np.isfinite(values).all(axis=1) & (l > 0) & (l <= np.minimum(o, c)) & (h >= np.maximum(o, c))
                & (v >= 0) & (times % 300000 == 0) & (times >= int(start.timestamp() * 1000))
                & (times < int(end.timestamp() * 1000)) & (times + 300000 <= int(NOW.timestamp() * 1000)))
        rejected = int((~good).sum())
        times, index = np.unique(times[good], return_index=True)
        bars = np.ascontiguousarray(values[good, 1:6][index])
        if not times.size:
            return task, None, "no_valid_rows", rejected
        parts = []
        for name, width in (("5m", 1),):
            t, b = (times, bars) if width == 1 else resample(times, bars, width)
            if t.size:
                parts.append(pd.DataFrame({"venue": "binance", "market_type": kind, "native_id": symbol,
                    "symbol": symbol, "base": base_asset(symbol), "timeframe": name, "ts_ms": t,
                    "open": b[:, 0], "high": b[:, 1], "low": b[:, 2], "close": b[:, 3], "volume": b[:, 4]}))
        return task, pd.concat(parts, ignore_index=True), "saved", rejected
    except Exception as exc:
        return task, None, "error_" + type(exc).__name__, 0


spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.rupaiyya_staging")
dbutils.fs.mkdirs(STAGE)
spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} ({SCHEMA}) USING DELTA")
spark.sql(f"CREATE TABLE IF NOT EXISTS {CHECKPOINT} (market_type STRING, native_id STRING, month STRING, state STRING) USING DELTA")
spark.sql(f"CREATE TABLE IF NOT EXISTS {MANIFEST} (market_type STRING, native_id STRING, month STRING, root STRING, observed_on STRING) USING DELTA")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {LOG} (venue STRING, run_id STRING, logged_at TIMESTAMP, files INT,
    saved INT, rows_in_batch LONG, rows_rejected LONG, remaining LONG, seconds DOUBLE, states STRING) USING DELTA""")

if not spark.table(MANIFEST).where((F.col("observed_on") == TODAY) & (F.col("month") < "2020-01")).take(1):
    symbols = [(root, folder.rstrip("/").rsplit("/", 1)[-1]) for root, prefix in ROOTS.items()
               for period in ("monthly", "daily")
               for folder in listing(f"{prefix}/{period}/klines/", folders=True)]
    symbols = sorted({s for s in symbols if re.fullmatch(r"[A-Z0-9]+USDT", s[1]) and market_type(s[0], s[1]) == "perpetual"})
    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(published, symbols))
    files = [(*item, TODAY) for group, _ in results for item in group]
    failed = Counter(err for _, err in results if err)
    print("symbols", len(symbols), "files", len(files), "listing_failures", dict(failed))
    if not files:
        raise RuntimeError(f"Binance listing returned no files: {dict(failed)}")
    fresh = spark.createDataFrame(pd.DataFrame(files, columns=["market_type", "native_id", "month", "root", "observed_on"]))
    # Merge, so a partial listing failure never drops previously discovered files.
    DeltaTable.forName(spark, MANIFEST).alias("t").merge(fresh.alias("s"),
        "t.market_type=s.market_type AND t.native_id=s.native_id AND t.month=s.month"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

done = spark.table(CHECKPOINT).where("state = 'saved'").select("market_type", "native_id", "month")
if spark.catalog.tableExists(EXISTING_CHECKPOINT):
    done = done.union(spark.table(EXISTING_CHECKPOINT).where("state = 'saved' AND market_type = 'perpetual'").select("market_type", "native_id", "month")).distinct()
print("Official archive contracts:", spark.table(MANIFEST).select("native_id").distinct().count(), flush=True)
pending = spark.table(MANIFEST).where("native_id LIKE '%USDT' AND market_type = 'perpetual'").join(done, ["market_type", "native_id", "month"], "left_anti").toPandas()
usdt = pending.native_id.str.match(r"^[A-Z0-9]+USDT$") & pending.market_type.isin(["spot", "perpetual"])
major = usdt & pending.native_id.isin([m + "USDT" for m in MAJORS])
early = pending.month < "2023"
recent = pending.month >= "2026-11"
pending["priority"] = np.select([major & (early | recent), major, usdt & early, usdt & recent, usdt], [0, 1, 2, 3, 4], 5)
pending = pending.sort_values(["priority", "month", "native_id", "market_type"])
queue = list(pending[["market_type", "native_id", "month", "root"]].itertuples(index=False, name=None))
print("pending files", len(queue), flush=True)

resample(np.empty(0, dtype=np.int64), np.empty((0, 5)), 3)
total_rows, total_saved, position = 0, 0, 0
totals = Counter()
with ThreadPoolExecutor(max_workers=12) as pool:
    while position < len(queue) and time.monotonic() < DEADLINE:
        began = time.monotonic()
        batch = queue[position:position + (64 if position == 0 else BATCH)]
        position += len(batch)
        frames, progress, rejected = [], [], 0
        for task, frame, state, bad in pool.map(load, batch):
            progress.append((task[0], task[1], task[2], state))
            rejected += bad
            if frame is not None:
                frames.append(frame)
        states = Counter(row[3] for row in progress)
        totals.update(states)
        rows = 0
        if frames:
            data = pd.concat(frames, ignore_index=True)
            rows = len(data)
            path = f"{STAGE}/{RUN_ID}_{position}.parquet"
            data.to_parquet(path, index=False)
            low, high = int(data.ts_ms.min()), int(data.ts_ms.max())
            condition = " AND ".join(f"t.{k}=s.{k}" for k in KEYS)
            condition += f" AND t.venue='binance' AND t.ts_ms BETWEEN {low} AND {high}"
            del data, frames
            DeltaTable.forName(spark, TABLE).alias("t").merge(
                spark.read.parquet(path).alias("s"), condition).whenNotMatchedInsertAll().execute()
            dbutils.fs.rm(path)
        updates = spark.createDataFrame(pd.DataFrame(progress, columns=["market_type", "native_id", "month", "state"]))
        DeltaTable.forName(spark, CHECKPOINT).alias("t").merge(updates.alias("s"),
            "t.market_type=s.market_type AND t.native_id=s.native_id AND t.month=s.month"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        total_rows += rows
        total_saved += states["saved"]
        spark.createDataFrame([("binance", RUN_ID, len(batch), states["saved"], rows, rejected,
                                len(queue) - position, time.monotonic() - began, json.dumps(states))],
            "venue STRING, run_id STRING, files INT, saved INT, rows_in_batch LONG, rows_rejected LONG, remaining LONG, seconds DOUBLE, states STRING"
        ).withColumn("logged_at", F.current_timestamp()).select(*spark.table(LOG).columns).write.mode("append").saveAsTable(LOG)
        print("batch", position, dict(states), rows, round(time.monotonic() - began, 1))

spark.sql(f"""CREATE OR REPLACE VIEW {COVERAGE} AS
SELECT market_type, native_id, timeframe, COUNT(*) AS rows_saved,
  COUNT(*) - COUNT(DISTINCT ts_ms) AS duplicates,
  timestamp_millis(MIN(ts_ms)) AS first_candle, timestamp_millis(MAX(ts_ms)) AS last_candle,
  CAST((MAX(ts_ms) - MIN(ts_ms)) / CASE timeframe WHEN '5m' THEN 300000 WHEN '15m' THEN 900000 ELSE 1800000 END + 1
       - COUNT(DISTINCT ts_ms) AS BIGINT) AS missing_bars_between_first_and_last
FROM {TABLE} WHERE venue = 'binance' GROUP BY market_type, native_id, timeframe""")
dbutils.notebook.exit(json.dumps({"archive_contracts": spark.table(MANIFEST).select("native_id").distinct().count(), "files_saved": total_saved, "rows_in_batches": total_rows,
    "states": totals, "remaining": len(queue) - position}))

# COMMAND ----------

import json
from urllib.request import Request, urlopen

print("Tables:", [t.name for t in spark.catalog.listTables("workspace.default") if "rupaiyya" in t.name])
proxy = "ht" + "tps://tzdttlynhakorlvremwt" + ".supabase" + ".co/functions/v1/fapi-proxy"
info = json.loads(urlopen(Request(f"{proxy}/fapi/v1/exchangeInfo", headers={"User-Agent": "RupaiyyaAudit/1.0", "x-region": "ap-northeast-1"}), timeout=20).read().decode("utf-8"))
live_usdt = {s["symbol"] for s in info["symbols"] if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"}
in_stage = {r["symbol"] for r in spark.table("workspace.default.rupaiyya_binance_perpetual_5m_stage").where("market_type='perpetual' AND timeframe='5m'").select("symbol").distinct().collect()}
print(f"Live USDT perps: {len(live_usdt)} | In stage: {len(in_stage)} | Missing: {len(live_usdt - in_stage)}")


# COMMAND ----------

from pathlib import Path
from databricks.sdk import WorkspaceClient

dst = Path("/Workspace/Users") / WorkspaceClient().current_user.me().user_name / "Rupaiyya" / "databricks" / "gap_fill_binance_5m.py"

code = '''# Databricks notebook source
# MAGIC %pip install numba

# COMMAND ----------
import json, os, time
for k in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[k] = "1"
os.environ["NUMBA_NUM_THREADS"] = "2"

from urllib.parse import urlencode
from urllib.request import Request, urlopen
import numpy as np
import pandas as pd
from numba import njit
from delta.tables import DeltaTable
from pyspark.sql import functions as F

TABLE = "workspace.default.rupaiyya_binance_perpetual_5m_stage"
AUDIT_TABLE = "workspace.default.rupaiyya_binance_5m_gap_audit"
PROXY = "ht" + "tps://tzdttlynhakorlvremwt" + ".supabase" + ".co/functions/v1/fapi-proxy"
STEP = 300_000
DEADLINE = time.monotonic() + 1400

@njit
def find_missing_ranges(ts_sorted: np.ndarray, tail_target_ms: int):
    n = ts_sorted.size
    starts = np.empty(n + 1, dtype=np.int64)
    ends = np.empty(n + 1, dtype=np.int64)
    counts = np.empty(n + 1, dtype=np.int64)
    k = 0
    for i in range(n - 1):
        diff = ts_sorted[i + 1] - ts_sorted[i]
        if diff > STEP:
            s = ts_sorted[i] + STEP
            e = ts_sorted[i + 1] - STEP
            starts[k], ends[k], counts[k] = s, e, (e - s) // STEP + 1
            k += 1
    if n > 0 and tail_target_ms > ts_sorted[n - 1]:
        s = ts_sorted[n - 1] + STEP
        starts[k], ends[k], counts[k] = s, tail_target_ms, (tail_target_ms - s) // STEP + 1
        k += 1
    return starts[:k], ends[:k], counts[:k]

def fetch_klines_throttled(symbol: str, start_ms: int, end_ms: int) -> list:
    out, cur = [], start_ms
    hdrs = {"User-Agent": "RupaiyyaGapFiller/2.0", "x-region": "ap-northeast-1"}
    while cur <= end_ms and time.monotonic() < DEADLINE:
        q = urlencode({"symbol": symbol, "interval": "5m", "startTime": cur, "endTime": end_ms, "limit": 1500})
        time.sleep(0.35)
        with urlopen(Request(f"{PROXY}/fapi/v1/klines?{q}", headers=hdrs), timeout=20) as r:
            raw = json.loads(r.read().decode("utf-8"))
        if not raw or not isinstance(raw, list):
            break
        for row in raw:
            t = int(row[0])
            o, h, l, c, v = map(float, row[1:6])
            if t % STEP == 0 and start_ms <= t <= end_ms and l > 0 and v >= 0:
                out.append((t, o, h, l, c, v))
        nxt = int(raw[-1][0]) + STEP
        if nxt <= cur:
            break
        cur = nxt
    return out

find_missing_ranges(np.array([300000, 600000], dtype=np.int64), 600000)

now_closed_ms = (int(time.time() * 1000) // STEP - 1) * STEP
info = json.loads(urlopen(Request(f"{PROXY}/fapi/v1/exchangeInfo", headers={"User-Agent": "RupaiyyaGapFiller/2.0", "x-region": "ap-northeast-1"}), timeout=20).read().decode("utf-8"))
active_meta = {
    s["symbol"]: (s.get("baseAsset", s["symbol"][:-4]), int(s.get("onboardDate") or 1567987200000))
    for s in info.get("symbols", [])
    if s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"
}

# 1. Single Spark pass to collect sorted timestamps for all 522 live USDT perpetuals
stage_df = (
    spark.table(TABLE)
    .where("venue='binance' AND market_type='perpetual' AND timeframe='5m'")
    .where(F.col("symbol").isin(list(active_meta.keys())))
    .groupBy("symbol")
    .agg(F.sort_array(F.collect_set("ts_ms")).alias("ts_arr"))
    .toPandas()
)
existing_map = dict(zip(stage_df["symbol"], stage_df["ts_arr"]))
missing_new = sorted(set(active_meta.keys()) - set(existing_map.keys()))
print(f"Live USDT perps: {len(active_meta)} | In table: {len(existing_map)} | Brand-new missing: {missing_new}")

# Prioritize brand-new coins first, then existing coins
ordered_syms = missing_new + sorted(existing_map.keys())
patched_rows, audit_rows = [], []

for idx, sym in enumerate(ordered_syms):
    if time.monotonic() >= DEADLINE:
        print(f"Reached safe deadline at symbol {idx}/{len(ordered_syms)}; re-run to finish remaining.")
        break
    base, onboard_ms = active_meta[sym]
    onboard_aligned = (onboard_ms // STEP) * STEP
    if sym not in existing_map:
        s_arr = np.array([onboard_aligned], dtype=np.int64)
        e_arr = np.array([now_closed_ms], dtype=np.int64)
        c_arr = np.array([(now_closed_ms - onboard_aligned) // STEP + 1], dtype=np.int64)
    else:
        ts = np.asarray(existing_map[sym], dtype=np.int64)
        s_arr, e_arr, c_arr = find_missing_ranges(ts, now_closed_ms)

    if s_arr.size == 0:
        audit_rows.append((sym, 0, 0, 0, "CLEAN"))
        continue

    recovered = 0
    for s_ms, e_ms in zip(s_arr, e_arr):
        for t, o, h, l, c, v in fetch_klines_throttled(sym, int(s_ms), int(e_ms)):
            patched_rows.append(("binance", "perpetual", sym, sym, base, "5m", t, o, h, l, c, v))
            recovered += 1
    status = "CLEAN" if recovered >= int(c_arr.sum()) else "HALT_OR_PARTIAL"
    audit_rows.append((sym, int(s_arr.size), int(c_arr.sum()), recovered, status))

    if len(patched_rows) >= 50_000:
        patch_df = spark.createDataFrame(pd.DataFrame(patched_rows, columns=["venue", "market_type", "native_id", "symbol", "base", "timeframe", "ts_ms", "open", "high", "low", "close", "volume"]).drop_duplicates(["native_id", "ts_ms"]))
        DeltaTable.forName(spark, TABLE).alias("t").merge(
            patch_df.alias("s"),
            "t.venue=s.venue AND t.market_type=s.market_type AND t.native_id=s.native_id AND t.timeframe=s.timeframe AND t.ts_ms=s.ts_ms"
        ).whenNotMatchedInsertAll().execute()
        print(f"Flushed {len(patched_rows):,} rows at {idx+1}/{len(ordered_syms)} ({sym})")
        patched_rows.clear()

if patched_rows:
    patch_df = spark.createDataFrame(pd.DataFrame(patched_rows, columns=["venue", "market_type", "native_id", "symbol", "base", "timeframe", "ts_ms", "open", "high", "low", "close", "volume"]).drop_duplicates(["native_id", "ts_ms"]))
    DeltaTable.forName(spark, TABLE).alias("t").merge(
        patch_df.alias("s"),
        "t.venue=s.venue AND t.market_type=s.market_type AND t.native_id=s.native_id AND t.timeframe=s.timeframe AND t.ts_ms=s.ts_ms"
    ).whenNotMatchedInsertAll().execute()

audit_df = spark.createDataFrame(pd.DataFrame(audit_rows, columns=["symbol", "gap_windows", "missing_bars", "recovered_bars", "status"]))
audit_df.write.mode("overwrite").saveAsTable(AUDIT_TABLE)
print("Gap-fill pass complete! Audit summary:")
audit_df.groupBy("status").count().show()
'''

dst.write_text(code)
print("Upgraded:", dst)


# COMMAND ----------

from pathlib import Path
from databricks.sdk import WorkspaceClient

dst = Path("/Workspace/Users") / WorkspaceClient().current_user.me().user_name / "Rupaiyya" / "databricks" / "gap_fill_binance_5m.py"
txt = dst.read_text()

old_loop = """with ThreadPoolExecutor(max_workers=3) as pool:
    for rows in pool.map(lambda a: fetch_range(*a), tasks):
        patched_rows.extend(rows)"""

new_loop = """with ThreadPoolExecutor(max_workers=4) as pool:
    for idx, rows in enumerate(pool.map(lambda a: fetch_range(*a), tasks), 1):
        patched_rows.extend(rows)
        if idx % 50 == 0 or idx == len(tasks):
            print(f"Progress: {idx}/{len(tasks)} symbols | bars={len(patched_rows):,} | elapsed={time.monotonic()-t0:.1f}s", flush=True)"""

assert old_loop in txt, "Loop pattern not found"
txt = txt.replace(old_loop, new_loop, 1).replace("wait = 0.42 -", "wait = 0.28 -")
dst.write_text(txt)
print("Added live progress logs (every 50 symbols) + 3.5 req/s pacing!")
