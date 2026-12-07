# Databricks notebook source
"""Primary-workspace incremental research ingestion. Research only.

Default inventory mode uses Delta metadata, not historical candle scans.
Capture is deliberately disabled until a local-source anchor is approved.
No live signals, model promotion, external calls, or production writes.
"""
import json
import os
import time
import uuid

ROOT = "/Volumes/workspace/default/rupaiyya_research/exports/operational_engine_v1"
CATALOG = "workspace.default"
SOURCES = (
    "rupaiyya_binance_perpetual_5m_stage",
    "rupaiyya_candles_bitget",
    "rupaiyya_candles_gate",
    "rupaiyya_candles_mexc",
    "rupaiyya_multivenue_candles",
    "rupaiyya_historical_candles",
    "rupaiyya_candles_okx",
    "rupaiyya_candles_kucoin",
)
FIELDS = ("venue", "market_type", "native_id", "symbol", "base", "timeframe",
          "ts_ms", "open", "high", "low", "close", "volume")
METRICS = ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")
MAX_ROWS = 500000
MAX_COMMITS = 100
SOFT_SECONDS = 420


def select_range(history, baseline, head, row_limit=MAX_ROWS):
    """Select a contiguous insert-only prefix; never cross unsupported changes."""
    if head < baseline:
        raise RuntimeError("Source version regressed")
    if head == baseline:
        return baseline, 0, "UNCHANGED"
    expected = baseline + 1
    total = 0
    target = baseline
    stop = min(head, baseline + MAX_COMMITS)
    rows = sorted(history, key=lambda row: int(row["version"]))
    reason = "READY"
    for row in rows:
        v = int(row["version"])
        if v < expected:
            raise RuntimeError("Duplicate Delta history version")
        if v != expected or v > stop:
            reason = "HISTORY_GAP"
            break
        if row["operation"] == "OPTIMIZE":
            inserted = 0
        elif row["operation"] == "MERGE":
            metrics = row["operationMetrics"] or {}
            if any(k not in metrics for k in METRICS):
                reason = "MISSING_METRICS"
                break
            inserted, updated, deleted = (int(metrics[k]) for k in METRICS)
            if min(inserted, updated, deleted) < 0 or updated or deleted:
                reason = "RECONCILIATION_REQUIRED"
                break
        else:
            reason = "UNSUPPORTED_OPERATION"
            break
        if total + inserted > row_limit:
            reason = "ROW_BUDGET"
            break
        total += inserted
        target = v
        expected += 1
    if target < stop and reason == "READY":
        reason = "HISTORY_GAP"
    return target, total, reason


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def publish(dbutils, path, value):
    payload = json.dumps(value, sort_keys=True, allow_nan=False)
    dbutils.fs.mkdirs(os.path.dirname(path))
    # Only immutable unique output paths and previously absent receipts.
    if not dbutils.fs.put(path, payload, False):
        raise RuntimeError("Receipt write failed")
    if read_json(path) != value:
        raise RuntimeError("Receipt read-back failed")


def inspect_source(spark, name):
    table = CATALOG + "." + name
    d = spark.sql("DESCRIBE DETAIL " + table).first().asDict()
    h = spark.sql("DESCRIBE HISTORY " + table + " LIMIT 1").first().asDict()
    fields = set(spark.table(table).columns)
    props = d.get("properties") or {}
    return {"table": table, "table_id": str(d["id"]), "format": d.get("format"),
            "version": int(h["version"]), "operation": h["operation"],
            "row_tracking": str(props.get("delta.enableRowTracking", "")).lower() == "true",
            "cdf": str(props.get("delta.enableChangeDataFeed", "")).lower() == "true",
            "required_columns_present": set(FIELDS).issubset(fields)}


def inventory(spark, dbutils):
    run_id = uuid.uuid4().hex
    started = time.monotonic()
    available = {t.name for t in spark.catalog.listTables(CATALOG)}
    result = []
    for name in SOURCES:
        if time.monotonic() - started > SOFT_SECONDS:
            result.append({"table": CATALOG + "." + name, "status": "DEFERRED_BUDGET"})
            continue
        if name not in available:
            result.append({"table": CATALOG + "." + name, "status": "NOT_FOUND"})
            continue
        try:
            result.append({"status": "INSPECTED", **inspect_source(spark, name)})
        except Exception as exc:
            result.append({"table": CATALOG + "." + name, "status": "BLOCKED",
                           "error_type": type(exc).__name__})
    report = {"schema": 1, "status": "PRIMARY_SOURCE_INVENTORY_COMPLETE",
              "sources": result, "run_id": run_id, "created_ms": int(time.time()*1000),
              "deployment_authorized": False,
              "limitations": ["Metadata only; no candle extraction or training",
                              "No historical baseline assumed from another workspace",
                              "Local anchor approval required before capture"]}
    publish(dbutils, ROOT + "/inventory_" + run_id + ".json", report)
    print(json.dumps({"status": report["status"], "inspected": sum(r["status"] == "INSPECTED" for r in result),
                      "missing": sum(r["status"] == "NOT_FOUND" for r in result),
                      "blocked": sum(r["status"] == "BLOCKED" for r in result),
                      "deferred": sum(r["status"] == "DEFERRED_BUDGET" for r in result),
                      "deployment_authorized": False}), flush=True)
    if not any(r["status"] == "INSPECTED" for r in result):
        raise RuntimeError("No expected primary source tables found")


def capture(spark, dbutils):
    from pyspark.sql import functions as F
    # Private, explicitly reviewed local baseline. Do not infer it from a shared
    # manifest or initialize it to the current head (would silently skip data).
    anchor = read_json(ROOT + "/approved_local_anchor.json")
    if anchor.get("schema") != 1 or anchor.get("capture_approved") is not True:
        raise RuntimeError("Local capture anchor not approved")
    name = anchor["source"]
    if name not in SOURCES:
        raise RuntimeError("Source not allowed")
    info = inspect_source(spark, name)
    if (info["table_id"] != anchor["table_id"] or info["format"] != "delta"
            or not info["row_tracking"] or not info["required_columns_present"]):
        raise RuntimeError("Local source identity or capability changed")
    table = info["table"]
    baseline = int(anchor["from_version"])
    if baseline < 0:
        raise RuntimeError("Invalid baseline")
    folder = ROOT + "/capture/" + name
    while os.path.isfile(folder + "/from_" + str(baseline) + ".json"):
        receipt = read_json(folder + "/from_" + str(baseline) + ".json")
        if (receipt["from_version"] != baseline or receipt["table_id"] != info["table_id"]
                or receipt["status"] != "VERIFIED" or receipt["rows"] != receipt["expected_rows"]
                or receipt["to_version"] <= baseline or receipt["to_version"] > info["version"]):
            raise RuntimeError("Invalid receipt chain")
        if receipt["rows"] and not os.path.isdir(receipt["path"]):
            raise RuntimeError("Committed capture output missing")
        baseline = receipt["to_version"]
    head = info["version"]
    h = spark.sql("DESCRIBE HISTORY " + table).where(
        (F.col("version") > baseline) & (F.col("version") <= min(head, baseline + MAX_COMMITS))
    ).select("version", "operation", "operationMetrics").collect()
    target, expected, reason = select_range([r.asDict() for r in h], baseline, head)
    if target == baseline:
        print(json.dumps({"status": reason, "rows": 0, "deployment_authorized": False}), flush=True)
        if reason != "UNCHANGED":
            raise RuntimeError("Capture blocked; no checkpoint advanced")
        return
    path = None
    stats = {"rows": 0, "first_ms": None, "last_ms": None}
    if expected:
        query = ("SELECT " + ",".join(FIELDS) +
                 ", _metadata.row_commit_version AS source_commit_version FROM " +
                 table + " VERSION AS OF " + str(target) +
                 " WHERE _metadata.row_commit_version > " + str(baseline) +
                 " AND _metadata.row_commit_version <= " + str(target))
        path = folder + "/data/" + uuid.uuid4().hex
        spark.sql(query).write.mode("overwrite").parquet(path)
        stats = spark.read.parquet(path).agg(F.count("*").alias("rows"),
                    F.min("ts_ms").alias("first_ms"), F.max("ts_ms").alias("last_ms")).first().asDict()
        if stats["rows"] != expected:
            raise RuntimeError("Capture count mismatch; no checkpoint advanced")
    receipt = {"status": "VERIFIED", "table_id": info["table_id"], "table": table,
               "from_version": baseline, "to_version": target, "expected_rows": expected,
               "path": path, **stats, "next_boundary": reason, "deployment_authorized": False}
    publish(dbutils, folder + "/from_" + str(baseline) + ".json", receipt)
    print(json.dumps({"status": "CAPTURE_CHECKPOINTED", "rows": expected,
                      "next_boundary": reason, "deployment_authorized": False}), flush=True)


def main(spark, dbutils):
    dbutils.widgets.text("mode", "inventory")
    mode = dbutils.widgets.get("mode")
    if mode == "inventory":
        inventory(spark, dbutils)
    elif mode == "capture":
        capture(spark, dbutils)
    else:
        raise RuntimeError("Unsupported engine mode")


if __name__ == "__main__":
    main(spark, dbutils)
