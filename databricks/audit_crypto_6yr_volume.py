# Databricks notebook source
"""Read-only inventory of the user-provided candle volume."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import re

import pyarrow.compute as pc
import pyarrow.parquet as pq

root = Path("/Volumes/workspace/default/crypto_6yr_clean")
paths = sorted((root / "parquet").glob("*.parquet"))

def inspect(path):
    match = re.fullmatch(r"(.+)_(\d+[mhdw])", path.stem)
    if not match:
        return None
    file = pq.ParquetFile(path)
    ts_name = next((name for name in ("ts", "timestamp", "open_time", "time", "ts_ms")
                    if name in file.schema_arrow.names), None)
    if ts_name is None:
        return None
    index = file.schema_arrow.get_field_index(ts_name)
    stats = [file.metadata.row_group(i).column(index).statistics
             for i in range(file.metadata.num_row_groups)]
    if stats and all(stat is not None and stat.has_min_max for stat in stats):
        lower, upper = min(stat.min for stat in stats), max(stat.max for stat in stats)
    else:
        bounds = pc.min_max(file.read(columns=[ts_name])[ts_name]).as_py()
        lower, upper = bounds["min"], bounds["max"]
    return (match[1], match[2], file.metadata.num_rows, str(lower), str(upper),
            lower is not None, tuple(file.schema_arrow.names))

with ThreadPoolExecutor(max_workers=12) as pool:
    items = [row for row in pool.map(inspect, paths) if row and row[5]]
summary = {}
for interval, count in Counter(row[1] for row in items).items():
    rows = [row for row in items if row[1] == interval]
    summary[interval] = {"files": count, "markets": len({row[0] for row in rows}),
                         "rows": sum(row[2] for row in rows), "first": min(row[3] for row in rows),
                         "last": max(row[4] for row in rows)}
manifest_types = {}
for path in sorted(root.glob("master*.json")):
    obj = json.loads(path.read_text())
    sample = obj[0] if isinstance(obj, list) and obj else obj
    if isinstance(sample, dict):
        manifest_types[path.name] = list(sample)[:25]
report = {"research_only": True, "status": "AUDIT_COMPLETE", "files": len(paths),
          "unique_symbols": len({row[0] for row in items}), "intervals": summary,
          "unrecognized_files": len(paths) - len(items),
          "schemas": sorted({row[6] for row in items}), "manifest_keys": manifest_types}
dbutils.notebook.exit(json.dumps(report))
