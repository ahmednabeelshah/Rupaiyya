# Databricks notebook source
# MAGIC %pip install firebase-admin

# COMMAND ----------
import json, time
from pathlib import Path
import firebase_admin
from firebase_admin import credentials, firestore
root=Path("/Volumes/workspace/default/rupaiyya")
key=next((p for p in [root/"firebase_sa.json", *sorted(root.glob("rupaiyya-7f2bf-firebase-adminsdk-*.json"))] if p.is_file()), None)
if key is None:
    raise RuntimeError("Firebase service account file is missing")
app=firebase_admin.initialize_app(credentials.Certificate(str(key)), {"projectId":"rupaiyya-7f2bf"})
db=firestore.client(app=app)
state=db.collection("app_state")
health=state.document("composite_scanner_health").get(timeout=20).to_dict() or {}
live=state.document("scanner_health").get(timeout=20).to_dict() or {}
feed=json.loads((state.document("composite_paper_signals").get(timeout=20).to_dict() or {}).get("json") or "{}")
opened=db.collection("signals").where(filter=firestore.FieldFilter("global_status","==","OPEN")).limit(100).get(timeout=20)
from collections import Counter
from datetime import datetime
from math import isfinite

def signal_state(row, now):
    created = row.get("created_at")
    expiry = row.get("expires_at")
    ttl = row.get("ttl_seconds")
    if not isinstance(created, datetime):
        return "missing_created_at", None
    if isinstance(expiry, datetime):
        deadline = expiry.timestamp()
    elif isinstance(ttl, (int, float)) and not isinstance(ttl, bool) and isfinite(ttl) and ttl > 0:
        deadline = created.timestamp() + ttl
    else:
        return "no_expiry", None
    return ("expired" if deadline <= now else "unexpired"), int(deadline)

now = time.time()
rows = []
for snap in opened:
    item = snap.to_dict() or {}
    status, expiry = signal_state(item, now)
    rows.append({"id": snap.id, "symbol": item.get("symbol"), "status": status, "expires_epoch": expiry})
report = json.dumps({
    "live_scanner": {key: live.get(key) for key in ("status", "source", "http_status", "last_attempt_at", "last_success_at")},
    "composite_status": health.get("status"),
    "composite_candidates": feed.get("candidate_count"),
    "composite_fresh": now < (feed.get("expires_at") or 0),
    "open_document_counts": dict(Counter(row["status"] for row in rows)),
    "results_capped_at_100": len(rows) == 100,
    "open_documents": rows,
}, sort_keys=True)
firebase_admin.delete_app(app)
print("FINAL", report)
dbutils.notebook.exit(report)
