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
print("FINAL",json.dumps(dict(live_status=live.get("status"),composite_status=health.get("status"),candidates=feed.get("candidate_count"),fresh=time.time()<(feed.get("expires_at") or 0),open_live_documents_capped_at_100=len(opened))))
