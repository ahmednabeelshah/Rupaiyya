# Databricks notebook source
import importlib.util, json, os
from pathlib import Path
from databricks.sdk import WorkspaceClient

uname = WorkspaceClient().current_user.me().user_name
repo = Path("/Workspace/Users") / uname / "Rupaiyya"
for k in ("SUPABASE_URL", "SUPABASE_SERVICE_ROLE_KEY"):
    try:
        v = dbutils.widgets.get(k)
        if v: os.environ[k] = v
    except Exception:
        pass

spec = importlib.util.spec_from_file_location("wc", repo / "databricks" / "weekly_committee.py")
wc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wc)
print(json.dumps(wc.run_end_to_end_weekly_job(str(repo / "databricks" / "artifacts" / "weekly_committee")), indent=2))
