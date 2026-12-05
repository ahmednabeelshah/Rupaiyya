# Databricks notebook source
"""v7: point existing collector jobs at the new collector commit (git_source.git_commit only). No schedule or pause changes. Output: workspace.default.rupaiyya_bridge_probe."""
import json
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

OUT = "workspace.default.rupaiyya_bridge_probe"
COMMIT = "ced777e93ad4d92ce3b011ee7b3e5a31935a57a2"
ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
HOST, TOKEN = ctx.apiUrl().get().rstrip("/"), ctx.apiToken().get()
rows = []


def api(path, data=None):
    req = Request(HOST + "/api/2.2/jobs/" + path, data=None if data is None else json.dumps(data).encode(),
                  headers={"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=30) as r:
            return json.load(r)
    except HTTPError as exc:
        raise RuntimeError(f"{path.split('?')[0]} HTTP {exc.code} {exc.read()[:200]}")


for venue in ("gate", "okx", "bitget", "kucoin", "mexc"):
    name = f"Rupaiyya candles {venue} v1"
    try:
        found = [j for j in api("list?" + urlencode({"name": name, "limit": 25})).get("jobs", []) if j["settings"]["name"] == name]
        if len(found) != 1:
            rows.append(("job_commit", venue, f"skipped: {len(found)} matching jobs"))
            continue
        job_id = found[0]["job_id"]
        s = api(f"get?job_id={job_id}")["settings"]
        git = s.get("git_source")
        before = git.get("git_commit") if git else None
        if not git:
            rows.append(("job_commit", venue, f"job {job_id} has no git_source; before=None; not changed"))
            continue
        git = dict(git)
        git.pop("git_branch", None)
        git["git_commit"] = COMMIT
        api("update", {"job_id": job_id, "new_settings": {"git_source": git}})
        after = api(f"get?job_id={job_id}")["settings"]
        rows.append(("job_commit", venue, f"job {job_id} before={before} after={after['git_source'].get('git_commit')} pause={after.get('schedule', {}).get('pause_status')}"))
    except Exception as exc:
        rows.append(("job_commit", venue, f"error {type(exc).__name__}: {str(exc)[:300]}"))

spark.createDataFrame(rows, "section STRING, key STRING, value STRING").write.mode("append").saveAsTable(OUT)
