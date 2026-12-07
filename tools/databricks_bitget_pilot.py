#!/usr/bin/env python3
"""One-time, bounded Bitget research capture using the existing approved job."""
import argparse
import json
import sys
from urllib.error import HTTPError
from urllib.request import Request
from databricks_jobs_preflight import Jobs, TARGET, TASK, target_jobs, assess, classify_denial
from databricks_research_sync import Client, VOLUME

REVISION = "8c3e0288d9c63d313e72efebea55b98b49711091"
ROOT = VOLUME + "/exports/operational_engine_v1"
SOURCE = "rupaiyya_candles_bitget"
BASELINE = 126


def validate_job(job):
    s = job.get("settings", {})
    a = assess(job)
    tasks = s.get("tasks", [])
    if (s.get("name") != TARGET or len(tasks) != 1 or a["job_details_paginated"]
            or a["explicit_cluster_configured"] or a["automatic_trigger_active"]
            or not a["max_concurrent_runs_one"]):
        raise RuntimeError("Unsafe or unexpected job configuration")
    git = s.get("git_source", {})
    if (git.get("git_url", "").rstrip("/") not in ("https://github.com/ahmednabeelshah/Rupaiyya.git", "https://github.com/ahmednabeelshah/Rupaiyya")
            or git.get("git_provider", "").lower() != "github"
            or git.get("git_commit") != REVISION or git.get("git_branch") or git.get("git_tag")):
        raise RuntimeError("Job must use the approved pinned Git revision")
    task = tasks[0]
    notebook = task.get("notebook_task", {})
    if (task.get("task_key") != TASK or notebook.get("source", "GIT") != "GIT"
            or notebook.get("notebook_path") not in ("research/operational_engine", "research/operational_engine.py")):
        raise RuntimeError("Unexpected task or notebook")
    if task.get("max_retries") != 0 or task.get("retry_on_timeout", False):
        raise RuntimeError("Task requires zero retries and no timeout retry")
    bounds = [v for v in (task.get("timeout_seconds"), s.get("timeout_seconds")) if type(v) is int and v > 0]
    if not bounds or min(bounds) > 600:
        raise RuntimeError("Set task or job timeout to at most 600 seconds")
    params = s.get("parameters") or []
    if any(x.get("name") != "mode" for x in params) or len(params) > 1:
        raise RuntimeError("Unexpected job parameters")
    if set(notebook.get("base_parameters", {})) - {"mode"}:
        raise RuntimeError("Unexpected task parameters")
    return "job_parameters" if params else "notebook_params"


def check_anchor(files):
    anchor = json.loads(files.call("files", ROOT + "/approved_local_anchor.json", limit=16384))
    if (anchor.get("schema") != 1 or anchor.get("capture_approved") is not True
            or anchor.get("source") != SOURCE or anchor.get("from_version") != BASELINE
            or not isinstance(anchor.get("table_id"), str) or not anchor["table_id"]):
        raise RuntimeError("Approved Bitget anchor not found")
    return anchor


def receipt(files, anchor):
    folder = ROOT + "/capture/" + SOURCE
    name = "from_" + str(BASELINE) + ".json"
    if name not in files.ls(folder, optional=True):
        return None
    r = json.loads(files.call("files", folder + "/" + name, limit=16384))
    if (r.get("status") != "VERIFIED" or r.get("table_id") != anchor["table_id"]
            or r.get("from_version") != BASELINE or type(r.get("to_version")) is not int
            or r["to_version"] <= BASELINE or type(r.get("rows")) is not int
            or not 0 <= r["rows"] <= 500000 or r["rows"] != r.get("expected_rows")):
        raise RuntimeError("Existing capture receipt invalid")
    if r["rows"]:
        path = r.get("path")
        if not isinstance(path, str) or not path.startswith(folder + "/data/") or not files.ls(path):
            raise RuntimeError("Captured data missing")
    return {"status": "BITGET_CAPTURE_RECEIPT_VERIFIED", "rows": r["rows"],
            "from_version": BASELINE, "to_version": r["to_version"],
            "deployment_authorized": False}


def launch(api, job_id, parameter_key):
    # Constant token prevents duplicate run submission on repeat invocation.
    body = json.dumps({"job_id": job_id, parameter_key: {"mode": "capture"},
                       "idempotency_token": "rupaiyya-bitget-pilot-v126-job-" + str(job_id)}).encode()
    request = Request(api.host + "/api/2.2/jobs/run-now", method="POST", data=body,
                      headers={"Authorization": "Bearer " + api.token, "Content-Type": "application/json"})
    try:
        with api.opener.open(request, timeout=30) as response:
            result = json.loads(response.read(1024 * 1024))
    except HTTPError as exc:
        code = exc.code
        try:
            reason = classify_denial(exc.read(32768).decode("utf-8", errors="replace"))
        finally:
            exc.close()
        raise RuntimeError("Run-now HTTP " + str(code) + "; diagnostic=" + reason) from None
    if type(result.get("run_id")) is not int or result["run_id"] <= 0:
        raise RuntimeError("Run submission response unverified; inspect before retry")
    print(json.dumps({"status": "BITGET_CAPTURE_RUN_ACCEPTED",
                      "max_rows": 500000, "max_seconds": 600,
                      "capture_complete": False, "deployment_authorized": False}), flush=True)


def main(mode):
    api, files = Jobs(), Client("PRIMARY")
    if api.host != files.host:
        raise RuntimeError("Primary workspace mismatch")
    anchor = check_anchor(files)
    done = receipt(files, anchor)
    if done:
        print(json.dumps(done, sort_keys=True), flush=True)
        return
    if mode == "status":
        print("No verified Bitget capture receipt yet", flush=True)
        return
    matches = target_jobs(api)
    if len(matches) != 1:
        raise RuntimeError("Exactly one approved research job required")
    job_id = matches[0].get("job_id")
    if type(job_id) is not int or job_id <= 0:
        raise RuntimeError("Invalid job ID")
    job = api.get("get", job_id=job_id)
    if job.get("job_id") != job_id:
        raise RuntimeError("Job identity mismatch")
    parameter_key = validate_job(job)
    active = api.get("runs/list", job_id=job_id, active_only="true", limit=25)
    if active.get("runs") or active.get("next_page_token") or active.get("has_more"):
        raise RuntimeError("Existing active run or incomplete listing; no launch")
    launch(api, job_id, parameter_key)


def self_test():
    import copy
    job = {"settings": {"name": TARGET, "max_concurrent_runs": 1,
                        "git_source": {"git_url": "https://github.com/ahmednabeelshah/Rupaiyya.git",
                                       "git_provider": "gitHub", "git_commit": REVISION},
                        "tasks": [{"task_key": TASK, "max_retries": 0, "timeout_seconds": 600,
                                   "notebook_task": {"source": "GIT", "notebook_path": "research/operational_engine"}}]}}
    assert validate_job(job) == "notebook_params"
    for change in (
        lambda s: s["tasks"][0].update({"max_retries": 1}),
        lambda s: s["tasks"][0].update({"timeout_seconds": 0}),
        lambda s: s.update({"schedule": {"pause_status": "UNPAUSED"}}),
        lambda s: s["git_source"].update({"git_commit": "wrong"}),
        lambda s: s["tasks"][0].update({"existing_cluster_id": "wrong"}),
    ):
        bad = copy.deepcopy(job)
        change(bad["settings"])
        try:
            validate_job(bad)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Unsafe job accepted")
    print("Bitget pilot safety tests PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("launch", "status", "test"), default="status")
    args = parser.parse_args()
    try:
        if args.mode == "test":
            self_test()
        else:
            main(args.mode)
    except Exception as exc:
        print("FAILED: " + (str(exc) if type(exc) is RuntimeError else type(exc).__name__), file=sys.stderr)
        sys.exit(1)
