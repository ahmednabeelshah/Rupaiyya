#!/usr/bin/env python3
"""Read-only Databricks Jobs API preflight. Never starts or edits jobs."""
import argparse
import json
import os
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler

TARGET = "Rupaiyya_Adaptive_Engine"
TASK = "Weekly_Incremental_Training"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def classify_denial(body):
    # Only fixed diagnostic labels are logged; never print the server body.
    s = body.lower()
    if "invalid access to org" in s or "workspace mismatch" in s:
        return "token_workspace_mismatch"
    if "scope" in s:
        return "token_scope_restriction"
    if any(x in s for x in ("free edition", "free tier", "not supported", "not available", "feature disabled", "not enabled")):
        return "workspace_feature_restriction"
    if "ip access" in s or "ip address" in s or "allowlist" in s:
        return "network_access_restriction"
    if "expired" in s or "invalid token" in s or "invalid access token" in s:
        return "token_invalid_or_expired"
    if "permission" in s or "not authorized" in s or "forbidden" in s:
        return "permission_denied_unspecified"
    return "unclassified_denial"


def scope_details(body, challenge=""):
    # Emit only fixed vocabulary from permission diagnostics. Never emit
    # arbitrary API text, headers, token values or workspace identifiers.
    s = (body + " " + challenge).lower()
    vocabulary = ("jobs:read", "jobs:write", "jobs.read", "jobs.write",
                  "jobs-read", "jobs-write", "jobs", "files:read",
                  "files:write", "files", "workspace", "workflows",
                  "all-apis", "read", "write")
    def words(value):
        return ",".join(x for x in vocabulary if re.search(
            r"(?<![a-z0-9_.:-])" + re.escape(x) + r"(?![a-z0-9_.:-])", value)) or "not_disclosed"
    required = re.findall(r"(?:required|expected|missing|requires)(?:\s+\w+){0,3}\s+scopes?\s*[:=]?\s*([^;\n]{0,120})", s)
    granted = re.findall(r"(?:provided|granted|actual|current|token)(?:\s+\w+){0,3}\s+scopes?\s*[:=]?\s*([^;\n]{0,120})", s)
    return ("; scope_terms=" + words(s) +
            "; required_scope_terms=" + words(" ".join(required)) +
            "; granted_scope_terms=" + words(" ".join(granted)))


class Jobs:
    def __init__(self):
        self.host = os.environ.get("DATABRICKS_PRIMARY_HOST", "").strip().rstrip("/")
        self.token = os.environ.get("DATABRICKS_PRIMARY_JOBS_TOKEN", "").strip()
        if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com", self.host) or not self.token:
            raise RuntimeError("Missing or invalid primary Jobs configuration")
        self.opener = build_opener(NoRedirect())

    def get(self, endpoint, **params):
        if endpoint not in ("list", "get", "runs/list"):
            raise RuntimeError("Read-only endpoint allowlist violation")
        url = self.host + "/api/2.2/jobs/" + endpoint + "?" + urlencode(params)
        request = Request(url, headers={"Authorization": "Bearer " + self.token, "Accept": "application/json"}, method="GET")
        for attempt in range(3):
            try:
                with self.opener.open(request, timeout=30) as response:
                    raw = response.read(8 * 1024**2 + 1)
                    if len(raw) > 8 * 1024**2:
                        raise RuntimeError("Jobs response exceeds safety limit")
                    result = json.loads(raw)
                    if not isinstance(result, dict):
                        raise RuntimeError("Invalid Jobs response")
                    return result
            except HTTPError as exc:
                code = exc.code
                try:
                    body = exc.read(32768).decode("utf-8", errors="replace") if code in (401, 403) else ""
                    reason = classify_denial(body) if code in (401, 403) else "request_failed"
                    if reason == "token_scope_restriction":
                        reason += scope_details(body, exc.headers.get("WWW-Authenticate", ""))
                finally:
                    exc.close()
                if code not in (429, 500, 502, 503, 504) or attempt == 2:
                    raise RuntimeError("Jobs API HTTP " + str(code) + " at " + endpoint + "; diagnostic=" + reason) from None
            except (URLError, TimeoutError, OSError):
                if attempt == 2:
                    raise RuntimeError("Jobs API transport failure") from None
            time.sleep(2**attempt)


def target_jobs(api):
    found, seen, token = [], set(), None
    for _ in range(100):
        params = {"name": TARGET, "limit": 25}
        if token:
            params["page_token"] = token
        page = api.get("list", **params)
        for job in page.get("jobs", []):
            if job.get("settings", {}).get("name") == TARGET:
                found.append(job)
        token = page.get("next_page_token")
        if not token:
            if page.get("has_more"):
                raise RuntimeError("Incomplete job listing")
            return found
        if token in seen:
            raise RuntimeError("Repeated Jobs pagination token")
        seen.add(token)
    raise RuntimeError("Job discovery page limit exceeded")


def assess(job):
    s = job.get("settings", {})
    tasks = s.get("tasks", [])
    matching = [t for t in tasks if t.get("task_key") == TASK]
    explicit_cluster = bool(s.get("job_clusters")) or any(
        any(t.get(k) for k in ("existing_cluster_id", "new_cluster", "job_cluster_key"))
        for t in tasks
    )
    triggered = any(s.get(k) and s[k].get("pause_status") != "PAUSED"
                    for k in ("schedule", "continuous", "trigger"))
    path_set = len(matching) == 1 and bool(matching[0].get("notebook_task", {}).get("notebook_path"))
    return {
        "task_count": len(tasks),
        "expected_task_found": len(matching) == 1,
        "notebook_path_configured": path_set,
        "explicit_cluster_configured": explicit_cluster,
        "max_concurrent_runs_one": s.get("max_concurrent_runs") == 1,
        "automatic_trigger_active": triggered,
        "job_details_paginated": bool(job.get("next_page_token") or job.get("has_more")),
        "execution_authorized": False,
    }


def preflight(api):
    jobs = target_jobs(api)
    result = {"jobs_api_accessible": True, "target_matches": len(jobs), "job_started": False}
    if len(jobs) == 1:
        job_id = jobs[0].get("job_id")
        if not isinstance(job_id, int) or job_id <= 0:
            raise RuntimeError("Invalid target job identifier")
        details = api.get("get", job_id=job_id)
        if details.get("job_id") != job_id or details.get("settings", {}).get("name") != TARGET:
            raise RuntimeError("Job identity mismatch")
        result.update(assess(details))
        active = api.get("runs/list", job_id=job_id, active_only="true", limit=25)
        result["active_runs_first_page"] = len(active.get("runs", []))
        result["active_run_listing_incomplete"] = bool(active.get("next_page_token") or active.get("has_more"))
    print(json.dumps(result, sort_keys=True), flush=True)
    print("COMPLETE: read-only; no compute or job changes", flush=True)


def self_test():
    assert classify_denial("Invalid access to Org: 123") == "token_workspace_mismatch"
    assert classify_denial("Missing required scope jobs") == "token_scope_restriction"
    assert classify_denial("API not supported in Free Edition") == "workspace_feature_restriction"
    assert classify_denial("Unknown response") == "unclassified_denial"
    assert "jobs" in scope_details("Required scope: jobs; Provided scopes: files")
    assert "private-secret-value" not in scope_details("Required scope: private-secret-value")
    class Fake:
        def get(self, endpoint, **params):
            assert endpoint == "list"
            if not params.get("page_token"):
                return {"jobs": [{"job_id": 1, "settings": {"name": "Unrelated"}}], "next_page_token": "next"}
            return {"jobs": [{"job_id": 2, "settings": {"name": TARGET}}]}
    assert [x["job_id"] for x in target_jobs(Fake())] == [2]
    job = {"settings": {"max_concurrent_runs": 1, "tasks": [{"task_key": TASK, "notebook_task": {"notebook_path": "/test"}}]}}
    a = assess(job)
    assert a["expected_task_found"] and a["notebook_path_configured"]
    assert not a["explicit_cluster_configured"] and not a["execution_authorized"]
    job["settings"]["tasks"][0]["new_cluster"] = {"num_workers": 1}
    job["settings"]["schedule"] = {"pause_status": "UNPAUSED"}
    assert assess(job)["explicit_cluster_configured"] and assess(job)["automatic_trigger_active"]
    print("Jobs preflight self-tests PASS")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--self-test", action="store_true")
    args = p.parse_args()
    try:
        if args.self_test:
            self_test()
        else:
            preflight(Jobs())
    except Exception as exc:
        print("FAILED: " + (str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__), file=sys.stderr)
        sys.exit(1)
