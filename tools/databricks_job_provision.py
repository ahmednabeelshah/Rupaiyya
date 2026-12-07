#!/usr/bin/env python3
"""Create one paused, research-only Serverless notebook job. No run-now calls."""
import json
import re
import sys
from urllib.error import HTTPError
from urllib.request import Request
from databricks_jobs_preflight import Jobs, TARGET, TASK, target_jobs, assess, classify_denial, scope_details

# Pin the research notebook to its immutable, reviewed commit. Never run
# arbitrary repository code from a moving branch.
REVISION = "8c3e0288d9c63d313e72efebea55b98b49711091"
GIT_URL = "https://github.com/ahmednabeelshah/Rupaiyya.git"
NOTEBOOK = "research/operational_engine.py"


def settings():
    return {
        "name": TARGET,
        "description": "Research-only primary Delta inventory; no production deployment.",
        "max_concurrent_runs": 1,
        "timeout_seconds": 600,
        "queue": {"enabled": False},
        "git_source": {"git_url": GIT_URL, "git_provider": "gitHub", "git_commit": REVISION},
        "tasks": [{
            "task_key": TASK,
            "notebook_task": {"notebook_path": NOTEBOOK, "source": "GIT",
                              "base_parameters": {"mode": "inventory"}},
            "timeout_seconds": 540,
            "max_retries": 0,
        }],
    }


def validate(actual):
    want = settings()
    s = actual.get("settings", {})
    a = assess(actual)
    tasks = s.get("tasks", [])
    if (actual.get("next_page_token") or actual.get("has_more")
            or s.get("name") != TARGET or len(tasks) != 1
            or a["explicit_cluster_configured"] or a["automatic_trigger_active"]
            or s.get("max_concurrent_runs") != 1
            or s.get("timeout_seconds") != 600
            or any(s.get(k) for k in ("schedule", "continuous", "trigger"))):
        raise RuntimeError("Job settings differ from the approved research-only definition")
    git = s.get("git_source", {})
    if any(git.get(k) != v for k, v in want["git_source"].items()) or git.get("git_branch") or git.get("git_tag"):
        raise RuntimeError("Job Git source is not pinned to the approved revision")
    t = tasks[0]
    if (t.get("task_key") != TASK or t.get("notebook_task") != want["tasks"][0]["notebook_task"]
            or t.get("max_retries") != 0 or t.get("timeout_seconds") != 540):
        raise RuntimeError("Job task differs from the approved inventory")
    return True


def create_once(api, config):
    # No automatic POST retry: a transport failure could occur after creation.
    # On rerun, discover the named job first rather than creating duplicates.
    body = json.dumps(config).encode()
    request = Request(api.host + "/api/2.2/jobs/create", data=body, method="POST",
                      headers={"Authorization": "Bearer " + api.token,
                               "Content-Type": "application/json", "Accept": "application/json"})
    try:
        with api.opener.open(request, timeout=30) as response:
            result = json.loads(response.read(1024 * 1024))
    except HTTPError as exc:
        code = exc.code
        try:
            body = exc.read(32768).decode("utf-8", errors="replace")
            reason = classify_denial(body)
            details = scope_details(body, exc.headers.get("WWW-Authenticate", "")) if reason == "token_scope_restriction" else ""
            # Fixed labels only: never publish response content in public logs.
            lower = body.lower()
            flags = [label for label, terms in (
                ("git_source", ("git source", "git_source", "git credential")),
                ("serverless", ("serverless",)),
                ("job_creation", ("create job", "job creation", "jobs/create")),
                ("entitlement", ("entitlement",)),
                ("write_permission", ("write permission", "write access", "read-only")),
            ) if any(term in lower for term in terms)]
        finally:
            exc.close()
        raise RuntimeError("Job creation API HTTP " + str(code) + "; diagnostic=" + reason + details + "; flags=" + (",".join(flags) or "none")) from None
    job_id = result.get("job_id")
    if type(job_id) is not int or job_id <= 0:
        raise RuntimeError("Invalid creation response; discover before retry")
    return job_id


def provision(api):
    matches = target_jobs(api)
    if len(matches) > 1:
        raise RuntimeError("Ambiguous existing job names; no changes made")
    if matches:
        job_id = matches[0]["job_id"]
        created = False
    else:
        job_id = create_once(api, settings())
        created = True
    if type(job_id) is not int or job_id <= 0:
        raise RuntimeError("Invalid job identity")
    actual = api.get("get", job_id=job_id)
    if actual.get("job_id") != job_id:
        raise RuntimeError("Job identity mismatch")
    validate(actual)
    print(json.dumps({"job_created": created, "settings_verified": True,
                      "automatic_trigger_active": False, "job_started": False,
                      "task": "metadata_inventory", "timeout_seconds": 540,
                      "max_retries": 0, "deployment_authorized": False}, sort_keys=True), flush=True)


def self_test():
    import copy
    assert validate({"settings": settings()})
    for modify in (
        lambda s: s.update({"schedule": {"pause_status": "UNPAUSED"}}),
        lambda s: s.update({"max_concurrent_runs": 2}),
        lambda s: s["git_source"].update({"git_commit": "wrong"}),
        lambda s: s["tasks"][0].update({"new_cluster": {"num_workers": 1}}),
        lambda s: s["tasks"][0]["notebook_task"]["base_parameters"].update({"mode": "capture"}),
    ):
        s = copy.deepcopy(settings())
        modify(s)
        try:
            validate({"settings": s})
        except RuntimeError:
            pass
        else:
            raise AssertionError("Unsafe job accepted")
    print("Provision safety tests PASS")


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--self-test"]:
            self_test()
        elif not sys.argv[1:]:
            provision(Jobs())
        else:
            raise RuntimeError("Unsupported mode")
    except Exception as exc:
        print("FAILED: " + (str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__), file=sys.stderr)
        sys.exit(1)
