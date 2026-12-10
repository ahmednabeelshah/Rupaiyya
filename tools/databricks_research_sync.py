#!/usr/bin/env python3
"""Private research-artifact exchange. No Spark, no production promotion."""
import argparse
import hashlib
import json
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError, URLError
from http.client import HTTPException

VOLUME = "/Volumes/workspace/default/rupaiyya_research"
GROUPS = (
    "engine_batch01_v1", "engine_batch02_v1", "engine_batch03_v1",
    "engine_batch04_v1", "engine_batch05_v1", "engine_batch06_v1",
    "discovery_v1", "robustness_v1", "expansion_v1", "precision_v1",
    "flow_recovery_v1", "flow_recovery_v2", "market_intelligence_v1",
    "reconciliation_v1", "candle_store_v1", "hourly_gap_v1",
    "hourly_reconciled_v1", "research_universe_v1", "incremental_ingestion_v1",
    "master_research_v1", "master_research_v2", "master_research_v3",
)
MAX_FILE = 64 * 1024**2
MAX_BYTES = 128 * 1024**2
MAX_FILES = 200
BACKLOG_MAX_BYTES = 1024 * 1024**2
BACKLOG_MAX_FILES = 800
BACKLOG_WORKERS = 4
NAME = re.compile(r"[A-Za-z0-9_.-]+\.json\Z")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ApiError(Exception):
    def __init__(self, code, context):
        self.code = code
        super().__init__(context + ": Files API HTTP " + str(code))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class Client:
    def __init__(self, label):
        self.label = label.lower()
        self.host = os.environ.get("DATABRICKS_" + label + "_HOST", "").strip().rstrip("/")
        self.token = os.environ.get("DATABRICKS_" + label + "_TOKEN", "").strip()
        if not re.fullmatch(r"https://[a-z0-9-]+\.cloud\.databricks\.com", self.host) or not self.token:
            raise RuntimeError(self.label + ": invalid or missing host/token configuration")
        self.local = threading.local()

    def opener(self):
        if not hasattr(self.local, "opener"):
            self.local.opener = build_opener(NoRedirect())
        return self.local.opener

    def call(self, kind, path, method="GET", data=None, query=None, limit=MAX_FILE):
        if not path.startswith(VOLUME + "/") and path != VOLUME:
            raise RuntimeError("Path outside research volume")
        url = self.host + "/api/2.0/fs/" + kind + quote(path, safe="/")
        if query:
            url += "?" + urlencode(query)
        headers = {"Authorization": "Bearer " + self.token, "Accept-Encoding": "identity"}
        if data is not None:
            headers["Content-Type"] = "application/octet-stream"
        for attempt in range(5):
            try:
                with self.opener().open(Request(url, data=data, headers=headers, method=method), timeout=90) as response:
                    body = response.read(limit + 1)
                    if len(body) > limit:
                        raise RuntimeError("Response exceeds size limit")
                    return body
            except HTTPError as exc:
                code = exc.code
                exc.close()
                if code not in (408, 429, 500, 502, 503, 504) or attempt == 4:
                    raise ApiError(code, self.label + " " + method + " " + kind + (" research volume root" if path == VOLUME else " research subpath")) from None
            except (URLError, TimeoutError, HTTPException, OSError):
                if attempt == 4:
                    raise RuntimeError("Files API transport failure") from None
            time.sleep(min(2**attempt, 16))

    def ls(self, path, optional=False):
        entries, tokens = {}, set()
        token = None
        while True:
            try:
                data = json.loads(self.call("directories", path, query={"page_token": token} if token else None, limit=16*1024**2))
            except ApiError as exc:
                if optional and exc.code == 404 and token is None:
                    return {}
                raise
            for x in data.get("contents", []):
                name = x["name"]
                if not name or "/" in name or name in (".", "..") or x["path"].rstrip("/") != path + "/" + name:
                    raise RuntimeError("Unexpected directory entry")
                if name in entries:
                    raise RuntimeError("Duplicate directory entry")
                entries[name] = x
            token = data.get("next_page_token")
            if not token:
                return entries
            if token in tokens:
                raise RuntimeError("Repeated page token")
            tokens.add(token)

    def mkdir(self, path):
        try:
            self.call("directories", path, method="PUT", data=b"", limit=1024**2)
        except ApiError as exc:
            if exc.code != 409:
                raise
        self.ls(path)

    def put_verified(self, path, data):
        # Never replace an existing object, including after an ambiguous retry.
        try:
            self.call("files", path, method="PUT", data=data, query={"overwrite": "false"}, limit=1024**2)
        except ApiError as exc:
            if exc.code not in (409, 412):
                raise
        actual = self.call("files", path, limit=len(data))
        if len(actual) != len(data) or digest(actual) != digest(data):
            raise RuntimeError("Destination SHA-256 verification failed")


def entries(client, group):
    base = VOLUME + "/exports" + ("" if group == "_root" else "/" + group)
    out = {}
    for name, item in client.ls(base, optional=True).items():
        if item["is_directory"] or not NAME.fullmatch(name):
            continue
        if group == "_root" and not name.startswith("source_registry_"):
            continue
        size, mtime = int(item["file_size"]), int(item["last_modified"])
        if size < 0 or mtime < 0:
            raise RuntimeError("Invalid source metadata")
        rel = name if group == "_root" else group + "/" + name
        out[name] = {"relative": rel, "size": size, "mtime": mtime}
    return base, out


def marker_prefix(meta):
    return digest(encode(meta)) + "."


def completed(meta, target):
    prefix = marker_prefix(meta)
    for name in target:
        if name.startswith(prefix) and name.endswith(".receipt.json"):
            sha = name[len(prefix):-len(".receipt.json")]
            if re.fullmatch(r"[0-9a-f]{64}", sha) and prefix + sha + ".json" in target:
                if not target[name]["is_directory"] and not target[prefix + sha + ".json"]["is_directory"] and int(target[prefix + sha + ".json"]["file_size"]) == meta["size"]:
                    return True
    return False


def stage_copy(source, dest, base, target, entry):
    name, meta = entry
    data = source.call("files", base + "/" + name, limit=meta["size"])
    if len(data) != meta["size"]:
        raise RuntimeError("Source size changed; retry next run")
    sha = digest(data)
    stem = marker_prefix(meta) + sha
    dest.put_verified(target + "/" + stem + ".json", data)
    return name, meta, stem, sha


def exchange(source, dest, mode, *, max_bytes=MAX_BYTES, max_files=MAX_FILES, workers=1):
    source.ls(VOLUME)
    dest.ls(VOLUME)
    root = source.ls(VOLUME + "/exports", optional=True)
    inbox = VOLUME + "/sync_inbox"
    origin = inbox + "/" + source.label
    if mode == "sync":
        dest.mkdir(inbox)
        dest.mkdir(origin)
    stats = dict(eligible=0, unchanged=0, pending=0, pending_bytes=0, transferred=0, transferred_bytes=0, oversized=0)
    for group in ("_root",) + GROUPS:
        if group != "_root" and (group not in root or not root[group]["is_directory"]):
            continue
        base, current = entries(source, group)
        if not current:
            continue
        target_path = origin + "/" + group
        target = dest.ls(target_path, optional=True)
        pending = []
        for name, meta in sorted(current.items()):
            stats["eligible"] += 1
            if meta["size"] > MAX_FILE:
                stats["oversized"] += 1
                continue
            if completed(meta, target):
                stats["unchanged"] += 1
            else:
                pending.append((name, meta))
                stats["pending"] += 1
                stats["pending_bytes"] += meta["size"]
        if mode != "sync" or not pending:
            continue
        if stats["transferred"] >= max_files or stats["transferred_bytes"] >= max_bytes:
            continue
        dest.mkdir(target_path)
        # Copy and verify bytes before publishing any receipt. Re-list source
        # metadata before committing this batch of independently versioned files.
        selected = []
        selected_bytes = 0
        for name, meta in pending:
            if stats["transferred"] + len(selected) >= max_files:
                break
            if stats["transferred_bytes"] + selected_bytes + meta["size"] > max_bytes:
                continue
            selected.append((name, meta))
            selected_bytes += meta["size"]
        if not selected:
            continue
        if workers == 1:
            staged = [stage_copy(source, dest, base, target_path, item) for item in selected]
        else:
            executor = ThreadPoolExecutor(max_workers=workers)
            try:
                staged = list(executor.map(
                    lambda item: stage_copy(source, dest, base, target_path, item), selected
                ))
            finally:
                executor.shutdown(cancel_futures=True)
        _, after = entries(source, group)
        for name, meta, stem, sha in staged:
            if after.get(name) != meta:
                raise RuntimeError("Source metadata changed; uncommitted copies retained for safe retry")
            receipt = encode({"schema": 1, "origin": source.label, **meta, "sha256": sha, "object": stem + ".json"})
            dest.put_verified(target_path + "/" + stem + ".receipt.json", receipt)
        stats["transferred"] += len(staged)
        stats["transferred_bytes"] += selected_bytes
    print(source.label + " -> " + dest.label + ": " + json.dumps(stats, sort_keys=True), flush=True)
    return stats


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=("plan", "sync"), default="plan")
    p.add_argument("--finish-backlog", action="store_true", help="Manual, bounded parallel exchange")
    args = p.parse_args()
    if args.finish_backlog and args.mode != "sync":
        p.error("--finish-backlog requires --mode sync")
    primary, secondary = Client("PRIMARY"), Client("SECONDARY")
    if primary.host == secondary.host:
        raise RuntimeError("Hosts must be distinct")
    # Fail before writes if either research volume is unavailable.
    failures = []
    for client in (primary, secondary):
        try:
            client.ls(VOLUME)
            print(client.label + ": research volume accessible", flush=True)
        except ApiError as exc:
            print(str(exc), flush=True)
            failures.append(client.label)
    if failures:
        raise RuntimeError("Research volume unavailable in " + ", ".join(failures) + "; check catalog/schema/volume and token permissions")
    options = {"max_bytes": BACKLOG_MAX_BYTES, "max_files": BACKLOG_MAX_FILES,
               "workers": BACKLOG_WORKERS} if args.finish_backlog else {}
    exchange(secondary, primary, args.mode, **options)
    exchange(primary, secondary, args.mode)
    print("COMPLETE: " + args.mode + "; no Spark or production changes", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ApiError, ValueError, KeyError, TypeError) as exc:
        # Do not dump exception bodies, paths, credentials, or research content
        # to public Actions logs.
        print("FAILED: " + (str(exc) if isinstance(exc, (ApiError, RuntimeError)) else type(exc).__name__), file=sys.stderr)
        sys.exit(1)
