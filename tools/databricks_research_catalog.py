#!/usr/bin/env python3
"""Publish read-only research snapshot catalogs without copying large files.
Catalogs cover only eligible top-level JSON files, not underlying datasets.
Nothing in this module promotes a model or replaces a local research checkpoint.
"""
import argparse
import hashlib
import json
import pathlib
import re
import sys
import tempfile
from databricks_research_sync import Client, VOLUME, GROUPS, MAX_FILE, entries, marker_prefix, digest, encode

HEX = re.compile(r"[0-9a-f]{64}\Z")
ORIGINS = ("primary", "secondary")


def receipt_candidates(meta, target):
    prefix = marker_prefix(meta)
    result = []
    for name, item in target.items():
        if not name.startswith(prefix) or not name.endswith(".receipt.json") or item["is_directory"]:
            continue
        sha = name[len(prefix):-len(".receipt.json")]
        obj = prefix + sha + ".json"
        if HEX.fullmatch(sha) and obj in target and not target[obj]["is_directory"] and int(target[obj]["file_size"]) == meta["size"]:
            result.append((name, sha, obj))
    return sorted(result)


def validate_receipt(receipt, meta, origin, sha, obj):
    expected = {"schema": 1, "origin": origin, **meta, "sha256": sha, "object": obj}
    if receipt != expected:
        raise RuntimeError("Invalid transfer receipt")


def catalog_body(origin, group, files):
    return {"schema": 1, "origin": origin, "group": group,
            "scope": "eligible_top_level_json_only", "research_only": True,
            "deployment_authorized": False, "dependencies_verified": False,
            "files": files}


def publish(source, dest):
    stats = dict(indexed=0, already_indexed=0, incomplete=0, missing=0, ambiguous=0)
    source_root = source.ls(VOLUME + "/exports", optional=True)
    root = VOLUME + "/sync_catalog"
    origin = root + "/" + source.label
    dest.mkdir(root)
    dest.mkdir(origin)
    for group in ("_root",) + GROUPS:
        if group != "_root" and (group not in source_root or not source_root[group]["is_directory"]):
            continue
        _, current = entries(source, group)
        if not current:
            continue
        target_path = VOLUME + "/sync_inbox/" + source.label + "/" + group
        target = dest.ls(target_path, optional=True)
        files, checks = {}, []
        for name, meta in sorted(current.items()):
            if meta["size"] > MAX_FILE:
                break
            candidates = receipt_candidates(meta, target)
            if len(candidates) != 1:
                stats["ambiguous" if candidates else "missing"] += 1
                break
            receipt_name, sha, obj = candidates[0]
            files[name] = {**meta, "sha256": sha, "object": obj}
            checks.append((receipt_name, meta, sha, obj))
        if len(files) != len(current):
            stats["incomplete"] += 1
            continue
        body = encode(catalog_body(source.label, group, files))
        index_name = digest(body) + ".json"
        index_dir = origin + "/" + group
        existing = dest.ls(index_dir, optional=True)
        if index_name in existing:
            # Confirm existing catalog, not just its name.
            if dest.call("files", index_dir + "/" + index_name, limit=len(body)) != body:
                raise RuntimeError("Existing catalog differs")
            stats["already_indexed"] += 1
            continue
        for receipt_name, meta, sha, obj in checks:
            receipt = json.loads(dest.call("files", target_path + "/" + receipt_name, limit=16384))
            validate_receipt(receipt, meta, source.label, sha, obj)
        if entries(source, group)[1] != current:
            stats["incomplete"] += 1
            continue
        dest.mkdir(index_dir)
        dest.put_verified(index_dir + "/" + index_name, body)
        stats["indexed"] += 1
    print(source.label + " catalog -> " + dest.label + ": " + json.dumps(stats, sort_keys=True), flush=True)


def read_snapshot_file(volume, origin, group, snapshot_sha, name):
    """Local Databricks reader. Callers must explicitly choose a snapshot.
    Returned JSON is research-only; embedded paths/identities are not remapped.
    """
    if origin not in ORIGINS or group not in ("_root",) + GROUPS or not HEX.fullmatch(snapshot_sha):
        raise ValueError("Invalid snapshot identity")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+\.json", name):
        raise ValueError("Invalid file name")
    root = pathlib.Path(volume)
    raw = (root / "sync_catalog" / origin / group / (snapshot_sha + ".json")).read_bytes()
    if digest(raw) != snapshot_sha:
        raise RuntimeError("Catalog checksum mismatch")
    index = json.loads(raw)
    if (index.get("schema") != 1 or index.get("origin") != origin or index.get("group") != group
            or index.get("research_only") is not True or index.get("deployment_authorized") is not False):
        raise RuntimeError("Invalid research catalog")
    file = index["files"][name]
    meta = {k: file[k] for k in ("relative", "size", "mtime")}
    expected_rel = name if group == "_root" else group + "/" + name
    sha = file["sha256"]
    if meta["relative"] != expected_rel or not HEX.fullmatch(sha) or file["object"] != marker_prefix(meta) + sha + ".json":
        raise RuntimeError("Invalid object mapping")
    payload = (root / "sync_inbox" / origin / group / file["object"]).read_bytes()
    if len(payload) != meta["size"] or digest(payload) != sha:
        raise RuntimeError("Research object checksum mismatch")
    return json.loads(payload)


def self_test():
    data = b'{"deployment_authorized":false}'
    meta = {"relative": "engine_batch05_v1/state.json", "size": len(data), "mtime": 1}
    sha = digest(data)
    obj = marker_prefix(meta) + sha + ".json"
    receipt_name = obj[:-5] + ".receipt.json"
    receipt = {"schema": 1, "origin": "secondary", **meta, "sha256": sha, "object": obj}
    target = {obj: {"is_directory": False, "file_size": len(data)}, receipt_name: {"is_directory": False}}
    assert receipt_candidates(meta, target) == [(receipt_name, sha, obj)]
    assert receipt_candidates({**meta, "mtime": 2}, target) == []
    assert receipt_candidates(meta, {receipt_name: target[receipt_name]}) == []
    validate_receipt(receipt, meta, "secondary", sha, obj)
    try:
        validate_receipt({**receipt, "origin": "primary"}, meta, "secondary", sha, obj)
    except RuntimeError:
        pass
    else:
        raise AssertionError("wrong-origin receipt accepted")
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        group = "engine_batch05_v1"
        index = encode(catalog_body("secondary", group, {"state.json": {**meta, "sha256": sha, "object": obj}}))
        index_sha = digest(index)
        p = root / "sync_catalog" / "secondary" / group
        p.mkdir(parents=True)
        (p / (index_sha + ".json")).write_bytes(index)
        q = root / "sync_inbox" / "secondary" / group
        q.mkdir(parents=True)
        (q / obj).write_bytes(data)
        assert read_snapshot_file(root, "secondary", group, index_sha, "state.json") == {"deployment_authorized": False}
        (q / obj).write_bytes(b"x" * len(data))
        try:
            read_snapshot_file(root, "secondary", group, index_sha, "state.json")
        except RuntimeError:
            pass
        else:
            raise AssertionError("tampered object accepted")
    print("Research catalog self-tests PASS", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    try:
        if args.self_test:
            self_test()
        else:
            primary, secondary = Client("PRIMARY"), Client("SECONDARY")
            if primary.host == secondary.host:
                raise RuntimeError("Hosts must differ")
            publish(secondary, primary)
            publish(primary, secondary)
    except Exception as exc:
        # Public repository logs must not include research contents or tokens.
        print("Catalog failed: " + type(exc).__name__, file=sys.stderr)
        sys.exit(1)
