#!/usr/bin/env python3
"""Verify the secondary Bitget source against the primary source and frozen version.
No Spark or job execution. Publish an immutable capture anchor only after identity checks.
"""
import json
import sys
import time
import re
from databricks_research_sync import Client, VOLUME, encode

SOURCE = "rupaiyya_candles_bitget"
PRIMARY = "workspace.default." + SOURCE
SECONDARY = "account1_data.default." + SOURCE
ROOT = VOLUME + "/exports/operational_engine_v1"
EVIDENCE = VOLUME + "/exports/bitget_lineage_probe.json"
MANIFEST = VOLUME + "/exports/candle_store_v1/manifest.json"


def read(client, path, limit=4*1024**2):
    return json.loads(client.call("files", path, limit=limit))


def check(inventory, frozen, probe):
    if inventory.get("status") != "PRIMARY_SOURCE_INVENTORY_COMPLETE" or frozen.get("status") != "STORE_COMPLETE":
        raise RuntimeError("Invalid inventory or frozen manifest")
    rows = [r for r in inventory["sources"] if r.get("table") == PRIMARY]
    if len(rows) != 1:
        raise RuntimeError("Primary source identity ambiguous")
    p = rows[0]
    baseline = frozen["versions"][SECONDARY]
    if type(baseline) is not int or baseline < 0:
        raise RuntimeError("Invalid frozen version")
    if (p.get("status") != "INSPECTED" or p.get("format") != "delta"
            or p.get("row_tracking") is not True or p.get("required_columns_present") is not True):
        raise RuntimeError("Primary source not capture-ready")
    if probe.get("table") != SECONDARY or probe.get("format") != "delta":
        raise RuntimeError("Secondary source not identified")
    # Exact identity, not name/version similarity, is mandatory.
    table_id = p.get("table_id")
    if not isinstance(table_id, str) or not re.fullmatch(r"[0-9a-fA-F-]{36}", table_id) or probe.get("table_id") != table_id:
        raise RuntimeError("Delta table IDs not identical; no anchor written")
    if type(p.get("version")) is not int or type(probe.get("version")) is not int or min(p["version"],probe["version"]) < baseline:
        raise RuntimeError("Version precedes frozen baseline")
    age = int(time.time()*1000) - probe.get("created_ms",0)
    if not 0 <= age <= 7*86400*1000:
        raise RuntimeError("Secondary probe missing fresh timestamp")
    return {"schema":1,"capture_approved":True,"source":SOURCE,"table_id":table_id,"from_version":baseline}


def main():
    p,s = Client("PRIMARY"), Client("SECONDARY")
    if p.host == s.host:
        raise RuntimeError("Workspace mismatch")
    reports = [x for name,x in p.ls(ROOT).items() if re.fullmatch(r"inventory_[0-9a-f]{32}\.json",name) and not x["is_directory"]]
    if not reports:
        raise RuntimeError("Primary inventory absent")
    latest = max(reports,key=lambda x:(int(x["last_modified"]),x["name"]))
    probe_entries = s.ls(VOLUME + "/exports")
    if "bitget_lineage_probe.json" not in probe_entries:
        print("BLOCKED: secondary metadata receipt required; no writes or compute", flush=True)
        return
    anchor = check(read(p,latest["path"]),read(s,MANIFEST),read(s,EVIDENCE))
    # Existing anchor may only be reused if byte-for-byte semantically identical.
    path = ROOT + "/approved_local_anchor.json"
    if "approved_local_anchor.json" in p.ls(ROOT):
        if read(p,path) != anchor:
            raise RuntimeError("Existing capture anchor differs; no overwrite")
        created = False
    else:
        p.put_verified(path,encode(anchor))
        created = True
    print(json.dumps({"status":"BITGET_LINEAGE_VERIFIED","anchor_created":created,
                      "from_version":anchor["from_version"],"capture_started":False,
                      "deployment_authorized":False}),flush=True)


def self_test():
    table_id = "a"*8+"-aaaa-aaaa-aaaa-"+"a"*12
    p = {"table":PRIMARY,"table_id":table_id,"status":"INSPECTED","format":"delta",
         "row_tracking":True,"required_columns_present":True,"version":143}
    inv = {"status":"PRIMARY_SOURCE_INVENTORY_COMPLETE","sources":[p]}
    frozen = {"status":"STORE_COMPLETE","versions":{SECONDARY:126}}
    probe = {"table":SECONDARY,"table_id":table_id,"format":"delta","version":143,"created_ms":int(time.time()*1000)}
    assert check(inv,frozen,probe)["from_version"] == 126
    for bad in ({**probe,"table_id":"wrong"},{**probe,"version":125},{**probe,"created_ms":0}):
        try:
            check(inv,frozen,bad)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Unsafe lineage accepted")
    print("Lineage safety tests PASS")


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["--self-test"]:
            self_test()
        elif not sys.argv[1:]:
            main()
        else:
            raise RuntimeError("Unsupported mode")
    except Exception as exc:
        # RuntimeError messages above are fixed strings; never expose raw payloads.
        print("FAILED: " + (str(exc) if type(exc) is RuntimeError else type(exc).__name__),file=sys.stderr)
        sys.exit(1)
