#!/usr/bin/env python3
"""Compare a /v1 GET endpoint on the old (Modal) and new (Supabase) API with the same Firebase ID token.

  OLD_BASE=https://...modal.run NEW_BASE=https://<ref>.supabase.co/functions/v1/rupaiyya-api \\
  ID_TOKEN=<firebase id token> python cutover/tools/shadow_compare.py /v1/signals/live

The token is read from the environment only and is never printed. Exit 0 = equivalent, 1 = differences.
Volatile fields (clock values, remaining_ms) are ignored; signals are matched by signal_id.
"""
import json, os, sys
from urllib.request import Request, urlopen
from urllib.error import HTTPError

VOLATILE = {"server_epoch_ms", "server_time", "remaining_ms"}

def fetch(base, path, token):
    req = Request(base.rstrip("/") + path, headers={"Authorization": "Bearer " + token, "Accept": "application/json"})
    try:
        with urlopen(req, timeout=30) as r: return r.status, json.load(r)
    except HTTPError as e:
        return e.code, {"_error": e.read().decode("utf-8", "replace")[:300]}

def strip(o):
    if isinstance(o, dict): return {k: strip(v) for k, v in o.items() if k not in VOLATILE}
    if isinstance(o, list): return [strip(v) for v in o]
    return o

def main():
    path = sys.argv[1] if len(sys.argv) > 1 else "/v1/signals/live"
    old, new, token = (os.environ.get(k, "") for k in ("OLD_BASE", "NEW_BASE", "ID_TOKEN"))
    if not (old and new and token): sys.exit("Set OLD_BASE, NEW_BASE and ID_TOKEN")
    (so, a), (sn, b) = fetch(old, path, token), fetch(new, path, token)
    print(f"old HTTP {so}   new HTTP {sn}")
    if so != 200 or sn != 200: print("old:", a if so != 200 else "ok", "\nnew:", b if sn != 200 else "ok"); sys.exit(1)
    diffs = 0
    if isinstance(a.get("signals"), list) and isinstance(b.get("signals"), list):
        ma = {s.get("signal_id"): strip(s) for s in a["signals"]}; mb = {s.get("signal_id"): strip(s) for s in b["signals"]}
        for sid in sorted(set(ma) - set(mb)): print("MISSING in new:", sid); diffs += 1
        for sid in sorted(set(mb) - set(ma)): print("EXTRA in new:  ", sid); diffs += 1
        for sid in sorted(set(ma) & set(mb)):
            for k in sorted(set(ma[sid]) | set(mb[sid])):
                if ma[sid].get(k) != mb[sid].get(k):
                    print(f"DIFF {sid}.{k}: old={ma[sid].get(k)!r} new={mb[sid].get(k)!r}"); diffs += 1
        print(f"{len(ma)} old signals, {len(mb)} new signals, {diffs} differences")
    else:
        if strip(a) != strip(b): print("DIFF in body"); diffs = 1
        print("bodies equal" if not diffs else "bodies differ")
    sys.exit(1 if diffs else 0)

if __name__ == "__main__":
    main()
