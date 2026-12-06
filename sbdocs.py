"""Supabase document store (primary). Firestore is optional and best-effort."""
import json
import os
from urllib.parse import quote
from urllib.request import Request, urlopen

URL = "https://tzdttlynhakorlvremwt.supabase.co"


def _headers():
    key = (os.environ.get("SUPABASE_SECRET_KEY") or "").strip()
    if not key:
        raise RuntimeError("SUPABASE_SECRET_KEY is not configured")
    headers = {"apikey": key, "Content-Type": "application/json", "Accept": "application/json"}
    if not key.startswith("sb_secret_"):
        headers["Authorization"] = "Bearer " + key
    return headers


def read(collection, doc_id):
    """Return the stored payload dict, or {} when the document does not exist."""
    request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=payload&collection=eq.{quote(collection)}"
                      f"&document_id=eq.{quote(doc_id, safe='')}", headers=_headers())
    with urlopen(request, timeout=15) as response:
        rows = json.load(response)
    return rows[0]["payload"] if rows else {}


def read_many(collection, ids):
    """Return {doc_id: payload} for the ids that exist."""
    found = {}
    ids = list(ids)
    for start in range(0, len(ids), 80):
        chunk = ids[start:start + 80]
        listing = ",".join('"%s"' % i.replace('"', "") for i in chunk)
        request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.{quote(collection)}"
                          f"&document_id=in.({quote(listing, safe='')})", headers=_headers())
        with urlopen(request, timeout=20) as response:
            found.update({r["document_id"]: r["payload"] for r in json.load(response)})
    return found


def read_by_field(collection, field, value, limit=500):
    """Return [(doc_id, payload)] whose top-level payload[field] text equals value (e.g. 'OPEN', 'true')."""
    if not field.replace("_", "").isalnum():
        raise ValueError("Invalid field name")
    request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.{quote(collection)}"
                      f"&payload->>{field}=eq.{quote(str(value), safe='')}&limit={int(limit)}", headers=_headers())
    with urlopen(request, timeout=20) as response:
        return [(r["document_id"], r["payload"]) for r in json.load(response)]


def write_many(documents):
    """documents: iterable of (collection, doc_id, payload, merge). Raises on failure."""
    docs = [{"collection": c, "document_id": i, "payload": p, "merge": m} for c, i, p, m in documents]
    for start in range(0, len(docs), 25):
        chunk = docs[start:start + 25]
        request = Request(URL + "/rest/v1/rpc/rupaiyya_write_documents", headers=_headers(),
                          data=json.dumps({"documents": chunk}, allow_nan=False).encode())
        with urlopen(request, timeout=20) as response:
            if json.load(response) != len(chunk):
                raise RuntimeError("Unexpected Supabase write count")


def write(collection, doc_id, payload, merge=True):
    write_many([(collection, doc_id, payload, merge)])


def firestore_best_effort(label, action):
    """Run a Firestore action; never let quota or outage errors fail the job."""
    try:
        action()
        return True
    except Exception as exc:  # noqa: BLE001 - Firestore is secondary storage
        print("FIRESTORE_SECONDARY_FAILED", label, type(exc).__name__, str(exc)[:120], flush=True)
        return False
