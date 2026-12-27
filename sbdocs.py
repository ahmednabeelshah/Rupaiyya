"""Supabase document store (primary). Firestore is optional and best-effort."""
import gzip
import json
import os
import ssl
import time
from http.client import RemoteDisconnected, IncompleteRead
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

URL = "https://tzdttlynhakorlvremwt.supabase.co"


def _headers():
    key = (os.environ.get("SUPABASE_SECRET_KEY") or "").strip()
    if not key:
        raise RuntimeError("SUPABASE_SECRET_KEY is not configured")
    # Accept-Encoding: large document reads (e.g. the ~850 KB catalogue) are
    # the dominant Supabase egress cost; PostgREST replies gzip when asked.
    # urllib does not decompress automatically, so _load_json handles it.
    headers = {"apikey": key, "Content-Type": "application/json", "Accept": "application/json",
               "Accept-Encoding": "gzip"}
    if not key.startswith("sb_secret_"):
        headers["Authorization"] = "Bearer " + key
    return headers


def _transient_read_error(exc):
    # HTTPError subclasses URLError; classify it before unwrapping.
    if isinstance(exc, HTTPError):
        return exc.code in (502, 503, 504) and not (exc.headers and exc.headers.get("Retry-After"))
    if isinstance(exc, URLError):
        exc = exc.reason
    # Do not retry invalid certificates, DNS/configuration or authentication errors.
    return isinstance(exc, (ssl.SSLEOFError, ConnectionResetError,
                            ConnectionAbortedError, TimeoutError,
                            RemoteDisconnected, IncompleteRead))


def _load_json(response):
    """Parse a JSON response body, decompressing gzip when the server used it."""
    body = response.read()
    headers = getattr(response, "headers", None)
    encoding = headers.get("Content-Encoding", "") if headers is not None else ""
    if "gzip" in encoding.lower():
        body = gzip.decompress(body)
    return json.loads(body)


def _read_json(request, timeout, retry_transient=False):
    # GET only. Never replay a mutation with an ambiguous outcome.
    attempts = 3 if retry_transient and request.get_method() == "GET" else 1
    for attempt in range(attempts):
        try:
            with urlopen(request, timeout=timeout) as response:
                return _load_json(response)
        except (OSError, IncompleteRead) as exc:
            if attempt + 1 == attempts or not _transient_read_error(exc):
                raise
            if isinstance(exc, HTTPError):
                exc.close()
            delay = 2 ** attempt
            print("SUPABASE_READ_RETRY", attempt + 1, type(exc).__name__,
                  "delay_seconds", delay, flush=True)
            time.sleep(delay)


def read(collection, doc_id, *, retry_transient=False):
    """Return the stored payload dict, or {} when the document does not exist."""
    request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=payload&collection=eq.{quote(collection)}"
                      f"&document_id=eq.{quote(doc_id, safe='')}", headers=_headers())
    rows = _read_json(request, timeout=15, retry_transient=retry_transient)
    return rows[0]["payload"] if rows else {}


def read_many(collection, ids, *, retry_transient=False):
    """Return {doc_id: payload} for the ids that exist."""
    found = {}
    ids = list(ids)
    for start in range(0, len(ids), 80):
        chunk = ids[start:start + 80]
        listing = ",".join('"%s"' % i.replace('"', "") for i in chunk)
        request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.{quote(collection)}"
                          f"&document_id=in.({quote(listing, safe='')})", headers=_headers())
        rows = _read_json(request, timeout=20, retry_transient=retry_transient)
        found.update({r["document_id"]: r["payload"] for r in rows})
    return found


def read_by_field(collection, field, value, limit=500):
    """Return [(doc_id, payload)] whose top-level payload[field] text equals value (e.g. 'OPEN', 'true')."""
    if not field.replace("_", "").isalnum():
        raise ValueError("Invalid field name")
    request = Request(f"{URL}/rest/v1/rupaiyya_documents?select=document_id,payload&collection=eq.{quote(collection)}"
                      f"&payload->>{field}=eq.{quote(str(value), safe='')}&limit={int(limit)}", headers=_headers())
    with urlopen(request, timeout=20) as response:
        return [(r["document_id"], r["payload"]) for r in _load_json(response)]


def write_many(documents):
    """documents: iterable of (collection, doc_id, payload, merge). Raises on failure."""
    docs = [{"collection": c, "document_id": i, "payload": p, "merge": m} for c, i, p, m in documents]
    for start in range(0, len(docs), 25):
        chunk = docs[start:start + 25]
        request = Request(URL + "/rest/v1/rpc/rupaiyya_write_documents", headers=_headers(),
                          data=json.dumps({"documents": chunk}, allow_nan=False).encode())
        with urlopen(request, timeout=20) as response:
            if _load_json(response) != len(chunk):
                raise RuntimeError("Unexpected Supabase write count")


def write(collection, doc_id, payload, merge=True):
    write_many([(collection, doc_id, payload, merge)])


def standalone_schedule_run(own_workflow_name):
    """True when this process is the workflow's own standalone cron run.

    market_refresh/news_refresh have standalone 5-minute crons AND are called
    as reusable workflows by scalp_5m, so refreshes ran every 2-3 minutes and
    doubled Supabase egress. The GitHub App cannot edit workflow files
    (403 on tree creation), so the duplicate standalone schedule is skipped
    here instead: for reusable-workflow calls GITHUB_WORKFLOW is the caller
    workflow's name, while a standalone cron run carries the workflow's own
    name. Push/workflow_dispatch runs are unaffected.
    """
    return (os.environ.get("GITHUB_EVENT_NAME") == "schedule"
            and os.environ.get("GITHUB_WORKFLOW") == own_workflow_name)


def firestore_best_effort(label, action):
    """Run a Firestore action; never let quota or outage errors fail the job."""
    try:
        action()
        return True
    except Exception as exc:  # noqa: BLE001 - Firestore is secondary storage
        print("FIRESTORE_SECONDARY_FAILED", label, type(exc).__name__, str(exc)[:120], flush=True)
        return False
