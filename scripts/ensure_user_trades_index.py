"""Provision only the missing user_trades collection-group composite index.

Uses the existing service account. Never deletes indexes, modifies IAM or prints tokens.
"""
import json
import os
import time

PROJECT = "rupaiyya-7f2bf"
BASE = f"https://firestore.googleapis.com/v1/projects/{PROJECT}/databases/(default)/collectionGroups/user_trades/indexes"
FIELDS = [{"fieldPath": "signal_id", "order": "ASCENDING"},
          {"fieldPath": "status", "order": "ASCENDING"}]


def matching(index):
    fields = [f for f in index.get("fields", []) if f.get("fieldPath") != "__name__"]
    return (index.get("queryScope") == "COLLECTION_GROUP"
            and fields == FIELDS)


def ensure_index(session):
    def find():
        token = None
        while True:
            r = session.get(BASE, params={"pageToken": token} if token else {}, timeout=15)
            if not r.ok:
                raise RuntimeError(f"Index inventory failed HTTP {r.status_code}")
            body = r.json()
            for index in body.get("indexes", []):
                if matching(index):
                    return index
            token = body.get("nextPageToken")
            if not token:
                return None
    existing = find()
    if existing is None:
        r = session.post(BASE, json={"queryScope": "COLLECTION_GROUP", "fields": FIELDS}, timeout=20)
        if r.status_code not in (200, 201, 409):
            raise RuntimeError(f"Scoped index creation failed HTTP {r.status_code}")
        print("INDEX_CREATION_ACCEPTED", r.status_code, flush=True)
    for attempt in range(10):
        current = find()
        if current is not None:
            state = current.get("state")
            print("USER_TRADES_INDEX_STATE", state, flush=True)
            if state == "READY":
                return
            if state == "NEEDS_REPAIR":
                raise RuntimeError("Index requires administrator repair")
        if attempt != 9:
            time.sleep(8)
    raise RuntimeError("Index not yet READY; verify existing build, do not recreate")


def main():
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2 import service_account
    info = json.loads(os.environ["FIREBASE_SA_JSON"])
    if info.get("project_id") != PROJECT:
        raise RuntimeError("Unexpected Firebase project; refusing index change")
    credentials = service_account.Credentials.from_service_account_info(
        info, scopes=["https://www.googleapis.com/auth/cloud-platform"])
    with AuthorizedSession(credentials) as session:
        ensure_index(session)


if __name__ == "__main__":
    main()
