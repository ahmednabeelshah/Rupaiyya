"""Immutable local receipts. Durable production state must use the state branch CAS."""
import json
import sqlite3
from .engine import digest

class Ledger:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.execute("CREATE TABLE IF NOT EXISTS evidence (kind TEXT, id TEXT, body TEXT NOT NULL, PRIMARY KEY(kind,id))")
        self.db.execute("CREATE TABLE IF NOT EXISTS holdouts (identity TEXT PRIMARY KEY, lock_id TEXT NOT NULL)")
        self.db.commit()
    def put(self,kind,identity,body):
        encoded=json.dumps(body,sort_keys=True,separators=(",",":"),allow_nan=False)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO evidence VALUES(?,?,?)",(kind,identity,encoded))
            old=self.db.execute("SELECT body FROM evidence WHERE kind=? AND id=?",(kind,identity)).fetchone()[0]
            if old!=encoded:raise ValueError("immutable receipt conflict")
        return digest(body)
    def reserve_holdout(self,identity,lock_id):
        # identity is independently reviewed source/series/time interval, not arbitrary run ID.
        if not all(isinstance(x,str) and len(x)==64 and all(c in "0123456789abcdef" for c in x) for x in (identity,lock_id)):
            raise ValueError("invalid identity")
        try:
            with self.db:self.db.execute("INSERT INTO holdouts VALUES(?,?)",(identity,lock_id))
        except sqlite3.IntegrityError as exc:raise ValueError("holdout already consumed; never silently retry") from exc
    def close(self):self.db.close()
