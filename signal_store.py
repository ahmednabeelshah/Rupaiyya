"""Signal store for scanner_5m: Supabase is authoritative, Firestore is a best-effort mirror.

Transition-only (until the updated Android build ships and Firestore is retired):
  * every write goes to Supabase FIRST and raises on failure, so a tick never reports success without it;
  * the Firestore copy is attempted second and never raises; a failure marks the Supabase doc `fs_pending`
    and a later tick re-mirrors it (`heal`), including closing the users' Firestore trades;
  * after the first Firestore failure in a run the mirror is skipped for the rest of that run (quota storms).
"""
import datetime
import math
import re

import sbdocs

# Only the 5m scanner's own signals (SYMBOLUSDT_<5-minute bucket>) are managed here. Hourly-strategy signals
# (setup-based ids, ACTIVE in Supabase) belong to scanner_1h.py and are never touched by this module.
OWN_ID = re.compile(r"^[A-Z0-9]{2,20}USDT_[0-9]{6,}$")
TRADE_COLLECTIONS = ("user_trades", "user_signals")
ACTIVE_STATES = {"ACTIVE", "OPEN", "CONFIRMED"}


def trade_signal_id(snapshot, data):
    return data.get("signal_id") or snapshot.reference.id


def trade_is_active(data):
    return str(data.get("status", "")).upper() in ACTIVE_STATES


def enc(x):
    """Python/Firestore value -> JSON, using the same timestamp envelope the Firestore export already uses."""
    if isinstance(x, dict):
        return {k: enc(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [enc(v) for v in x]
    if isinstance(x, datetime.datetime):
        return {"__firestore_type": "timestamp", "value": x.isoformat()}
    if isinstance(x, float) and not math.isfinite(x):
        return {"__firestore_type": "nonfinite", "value": str(x)}
    if x is None or isinstance(x, (str, int, float, bool)):
        return x
    raise TypeError(f"Unsupported value type {type(x).__name__}")


def dec(x):
    """Inverse of enc for timestamps (so downstream `.timestamp()` logic is unchanged)."""
    if isinstance(x, dict):
        if x.get("__firestore_type") == "timestamp" and isinstance(x.get("value"), str):
            return datetime.datetime.fromisoformat(x["value"].replace("Z", "+00:00"))
        return {k: dec(v) for k, v in x.items()}
    if isinstance(x, list):
        return [dec(v) for v in x]
    return x


class SignalStore:
    def __init__(self, fs=None, sb=sbdocs, fs_mod=None):
        self.fs = fs                  # firestore client, or None = Supabase only
        self.sb = sb
        self.fs_down = fs is None
        self.trade_index_unavailable = False
        self._active_trades = None
        self._trade_inventory_failed = False
        self._fs_mod = fs_mod         # firebase_admin.firestore (lazy; injectable for tests)

    # ---- mirror plumbing -------------------------------------------------------------------------
    def _mirror(self, label, action):
        if self.fs_down:
            return False
        ok = self.sb.firestore_best_effort(label, action)
        if not ok:
            self.fs_down = True
        return ok

    def _firestore(self):
        if self._fs_mod is None:
            from firebase_admin import firestore
            self._fs_mod = firestore
        return self._fs_mod

    # ---- signals ---------------------------------------------------------------------------------
    def open_signals(self):
        """[(signal_id, payload)] of this scanner's OPEN signals, read from Supabase (authoritative)."""
        return [(i, dec(p)) for i, p in self.sb.read_by_field("signals", "global_status", "OPEN")
                if OWN_ID.match(i)]

    def exists(self, signal_id):
        return bool(self.sb.read("signals", signal_id))

    def write_signal(self, signal_id, fields, merge=True):
        payload = enc(fields)
        terminal = bool(fields.get("shadow_final"))
        if self.fs is not None or terminal:
            payload["fs_pending"] = True
        self.sb.write("signals", signal_id, payload, merge)
        if self.fs is None:
            return
        ok = self._mirror("signal " + signal_id,
                          lambda: self.fs.collection("signals").document(signal_id).set(fields, merge=merge))
        # Terminal pending cannot be cleared until user-trade effects commit.
        if terminal:
            # A trade may have been approved since the earlier heal inventory.
            self._active_trades = None
        if ok and not terminal:
            self.sb.write("signals", signal_id, {"fs_pending": False}, True)

    @staticmethod
    def _index_error(exc):
        return type(exc).__name__ == "FailedPrecondition" and "index" in str(exc).lower()

    def active_trade_inventory(self):
        """One bounded collection-group read per tick; no composite index dependency."""
        if self._active_trades is not None:
            return self._active_trades
        if self._trade_inventory_failed or self.fs_down:
            return None
        def go():
            limit = 1000
            result = {}
            for collection in TRADE_COLLECTIONS:
                try:
                    rows = list(self.fs.collection_group(collection).where("status", "in", sorted(ACTIVE_STATES | {x.lower() for x in ACTIVE_STATES})).limit(limit + 1).stream())
                except Exception as exc:
                    if not self._index_error(exc):
                        raise
                    self.trade_index_unavailable = True
                    print("FIRESTORE_TRADE_INDEX_FALLBACK", collection, flush=True)
                    rows = list(self.fs.collection_group(collection).limit(limit + 1).stream())
                if len(rows) > limit:
                    raise RuntimeError("TRADE_INVENTORY_LIMIT")
                for row in rows:
                    d = row.to_dict() or {}
                    sid = trade_signal_id(row, d)
                    parts = row.reference.path.split("/")
                    if len(parts) != 4 or parts[0] != "users" or parts[2] != collection:
                        continue
                    if trade_is_active(d) and isinstance(sid, str) and OWN_ID.fullmatch(sid):
                        result.setdefault(sid, []).append(row)
            self._active_trades = result
            print("ACTIVE_LEGACY_TRADE_INVENTORY", "signals", len(result),
                  "records", sum(len(rows) for rows in result.values()), flush=True)
        # Keep query/index failures isolated from unrelated signal mirrors.
        if not self.sb.firestore_best_effort("active trade inventory", go):
            self._trade_inventory_failed = True
            self.trade_index_unavailable = True
            return None
        return self._active_trades

    def close_user_trades(self, signal_id, outcome, exit_px, realized_r, closed_at):
        """Atomic compare-and-close; retry cannot double-decrement account counters."""
        if self.fs is None or self.fs_down:
            return False
        # The Android app uses both legacy collections and document-ID fallback.
        # A signal_id equality query alone misses older records without that field.
        inventory = self.active_trade_inventory()
        if inventory is None:
            return False
        rows = inventory.get(signal_id, [])
        if rows and (outcome not in ("SL_HIT", "TP1_HIT", "TP2_HIT", "EXPIRED") or
                     not isinstance(closed_at, datetime.datetime) or
                     not isinstance(exit_px, (int, float)) or not math.isfinite(exit_px) or exit_px <= 0 or
                     not isinstance(realized_r, (int, float)) or not math.isfinite(realized_r)):
            return False
        fs_mod = self._firestore()

        @fs_mod.transactional
        def close_one(tx, ref):
            snap = ref.get(transaction=tx)
            d = snap.to_dict() or {}
            if not snap.exists or not trade_is_active(d) or trade_signal_id(snap, d) != signal_id:
                return
            user = ref.parent.parent
            if user is None:
                raise RuntimeError("Missing trade owner reference")
            parent = user.get(transaction=tx)
            if not parent.exists:
                raise RuntimeError("Missing trade owner")
            account = parent.to_dict() or {}
            ids = account.get("active_signal_ids")
            if not isinstance(ids, list) or any(not isinstance(x, str) for x in ids):
                raise RuntimeError("Invalid active signal IDs")
            next_ids = list(dict.fromkeys(x for x in ids if x != signal_id))
            # The app derives slot count from these IDs. A duplicate legacy
            # record or retry must not remove an unrelated occupied slot.
            tx.update(ref, {"status": "CLOSED", "close_reason": outcome,
                            "exit_price": exit_px, "realized_r": realized_r,
                            "closed_at": closed_at})
            tx.update(user, {"active_signal_ids": next_ids,
                             "active_trade_count": len(next_ids),
                             "updated_at": fs_mod.SERVER_TIMESTAMP})


        def go():
            for row in rows:
                close_one(self.fs.transaction(), row.reference)
            # Verify the exact affected documents before clearing authoritative pending.
            for row in rows:
                snap = row.reference.get()
                if snap.exists and trade_is_active(snap.to_dict() or {}):
                    raise RuntimeError("Trade still active after transaction")
        if rows and not self.sb.firestore_best_effort("user trade closure " + signal_id, go):
            return False
        if inventory is not None:
            inventory.pop(signal_id, None)
        self.sb.write("signals", signal_id, {"fs_pending": False}, True)
        return True

    def mark_pending(self, signal_id):
        self.sb.write("signals", signal_id, {"fs_pending": True}, True)

    def has_pending(self):
        return bool(self.sb.read_by_field("signals", "fs_pending", "true", limit=1))

    def heal(self, reconcile_orphans=False):
        """Reconcile pending mirrors plus orphaned active legacy trades, even after expiry."""
        if self.fs_down:
            return 0
        pending = dict(self.sb.read_by_field("signals", "fs_pending", "true"))
        # Only read user trade inventory when terminal work is actually pending,
        # or during the explicit one-off reconciliation. Avoid scanning history
        # on every diagnostic/publication tick.
        if not pending and not reconcile_orphans:
            return 0
        inventory = self.active_trade_inventory() if reconcile_orphans else None
        if inventory is not None:
            for sid in inventory:
                if sid not in pending:
                    raw = self.sb.read("signals", sid)
                    if raw.get("shadow_final"):
                        pending[sid] = raw
        fixed = 0
        for signal_id, raw in pending.items():
            if not OWN_ID.fullmatch(signal_id):
                continue
            fields = dec(raw)
            fields.pop("fs_pending", None)
            ok = self._mirror("heal " + signal_id,
                              lambda: self.fs.collection("signals").document(signal_id).set(fields, merge=True))
            if ok and fields.get("shadow_final"):
                ok = self.close_user_trades(signal_id, fields.get("global_status"), fields.get("exit_price"),
                                            fields.get("actual_outcome_r"), fields.get("closed_at"))
            elif ok:
                self.sb.write("signals", signal_id, {"fs_pending": False}, True)
            if ok:
                fixed += 1
        return fixed

    # ---- app_state documents (health, params) ----------------------------------------------------
    def write_app_state(self, doc_id, data, merge=True):
        self.sb.write("app_state", doc_id, enc(data), merge)          # authoritative
        if self.fs is not None:
            self._mirror("app_state " + doc_id, lambda: self.fs.collection("app_state").document(doc_id).set(data, merge=merge))

    def read_params(self):
        """scalp_5m_params: Supabase app_state first, then the legacy Firestore private_config doc."""
        params = self.sb.read("app_state", "scalp_5m_params")
        if params:
            return dict(params)
        if self.fs is not None and not self.fs_down:
            try:
                doc = self.fs.collection("private_config").document("scalp_5m_params").get()
                if doc.exists:
                    return doc.to_dict() or {}
            except Exception as exc:  # noqa: BLE001 - config fallback only
                print("FIRESTORE_SECONDARY_FAILED params", type(exc).__name__)
        return {}
