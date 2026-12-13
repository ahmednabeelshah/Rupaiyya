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
        self.trade_index_unavailable = False  # a missing query index is not a signal-write outage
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
        if self.fs is not None:
            payload["fs_pending"] = True
        self.sb.write("signals", signal_id, payload, merge)           # authoritative; raises on failure
        if self.fs is None:
            return
        ok = self._mirror("signal " + signal_id,
                          lambda: self.fs.collection("signals").document(signal_id).set(fields, merge=merge))
        if ok:
            self.sb.write("signals", signal_id, {"fs_pending": False}, True)

    def close_user_trades(self, signal_id, outcome, exit_px, realized_r, closed_at):
        """Firestore-only until per-user state moves to Supabase (Phase 4). Idempotent: only ACTIVE trades match."""
        if self.fs is None:
            return True               # no mirror configured: nothing to close
        if self.trade_index_unavailable:
            return False
        fs_mod = self._firestore()

        def go():
            # Materialize the bounded-by-signal query before changing any trade.
            # A missing composite index must not disable unrelated signal writes.
            try:
                rows = list(self.fs.collection_group("user_trades").where("signal_id", "==", signal_id)
                            .where("status", "==", "ACTIVE").stream())
            except Exception as exc:
                if type(exc).__name__ == "FailedPrecondition" and "requires an index" in str(exc).lower():
                    self.trade_index_unavailable = True
                    print("FIRESTORE_TRADE_INDEX_REQUIRED", signal_id, flush=True)
                    return
                raise
            for ut in rows:
                ut.reference.set({"status": "CLOSED", "close_reason": outcome, "exit_price": exit_px,
                                  "realized_r": realized_r, "closed_at": closed_at}, merge=True)
                user_doc = ut.reference.parent.parent
                if user_doc:
                    user_doc.set({"active_signal_ids": fs_mod.ArrayRemove([signal_id]),
                                  "active_trade_count": fs_mod.Increment(-1),
                                  "updated_at": closed_at}, merge=True)
        return self._mirror("user_trades " + signal_id, go) and not self.trade_index_unavailable

    def mark_pending(self, signal_id):
        """Flag a signal whose Firestore side effects failed so heal() retries them."""
        if self.fs is not None:
            self.sb.write("signals", signal_id, {"fs_pending": True}, True)

    def heal(self):
        """Re-mirror signals whose Firestore copy failed earlier. Returns the number repaired."""
        if self.fs_down:
            return 0
        fixed = 0
        for signal_id, raw in self.sb.read_by_field("signals", "fs_pending", "true"):
            if not OWN_ID.match(signal_id):
                continue
            fields = dec(raw)
            fields.pop("fs_pending", None)
            ok = self._mirror("heal " + signal_id,
                              lambda: self.fs.collection("signals").document(signal_id).set(fields, merge=True))
            if ok and fields.get("shadow_final"):
                ok = self.close_user_trades(signal_id, fields.get("global_status"), fields.get("exit_price"),
                                            fields.get("actual_outcome_r"), fields.get("closed_at"))
            if ok:
                self.sb.write("signals", signal_id, {"fs_pending": False}, True)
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
