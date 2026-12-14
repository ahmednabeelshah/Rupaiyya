"""Repair existing scanner-owned legacy trades from authoritative terminal records.
No new signals, orders or invented fills; bounded Firestore reads.
"""
from scanner_5m import init_firebase
from signal_store import SignalStore, OWN_ID

def main():
    fs = init_firebase()
    if fs is None:
        raise RuntimeError("Firestore unavailable")
    store = SignalStore(fs)
    inventory = store.active_trade_inventory()
    if inventory is None:
        raise RuntimeError("Complete bounded trade inventory unavailable")
    target = {sid for sid in inventory if OWN_ID.fullmatch(sid) and
              store.sb.read("signals", sid).get("shadow_final")}
    target_records = sum(len(inventory[sid]) for sid in target)
    repaired = store.heal(reconcile_orphans=True)
    remaining = []
    for sid in target:
        if store.sb.read("signals", sid).get("fs_pending") is not False:
            remaining.append(sid)
    if remaining:
        raise RuntimeError("Terminal trade repairs still pending: " + str(len(remaining)))
    fresh = SignalStore(fs).active_trade_inventory()
    if fresh is None:
        raise RuntimeError("Terminal trade readback incomplete")
    terminal_remaining = [sid for sid in fresh if store.sb.read("signals", sid).get("shadow_final")]
    if terminal_remaining or any(sid in fresh for sid in target):
        raise RuntimeError("Terminal trades still active: " + str(len(terminal_remaining)))
    pending = [sid for sid, _ in store.sb.read_by_field("signals", "fs_pending", "true") if OWN_ID.fullmatch(sid)]
    if pending:
        raise RuntimeError("Scanner mirror repairs still pending: " + str(len(pending)))
    print("TRADE_CLOSURE_RECONCILED", "target_signals", len(target), "target_records", target_records,
          "repaired_mirrors", repaired, "remaining_terminal_active", 0,
          "remaining_scanner_active_records", sum(len(rows) for rows in fresh.values()), flush=True)

if __name__ == "__main__":
    main()
