"""Advance approved composite paper positions from fresh, multi-venue quotes."""

import json
import math
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ENTRY_COST = 0.00045
EXIT_COST = 0.00165
MAX_QUOTE_AGE_MS = 120_000
PROJECT_URL = "https://tzdttlynhakorlvremwt.supabase.co"


def timestamp(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, timezone.utc).isoformat()


class PaperStore:
    def __init__(self):
        self.key = os.environ["SUPABASE_SECRET_KEY"]
        self.url = os.environ["SUPABASE_URL"].rstrip("/")
        if self.url != PROJECT_URL:
            raise ValueError("Unexpected Supabase project")
        self.headers = {
            "apikey": self.key,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        # New-style secret keys are not JWTs; only legacy keys belong in Authorization.
        if not self.key.startswith("sb_secret_"):
            self.headers["Authorization"] = "Bearer " + self.key

    def request(self, path, params=None, body=None):
        url = self.url + "/rest/v1/" + path
        if params:
            url += "?" + urlencode(params)
        data = json.dumps(body).encode() if body is not None else None
        with urlopen(Request(url, data=data, headers=self.headers), timeout=20) as response:
            return json.load(response)

    def pending(self):
        # Snapshot the full work list before changing states, so pagination cannot skip rows.
        rows = []
        for offset in range(0, 5000, 500):
            page = self.request("rupaiyya_paper_positions", {
                "select": "signal_id,firebase_uid,state",
                "state": "in.(armed,open)", "order": "signal_id.asc,firebase_uid.asc",
                "limit": 500, "offset": offset,
            })
            rows.extend(page)
            if len(page) < 500:
                return rows
        raise RuntimeError("Paper position backlog exceeds safe page limit")

    def one(self, table, signal_id, uid=None):
        params = {"select": "*", "signal_id": "eq." + signal_id}
        if uid is not None:
            params["firebase_uid"] = "eq." + uid
        rows = self.request(table, params)
        if len(rows) != 1:
            raise RuntimeError("Expected exactly one " + table + " row")
        return rows[0]

    def events(self, signal_id, uid):
        return {row["event_key"]: row for row in self.request("rupaiyya_paper_events", {
            "select": "event_key,event_at,details", "signal_id": "eq." + signal_id,
            "firebase_uid": "eq." + uid,
        })}

    def record(self, position, event, at_ms, details, realized_r=None, net_pct=None):
        return self.request("rpc/rupaiyya_record_paper_event", body={
            "p_signal_id": position["signal_id"], "p_firebase_uid": position["firebase_uid"],
            "p_event": event, "p_at": timestamp(at_ms), "p_details": details,
            "p_realized_r": realized_r, "p_net_return_pct": net_pct,
        })


def quote_for(plan, quotes, now_ms):
    quote = quotes.get(plan["symbol"])
    if not quote or quote.get("market_type") != "FUTURES":
        return None
    price, at, venues = quote.get("price"), quote.get("received_at"), quote.get("venues")
    if (not isinstance(price, (int, float)) or not math.isfinite(price) or price <= 0
            or not isinstance(at, (int, float)) or not 0 <= now_ms - at <= MAX_QUOTE_AGE_MS
            or not isinstance(venues, list) or len(set(venues)) < 3):
        return None
    return quote


def exit_event(plan, price, has_tp1):
    side = 1 if plan["side"] == "LONG" else -1
    if side * (price / float(plan["sl"]) - 1) <= 0:
        return "sl"
    if side * (price / float(plan["tp2"]) - 1) >= 0:
        return "tp2"
    if not has_tp1 and side * (price / float(plan["tp1"]) - 1) >= 0:
        return "tp1"
    return None


def returns(plan, entry, exit_price, tp1_price=None):
    side = 1 if plan["side"] == "LONG" else -1
    remaining = 0.5 if tp1_price is not None else 1.0
    gross = side * ((1 - remaining) * (tp1_price / entry - 1) if tp1_price is not None else 0)
    gross += side * (
        remaining * (exit_price / entry - 1))
    cost = ENTRY_COST + EXIT_COST * (
        ((1 - remaining) * tp1_price / entry if tp1_price is not None else 0)
        + remaining * exit_price / entry)
    net = gross - cost
    risk = abs(float(plan["entry"]) - float(plan["sl"])) / float(plan["entry"])
    return round(net / risk, 8), round(net * 100, 8)


def advance(store, position, plan, events, quote, now_ms):
    expiry_ms = int(datetime.fromisoformat(plan["expires_at"].replace("Z", "+00:00")).timestamp() * 1000)
    if position["state"] == "armed":
        if now_ms >= expiry_ms:
            store.record(position, "expired", now_ms, {"reason": "plan_expired_without_entry"})
            return "expired"
        if quote and quote["received_at"] > int(datetime.fromisoformat(events["armed"]["event_at"].replace("Z", "+00:00")).timestamp() * 1000):
            # A delayed approval must not create an entry after the original
            # stop or first target has already been reached. Do not re-anchor
            # the plan or manufacture a historical fill.
            price = float(quote["price"])
            entry, sl, tp1, tp2 = (float(plan[k]) for k in ("entry", "sl", "tp1", "tp2"))
            side = plan["side"]
            valid_levels = (all(math.isfinite(v) and v > 0 for v in (entry, sl, tp1, tp2))
                            and ((side == "LONG" and sl < entry < tp1 < tp2)
                                 or (side == "SHORT" and tp2 < tp1 < entry < sl)))
            if not valid_levels:
                raise ValueError("Invalid paper plan levels")
            stopped = price <= sl if side == "LONG" else price >= sl
            target_passed = price >= tp1 if side == "LONG" else price <= tp1
            if stopped or target_passed:
                store.record(position, "expired", int(quote["received_at"]), {
                    "reason": "entry_at_or_beyond_stop" if stopped else "entry_at_or_beyond_tp1",
                    "observed_price": price, "planned_entry": entry,
                    "sl": sl, "tp1": tp1, "quote_at": int(quote["received_at"]),
                    "venues": sorted(set(quote["venues"])),
                })
                return "expired"
            store.record(position, "entry", int(quote["received_at"]), {
                "price": price, "venues": sorted(set(quote["venues"])),
                "quote_at": int(quote["received_at"]), "fill_assumption": "FIRST_FRESH_OBSERVED_QUOTE",
            })
            return "entry"
        return "waiting_for_quote"
    if not quote:
        return "waiting_for_quote"
    entry = events["entry"]["details"]
    at = int(quote["received_at"])
    previous = max(int(e["details"].get("quote_at", 0)) for e in events.values())
    if at <= previous:
        return "waiting_for_new_quote"
    price = float(quote["price"])
    event = exit_event(plan, price, "tp1" in events)
    if event is None and now_ms >= expiry_ms:
        event = "close"
    if event is None:
        return "open"
    details = {"price": price, "venues": sorted(set(quote["venues"])), "quote_at": at}
    if event == "tp1":
        details["fraction_closed"] = 0.5
        store.record(position, event, at, details)
    else:
        tp1 = events.get("tp1")
        outcome = (returns(plan, float(entry["price"]), price, float(tp1["details"]["price"]))
                   if tp1 else returns(plan, float(entry["price"]), price))
        details.update({"exit_cost_rate": EXIT_COST, "entry_cost_rate": ENTRY_COST,
                        "remaining_fraction_closed": 0.5 if tp1 else 1.0})
        store.record(position, event, at, details, *outcome)
    return event


def advance_all(store, positions, quotes, now_ms, counts):
    """One bad position must not stop the others from advancing."""
    failed = 0
    for position in positions:
        try:
            plan = store.one("rupaiyya_paper_plans", position["signal_id"])
            events = store.events(position["signal_id"], position["firebase_uid"])
            event = advance(store, position, plan, events, quote_for(plan, quotes, now_ms), now_ms)
            counts[event] = counts.get(event, 0) + 1
        except Exception as exc:
            failed += 1
            print("PAPER_SIMULATOR_POSITION_FAILED", type(exc).__name__)
    return failed


def self_test():
    plan = {"side": "LONG", "entry": 100, "sl": 99.4, "tp1": 100.6, "tp2": 101.2}
    assert exit_event(plan, 99.3, False) == "sl"
    assert exit_event(plan, 100.7, False) == "tp1"
    assert exit_event(plan, 101.3, True) == "tp2"
    assert returns(plan, 100, 99.4)[1] < 0
    assert returns(plan, 100, 101.2, 100.6)[1] > 0
    assert quote_for({"symbol": "BTCUSDT"}, {"BTCUSDT": {"market_type": "FUTURES", "price": 100,
        "received_at": 1000, "venues": ["A", "B", "C"]}}, 1000)
    class Recorder:
        def __init__(self):
            self.calls = []

        def record(self, *args):
            self.calls.append(args)

    store = Recorder()
    position = {"signal_id": "example", "firebase_uid": "user", "state": "armed"}
    plan["expires_at"] = timestamp(500_000)
    armed = {"armed": {"event_at": timestamp(100_000), "details": {}}}
    quote = {"price": 100, "received_at": 101_000, "venues": ["A", "B", "C"]}
    assert advance(store, position, plan, armed, quote, 101_000) == "entry"
    assert store.calls[-1][1] == "entry"
    # Both directions and exact boundaries must reject without an entry/P&L.
    for side, levels in (
        ("LONG", (99.4, 100.6, 101.2)),
        ("SHORT", (100.6, 99.4, 98.8)),
    ):
        sl, tp1, tp2 = levels
        candidate = {**plan, "side": side, "sl": sl, "tp1": tp1, "tp2": tp2}
        d = 1 if side == "LONG" else -1
        for observed, reason in (
            (sl, "entry_at_or_beyond_stop"),
            (sl - d * 0.1, "entry_at_or_beyond_stop"),
            (tp1, "entry_at_or_beyond_tp1"),
            (tp1 + d * 0.1, "entry_at_or_beyond_tp1"),
        ):
            probe = Recorder()
            assert advance(probe, position, candidate, armed, {**quote, "price": observed}, 101_000) == "expired"
            assert len(probe.calls) == 1 and probe.calls[0][1] == "expired"
            assert probe.calls[0][3]["reason"] == reason and len(probe.calls[0]) == 4
        for observed in (100 - d * 0.1, 100 + d * 0.1):
            probe = Recorder()
            assert advance(probe, position, candidate, armed, {**quote, "price": observed}, 101_000) == "entry"
            assert probe.calls[0][3]["price"] == observed
    probe = Recorder()
    assert advance(probe, position, plan, armed, {**quote, "received_at": 100_000}, 101_000) == "waiting_for_quote"
    assert not probe.calls
    position["state"] = "open"
    entered = {**armed, "entry": {"event_at": timestamp(101_000), "details": {"price": 100, "quote_at": 101_000}}}
    assert advance(store, position, plan, entered, quote, 102_000) == "waiting_for_new_quote"
    quote = {**quote, "price": 100.7, "received_at": 103_000}
    assert advance(store, position, plan, entered, quote, 103_000) == "tp1"
    assert store.calls[-1][3]["fraction_closed"] == 0.5
    entered["tp1"] = {"event_at": timestamp(103_000), "details": {"price": 100.7, "quote_at": 103_000}}
    quote = {**quote, "price": 99.3, "received_at": 104_000}
    assert advance(store, position, plan, entered, quote, 104_000) == "sl"
    assert store.calls[-1][4] is not None and store.calls[-1][5] is not None
    assert advance(store, {**position, "state": "armed"}, plan, armed, None, 500_000) == "expired"
    class Broken:
        def one(self, *args):
            raise RuntimeError("missing")

    assert advance_all(Broken(), [position, position], {}, 1, {}) == 2
    print("PAPER_SIMULATOR_SELF_TEST_PASS")


def main():
    self_test()
    import sbdocs
    store = PaperStore()
    if True:
        prices = json.loads(sbdocs.read("app_state", "scanner_common_prices").get("json") or "{}")
        quotes = {q["symbol"]: q for q in prices.get("prices", [])} if prices.get("mode") == "REFERENCE_ONLY" else {}
        now_ms = time.time_ns() // 1_000_000
        positions = store.pending()
        counts = {}
        failed = advance_all(store, positions, quotes, now_ms, counts)
        print("PAPER_SIMULATOR_PENDING", len(positions))
        for event in ("entry", "tp1", "sl", "tp2", "close", "expired",
                      "open", "waiting_for_quote", "waiting_for_new_quote"):
            print("PAPER_SIMULATOR_" + event.upper(), counts.get(event, 0))
        print("PAPER_SIMULATOR_RESULT", "positions=" + str(len(positions)),
              "events=" + str(sum(counts.values())), "failed=" + str(failed))
        if failed:
            raise RuntimeError("Paper positions failed to advance: " + str(failed))


if __name__ == "__main__":
    import sys
    if "--self-test" in sys.argv:
        self_test()
    else:
        main()
