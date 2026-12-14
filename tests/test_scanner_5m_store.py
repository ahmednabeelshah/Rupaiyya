"""Offline tests for the Supabase-primary / Firestore-mirror behaviour of scanner_5m (no network, no Firebase).

Run:  python -m unittest tests.test_scanner_5m_store -v
"""
import datetime
import os
import sys
import unittest
from unittest.mock import patch, Mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import scanner_5m  # noqa: E402  (importable without firebase_admin by design)
from signal_store import SignalStore, dec, enc  # noqa: E402

UTC = datetime.timezone.utc


class FakeSb:
    """In-memory stand-in for sbdocs with the same function names."""
    def __init__(self):
        self.docs = {}          # (collection, id) -> payload
        self.fail_writes = False
        self.log = []

    def read(self, c, i):
        return dict(self.docs.get((c, i), {}))

    def read_by_field(self, c, field, value, limit=500):
        return [(i, dict(p)) for (cc, i), p in self.docs.items()
                if cc == c and str(p.get(field)).lower() == str(value).lower()]

    def write(self, c, i, payload, merge=True):
        if self.fail_writes:
            raise RuntimeError("supabase down")
        self.log.append(("sb", c, i))
        self.docs[(c, i)] = {**self.docs.get((c, i), {}), **payload} if merge else dict(payload)

    def firestore_best_effort(self, label, action):
        try:
            action()
            return True
        except Exception:  # noqa: BLE001
            return False


class FakeFs:
    """Minimal Firestore client: collection().document().set()/get(), plus collection_group trades."""
    def __init__(self):
        self.docs = {}
        self.fail = False
        self.trades = []       # dicts with signal_id/status; closing flips status
        self.sets = []

    def collection(self, name):
        fs = self

        class Doc:
            def __init__(self, i): self.i = i
            def set(self, data, merge=False):
                if fs.fail:
                    raise RuntimeError("firestore quota")
                fs.sets.append((name, self.i))
                fs.docs[(name, self.i)] = {**fs.docs.get((name, self.i), {}), **data}
            def get(self):
                class S: exists = (name, self.i) in fs.docs; to_dict = lambda s: fs.docs.get((name, self.i))
                return S()

        class Col:
            def document(self, i): return Doc(i)
        return Col()

    def transaction(self):
        class Tx:
            def update(self, ref, fields):
                ref.set(fields, merge=True)
        return Tx()

    def collection_group(self, name):
        fs = self

        class Snapshot:
            def __init__(self, t, ref):
                self.t = t
                self.reference = ref
                self.exists = True
            def to_dict(self):
                return dict(self.t)

        class User:
            def __init__(self, t):
                self.t = t.setdefault("_account", {"active_signal_ids": [t.get("signal_id") or t.get("_id")],
                                                       "active_trade_count": 1})
            def get(self, transaction=None):
                return Snapshot(self.t, self)
            def set(self, d, merge=False):
                for k, v in d.items():
                    if isinstance(v, tuple) and v[0] == "remove":
                        self.t[k] = [x for x in self.t.get(k, []) if x not in v[1]]
                    else:
                        self.t[k] = v

        class Ref:
            def __init__(self, t):
                self.t = t
                self.id = t.get("_id") or t.get("signal_id")
                self.path = f"users/test/{name}/{self.id}"
                self.parent = type("Parent", (), {"parent": User(t)})()
            def get(self, transaction=None):
                return Snapshot(self.t, self)
            def set(self, d, merge=False):
                self.t.update(d)

        class Q:
            def __init__(self):
                self.f = {}
                self.n = 1001
            def where(self, k, op, v):
                self.f[k] = (op, v)
                return self
            def limit(self, n):
                self.n = n
                return self
            def stream(self):
                if fs.fail:
                    raise RuntimeError("firestore quota")
                if getattr(fs, "index_failure", False) and self.f:
                    class FailedPrecondition(Exception):
                        pass
                    raise FailedPrecondition("The query requires an index.")
                return iter([Snapshot(t, Ref(t)) for t in fs.trades
                             if t.get("_collection", "user_trades") == name and all(
                                 t.get(k) in v if op == "in" else t.get(k) == v
                                 for k, (op, v) in self.f.items())][:self.n])
        return Q()


class FsMod:
    SERVER_TIMESTAMP = "server timestamp"
    ArrayRemove = staticmethod(lambda x: ("remove", x))
    Increment = staticmethod(lambda n: ("inc", n))
    transactional = staticmethod(lambda fn: fn)


def open_signal(sig_id="BTCUSDT_5000000", **over):
    d = {"signal_id": sig_id, "symbol": "BTCUSDT", "side": "LONG", "entry": 100.0, "sl": 99.4, "active_sl": 99.4,
         "tp1": 100.6, "tp2": 101.2, "tp1_hit": False, "global_status": "OPEN", "ttl_seconds": 900,
         "created_at": datetime.datetime.now(UTC)}
    d.update(over)
    return d


class Base(unittest.TestCase):
    def setUp(self):
        self.sb, self.fs = FakeSb(), FakeFs()
        self.store = SignalStore(self.fs, sb=self.sb, fs_mod=FsMod)
        scanner_5m.store = self.store

    def seed(self, doc):
        self.sb.docs[("signals", doc["signal_id"])] = enc(doc)


class TestCodec(unittest.TestCase):
    def test_timestamp_roundtrip(self):
        t = datetime.datetime(2026, 12, 6, 13, 0, tzinfo=UTC)
        self.assertEqual(dec(enc({"a": {"b": t}})), {"a": {"b": t}})


class TestWrites(Base):
    def test_supabase_is_written_before_firestore(self):
        self.store.write_signal("BTCUSDT_5000001", {"signal_id": "BTCUSDT_5000001", "global_status": "OPEN"})
        self.assertIn(("signals", "BTCUSDT_5000001"), self.fs.docs)
        self.assertEqual(self.sb.docs[("signals", "BTCUSDT_5000001")]["fs_pending"], False)

    def test_supabase_failure_raises_and_firestore_untouched(self):
        self.sb.fail_writes = True
        with self.assertRaises(RuntimeError):
            self.store.write_signal("BTCUSDT_5000001", {"global_status": "OPEN"})
        self.assertEqual(self.fs.docs, {})

    def test_firestore_failure_is_not_fatal_and_marks_pending(self):
        self.fs.fail = True
        self.store.write_signal("BTCUSDT_5000001", {"signal_id": "BTCUSDT_5000001", "global_status": "OPEN"})
        self.assertTrue(self.sb.docs[("signals", "BTCUSDT_5000001")]["fs_pending"])
        self.assertTrue(self.store.fs_down)

    def test_missing_trade_index_falls_back_and_closes_legacy_trade(self):
        now = datetime.datetime.now(UTC)
        self.seed(open_signal(global_status="EXPIRED", shadow_final=True, fs_pending=True,
                              exit_price=99.8, actual_outcome_r=-0.333, closed_at=now))
        self.fs.index_failure = True
        self.fs.trades.append({"signal_id": "BTCUSDT_5000000", "status": "ACTIVE"})
        self.assertEqual(self.store.heal(), 1)
        self.assertTrue(self.store.trade_index_unavailable)
        self.assertFalse(self.store.fs_down)
        trade = self.fs.trades[0]
        self.assertEqual(trade["status"], "CLOSED")
        self.assertEqual(trade["close_reason"], "EXPIRED")
        self.assertEqual(trade["closed_at"], now)
        self.assertEqual(trade["_account"]["active_trade_count"], 0)
        self.assertEqual(trade["_account"]["active_signal_ids"], [])
        self.assertFalse(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])
        self.store.mark_pending("BTCUSDT_5000000")
        self.assertEqual(self.store.heal(), 1)
        self.assertEqual(trade["_account"]["active_trade_count"], 0)

    def test_all_legacy_collections_states_and_duplicate_slot(self):
        now = datetime.datetime.now(UTC)
        a = "BTCUSDT_5000000"
        b = "ETHUSDT_5000001"
        account = {"active_signal_ids": [a, b], "active_trade_count": 2}
        self.seed(open_signal(global_status="EXPIRED", shadow_final=True, fs_pending=False,
                              exit_price=99.8, actual_outcome_r=-0.333, closed_at=now))
        self.seed(open_signal(b, symbol="ETHUSDT"))
        self.fs.trades = [
            {"signal_id": a, "status": "ACTIVE", "_account": account},
            {"_id": a, "_collection": "user_signals", "status": "CONFIRMED", "_account": account},
            {"signal_id": b, "status": "OPEN", "_account": account},
        ]
        self.assertEqual(self.store.heal(reconcile_orphans=True), 1)
        self.assertEqual([t["status"] for t in self.fs.trades], ["CLOSED", "CLOSED", "OPEN"])
        self.assertEqual(account["active_signal_ids"], [b])
        self.assertEqual(account["active_trade_count"], 1)

    def test_legacy_document_id_only_closes_on_future_signal(self):
        self.seed(open_signal())
        self.fs.trades = [{"_id": "BTCUSDT_5000000", "_collection": "user_signals", "status": "open"}]
        scanner_5m.manage_open_signals({"BTCUSDT": 99.0})
        self.assertEqual(self.fs.trades[0]["status"], "CLOSED")
        self.assertEqual(self.fs.trades[0]["close_reason"], "SL_HIT")

    def test_terminal_mirror_remains_pending_until_trade_close(self):
        now = datetime.datetime.now(UTC)
        self.store.write_signal("BTCUSDT_5000000", {"global_status": "SL_HIT",
            "shadow_final": True, "exit_price": 99.4, "actual_outcome_r": -1, "closed_at": now})
        self.assertTrue(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])
        self.assertTrue(self.store.close_user_trades("BTCUSDT_5000000", "SL_HIT", 99.4, -1, now))
        self.assertFalse(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])

    def test_bounded_fallback_never_clears_incomplete_inventory(self):
        self.fs.index_failure = True
        self.fs.trades = [{"signal_id": "ETHUSDT_5000001", "status": "CLOSED"} for _ in range(1001)]
        self.seed(open_signal(global_status="EXPIRED", shadow_final=True, fs_pending=True))
        self.assertEqual(self.store.heal(), 0)
        self.assertTrue(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])
        self.assertFalse(self.store.fs_down)

    def test_explicit_orphan_repair(self):
        now = datetime.datetime.now(UTC)
        self.seed(open_signal(global_status="EXPIRED", shadow_final=True, fs_pending=False,
                              exit_price=99.8, actual_outcome_r=-0.333, closed_at=now))
        self.fs.trades.append({"signal_id": "BTCUSDT_5000000", "status": "ACTIVE"})
        self.assertEqual(self.store.heal(reconcile_orphans=True), 1)
        self.assertEqual(self.fs.trades[0]["status"], "CLOSED")

    def test_no_mirror_configured_means_supabase_only(self):
        s = SignalStore(None, sb=self.sb)
        s.write_signal("BTCUSDT_5000001", {"global_status": "OPEN"})
        self.assertNotIn("fs_pending", self.sb.docs[("signals", "BTCUSDT_5000001")])
        self.assertFalse(s.close_user_trades("BTCUSDT_5000001", "SL_HIT", 1, -1, None))

    def test_heal_repairs_mirror_and_clears_flag(self):
        self.fs.fail = True
        self.store.write_signal("BTCUSDT_5000001", {"signal_id": "BTCUSDT_5000001", "global_status": "SL_HIT", "shadow_final": True})
        self.fs.fail = False
        self.store.fs_down = False                          # next tick = fresh store
        self.assertEqual(self.store.heal(), 1)
        self.assertEqual(self.fs.docs[("signals", "BTCUSDT_5000001")]["global_status"], "SL_HIT")
        self.assertNotIn("fs_pending", self.fs.docs[("signals", "BTCUSDT_5000001")])
        self.assertFalse(self.sb.docs[("signals", "BTCUSDT_5000001")]["fs_pending"])


class TestOpenSignals(Base):
    def test_only_own_open_signals_are_managed(self):
        self.seed(open_signal("BTCUSDT_5000000"))
        self.seed(open_signal("S27_NY_OPEN_SWEEP_APTUSDT_1796137200"))        # hourly-strategy id: not ours
        self.seed(open_signal("ETHUSDT_5000001", global_status="SL_HIT"))      # closed
        self.assertEqual([i for i, _ in self.store.open_signals()], ["BTCUSDT_5000000"])


class TestLifecycle(Base):
    def test_stop_loss_closes_in_supabase_then_mirrors_and_closes_user_trades(self):
        self.seed(open_signal())
        self.fs.trades.append({"signal_id": "BTCUSDT_5000000", "status": "ACTIVE"})
        scanner_5m.manage_open_signals({"BTCUSDT": 99.0})
        sb = self.sb.docs[("signals", "BTCUSDT_5000000")]
        self.assertEqual(sb["global_status"], "SL_HIT")
        self.assertTrue(sb["shadow_final"])
        self.assertEqual(self.fs.docs[("signals", "BTCUSDT_5000000")]["global_status"], "SL_HIT")
        self.assertEqual(self.fs.trades[0]["status"], "CLOSED")
        self.assertFalse(sb["fs_pending"])

    def test_short_stop_closes_and_preserves_actual_event_fields(self):
        self.seed(open_signal(side="SHORT", sl=100.6, active_sl=100.6, tp1=99.4, tp2=98.8))
        self.fs.trades.append({"signal_id": "BTCUSDT_5000000", "status": "ACTIVE"})
        scanner_5m.manage_open_signals({"BTCUSDT": 102.0})
        trade = self.fs.trades[0]
        self.assertEqual(trade["status"], "CLOSED")
        self.assertEqual(trade["close_reason"], "SL_HIT")
        self.assertEqual(trade["exit_price"], 100.6)
        self.assertEqual(trade["realized_r"], -1.0)
        self.assertIsInstance(trade["closed_at"], datetime.datetime)
        self.assertEqual(trade["_account"]["active_trade_count"], 0)

    def test_tp2_and_realized_r(self):
        self.seed(open_signal())
        scanner_5m.manage_open_signals({"BTCUSDT": 101.5})
        sb = self.sb.docs[("signals", "BTCUSDT_5000000")]
        self.assertEqual(sb["global_status"], "TP2_HIT")
        self.assertAlmostEqual(sb["actual_outcome_r"], 2.0, places=2)

    def test_tp1_moves_stop_to_entry_without_closing(self):
        self.seed(open_signal())
        scanner_5m.manage_open_signals({"BTCUSDT": 100.7})
        sb = self.sb.docs[("signals", "BTCUSDT_5000000")]
        self.assertEqual(sb["global_status"], "OPEN")
        self.assertTrue(sb["tp1_hit"])
        self.assertEqual(sb["active_sl"], 100.0)

    def test_firestore_outage_still_closes_in_supabase_and_heals_next_tick(self):
        self.seed(open_signal())
        self.fs.trades.append({"signal_id": "BTCUSDT_5000000", "status": "ACTIVE"})
        self.fs.fail = True
        scanner_5m.manage_open_signals({"BTCUSDT": 99.0})
        self.assertEqual(self.sb.docs[("signals", "BTCUSDT_5000000")]["global_status"], "SL_HIT")
        self.assertTrue(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])
        self.assertEqual(self.fs.trades[0]["status"], "ACTIVE")
        # Firestore recovers; a new tick (new store) repairs both the signal doc and the users' trades.
        self.fs.fail = False
        scanner_5m.store = self.store = SignalStore(self.fs, sb=self.sb, fs_mod=FsMod)
        scanner_5m.manage_open_signals({})
        self.assertEqual(self.fs.docs[("signals", "BTCUSDT_5000000")]["global_status"], "SL_HIT")
        self.assertEqual(self.fs.trades[0]["status"], "CLOSED")
        self.assertFalse(self.sb.docs[("signals", "BTCUSDT_5000000")]["fs_pending"])

    def test_supabase_outage_aborts_the_tick(self):
        self.seed(open_signal())
        self.sb.fail_writes = True
        with self.assertRaises(RuntimeError):
            scanner_5m.manage_open_signals({"BTCUSDT": 99.0})
        self.assertEqual(self.fs.docs, {})


class TestScannerDiagnostics(Base):
    NOW = 1800000120000

    def candles(self, taker=80.0, last_volume=100.0):
        latest = (self.NOW // 300000 - 1) * 300000
        rows = []
        for i in range(24):
            ts = latest - (23-i)*300000
            vol = last_volume if i == 23 else 10.0
            buy = taker if i == 23 else 5.0
            close = 98 + i*0.1
            rows.append([ts,close-0.08,close+0.03,close-0.10,close,vol,ts+299999,0,0,buy])
        return rows

    def run_scan(self, rows, publish=False, http=200):
        response = Mock(status_code=http)
        response.json.return_value = rows
        params = {**scanner_5m.DEFAULT_PARAMS, "symbols": ["BTCUSDT"]}
        with patch.object(scanner_5m.requests, "get", return_value=response), \
             patch.object(scanner_5m, "entry_quote", return_value=float(rows[-1][4]) if rows else None), \
             patch.object(scanner_5m.time, "time", return_value=self.NOW/1000), \
             patch.object(scanner_5m, "push_fcm_signal") as fcm, \
             patch.object(scanner_5m, "send_telegram") as telegram:
            result = scanner_5m.scan_5m_signals(params, publish=publish, now_ms=self.NOW)
        return result, fcm.call_count, telegram.call_count

    def test_qualified_diagnostic_never_publishes(self):
        result, fcm, telegram = self.run_scan(self.candles())
        self.assertEqual(result["scanned"], 1)
        self.assertEqual(result["qualified"], 1)
        self.assertEqual(result["signal_writes"], 0)
        self.assertEqual(self.sb.docs, {})
        self.assertEqual((fcm, telegram), (0, 0))

    def test_live_publishes_and_reads_back_once(self):
        result, fcm, telegram = self.run_scan(self.candles(), publish=True)
        self.assertEqual(result["verified_writes"], 1)
        self.assertEqual((fcm, telegram), (1, 1))
        doc = self.sb.docs[("signals", "BTCUSDT_"+str(self.NOW//300000))]
        self.assertEqual(doc["exchange"], "BINANCE")
        self.assertEqual(doc["timeframe"], "5m")
        self.assertEqual(doc["global_status"], "OPEN")
        self.assertIn("expires_at", doc)
        result, fcm, telegram = self.run_scan(self.candles(), publish=True)
        self.assertEqual(result["duplicate"], 1)
        self.assertEqual((fcm, telegram), (0, 0))

    def test_stale_gap_and_bad_taker_rejected(self):
        rows = self.candles()
        self.assertEqual(self.run_scan(rows[:-1])[0]["invalid_or_stale"], 1)
        rows[7][0] += 1
        self.assertEqual(self.run_scan(rows)[0]["invalid_or_stale"], 1)
        self.assertEqual(self.run_scan(self.candles(taker=101))[0]["invalid_or_stale"], 1)

    def test_neutral_ratio_and_low_volume(self):
        self.assertEqual(self.run_scan(self.candles(taker=50))[0]["rejected_taker_ratio"], 1)
        self.assertEqual(self.run_scan(self.candles(taker=5,last_volume=10))[0]["rejected_volume"], 1)

    def test_http_failure_counted(self):
        self.assertEqual(self.run_scan([], http=451)[0]["request_failed"], 1)

    def test_current_unclosed_candle_ignored(self):
        rows = self.candles()
        ts = rows[-1][0]+300000
        rows.append([ts,100,101,99,100,1000,ts+299999,0,0,1000])
        self.assertEqual(self.run_scan(rows)[0]["qualified"], 1)

    def test_push_deadline_uses_server_timestamp_and_remaining_delivery_ttl(self):
        created=datetime.datetime.fromtimestamp((self.NOW-120000)/1000, UTC)
        expires=datetime.datetime.fromtimestamp((self.NOW+780000)/1000, UTC)
        d={"symbol":"BTCUSDT","side":"LONG","entry":100,"sl":99,"tp1":101,"tp2":102,
           "created_at":created,"expires_at":expires,"ttl_seconds":900}
        with patch.object(scanner_5m.time,"time",return_value=self.NOW/1000):
            data=scanner_5m._signal_push_data("BTCUSDT_1234567",d)
        self.assertEqual(int(data["created_at_ms"]),self.NOW-120000)
        self.assertEqual(int(data["expires_at_ms"]),self.NOW+780000)
        self.assertEqual(scanner_5m._bounded_fcm_ttl(data,self.NOW),780)
        self.assertEqual(scanner_5m._bounded_fcm_ttl(data,self.NOW,max_seconds=30),30)
        self.assertIsNone(scanner_5m._bounded_fcm_ttl(data,self.NOW+779500))
        self.assertIsNone(scanner_5m._bounded_fcm_ttl({},self.NOW))
        with patch.object(scanner_5m.time,"time",return_value=(self.NOW+780000)/1000):
            self.assertIsNone(scanner_5m._signal_push_data("BTCUSDT_1234567",d))

    def test_fcm_message_has_expiry_bounded_ttl(self):
        from types import ModuleType
        firebase=ModuleType("firebase_admin")
        firebase.messaging=Mock()
        response=Mock(status_code=200)
        response.json.return_value={"price":"100"}
        created=datetime.datetime.fromtimestamp((self.NOW-10000)/1000,UTC)
        expires=datetime.datetime.fromtimestamp((self.NOW+890000)/1000,UTC)
        with patch.dict(sys.modules,{"firebase_admin":firebase}), \
             patch.object(scanner_5m.requests,"get",return_value=response), \
             patch.object(scanner_5m.time,"time",return_value=self.NOW/1000):
            scanner_5m.push_fcm_signal("BTCUSDT_1234567","BTCUSDT","LONG",100,99,101,102,900,
                                      created_at=created,expires_at=expires)
            self.assertEqual(firebase.messaging.AndroidConfig.call_args.kwargs["ttl"],890)
            self.assertEqual(firebase.messaging.Message.call_args.kwargs["data"]["expires_at_ms"],str(self.NOW+890000))
            self.assertEqual(firebase.messaging.send.call_count,1)
            scanner_5m.push_fcm_signal("BTCUSDT_1234567","BTCUSDT","LONG",100,99,101,102,900)
            self.assertEqual(firebase.messaging.send.call_count,1)

    def test_explicit_trial_requires_exact_policy_mode_and_bounded_expiry(self):
        now = self.NOW//1000
        trial = {"enabled":True,"policy":scanner_5m.QUALITY_POLICY,
                 "mode":"SIGNAL_ONLY_EXPERIMENTAL","starts_at":now-10,"expires_at":now+60}
        self.assertTrue(scanner_5m.trial_is_active(trial,now))
        for change in ({"enabled":False},{"policy":"old"},{"mode":"VALIDATED"},
                       {"expires_at":now},{"expires_at":now+86401},{"starts_at":now+1}):
            self.assertFalse(scanner_5m.trial_is_active({**trial,**change},now))

    def test_trial_publication_labeled_and_expiry_enforced(self):
        rows=self.candles()
        response=Mock(status_code=200)
        response.json.return_value=rows
        params={**scanner_5m.DEFAULT_PARAMS,"symbols":["BTCUSDT"]}
        with patch.object(scanner_5m.requests,"get",return_value=response), \
             patch.object(scanner_5m,"entry_quote",return_value=rows[-1][4]), \
             patch.object(scanner_5m.time,"time",return_value=self.NOW/1000), \
             patch.object(scanner_5m,"push_fcm_signal") as fcm, \
             patch.object(scanner_5m,"send_telegram") as telegram:
            result=scanner_5m.scan_5m_signals(params,publish=True,now_ms=self.NOW,
                  experimental=True,trial_expires_at=self.NOW//1000)
            self.assertEqual(result["signal_writes"],0)
            result=scanner_5m.scan_5m_signals(params,publish=True,now_ms=self.NOW,
                  experimental=True,trial_expires_at=self.NOW//1000+30)
        self.assertEqual(result["verified_writes"],1)
        doc=self.sb.docs[("signals","BTCUSDT_"+str(self.NOW//300000))]
        self.assertEqual(doc["validation_status"],"UNVALIDATED_TRIAL")
        self.assertEqual(doc["execution_mode"],"SIGNAL_ONLY")
        self.assertTrue(doc["experimental"])
        self.assertEqual(fcm.call_count,1)
        self.assertTrue(fcm.call_args.kwargs["experimental"])
        self.assertIn("EXPERIMENTAL",telegram.call_args.args[0])

    def test_mirror_failure_does_not_notify_unavailable_android_signal(self):
        self.fs.fail = True
        result, fcm, telegram = self.run_scan(self.candles(), publish=True)
        self.assertEqual(result["verified_writes"], 1)
        self.assertEqual(result["notification_ready"], 0)
        self.assertEqual(result["notification_blocked_mirror"], 1)
        self.assertEqual((fcm, telegram), (0, 0))
        self.assertTrue(self.sb.docs[("signals", "BTCUSDT_"+str(self.NOW//300000))]["fs_pending"])

    def test_healthy_mirror_keeps_normal_notification_delivery(self):
        result, fcm, telegram = self.run_scan(self.candles(), publish=True)
        self.assertEqual(result["notification_ready"], 1)
        self.assertEqual(result["notification_blocked_mirror"], 0)
        self.assertEqual((fcm, telegram), (1, 1))

    def test_pending_signal_price_update_not_sent(self):
        self.seed(open_signal(fs_pending=True))
        with patch.object(scanner_5m, "_signal_push_data") as data:
            scanner_5m.push_open_price_updates({"BTCUSDT":100.0})
        data.assert_not_called()

    def test_unconfirmed_flow_does_not_publish(self):
        rows = self.candles()
        rows[-1][1] = rows[-1][4]
        result, fcm, telegram = self.run_scan(rows, publish=True)
        self.assertEqual(result["base_qualified"], 1)
        self.assertEqual(result["rejected_confirmation"], 1)
        self.assertEqual(result["signal_writes"], 0)
        self.assertEqual((fcm, telegram), (0, 0))

    def test_persistent_throttle_even_after_signal_closes(self):
        bucket = self.NOW//300000
        self.assertTrue(scanner_5m.reserve_publication(bucket, "BTCUSDT_"+str(bucket)))
        self.assertFalse(scanner_5m.reserve_publication(bucket+1, "ETHUSDT_"+str(bucket+1)))
        self.assertFalse(scanner_5m.reserve_publication(bucket+5, "ETHUSDT_"+str(bucket+5)))
        self.assertTrue(scanner_5m.reserve_publication(bucket+6, "ETHUSDT_"+str(bucket+6)))

    def test_only_top_candidate_published(self):
        rows = self.candles()
        response = Mock(status_code=200)
        response.json.return_value = rows
        params = {**scanner_5m.DEFAULT_PARAMS, "symbols": ["ETHUSDT", "BTCUSDT"]}
        with patch.object(scanner_5m.requests, "get", return_value=response), \
             patch.object(scanner_5m, "entry_quote", return_value=rows[-1][4]), \
             patch.object(scanner_5m.time, "time", return_value=self.NOW/1000), \
             patch.object(scanner_5m, "push_fcm_signal") as fcm, \
             patch.object(scanner_5m, "send_telegram"):
            result = scanner_5m.scan_5m_signals(params, publish=True, now_ms=self.NOW)
        self.assertEqual(result["qualified"], 2)
        self.assertEqual(result["ranked_out"], 1)
        self.assertEqual(result["verified_writes"], 1)
        self.assertEqual(fcm.call_count, 1)
        self.assertIn(("signals", "BTCUSDT_"+str(self.NOW//300000)), self.sb.docs)

    def test_stale_or_displaced_quote_rejected(self):
        q = Mock(status_code=200)
        with patch.object(scanner_5m.requests, "get", return_value=q), \
             patch.object(scanner_5m.time, "time", return_value=self.NOW/1000):
            q.json.return_value = {"symbol":"BTCUSDT","price":"100","time":self.NOW-31000}
            self.assertIsNone(scanner_5m.entry_quote("BTCUSDT",100,self.NOW))
            q.json.return_value = {"symbol":"BTCUSDT","price":"101","time":self.NOW}
            self.assertIsNone(scanner_5m.entry_quote("BTCUSDT",100,self.NOW))
            q.json.return_value = {"symbol":"BTCUSDT","price":"100.05","time":self.NOW}
            self.assertEqual(scanner_5m.entry_quote("BTCUSDT",100,self.NOW),100.05)

    def test_dynamic_universe_top_50_by_quote_volume(self):
        base = dict(status="TRADING", contractType="PERPETUAL", quoteAsset="USDT",
                    marginAsset="USDT", underlyingType="COIN", onboardDate=0)
        rows = [dict(base, symbol=f"COIN{i}USDT") for i in range(120)]
        rows += [dict(base, symbol="HALTUSDT", status="BREAK"),
                 dict(base, symbol="QUARTERUSDT", contractType="CURRENT_QUARTER"),
                 dict(base, symbol="STOCKUSDT", underlyingType="EQUITY"),
                 dict(base, symbol="NEWUSDT", onboardDate=self.NOW),
                 dict(base, symbol="BAD-IDUSDT")]
        response = Mock(status_code=200)
        response.json.return_value = {"symbols": rows}
        ticker = Mock(status_code=200)
        ticker.json.return_value = [
            {"symbol": f"COIN{i}USDT", "quoteVolume": str(i)}
            for i in range(120)
        ] + [{"symbol": "STOCKUSDT", "quoteVolume": "1000000"}]
        with patch.object(scanner_5m.requests, "get", side_effect=[response, ticker]):
            symbols, audit = scanner_5m.discover_symbols({"COIN3USDT", "COIN119USDT"}, self.NOW)
        self.assertEqual(len(symbols), 50)
        self.assertEqual(symbols, [f"COIN{i}USDT" for i in range(118, 68, -1)])
        self.assertNotIn("COIN119USDT", symbols)
        self.assertNotIn("STOCKUSDT", symbols)
        self.assertEqual(audit["eligible"], 50)
        self.assertEqual(audit["eligible_before_cap"], 118)
        self.assertEqual(audit["excluded_by_top_n"], 68)
        self.assertEqual(audit["excluded_other_market"], 2)
        self.assertEqual(audit["excluded_noncrypto"], 1)
        self.assertEqual(audit["unsupported_identity"], 1)
        self.assertEqual(audit["insufficient_listing_history"], 1)

    def test_missing_invalid_or_duplicate_turnover_fails_closed(self):
        base = dict(status="TRADING", contractType="PERPETUAL", quoteAsset="USDT",
                    marginAsset="USDT", underlyingType="COIN", onboardDate=0)
        metadata = Mock(status_code=200)
        metadata.json.return_value = {"symbols": [dict(base, symbol="BTCUSDT")]}
        for rows in ([], [{"symbol": "BTCUSDT", "quoteVolume": "NaN"}],
                     [{"symbol": "BTCUSDT", "quoteVolume": "-1"}],
                     [{"symbol": "BTCUSDT", "quoteVolume": "1"}]*2):
            ticker = Mock(status_code=200)
            ticker.json.return_value = rows
            with patch.object(scanner_5m.requests, "get", side_effect=[metadata, ticker]):
                with self.assertRaises(RuntimeError):
                    scanner_5m.discover_symbols(set(), self.NOW)

    def test_universe_discovery_error_does_not_fall_back(self):
        response = Mock(status_code=200)
        response.json.return_value = {"symbols": []}
        with patch.object(scanner_5m.requests, "get", return_value=response):
            with self.assertRaises(RuntimeError):
                scanner_5m.discover_symbols(set(), self.NOW)

    def test_promoted_legacy_list_does_not_truncate_dynamic_universe(self):
        with patch.object(scanner_5m.store, "read_params", return_value={"symbols":["BTCUSDT"], "vol_z_min":2.0}), \
             patch.object(scanner_5m, "_load_paused_symbols", return_value={"ETHUSDT"}), \
             patch.object(scanner_5m, "discover_symbols", return_value=(["BTCUSDT","SOLUSDT"], {"eligible":2})) as discover:
            params = scanner_5m.load_promoted_params()
        discover.assert_called_once_with({"ETHUSDT"})
        self.assertEqual(params["symbols"], ["BTCUSDT","SOLUSDT"])
        self.assertEqual(params["vol_z_min"],2.0)

    def test_partial_universe_cannot_publish(self):
        params = {**scanner_5m.DEFAULT_PARAMS, "symbols":["BTCUSDT","ETHUSDT"], "universe_audit":{"eligible":2}}
        results = [("BTCUSDT", ("OK", self.candles())), ("ETHUSDT", ("BUDGET_DEFERRED", None))]
        with patch.object(scanner_5m.store.sb, "read_many", return_value={}, create=True), \
             patch.object(scanner_5m, "fetch_universe_bars", return_value=iter(results)), \
             patch.object(scanner_5m, "entry_quote") as quote:
            stats = scanner_5m.scan_5m_signals(params, publish=True, now_ms=self.NOW)
        self.assertEqual(stats["scanned"],1)
        self.assertEqual(stats["budget_deferred"],1)
        self.assertEqual(stats["signal_writes"],0)
        quote.assert_not_called()

    def test_rate_limit_stops_remaining_requests(self):
        response = Mock(status_code=429)
        with patch.object(scanner_5m.requests,"get",return_value=response), \
             patch.object(scanner_5m,"SCAN_WORKERS",1):
            result = list(scanner_5m.fetch_universe_bars(["BTCUSDT","ETHUSDT"],self.NOW,True))
        self.assertEqual([status for _,(status,_) in result],["RATE_LIMIT_STOP","RATE_LIMIT_STOP"])

    def test_pause_controls_fail_closed(self):
        with patch.object(scanner_5m.sbdocs, "read", side_effect=RuntimeError("offline")):
            with self.assertRaises(RuntimeError):
                scanner_5m._load_paused_symbols()



class TestVenueAdapters(unittest.TestCase):
    def test_inventory_no_fixed_limit_and_exact_market_type(self):
        from scanner_5m_venue_adapters import inventory
        base = dict(active=True, quote="USDT", swap=True, linear=True, settle="USDT")
        rows = {str(i):dict(base,id=f"COIN{i}-USDT-SWAP",symbol=f"COIN{i}/USDT:USDT") for i in range(400)}
        rows["spot"] = dict(base,id="SPOT",symbol="BTC/USDT",swap=False)
        rows["inactive"] = dict(base,id="HALT",symbol="HALT/USDT:USDT",active=False)
        self.assertEqual(len(inventory("OKX",rows)),400)

    def test_exact_flow_fields_and_timestamp_coverage(self):
        from scanner_5m_venue_adapters import flow_rows, features
        latest=1800000000000
        raw=[{"ts":str(latest-(23-i)*300000),"buyVolume":str(i+1),"sellVolume":"1"} for i in range(24)]
        rows=flow_rows("BITGET",{"code":"00000","data":raw})
        self.assertEqual(features(rows,latest)["status"],"SHADOW_INPUT_READY")
        self.assertEqual(features(rows[:-1],latest)["status"],"INCOMPLETE")
        with self.assertRaises(ValueError):
            flow_rows("OKX",{"code":"50000","data":[]})

    def test_closed_candle_confirmation_and_gap_rejection(self):
        from scanner_5m_venue_adapters import closed_prices
        latest=1800000000000
        raw=[[str(latest-(23-i)*300000),"100","102","99","101","10","10","1000","1"] for i in range(24)]
        self.assertEqual(len(closed_prices("OKX",{"code":"0","data":raw} ,latest)),24)
        raw[-1][-1]="0"
        with self.assertRaises(ValueError):
            closed_prices("OKX",{"code":"0","data":raw},latest)

    def test_unsupported_venue_never_queries_directional_proxy(self):
        from scanner_5m_venue_adapters import scan_venue
        with patch("scanner_5m_venue_adapters.discover",return_value={"COIN_USDT":"COIN/USDT:USDT"}), \
             patch("scanner_5m_venue_adapters.evaluate") as evaluate:
            result=scan_venue("GATE",{},1800000000000,{},set())
        self.assertEqual(result["unsupported"],1)
        self.assertEqual(result["scanned"],0)
        evaluate.assert_not_called()



class TestScopedIndexProvisioning(unittest.TestCase):
    def test_existing_ready_index_is_not_recreated(self):
        from scripts.ensure_user_trades_index import ensure_index, FIELDS
        session=Mock()
        session.get.return_value.json.return_value={"indexes":[
            {"queryScope":"COLLECTION_GROUP","fields":FIELDS+[{"fieldPath":"__name__","order":"ASCENDING"}],"state":"READY"}]}
        ensure_index(session)
        session.post.assert_not_called()

    def test_missing_index_creates_only_targeted_configuration(self):
        from scripts.ensure_user_trades_index import ensure_index, FIELDS, BASE
        session=Mock()
        session.get.return_value.json.side_effect=[{"indexes":[]},{"indexes":[
            {"queryScope":"COLLECTION_GROUP","fields":FIELDS,"state":"READY"}]}]
        session.post.return_value.status_code=200
        ensure_index(session)
        session.post.assert_called_once_with(BASE,json={"queryScope":"COLLECTION_GROUP","fields":FIELDS},timeout=20)

    def test_denied_inventory_does_not_change_indexes(self):
        from scripts.ensure_user_trades_index import ensure_index
        session=Mock()
        session.get.return_value.ok=False
        session.get.return_value.status_code=403
        with self.assertRaisesRegex(RuntimeError,"HTTP 403"):
            ensure_index(session)
        session.post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
