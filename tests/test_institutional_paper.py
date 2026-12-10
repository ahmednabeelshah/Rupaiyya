import unittest
import institutional_paper as e

T=3600000*24*20000
SYM="ETHUSDT"
def sig(strategy="S03_DONCHIAN_30D_1H",symbol=SYM,side="LONG"):
    return dict(signal_id=f"{strategy}_{symbol}_{(T-3600000)//1000}",strategy_id=strategy,
        symbol=symbol,side=side,market_type="FUTURES",data_source="binance_usdm",
        global_status="ACTIVE",eligible=True,created_at=T,bar_open_ms=T-3600000,
        expires_at=T+120*3600000,entry=100,sl=85 if side=="LONG" else 115,
        tp1=115 if side=="LONG" else 85,tp2=145 if side=="LONG" else 55)
def quote(t,price=100,next_at=T+8*3600000):
    return dict(bid=price-.05,ask=price+.05,bid_qty=10000,ask_qty=10000,at=t,next_funding_at=next_at)

class Institutional(unittest.TestCase):
    def open(self,side="LONG",next_at=T+8*3600000):
        a=sig(side=side); s=e.initial(T-1)
        s,ev,_=e.step(s,[a],{SYM:quote(T,next_at=next_at)}, {},T)
        self.assertFalse(s["positions"])
        s,ev,_=e.step(s,[a],{SYM:quote(T+1000,next_at=next_at)}, {},T+1000)
        self.assertEqual([x["kind"] for x in ev],["ENTRY"])
        return s,a
    def test_future_stale_and_same_tick(self):
        s=e.initial(T-1)
        a=sig()
        s,_,_=e.step(s,[a],{SYM:quote(T+1000)}, {},T)
        self.assertFalse(s["positions"])
        s,_,_=e.step(s,[a],{SYM:quote(T)}, {},T+1000)
        self.assertFalse(s["positions"])
        s,_,_=e.step(s,[a],{SYM:quote(T+1001)}, {},T+1001)
        self.assertTrue(s["positions"])
    def test_duplicate_symbol_and_replay(self):
        s,a=self.open()
        b=sig("V04_VR_MOMENTUM_1H")
        s,_,_=e.step(s,[a,b],{SYM:quote(T+2000)},{SYM:[]},T+2000)
        s,events,_=e.step(s,[a,b],{SYM:quote(T+3000)},{SYM:[]},T+3000)
        self.assertEqual(len(s["positions"]),1)
        self.assertIn("REJECTED",[x["kind"] for x in events])
        with self.assertRaises(ValueError): e.step(s,[a],{}, {},T+3000)
    def test_changed_plan(self):
        a=sig(); s=e.initial(T-1)
        s,_,_=e.step(s,[a],{}, {},T)
        a["sl"]=80
        s,ev,_=e.step(s,[a],{SYM:quote(T+1000)}, {},T+1000)
        self.assertFalse(s["positions"])
        self.assertEqual(ev[0]["reason"],"PLAN_CHANGED")
    def test_partial_exit_and_cash_conservation(self):
        s,a=self.open(); p=s["positions"][SYM].copy()
        self.assertGreater(p["entry"],100.05)
        s,ev,_=e.step(s,[],{SYM:quote(T+2000,116)},{SYM:[]},T+2000)
        self.assertAlmostEqual(s["positions"][SYM]["qty"],p["qty"]/2)
        self.assertEqual(ev[0]["reason"],"TP1")
        s,ev,m=e.step(s,[],{SYM:quote(T+3000,99)},{SYM:[]},T+3000)
        self.assertEqual(ev[0]["reason"],"STOP")
        self.assertFalse(s["positions"])
        self.assertAlmostEqual(m["equity"],s["initial"]+s["gross_realized"]-s["fees"]+s["funding"])
        self.assertGreater(s["slippage"],0)
        self.assertEqual(s["closed"],1)
    def test_funding_both_sides_and_missing_settlement(self):
        at=T+2000
        for side,d in [("LONG",-1),("SHORT",1)]:
            s,_=self.open(side,next_at=at)
            q={SYM:quote(at+1)}
            with self.assertRaises(ValueError): e.step(s,[],q,{SYM:[]},at+1)
            qty=s["positions"][SYM]["qty"]
            f={SYM:[dict(at=at,rate=.001,mark=100)]}
            new,ev,_=e.step(s,[],q,f,at+1)
            self.assertAlmostEqual(new["funding"],d*qty*.1)
            self.assertEqual(ev[0]["kind"],"FUNDING")
            with self.assertRaises(ValueError): e.step(new,[],{SYM:quote(at+2)},f,at+2)
    def test_stale_held_position_fails_closed(self):
        s,_=self.open()
        with self.assertRaises(ValueError): e.step(s,[],{SYM:quote(T)}, {SYM:[]},T+40000)
        with self.assertRaises(ValueError): e.step(s,[],{SYM:quote(T+2000)}, {},T+2000)
    def test_risk_and_depth(self):
        s,_=self.open()
        self.assertLessEqual(s["positions"][SYM]["qty"]*s["positions"][SYM]["mark"],s["initial"]*e.MAX_SYMBOL)
        self.assertLessEqual(s["positions"][SYM]["qty"],1000)
        s["day_open"]=s["initial"]*1.1
        s,ev,m=e.step(s,[],{SYM:quote(T+2000)},{SYM:[]},T+2000)
        self.assertTrue(m["daily_halt"])
        self.assertFalse(s["positions"])
        self.assertEqual(ev[0]["reason"],"RISK_HALT")
    def test_unvalidated_or_future_signal(self):
        a=sig(); a["strategy_id"]="composite_shadow_v1"
        self.assertFalse(e.valid_signal(a,T))
        self.assertFalse(e.valid_signal(sig(),T-1))
        self.assertFalse(e.valid_signal(sig(),T+e.SIGNAL_AGE+1))
    def test_automated_worker_skips_recent_tick_without_commit(self):
        from unittest.mock import patch
        import institutional_paper_worker as w
        class Store:
            def __init__(self):
                self.calls=[]
            def request(self,path,*args,**kwargs):
                self.calls.append(path)
                if path != w.BOOK:
                    raise AssertionError("recent tick must not write")
                return [{"revision":4,"state":e.initial(T)}]
        store=Store()
        with patch.object(w,"market",return_value={"serverTime":T+120000}) as m:
            result=w.tick(store,commit=True,min_gap_seconds=240)
        self.assertEqual(result["as_of"],T)
        self.assertEqual(store.calls,[w.BOOK])
        m.assert_called_once_with("/fapi/v1/time")
        with patch.object(w,"market",return_value={"serverTime":T-1}):
            with self.assertRaises(ValueError):
                w.tick(store,commit=True,min_gap_seconds=240)
        with self.assertRaises(ValueError):
            w.tick(store,commit=True,min_gap_seconds=301)

    def test_worker_public_market_only(self):
        import institutional_paper_worker as w
        with self.assertRaises(ValueError): w.market("/fapi/v1/order")

if __name__=="__main__":
    unittest.main()
