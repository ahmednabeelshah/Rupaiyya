"""Deterministic, synthetic-only tests. No trading or historical backtests."""
import math
import unittest

from research.bitcoin537.catalogue import FAMILIES, catalogue
from research.bitcoin537.engine import (
    Bar, TF, normalize, ema, rsi, pivots, risk_state,
    evaluate, usdt_div, crt, price_pattern, signal,
)
from research.bitcoin537.bridge import shadow_review


def kline(t,o,h,l,c,v=100.,taker=50.):
    return [t,str(o),str(h),str(l),str(c),str(v),t+TF["5m"]-1,
            "0",0,str(taker),"0","0"]


def bars(tf,n=24,start=0):
    step=TF[tf]
    return [Bar(start+i*step,100.,101.,99.,100.,100.,50.) for i in range(n)]


class ResearchIntegrityTests(unittest.TestCase):
    def test_complete_catalogue_never_validated(self):
        self.assertEqual(len(FAMILIES),27)
        self.assertEqual(len({x.id for x in FAMILIES}),27)
        self.assertTrue(all(not x["production_enabled"] and not x["paper_enabled"]
                            for x in catalogue()))
        self.assertTrue(all(x["evidence"] if "evidence" in x else x["status"] for x in catalogue()))

    def test_accepts_completed_contiguous_binance_5m(self):
        raw=[kline(i*TF["5m"],100,101,99,100) for i in range(24)]
        self.assertEqual(len(normalize(raw,"5m",24*TF["5m"])),24)

    def test_rejects_incomplete_and_misaligned(self):
        raw=[kline(i*TF["5m"],100,101,99,100) for i in range(24)]
        with self.assertRaises(ValueError):
            normalize(raw,"5m",24*TF["5m"]-1)
        with self.assertRaises(ValueError):
            normalize(raw[1:3]+raw[4:],"5m",24*TF["5m"])
        with self.assertRaises(ValueError):
            normalize([kline(2,100,101,99,100)],"5m",24*TF["5m"])

    def test_rejects_malformed_and_future(self):
        with self.assertRaises(ValueError):
            normalize([kline(0,100,101,99,math.nan)],"5m",TF["5m"])
        with self.assertRaises(ValueError):
            normalize([kline(0,100,101,102,100)],"5m",TF["5m"])
        with self.assertRaises(ValueError):
            normalize([kline(0,100,101,99,100,100,101)],"5m",TF["5m"])

    def test_wilder_rsi_and_ema_warmup(self):
        self.assertEqual(ema([1,2,3],5),[])
        self.assertEqual(rsi([100]*10),[])
        self.assertEqual(len(rsi([100]*20)),20)

    def test_pivot_right_confirmation_causal(self):
        b=bars("5m",7)
        b[2]=Bar(b[2].t,100.,120.,99.,100.)
        self.assertEqual(pivots(b[:4],"HIGH"),[])
        self.assertEqual(pivots(b[:5],"HIGH"),[2])

    def test_flat_dominance_has_no_artificial_state(self):
        self.assertEqual(set(risk_state(bars("30m",80))),{0})

    def test_dominance_missing_blocks_not_negative_signal(self):
        b=bars("5m",24)
        r=evaluate("SOLUSDT",{"5m":{"SOLUSDT":b}},24*TF["5m"])
        self.assertIn("DOMROT_30M",r["blocked"])
        self.assertIn("USDTD_DIV_30M",r["blocked"])
        self.assertTrue(all(not x["execution_allowed"] for x in r["candidates"]))

    def test_sweep_has_frozen_risk_and_dedupe_identity(self):
        b=bars("5m",24)
        b[-1]=Bar(b[-1].t,100.,101.,98.,100.5,100.,50.)
        out=price_pattern("LIQUIDITY_SWEEP","SOLUSDT",b,"5m")
        self.assertEqual(len(out),1)
        self.assertEqual(out[0]["side"],"LONG")
        self.assertEqual(out[0]["source_tf"],"5m")
        self.assertAlmostEqual(out[0]["tp1"]-out[0]["entry_reference"],
                               out[0]["entry_reference"]-out[0]["original_stop"])
        self.assertEqual(out[0]["signal_key"],
                         price_pattern("LIQUIDITY_SWEEP","SOLUSDT",b,"5m")[0]["signal_key"])

    def test_usdtd_divergence_needs_price_confirmation(self):
        c=bars("30m",10)
        d=bars("30m",10)
        c[-3]=Bar(c[-3].t,99,100,96,97)
        c[-2]=Bar(c[-2].t,97,98,95,96)
        c[-1]=Bar(c[-1].t,95,100,94,99)
        d=[Bar(z.t,5.,5.2,4.8,5.,100,0) for z in d]
        d[-2]=Bar(d[-2].t,5.4,5.6,5.2,5.5)
        d[-1]=Bar(d[-1].t,5.5,5.6,5.2,5.3)
        result=usdt_div("ETHUSDT",c,d)
        self.assertEqual(len(result),1)
        self.assertEqual(result[0]["side"],"LONG")
        c[-1]=Bar(c[-1].t,99,100,94,95)
        self.assertFalse(usdt_div("ETHUSDT",c,d))

    def test_crt_requires_completed_daily_and_valid_targets(self):
        day=TF["1d"];step=TF["5m"]
        d=[Bar(0,100,110,90,105)]
        b=[Bar(day+i*step,105,107,103,105) for i in range(15)]
        b[-1]=Bar(b[-1].t,112,120,107,108)
        out=crt("BTCUSDT",b,d,day+15*step)
        self.assertEqual(len(out),1)
        self.assertEqual(out[0]["side"],"SHORT")
        self.assertAlmostEqual(out[0]["tp1"],100.)
        self.assertAlmostEqual(out[0]["tp2"],90.)
        self.assertEqual(crt("BTCUSDT",b,d,day*3),[])

    def test_missing_multitimeframe_cannot_fake_crt_or_smc(self):
        b=bars("5m",24)
        r=evaluate("BTCUSDT",{"5m":{"BTCUSDT":b}},24*TF["5m"])
        self.assertIn("CRT_DAILY_5M",r["blocked"])
        self.assertIn("SMC_STRICT",r["blocked"])

    def test_all_results_never_executable(self):
        b=bars("5m",24)
        b[-1]=Bar(b[-1].t,100,101,98,100.5)
        r=evaluate("BTCUSDT",{"5m":{"BTCUSDT":b}},24*TF["5m"])
        self.assertFalse(r["live_orders_enabled"])
        self.assertFalse(r["paper_orders_enabled"])
        self.assertTrue(all(not c["execution_allowed"] for c in r["candidates"]))

    def test_no_zone_means_no_zone_signal(self):
        b=bars("5m",24)
        for model in ("SUPPLY_DEMAND_ENGULF","BALANCED_WICK","HAMMER_CONFIRM"):
            self.assertEqual(price_pattern(model,"BTCUSDT",b,"5m"),[])

    def test_no_proxy_for_dominance(self):
        r=evaluate("ETHUSDT",{"30m":{"ETHUSDT":bars("30m",80),
                      "BTCUSDT":bars("30m",80)}},80*TF["30m"])
        self.assertIn("DOMROT_30M",r["blocked"])
        self.assertIn("USDTD_DIV_30M",r["blocked"])

    def test_shadow_adapter_stays_side_effect_free(self):
        raw=[kline(i*TF["5m"],100,101,99,100) for i in range(24)]
        out=shadow_review("SOLUSDT",raw,24*TF["5m"])
        self.assertFalse(out["orders_enabled"])
        self.assertEqual(out["strategy_count"],27)
        self.assertIn("DATA_BLOCKED",out["blocked_domrot"])

    def test_duplicate_or_future_market_series_are_blocked(self):
        b=bars("30m",80)
        bad=b[:10]+b[11:]
        r=evaluate("BTCUSDT",{"30m":{"BTCUSDT":bad,
                    "USDT.D":b}},80*TF["30m"])
        self.assertIn("30m:BTCUSDT",r["feed_errors"])
        self.assertIn("DOMROT_30M",r["blocked"])

    def test_invalid_stop_not_normalized_into_fake_trade(self):
        b=Bar(0,100,101,99,100)
        self.assertIsNone(signal("LIQUIDITY_SWEEP","BTCUSDT","LONG",b,"5m",101,"bad"))
        self.assertIsNone(signal("LIQUIDITY_SWEEP","BTCUSDT","SHORT",b,"5m",99,"bad"))


if __name__=="__main__":
    unittest.main()
