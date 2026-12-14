import json, tempfile, unittest
from pathlib import Path
from research.aqre.engine import *
from research.aqre.ledger import Ledger
from research.aqre.discover import parse,run

def bars(n=1200,start=0,step=3600000):
    # deterministic synthetic prices only, not market evidence
    r=[]
    for i in range(n):
        c=100*(1.001**i)*(1+.003*math.sin(i*.4))
        r.append((start+i*step,c*.999,c*1.0001,c*.998,c,100+(i%5)*20))
    return r
class TestAQRE(unittest.TestCase):
    def test_stable_ids_and_all_trials(self):
        h=hypotheses();self.assertEqual(len(h),16);self.assertEqual(len({s["id"] for s in h}),16)
        r=walk_forward(bars(),3600000,10,20)
        self.assertEqual(r["trials"],16);self.assertEqual(len(r["records"]),16)
        self.assertFalse(r["promotion_authorized"])
    def test_gap_duplicate_bad_price(self):
        a=bars(100)
        for b in (a[:30]+a[31:], a[:30]+[a[29]]+a[30:],a[:30]+[(a[30][0],1,2,3,4,0)]+a[31:]):
            with self.assertRaises(ValueError):validate(b,3600000)
    def test_future_perturbation_not_feature(self):
        a=bars(100);b=list(a);t,o,h,l,c,v=b[-1];b[-1]=(t,2*o,2*h,2*l,2*c,v)
        self.assertEqual(features(a,3600000,[12])[12][:-1],features(b,3600000,[12])[12][:-1])
    def test_next_open_and_costs(self):
        a=bars(100);f=features(a,3600000,[12,24]);s=hypotheses()[0]
        b=trades(a,f,s,0,100,10);c=trades(a,f,s,0,100,20)
        self.assertTrue(b)
        for x,y in zip(b,c):self.assertEqual(x[0],y[0]);self.assertAlmostEqual(x[1]-y[1],.001)
        for x in b:self.assertLess(x[0],a[-1][0]+3600000)
    def test_holdout_embargo_and_tamper(self):
        a=bars();lock=walk_forward(a,3600000,10,20)
        with self.assertRaises(ValueError):evaluate_holdout(lock,a,bars(100,a[-1][0]+3600000))
        r=evaluate_holdout(lock,a,bars(100,a[-1][0]+7*3600000))
        self.assertFalse(r["promotion_authorized"])
        with self.assertRaises(ValueError):evaluate_holdout({**lock,"trials":1},a,bars(100,a[-1][0]+7*3600000))
    def test_inference_small_and_correction(self):
        self.assertIsNone(block_test([(0,.1)],86400000,16)["p"])
        r=block_test([(i*86400000,.001) for i in range(40)],86400000,16)
        self.assertEqual(r["adjusted_p"],min(1,r["p"]*16))
    def test_durable_ledger_and_holdout_once(self):
        with tempfile.TemporaryDirectory() as d:
            path=Path(d)/"state.db";l=Ledger(path);l.put("trial","x",{"score":0});l.reserve_holdout("a"*64,"b"*64);l.close()
            l=Ledger(path);l.put("trial","x",{"score":0})
            with self.assertRaises(ValueError):l.put("trial","x",{"score":1})
            with self.assertRaises(ValueError):l.reserve_holdout("a"*64,"c"*64)
            l.close()
    def test_metadata_untrusted(self):
        x={"message":{"items":[{"DOI":"10.1234/test","title":["Momentum"],"abstract":"PRIVATE TEXT","license":[{"URL":"https://license.example"}]}]}}
        r=parse("crossref",json.dumps(x).encode())[0]
        self.assertEqual(r["review_state"],"REVIEW_REQUIRED");self.assertNotIn("abstract",r);self.assertEqual(r["url"],"https://doi.org/10.1234/test")
        with self.assertRaises(ValueError):parse("arxiv",b"<!DOCTYPE evil><x/>")
    def test_fetch_failure_no_retry(self):
        calls=[]
        def fail(url):calls.append(url);raise OSError()
        r=run(fail);self.assertEqual(len(calls),3);self.assertEqual(len(r["sources"]),0)
        self.assertFalse(r["promotion_authorized"])
if __name__=="__main__":unittest.main()
