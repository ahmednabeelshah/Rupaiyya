import hashlib,json,tempfile,unittest
from pathlib import Path
from research.aqre.engine import digest
from research.aqre.ledger import Ledger
from research.aqre.campaign import develop,holdout,preflight,read_partition
from research.aqre.registry import update_registry,derivative_proposals
from research.aqre.discover import run
from research.aqre.test_engine import bars

def csvfile(path,rows):
    s="ts_ms,open,high,low,close,volume\n"+"\n".join(",".join(map(str,r)) for r in rows)+"\n"
    path.write_text(s)
    return {"sha256":hashlib.sha256(s.encode()).hexdigest(),"rows":len(rows),"start":rows[0][0],"end":rows[-1][0]}
class TestCampaign(unittest.TestCase):
    def test_campaign_actual_development_and_immutable_recovery(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);a=bars();b=bars(100,a[-1][0]+7*3600000)
            dp=d/"dev.csv";hp=d/"hold.csv"
            m={"version":"aqre-campaign-v1","series":"fixture:spot","data_version":"a"*64,"source_commit":"b"*40,"scope":"SYNTHETIC_FIXTURE","step":3600000,"base_bps":10,"stress_bps":20,"dev":csvfile(dp,a),"holdout":csvfile(hp,b)}
            l=Ledger(d/"state.db")
            with self.assertRaises(ValueError):holdout(l,m,dp,hp)
            r=develop(l,m,dp);self.assertEqual(len(r["lock"]["records"]),16);self.assertFalse(r["promotion_authorized"])
            self.assertEqual(develop(l,m,dp),r)
            s=holdout(l,m,dp,hp);self.assertFalse(s["promotion_authorized"])
            print("AQRE_SYNTHETIC_CAMPAIGN",r["status"],s["status"],"trials",len(r["lock"]["records"]))
            self.assertEqual(holdout(l,m,dp,hp),s);l.close()
    def test_overlap_and_tampered_partition(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td);p=d/"a.csv";a=bars(100);info=csvfile(p,a);l=Ledger(d/"s.db")
            l.reserve_interval("spot:x",100,200,"a"*64)
            with self.assertRaises(ValueError):l.reserve_interval("spot:x",150,250,"b"*64)
            l.reserve_interval("spot:x",201,250,"b"*64);l.close()
            p.write_text("tampered")
            with self.assertRaises(ValueError):read_partition(p,info,3600000)
    def test_registry_replay_and_blocked_derivatives(self):
        with tempfile.TemporaryDirectory() as td:
            d=Path(td)
            def fail(url):raise OSError()
            x=run(fail);self.assertEqual(len(derivative_proposals()),8)
            r=update_registry(d,x);self.assertEqual(r["hypotheses"],24)
            self.assertEqual(update_registry(d,x),r)
            with self.assertRaises(ValueError):update_registry(d,{**x,"sources":[{"id":"bad","review_state":"APPROVED"}]})
if __name__=="__main__":unittest.main()
