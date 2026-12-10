"""Scheduled institutional paper worker. Uses existing scanner & Supabase adapters.
No live execution path. Run without --commit for read-only preview.
"""
import argparse
import json
import time
import institutional_paper as engine
import scanner_1h
import sbdocs
from paper_trade_simulator import PaperStore

BOOK="rupaiyya_institutional_paper_book"
RPC="rpc/rupaiyya_commit_institutional_paper"
PUBLIC_PATHS=frozenset(("/fapi/v1/time","/fapi/v1/ticker/bookTicker","/fapi/v1/premiumIndex","/fapi/v1/fundingRate"))

def market(path, **params):
    if path not in PUBLIC_PATHS:
        raise ValueError("public market data only")
    return scanner_1h.binance(path, **params)

def keyed(rows):
    if not isinstance(rows,list):
        raise ValueError("expected venue snapshot")
    result={}
    for row in rows:
        sym=row["symbol"]
        if sym in result:
            raise ValueError("duplicate venue symbol")
        result[sym]=row
    return result

def tick(store, commit=False, min_gap_seconds=0):
    if type(min_gap_seconds) is not int or not 0 <= min_gap_seconds <= 300:
        raise ValueError('invalid minimum tick gap')
    rows=store.request(BOOK,{"select":"revision,state","id":"eq.institutional-v1","limit":1})
    if len(rows)>1:
        raise ValueError("multiple books")
    cutoff=int(market("/fapi/v1/time")["serverTime"])
    if not rows:
        state=engine.initial(cutoff)
        revision=-1
        events=[dict(kind="GENESIS",at=cutoff,capital=state["initial"])]
        snapshot=engine.metrics(state)
    else:
        old=rows[0]["state"]; revision=rows[0]["revision"]
        if min_gap_seconds and cutoff-old["last"] < min_gap_seconds*1000:
            if cutoff < old["last"]:
                raise ValueError("exchange clock before committed tick")
            snapshot=engine.metrics(old)
            print(json.dumps({"mode":"PAPER_ONLY","committed":False,"skipped":"MINIMUM_GAP","snapshot":snapshot},allow_nan=False))
            return snapshot
        source=sbdocs.read("app_state","scanner_1h_state")
        if not isinstance(source.get("signals"),dict):
            raise ValueError("scanner state unavailable")
        signals=[a for a in source["signals"].values() if engine.valid_signal(a,cutoff)
                 and a["symbol"] in scanner_1h.SETUPS[a["strategy_id"]]["symbols"]]
        symbols=set(old["positions"])|{a["symbol"] for a in signals}
        settlements={}
        for sym in sorted(old["positions"]):
            if cutoff<=old["last"] or cutoff-old["last"]>engine.MAX_FUNDING_GAP:
                raise ValueError("invalid funding window; operator reconciliation required")
            raw=market("/fapi/v1/fundingRate",symbol=sym,startTime=old["last"]+1,endTime=cutoff,limit=1000)
            if not isinstance(raw,list) or len(raw)>=1000:
                raise ValueError("funding history incomplete")
            if any(x["symbol"]!=sym for x in raw):
                raise ValueError("funding symbol mismatch")
            settlements[sym]=sorted((dict(at=int(x["fundingTime"]),rate=float(x["fundingRate"]),mark=float(x["markPrice"])) for x in raw),key=lambda f:f["at"])
        quotes={}
        if symbols:
            premium=keyed(market("/fapi/v1/premiumIndex"))
            books=keyed(market("/fapi/v1/ticker/bookTicker"))
            for sym in symbols:
                if sym not in books or sym not in premium:
                    continue
                b,p=books[sym],premium[sym]
                nxt=int(p["nextFundingTime"])
                if abs(int(p["time"])-int(b["time"]))>engine.MAX_AGE:
                    continue
                quotes[sym]=dict(bid=float(b["bidPrice"]),ask=float(b["askPrice"]),bid_qty=float(b["bidQty"]),ask_qty=float(b["askQty"]),at=int(b["time"]),next_funding_at=nxt)
        now=int(market("/fapi/v1/time")["serverTime"])
        # A settlement could post after cutoff. Do not advance over a known
        # settlement boundary not included in the historical query.
        if any(p["next_funding_at"]<=now and p["next_funding_at"]>cutoff for p in old["positions"].values()):
            raise ValueError("funding boundary crossed during polling")
        state,events,snapshot=engine.step(old,signals,quotes,settlements,now)
    snapshot["positions_detail"]=[{"symbol":sym,**{k:p[k] for k in ("strategy","side","qty","entry","mark","stop","tp1","tp2","opened","expires")}} for sym,p in sorted(state["positions"].items())]
    if commit:
        result=store.request(RPC,body={"p_revision":revision,"p_state":state,"p_snapshot":snapshot,"p_events":events})
        if result.get("revision")!=revision+1 or result.get("mode")!="PAPER_ONLY":
            raise RuntimeError("unexpected commit acknowledgement")
    print(json.dumps({"mode":"PAPER_ONLY","committed":commit,"events":len(events),"snapshot":snapshot},allow_nan=False))
    return snapshot

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--commit",action="store_true")
    p.add_argument("--min-gap-seconds",type=int,default=0)
    args=p.parse_args()
    tick(PaperStore(),commit=args.commit,min_gap_seconds=args.min_gap_seconds)

if __name__=="__main__":
    main()
