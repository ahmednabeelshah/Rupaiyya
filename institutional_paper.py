"""Isolated institutional PAPER book. No orders, exchange keys or real capital.
Pure state transition: observed executable quotes, actual historical funding,
one symbol per book, deterministic decisions, no retrospective signal fills.
"""
import copy
import math

STRATEGIES = {"S03_DONCHIAN_30D_1H": 1.0, "V04_VR_MOMENTUM_1H": 1.0}
MINUTE = 60000
DAY = 86400000
FEE = .0005
BASE_IMPACT = .0002
MAX_AGE = 30000
SIGNAL_AGE = 15 * MINUTE
MAX_POSITIONS = 8
RISK_FRACTION = .005
MAX_GROSS = .8
MAX_SYMBOL = .15
MAX_STRATEGY = .5
MAX_OPEN_RISK = .035
DAY_LOSS = .02
MAX_DRAWDOWN = .10
MAX_SPREAD = .003
MAX_FUNDING_GAP = 7 * DAY

def number(x):
    return type(x) in (int,float) and math.isfinite(x)

def fresh(q, now):
    if not isinstance(q,dict) or not all(number(q.get(k)) for k in ("bid","ask","bid_qty","ask_qty","at")):
        return False
    return 0 < q["bid"] <= q["ask"] and min(q["bid_qty"],q["ask_qty"]) > 0 and 0 <= now-q["at"] <= MAX_AGE

def initial(now, capital=100000.0):
    if not number(capital) or capital <= 0:
        raise ValueError("capital")
    return dict(schema=1,mode="PAPER_ONLY",initial=capital,cash=capital,positions={},seen={},last=now,
                fees=0.,slippage=0.,funding=0.,gross_realized=0.,closed=0,wins=0,positive=0.,negative=0.,
                peak=capital,day=now//DAY,day_open=capital,halted=False,day_halt=False)

def mid(q):
    return (q["bid"]+q["ask"])/2

def fill(q, buy, qty):
    # Model adverse book-side execution plus quantity-sensitive impact.
    # Full exits are simulated even beyond displayed depth; not an L2 fill replay.
    price,depth=(q["ask"],q["ask_qty"]) if buy else (q["bid"],q["bid_qty"])
    impact=min(.025, BASE_IMPACT*(1+qty/depth))
    return price*(1+impact if buy else 1-impact)

def equity(s):
    return s["cash"]+sum(p["side"]*p["qty"]*(p["mark"]-p["entry"]) for p in s["positions"].values())

def metrics(s):
    eq=equity(s)
    gross=sum(p["qty"]*p["mark"] for p in s["positions"].values())
    return dict(mode="PAPER_ONLY",as_of=s["last"],initial_capital=s["initial"],cash=s["cash"],
                equity=eq,net_pnl=eq-s["initial"],return_pct=100*(eq/s["initial"]-1),
                unrealized_pnl=eq-s["cash"],gross_realized_pnl=s["gross_realized"],fees=s["fees"],
                funding_pnl=s["funding"],execution_cost_vs_mid=s["slippage"],gross_exposure=gross,free_collateral=eq-gross,
                drawdown_pct=100*max(0,1-eq/s["peak"]),daily_pnl=eq-s["day_open"],
                positions=len(s["positions"]),closed=s["closed"],wins=s["wins"],
                profit_factor=s["positive"]/s["negative"] if s["negative"] else None,
                halted=s["halted"],daily_halt=s["day_halt"])

def valid_signal(a, now):
    if not isinstance(a,dict) or a.get("strategy_id") not in STRATEGIES or a.get("side") not in ("LONG","SHORT"):
        return False
    if a.get("market_type")!="FUTURES" or a.get("data_source")!="binance_usdm" or a.get("global_status")!="ACTIVE" or a.get("eligible") is not True:
        return False
    if not all(number(a.get(k)) for k in ("created_at","bar_open_ms","expires_at","entry","sl","tp1","tp2")):
        return False
    sym=a.get("symbol","")
    if not isinstance(sym,str) or not sym.isascii() or not sym.isalnum() or not sym.endswith("USDT") or len(sym)>24:
        return False
    if a["created_at"] != a["bar_open_ms"]+3600000 or a["created_at"]%3600000 or not 0<=now-a["created_at"]<=SIGNAL_AGE or not now<a["expires_at"]:
        return False
    if a.get("signal_id")!=f'{a["strategy_id"]}_{sym}_{int(a["bar_open_ms"])//1000}':
        return False
    return (0<a["sl"]<a["entry"]<a["tp1"]<a["tp2"] if a["side"]=="LONG" else 0<a["tp2"]<a["tp1"]<a["entry"]<a["sl"])

def step(old, signals, quotes, funding, now):
    """Funding input per open symbol: complete through now for (last,now],
    with exchange funding timestamp/rate/mark. Missing data halts the tick.
    Quotes collected before now; signal observed at this tick cannot fill until
    a later tick with quote timestamp > observed_at. State commit must use CAS.
    """
    if type(now) is not int or now<=old["last"]:
        raise ValueError("nonmonotonic tick")
    s=copy.deepcopy(old); events=[]
    def event(kind, **kw):
        events.append(dict(kind=kind,at=now,**kw))
    def exit_position(sym,p,q,qty,reason):
        price=fill(q,p["side"]==-1,qty)
        pnl=p["side"]*qty*(price-p["entry"]); fee=qty*price*FEE
        s["cash"]+=pnl-fee; s["gross_realized"]+=pnl; s["fees"]+=fee
        slip=qty*abs(price-mid(q)); s["slippage"]+=slip
        p["net"]+=pnl-fee; p["qty"]-=qty
        event("EXIT",symbol=sym,signal_id=p["signal_id"],strategy=p["strategy"],qty=qty,price=price,fee=fee,execution_cost_vs_mid=slip,gross_pnl=pnl,reason=reason,quote_at=q["at"])
        if p["qty"]<=1e-12:
            s["closed"]+=1; s["wins"]+=int(p["net"]>0)
            s["positive"]+=max(0,p["net"]); s["negative"]+=max(0,-p["net"])
            event("CLOSED",symbol=sym,signal_id=p["signal_id"],net=p["net"])
            del s["positions"][sym]
    # All held symbols must be marked and funding reconciled before trading.
    for sym,p in s["positions"].items():
        q=quotes.get(sym)
        if not fresh(q,now) or q["at"]<=p["quote_at"] or sym not in funding or now-old["last"]>MAX_FUNDING_GAP:
            raise ValueError("missing fresh held quote or funding coverage")
        last=old["last"]
        if not number(q.get("next_funding_at")) or q["next_funding_at"]<=now or (p["next_funding_at"]<=now and not any(f["at"]==p["next_funding_at"] for f in funding[sym])):
            raise ValueError("funding settlement not reconciled")
        for f in funding[sym]:
            at,rate,mark=f["at"],f["rate"],f["mark"]
            if not all(number(x) for x in (at,rate,mark)) or not last<at<=now or mark<=0 or abs(rate)>.1:
                raise ValueError("invalid or duplicate funding")
            last=at
            if at<=p["opened"]:
                continue
            amount=-p["side"]*p["qty"]*mark*rate
            s["cash"]+=amount; s["funding"]+=amount; p["net"]+=amount
            event("FUNDING",symbol=sym,signal_id=p["signal_id"],funding_at=at,rate=rate,mark=mark,amount=amount)
        p["mark"]=mid(q); p["quote_at"]=q["at"]; p["next_funding_at"]=q["next_funding_at"]
    eq=equity(s)
    if s["day"]!=now//DAY:
        # First observed mark of the day; not a reconstructed midnight NAV.
        s["day"]=now//DAY; s["day_open"]=eq; s["day_halt"]=False
    s["peak"]=max(s["peak"],eq)
    s["halted"] |= eq<=s["peak"]*(1-MAX_DRAWDOWN)
    s["day_halt"] |= eq<=s["day_open"]*(1-DAY_LOSS)
    for sym,p in list(s["positions"].items()):
        q=quotes[sym]; px=q["bid"] if p["side"]==1 else q["ask"]; d=p["side"]
        if d*(px-p["stop"])<=0:
            exit_position(sym,p,q,p["qty"],"STOP")
        elif now>=p["expires"]:
            exit_position(sym,p,q,p["qty"],"EXPIRY")
        elif s["halted"] or s["day_halt"]:
            exit_position(sym,p,q,p["qty"],"RISK_HALT")
        elif d*(px-p["tp2"])>=0:
            exit_position(sym,p,q,p["qty"],"TP2")
        elif not p["tp1_hit"] and d*(px-p["tp1"])>=0:
            exit_position(sym,p,q,p["qty"]/2,"TP1")
            if sym in s["positions"]:
                p["tp1_hit"]=True; p["stop"]=p["entry"]
    eq=equity(s); s["peak"]=max(s["peak"],eq)
    s["halted"] |= eq<=s["peak"]*(1-MAX_DRAWDOWN)
    s["day_halt"] |= eq<=s["day_open"]*(1-DAY_LOSS)
    # Only current scanner signals can enter. Keep seen IDs beyond admission window.
    s["seen"]={k:v for k,v in s["seen"].items() if now-v["observed"]<DAY}
    candidates=sorted((a for a in signals if valid_signal(a,now)),key=lambda a:(a["created_at"],a["signal_id"]))
    for a in candidates:
        sid=a["signal_id"]; sym=a["symbol"]
        if sid not in s["seen"]:
            s["seen"][sid]=dict(observed=now,done=False,plan=[a[k] for k in ("side","entry","sl","tp1","tp2","expires_at")])
            event("OBSERVED",signal_id=sid,symbol=sym)
            continue
        seen=s["seen"][sid]
        if seen["done"]:
            continue
        if seen["plan"]!=[a[k] for k in ("side","entry","sl","tp1","tp2","expires_at")]:
            seen["done"]=True
            event("REJECTED",signal_id=sid,symbol=sym,reason="PLAN_CHANGED")
            continue
        q=quotes.get(sym)
        if not fresh(q,now) or q["at"]<=seen["observed"] or not number(q.get("next_funding_at")) or q["next_funding_at"]<=now:
            continue
        seen["done"]=True
        d=1 if a["side"]=="LONG" else -1
        # Do not open an already invalidated or target-crossed plan.
        px=q["ask"] if d==1 else q["bid"]
        if s["halted"] or s["day_halt"] or sym in s["positions"] or len(s["positions"])>=MAX_POSITIONS or (q["ask"]-q["bid"])/mid(q)>MAX_SPREAD or d*(px-a["sl"])<=0 or d*(px-a["tp1"])>=0:
            event("REJECTED",signal_id=sid,symbol=sym,reason="RISK_OR_PRICE")
            continue
        eq=equity(s)
        gross=sum(p["qty"]*p["mark"] for p in s["positions"].values())
        strat=sum(p["qty"]*p["mark"] for p in s["positions"].values() if p["strategy"]==a["strategy_id"])
        risk=sum(p["qty"]*(max(0,p["side"]*(p["mark"]-p["stop"]))+p["mark"]*.003) for p in s["positions"].values())
        depth=q["ask_qty"] if d==1 else q["bid_qty"]
        worst=fill(q,d==1,depth*.1)
        unit_risk=abs(worst-a["sl"])+worst*.003
        budget=min(eq*RISK_FRACTION*STRATEGIES[a["strategy_id"]],eq*MAX_OPEN_RISK-risk)
        qty=min(budget/unit_risk,(eq*MAX_GROSS-gross)/max(worst,mid(q)),eq*MAX_SYMBOL/max(worst,mid(q)),(eq*MAX_STRATEGY-strat)/max(worst,mid(q)),depth*.1)
        if qty<=0 or qty*px<10:
            event("REJECTED",signal_id=sid,symbol=sym,reason="CAPACITY")
            continue
        price=fill(q,d==1,qty)
        if d*(price-a["tp1"])>=0:
            event("REJECTED",signal_id=sid,symbol=sym,reason="IMPACT")
            continue
        fee=qty*price*FEE; s["cash"]-=fee; s["fees"]+=fee
        slip=qty*abs(price-mid(q)); s["slippage"]+=slip
        s["positions"][sym]=dict(signal_id=sid,strategy=a["strategy_id"],side=d,qty=qty,entry=price,mark=mid(q),stop=a["sl"],tp1=a["tp1"],tp2=a["tp2"],tp1_hit=False,expires=a["expires_at"],opened=now,quote_at=q["at"],next_funding_at=q["next_funding_at"],net=-fee)
        event("ENTRY",symbol=sym,signal_id=sid,strategy=a["strategy_id"],qty=qty,price=price,fee=fee,execution_cost_vs_mid=slip,quote_at=q["at"])
    eq=equity(s)
    s["peak"]=max(s["peak"],eq)
    s["halted"] |= eq<=s["peak"]*(1-MAX_DRAWDOWN)
    s["day_halt"] |= eq<=s["day_open"]*(1-DAY_LOSS)
    s["last"]=now
    return s,events,metrics(s)
