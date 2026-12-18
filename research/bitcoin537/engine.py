"""Causal, pure-Python research approximations for Bitcoin537 patterns.

Inputs are completed OHLCV candles and optionally authentic, licensed
CRYPTOCAP USDT.D/BTC.D bars.  Outputs are research candidates, NEVER orders.
All undetermined provider parameters are explicit experimental defaults.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from .catalogue import BY_ID, catalogue

TF = {"3m": 180_000, "5m": 300_000, "15m": 900_000,
      "30m": 1_800_000, "1h": 3_600_000, "4h": 14_400_000,
      "1d": 86_400_000}
MAX_INPUT_BARS = 5000

@dataclass(frozen=True)
class Bar:
    t: int  # UTC opening milliseconds
    o: float
    h: float
    l: float
    c: float
    v: float = 0.0
    taker: float = 0.0

    @property
    def wick_up(self):
        return self.h - max(self.o, self.c)

    @property
    def wick_down(self):
        return min(self.o, self.c) - self.l


def normalize(raw: Sequence, tf: str, asof_ms: int) -> list[Bar]:
    """Strict chronology: no future/partial/missing bars, no synthetic fills."""
    if tf not in TF or not isinstance(asof_ms, int):
        raise ValueError("invalid timeframe or asof")
    if not isinstance(raw, (list, tuple)) or not raw or len(raw) > MAX_INPUT_BARS:
        raise ValueError("missing or excessive candle history")
    result = []
    step = TF[tf]
    for r in raw:
        if isinstance(r, Bar):
            b = r
        elif isinstance(r, Mapping):
            b = Bar(int(r.get("t", r.get("open_time_ms"))),
                    *[float(r[k]) for k in ("open", "high", "low", "close")],
                    float(r.get("volume", 0)), float(r.get("taker_buy", 0)))
        else:
            if len(r) < 6:
                raise ValueError("invalid kline")
            b = Bar(int(r[0]), *[float(z) for z in r[1:6]],
                    float(r[9]) if len(r) > 9 else 0.0)
        if not all(math.isfinite(x) for x in (b.o,b.h,b.l,b.c,b.v,b.taker)):
            raise ValueError("nonfinite candle")
        if not (0 < b.l <= min(b.o, b.c) <= max(b.o, b.c) <= b.h
                and b.v >= 0 and 0 <= b.taker <= b.v):
            raise ValueError("invalid OHLCV")
        if b.t % step or b.t + step > asof_ms:
            raise ValueError("misaligned or unfinished candle")
        if result and b.t != result[-1].t + step:
            raise ValueError("missing or duplicate candle")
        result.append(b)
    return result


def ema(values: Sequence[float], n: int) -> list[float]:
    if n < 1 or len(values) < n:
        return []
    k = 2.0/(n+1)
    out = [float(values[0])]
    for x in values[1:]:
        out.append(out[-1] + k*(x-out[-1]))
    return out


def rsi(values: Sequence[float], n: int = 14) -> list[float]:
    if len(values) < n + 2:
        return []
    changes = [values[i]-values[i-1] for i in range(1,len(values))]
    g = sum(max(v,0.0) for v in changes[:n])/n
    l = sum(max(-v,0.0) for v in changes[:n])/n
    def val(gain, loss):
        return 100.0 if loss == 0 and gain > 0 else (50.0 if loss == 0 else 100-100/(1+gain/loss))
    out = [math.nan] * n + [val(g,l)]
    for d in changes[n:]:
        g=(g*(n-1)+max(d,0.0))/n
        l=(l*(n-1)+max(-d,0.0))/n
        out.append(val(g,l))
    return out


def atr(bars: Sequence[Bar], n: int = 14) -> float | None:
    if len(bars) < n+1:
        return None
    trs=[]
    for i in range(1,len(bars)):
        a,b=bars[i-1],bars[i]
        trs.append(max(b.h-b.l,abs(b.h-a.c),abs(b.l-a.c)))
    a=sum(trs[:n])/n
    for x in trs[n:]:
        a=(a*(n-1)+x)/n
    return a


def engulf(bars: Sequence[Bar], side: str) -> bool:
    if len(bars)<2:
        return False
    a,b=bars[-2:]
    if side=="LONG":
        return a.c<a.o and b.c>b.o and b.o<=a.c and b.c>=a.o
    return a.c>a.o and b.c<b.o and b.o>=a.c and b.c<=a.o


def pivots(bars: Sequence[Bar], side: str, left: int = 2, right: int = 2) -> list[int]:
    """Only return swing indices whose right-hand confirmation is already closed."""
    if len(bars)<left+right+1:
        return []
    key = (lambda b:b.h) if side=="HIGH" else (lambda b:b.l)
    out=[]
    for i in range(left,len(bars)-right):
        p=key(bars[i])
        other=[key(bars[j]) for j in range(i-left,i+right+1) if j!=i]
        if all((p>x if side=="HIGH" else p<x) for x in other):
            out.append(i)
    return out


def risk_state(d: Sequence[Bar]) -> list[int]:
    """2-left/2-right confirmed dominance pivot, sticky until opposite breach.

    The pivot at index i only becomes usable at index i+2. Do not backdate it.
    """
    state=0
    high=low=None
    out=[]
    for i,b in enumerate(d):
        q=i-2
        if q>=2:
            local=d[q-2:q+3]
            if len(local)==5:
                if all(d[q].h>x.h for j,x in enumerate(local) if j!=2):
                    high=d[q].h
                if all(d[q].l<x.l for j,x in enumerate(local) if j!=2):
                    low=d[q].l
        if high is not None and b.c>high:
            state=-1  # USDT share breaks upward: candidate risk-off
        elif low is not None and b.c<low:
            state=+1
        out.append(state)
    return out


def signal(model: str, sym: str, side: str, bar: Bar, tf: str,
           sl: float, explanation: str, tp: tuple[float,float] | None = None) -> dict | None:
    sign=1 if side=="LONG" else -1
    entry=bar.c
    if not (math.isfinite(sl) and sl>0 and sign*(entry-sl)>0):
        return None
    risk=abs(entry-sl)
    tp1,tp2=tp if tp else (entry+sign*risk,entry+sign*2*risk)
    if not (math.isfinite(tp1) and math.isfinite(tp2) and
            sign*(tp1-entry)>0 and sign*(tp2-tp1)>=0):
        return None
    return {"model_id": model, "source_tf": tf, "symbol": sym, "side": side,
            "signal_close_ms": bar.t+TF[tf], "entry_reference":entry,
            "original_stop":sl,"tp1":tp1,"tp2":tp2,
            "reason":explanation,"evidence_tier":BY_ID[model].evidence,
            "validation_status":"RESEARCH_UNVALIDATED", "execution_allowed":False,
            "signal_key":f"{model}:{sym}:{side}:{bar.t+TF[tf]}"}


def zone_at(zones: Sequence[dict], sym: str, tf: str, asof_ms: int, kind: str) -> dict | None:
    for z in reversed(zones or []):
        if (z.get("symbol")==sym and z.get("timeframe")==tf and z.get("kind")==kind
                and type(z.get("known_at_ms"))==int and z["known_at_ms"]<=asof_ms):
            try:
                lo,hi=float(z["low"]),float(z["high"])
                if math.isfinite(lo) and math.isfinite(hi) and 0<lo<hi:
                    return {"low":lo,"high":hi}
            except (TypeError,ValueError,KeyError):
                pass
    return None


def price_pattern(model: str, sym: str, b: list[Bar], tf: str, zones=()) -> list[dict]:
    out=[]
    if len(b)<5:
        return out
    last=b[-1]
    a=atr(b) or (last.h-last.l)
    old=b[-13:-1]
    if model=="LIQUIDITY_SWEEP" and len(old)>=10:
        lo=min(x.l for x in old);hi=max(x.h for x in old)
        if last.l<lo and last.c>lo and last.c>last.o:
            s=signal(model,sym,"LONG",last,tf,last.l-.1*a,"swept prior low and closed inside")
            if s:out.append(s)
        if last.h>hi and last.c<hi and last.c<last.o:
            s=signal(model,sym,"SHORT",last,tf,last.h+.1*a,"swept prior high and closed inside")
            if s:out.append(s)
    elif model=="INSIDE_BAR_SWEEP":
        mother,inside=b[-3:-1]
        if inside.h<=mother.h and inside.l>=mother.l:
            for side,ok,stop in [
                ("SHORT",last.h>mother.h and last.c<mother.h and last.c<last.o,last.h+.1*a),
                ("LONG",last.l<mother.l and last.c>mother.l and last.c>last.o,last.l-.1*a)]:
                if ok:
                    s=signal(model,sym,side,last,tf,stop,"mother-bar sweep and reclaim")
                    if s:out.append(s)
    elif model in ("SUPPLY_DEMAND_ENGULF","BALANCED_WICK","HAMMER_CONFIRM"):
        support=zone_at(zones,sym,tf,last.t+TF[tf],"DEMAND")
        supply=zone_at(zones,sym,tf,last.t+TF[tf],"SUPPLY")
        prior=b[-2]
        for side,z in (("LONG",support),("SHORT",supply)):
            if z is None or not (prior.l<=z["high"] and prior.h>=z["low"]):
                continue
            if model=="SUPPLY_DEMAND_ENGULF":
                ok=engulf(b,side)
            elif model=="BALANCED_WICK":
                wd=prior.wick_down+prior.wick_up
                ok=(wd>0 and abs(prior.wick_down-prior.wick_up)/wd<=.2 and
                    (last.c>prior.h if side=="LONG" else last.c<prior.l))
            else:
                body=max(abs(prior.c-prior.o),prior.c*.00001)
                ok=(prior.wick_down>=2*body and last.c>prior.h and last.c>last.o) if side=="LONG" else (
                    prior.wick_up>=2*body and last.c<prior.l and last.c<last.o)
            if ok:
                sl=min(z["low"],prior.l,last.l)-.1*a if side=="LONG" else max(z["high"],prior.h,last.h)+.1*a
                s=signal(model,sym,side,last,tf,sl,"zone-linked candle confirmation")
                if s:out.append(s)
    elif model=="ORDER_BLOCK_FVG":
        # Independent FVG retest approximation. No proprietary OB indicator assumed.
        for i in range(max(2,len(b)-15),len(b)-2):
            bullish=b[i].l>b[i-2].h
            bearish=b[i].h<b[i-2].l
            if bullish:
                floor,ceiling=b[i-2].h,b[i].l
                fresh=all(x.l>ceiling for x in b[i+1:-1])
                if fresh and last.l<=ceiling and last.c>ceiling and last.c>last.o:
                    s=signal(model,sym,"LONG",last,tf,min(last.l,floor)-.1*a,"fresh bullish FVG retest")
                    if s:out.append(s)
            if bearish:
                floor,ceiling=b[i].h,b[i-2].l
                fresh=all(x.h<floor for x in b[i+1:-1])
                if fresh and last.h>=floor and last.c<floor and last.c<last.o:
                    s=signal(model,sym,"SHORT",last,tf,max(last.h,ceiling)+.1*a,"fresh bearish FVG retest")
                    if s:out.append(s)
        out=out[-1:]  # one candidate per symbol and last signal bar
    elif model=="VSA_POI" and len(old)>=10:
        for side,kind in (("LONG","DEMAND"),("SHORT","SUPPLY")):
            z=zone_at(zones,sym,tf,last.t+TF[tf],kind)
            if not z: continue
            touched=any(x.l<=z["high"] and x.h>=z["low"] for x in b[-4:-1])
            selling=[x for x in old if x.c<x.o]
            buying=[x for x in old if x.c>x.o]
            candle=max(selling if side=="LONG" else buying,key=lambda x:x.v,default=None)
            ok=candle and touched and (last.c>candle.h if side=="LONG" else last.c<candle.l)
            if ok:
                sl=min(last.l,z["low"])-.1*a if side=="LONG" else max(last.h,z["high"])+.1*a
                s=signal(model,sym,side,last,tf,sl,"VSA highest-volume opposing candle breakout")
                if s:out.append(s)
    elif model in ("EMA_5_10","EMA_10_21"):
        fast,slow=(5,10) if model=="EMA_5_10" else (10,21)
        if len(b)<slow+2:return out
        e1,e2=ema([x.c for x in b],fast),ema([x.c for x in b],slow)
        for side,ok in [
            ("LONG",e1[-2]<=e2[-2] and e1[-1]>e2[-1] and last.c>last.o),
            ("SHORT",e1[-2]>=e2[-2] and e1[-1]<e2[-1] and last.c<last.o)]:
            if ok:
                sl=min(x.l for x in b[-5:])-.1*a if side=="LONG" else max(x.h for x in b[-5:])+.1*a
                s=signal(model,sym,side,last,tf,sl,"unvalidated EMA crossing approximation")
                if s:out.append(s)
    return out


def usdt_div(sym: str, coin: list[Bar], dom: list[Bar]) -> list[dict]:
    if len(coin)<10 or len(dom)<10 or coin[-1].t!=dom[-1].t:
        return []
    c,d=coin[-10:],dom[-10:]
    x,y=c[-3:],c[-9:-3]
    dx,dy=d[-3:],d[-9:-3]
    out=[]
    for side,ok in [
        ("LONG",min(z.l for z in x)<min(z.l for z in y) and
         max(z.h for z in dx)>max(z.h for z in dy) and d[-1].c<d[-1].o and engulf(c,"LONG")),
        ("SHORT",max(z.h for z in x)>max(z.h for z in y) and
         min(z.l for z in dx)<min(z.l for z in dy) and d[-1].c>d[-1].o and engulf(c,"SHORT"))]:
        if ok:
            stop=min(z.l for z in x)*.998 if side=="LONG" else max(z.h for z in x)*1.002
            s=signal("USDTD_DIV_30M",sym,side,c[-1],"30m",stop,"3/6 swing divergence + engulf + dominance candle")
            if s:out.append(s)
    return out


def domrot(sym: str, coin: list[Bar], btc: list[Bar], dom: list[Bar],
           strict: bool = True) -> list[dict]:
    if min(len(coin),len(btc),len(dom))<75:
        return []
    if coin[-1].t!=btc[-1].t or btc[-1].t!=dom[-1].t:
        return []
    n=min(len(coin),len(btc),len(dom))
    coin,btc,dom=coin[-n:],btc[-n:],dom[-n:]
    close=[x.c for x in coin]
    e=ema(close,50)
    r=rsi(close)
    states=risk_state(dom)
    a=atr(coin)
    if not a or not r:return []
    def eligible(i,side):
        state=1 if side=="LONG" else -1
        if states[i]!=state or not math.isfinite(r[i]):return False
        basic=(close[i]>e[i]) if side=="LONG" else (close[i]<e[i])
        if not basic:return False
        if not strict:return True
        rs=(close[i]/close[i-24])/(btc[i].c/btc[i-24].c)-1
        return ((r[i]>50 and rs>0) if side=="LONG" else (r[i]<50 and rs<0))
    out=[]
    for side in ("LONG","SHORT"):
        if eligible(-1,side) and not eligible(-2,side):
            stop=(min(x.l for x in coin[-10:])-.3*a if side=="LONG" else
                  max(x.h for x in coin[-10:])+.3*a)
            s=signal("DOMROT_30M",sym,side,coin[-1],"30m",stop,
                     "sticky confirmed USDT.D state + EMA50"+("+RSI14+RS12" if strict else ""))
            if s:out.append(s)
    return out


def crt(sym: str, five: list[Bar], daily: list[Bar], asof_ms: int) -> list[dict]:
    if len(five)<15 or not daily:
        return []
    ref=daily[-1]
    if not 0<=asof_ms-(ref.t+TF["1d"])<TF["1d"]:
        return []  # refuse stale or today's unfinished reference
    b=five[-1]
    a=atr(five) or (b.h-b.l)
    out=[]
    for side,ok,sl,t1,t2 in [
        ("SHORT",b.h>ref.h and ref.l<b.c<ref.h and b.c<b.o,b.h+.1*a,
         (ref.h+ref.l)/2,ref.l),
        ("LONG",b.l<ref.l and ref.l<b.c<ref.h and b.c>b.o,b.l-.1*a,
         (ref.h+ref.l)/2,ref.h)]:
        if ok:
            s=signal("CRT_DAILY_5M",sym,side,b,"5m",sl,
                     "prior completed daily candle swept and reclaimed; hypothetical CRT",
                     (t1,t2))
            if s:out.append(s)
    return out


def smc(sym: str, five: list[Bar], fifteen: list[Bar], hourly: list[Bar],
        flexible: bool = False) -> list[dict]:
    if len(five)<16 or len(fifteen)<13 or len(hourly)<55:
        return []
    ef,es=ema([x.c for x in hourly],20),ema([x.c for x in hourly],50)
    last=five[-1]
    risk=atr(five) or (last.h-last.l)
    f=fifteen[-1]
    prev=fifteen[-13:-1]
    out=[]
    for side,bias,swept,confirm,stop in [
        ("LONG",ef[-1]>es[-1],f.l<min(x.l for x in prev) and f.c>min(x.l for x in prev),
         engulf(five,"LONG") and last.c>max(x.h for x in five[-6:-1]),min(x.l for x in five[-6:])-.2*risk),
        ("SHORT",ef[-1]<es[-1],f.h>max(x.h for x in prev) and f.c<max(x.h for x in prev),
         engulf(five,"SHORT") and last.c<min(x.l for x in five[-6:-1]),max(x.h for x in five[-6:])+.2*risk)]:
        if bias and swept and (confirm or (flexible and (last.c>five[-2].h if side=="LONG" else last.c<five[-2].l))):
            model="SMC_FLEXIBLE" if flexible else "SMC_STRICT"
            s=signal(model,sym,side,last,"5m",stop,"1h EMA bias, 15m sweep, closed 5m confirmation")
            if s:out.append(s)
    return out


def oscillator_div(model: str,sym: str,b: list[Bar],tf: str) -> list[dict]:
    if len(b)<65:return []
    close=[x.c for x in b]
    if model=="RSI_DIVERGENCE":
        osc=rsi(close)
    elif model=="STOCHRSI_DIVERGENCE":
        base=rsi(close)
        osc=[math.nan]*len(base)
        for i in range(28,len(base)):
            span=base[i-13:i+1]
            lo,hi=min(span),max(span)
            osc[i]=50.0 if hi==lo else 100*(base[i]-lo)/(hi-lo)
    else:
        e12,e26=ema(close,12),ema(close,26)
        line=[a-z for a,z in zip(e12,e26)]
        sig=ema(line,9)
        osc=[a-z for a,z in zip(line,sig)]
    out=[]
    for side,kind in [("LONG","LOW"),("SHORT","HIGH")]:
        pp=pivots(b,kind)
        if len(pp)<2 or pp[-1]<len(b)-12:
            continue
        i,j=pp[-2:]
        if not all(math.isfinite(osc[k]) for k in (i,j)):
            continue
        valid=(b[j].l<b[i].l and osc[j]>osc[i]) if side=="LONG" else (
            b[j].h>b[i].h and osc[j]<osc[i])
        if valid and engulf(b,side):
            a=atr(b) or (b[-1].h-b[-1].l)
            stop=min(x.l for x in b[-8:])-.1*a if side=="LONG" else max(x.h for x in b[-8:])+.1*a
            s=signal(model,sym,side,b[-1],tf,stop,"confirmed price/oscillator pivots plus engulf")
            if s:out.append(s)
    return out


def relative_strength(sym: str, coin: list[Bar], btc: list[Bar]) -> list[dict]:
    if min(len(coin),len(btc))<30 or coin[-1].t!=btc[-1].t:
        return []
    rs=(coin[-1].c/coin[-25].c)/(btc[-1].c/btc[-25].c)-1
    prev=(coin[-2].c/coin[-26].c)/(btc[-2].c/btc[-26].c)-1
    vol=sum(x.v for x in coin[-25:-1])/24
    if vol<=0 or coin[-1].v/vol<1.5:return []
    out=[]
    for side,ok in (("LONG",rs>0 and prev<=0),("SHORT",rs<0 and prev>=0)):
        if ok:
            a=atr(coin) or coin[-1].c*.01
            stop=(min(x.l for x in coin[-10:])-.2*a if side=="LONG"
                  else max(x.h for x in coin[-10:])+.2*a)
            s=signal("RELATIVE_STRENGTH_VOLUME",sym,side,coin[-1],"30m",stop,
                     "24-bar coin/BTC RS transition plus 1.5x prebar volume")
            if s:out.append(s)
    return out


IMPLEMENTED = {
    "DOMROT_30M","USDTD_DIV_30M","CRT_DAILY_5M",
    "SMC_STRICT","SMC_FLEXIBLE","ORDER_BLOCK_FVG","LIQUIDITY_SWEEP",
    "SUPPLY_DEMAND_ENGULF","VSA_POI","BALANCED_WICK","HAMMER_CONFIRM",
    "RSI_DIVERGENCE","STOCHRSI_DIVERGENCE","MACD_DIVERGENCE",
    "EMA_5_10","EMA_10_21","INSIDE_BAR_SWEEP",
    "RELATIVE_STRENGTH_VOLUME",
}


def evaluate(symbol: str, feeds: Mapping[str, Mapping[str, Sequence]],
             asof_ms: int, zones: Sequence[dict] = (),
             provenance: Mapping[str, dict] | None = None) -> dict:
    """Evaluate all 27 catalogued families. Unavailable data blocks models.

    feeds = {"5m": {"BTCUSDT": [Binance klines], ...},
             "30m": {"USDT.D": [licensed market-cap dominance bars], ...},
             "1d": {...}}
    This function has no persistence, API calls, notifications or trading actions.
    """
    if not isinstance(symbol,str) or not symbol.endswith("USDT"):
        raise ValueError("native USDT-perpetual symbol required")
    cache={}
    errors={}
    for tf,market in feeds.items():
        if tf not in TF or not isinstance(market,Mapping):
            raise ValueError("invalid feed bundle")
        for name,raw in market.items():
            try:
                cache[(tf,name)]=normalize(raw,tf,asof_ms)
            except (ValueError,TypeError,KeyError) as exc:
                errors[f"{tf}:{name}"]=str(exc)
    # Dominance is market-cap share, NOT exchange price, turnover share or an
    # equal-weight inverse basket.  Require an explicit authorized source and
    # as-of publication timestamp; otherwise fail closed.
    for name in ("USDT.D", "BTC.D"):
        key=("30m",name)
        if key not in cache:
            continue
        p=(provenance or {}).get(name, {})
        last_close=cache[key][-1].t+TF["30m"]
        if (p.get("source") not in (f"CRYPTOCAP:{name}", "LICENSED_MARKET_CAP_DOMINANCE")
                or p.get("authorized") is not True
                or type(p.get("last_available_ms")) is not int
                or not last_close<=p["last_available_ms"]<=asof_ms):
            del cache[key]
            errors[f"30m:{name}"]="DOMINANCE_PROVENANCE_OR_AVAILABILITY_UNVERIFIED"
    def get(tf,name,min_len):
        b=cache.get((tf,name),[])
        if len(b)<min_len:
            raise ValueError(f"need {min_len} closed {tf} {name} bars")
        # A model uses the latest fully finalized source interval, never stale data.
        if asof_ms-(b[-1].t+TF[tf])>=TF[tf]:
            raise ValueError(f"stale {tf} {name}")
        return b
    outputs=[]
    blocked={}
    for family in catalogue():
        model=family["id"]
        if model not in IMPLEMENTED:
            blocked[model]="UNDISCLOSED_OR_NONDETERMINISTIC_PROPRIETARY_RULE"
            continue
        try:
            if model=="DOMROT_30M":
                c=get("30m",symbol,75);d=get("30m","USDT.D",75);btc=get("30m","BTCUSDT",75)
                outputs+=domrot(symbol,c,btc,d)
            elif model=="USDTD_DIV_30M":
                outputs+=usdt_div(symbol,get("30m",symbol,10),get("30m","USDT.D",10))
            elif model=="CRT_DAILY_5M":
                outputs+=crt(symbol,get("5m",symbol,15),get("1d",symbol,1),asof_ms)
            elif model in ("SMC_STRICT","SMC_FLEXIBLE"):
                outputs+=smc(symbol,get("5m",symbol,16),get("15m",symbol,13),
                             get("1h",symbol,55),model=="SMC_FLEXIBLE")
            elif model=="RELATIVE_STRENGTH_VOLUME":
                outputs+=relative_strength(symbol,get("30m",symbol,30),get("30m","BTCUSDT",30))
            elif model in ("RSI_DIVERGENCE","STOCHRSI_DIVERGENCE","MACD_DIVERGENCE"):
                tf=family["timeframe"]
                outputs+=oscillator_div(model,symbol,get(tf,symbol,65),tf)
            else:
                tf=family["timeframe"]
                count=24 if model in ("EMA_10_21","EMA_5_10") else 16
                outputs+=price_pattern(model,symbol,get(tf,symbol,count),tf,zones)
        except (ValueError,TypeError,KeyError,ZeroDivisionError) as exc:
            blocked[model]=f"DATA_BLOCKED: {exc}"
    return {"symbol":symbol,"asof_ms":asof_ms, "candidates":outputs,
            "blocked":blocked, "feed_errors":errors,
            "evaluated_families":len(IMPLEMENTED)-len([k for k in blocked if k in IMPLEMENTED]),
            "catalogued_families":len(BY_ID),
            "live_orders_enabled":False,"paper_orders_enabled":False}
