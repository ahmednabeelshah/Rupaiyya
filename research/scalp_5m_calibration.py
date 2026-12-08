"""Retrospective, CPU-only calibration pilot. Never writes signals or calls Databricks.
Raw Binance futures archive includes taker buy volume omitted from canonical OHLCV.
Fixed Aug/Sep 2026 train, October validation, November retrospective test.
No funding, latency or independent future validation: never an activation authorization.
"""
import csv
import hashlib
import io
import json
import math
import statistics
import urllib.request
import zipfile

SYMBOLS = "BTC ETH SOL BNB XRP DOGE AVAX LINK ADA SUI".split()
MONTHS = ("2026-08", "2026-09", "2026-10", "2026-11")
GRID = [(z,t) for z in (1.0,1.5,2.0,2.5) for t in (.56,.60)]
STEP = 300000
BASE = "https://data.binance.vision/data/futures/um/monthly/klines"
FEES = (.002,.004)


def fetch(url):
    with urllib.request.urlopen(url, timeout=15) as r:
        data = r.read(25_000_001)
    if len(data)>25_000_000:
        raise ValueError("archive size limit")
    return data


def load(symbol, month):
    url = f"{BASE}/{symbol}USDT/5m/{symbol}USDT-5m-{month}.zip"
    expected = fetch(url+".CHECKSUM").decode().split()[0].lower()
    raw = fetch(url)
    if hashlib.sha256(raw).hexdigest()!=expected:
        raise ValueError("checksum mismatch")
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names = z.infolist()
        if len(names)!=1 or names[0].file_size>25_000_000:
            raise ValueError("unexpected archive")
        with z.open(names[0]) as f:
            rows=[]
            for r in csv.reader(io.TextIOWrapper(f,encoding="utf-8")):
                if not r or not r[0].isdigit():
                    continue
                ts=int(r[0]); o,h,l,c,v,t=map(float,(r[1],r[2],r[3],r[4],r[5],r[9]))
                if ts%STEP or int(r[6])!=ts+STEP-1 or not all(map(math.isfinite,(o,h,l,c,v,t))) or not (0<l<=min(o,c)<=max(o,c)<=h and 0<=t<=v):
                    raise ValueError("invalid candle")
                rows.append((ts,o,h,l,c,v,t))
    if not rows or any(b[0]<=a[0] for a,b in zip(rows,rows[1:])):
        raise ValueError("unordered or empty candles")
    return rows


def features(rows):
    result=[]
    for i in range(23,len(rows)-3):
        window=rows[i-23:i+1]
        # Do not bridge gaps in indicators; never inspect future for entry eligibility.
        if window[-1][0]-window[0][0]!=23*STEP or any(b[0]-a[0]!=STEP for a,b in zip(window,window[1:])):
            continue
        prev=[r[5] for r in window[:-1]]
        v,t=window[-1][5:]
        z=(v-statistics.mean(prev))/(statistics.pstdev(prev) or 1.0)
        result.append((i,z,t/v if v else .5))
    return result


def evaluate(rows, feats, zmin, ratio):
    # One position per market, next open entry, 3 bars max, adverse-first
    # intrabar stop handling. A gap exits at the first observed open.
    trades=[]; next_i=0
    for i,z,t in feats:
        if i<next_i or z<zmin:
            continue
        side=1 if t>=ratio else -1 if t<=1-ratio+1e-12 else 0
        if not side or rows[i+1][0]!=rows[i][0]+STEP:
            continue
        entry=rows[i+1][1]
        stop=entry*(1-side*.006); tp1=entry*(1+side*.006); tp2=entry*(1+side*.012)
        exit_price=rows[i+3][4]; exit_i=i+3
        for j in range(i+1,i+4):
            ts,o,h,l,c,*_=rows[j]
            if ts!=rows[j-1][0]+STEP:
                exit_price=o; exit_i=j; break
            if (o<=stop if side==1 else o>=stop):
                exit_price=o; exit_i=j; break
            if (l<=stop if side==1 else h>=stop):
                exit_price=stop; exit_i=j; break
            if (h>=tp2 if side==1 else l<=tp2):
                exit_price=tp2; exit_i=j; break
            if (h>=tp1 if side==1 else l<=tp1):
                # Conservative ambiguity: if TP1 and breakeven both touched,
                # assume no further gain; otherwise move stop for next bar.
                if (l<=entry if side==1 else h>=entry):
                    exit_price=entry; exit_i=j; break
                stop=entry
        trades.append((side*(exit_price/entry-1),exit_price/entry))
        next_i=exit_i
    return trades


def metrics(trades,fee):
    x=[r-fee*(1+notional) for r,notional in trades]
    pos=sum(v for v in x if v>0); neg=-sum(v for v in x if v<0)
    return {"n":len(x),"net":round(sum(x),8),"pf":round(pos/neg,6) if neg else None}


def main():
    # Treat each month separately: no indicators or open trades cross split boundaries.
    records={k:[[],[],[]] for k in GRID}; unavailable=[]
    for symbol in SYMBOLS:
        for mi,month in enumerate(MONTHS):
            try:
                rows=load(symbol,month)
            except Exception as exc:
                unavailable.append([symbol,month,type(exc).__name__]); continue
            feat=features(rows)
            for k in GRID:
                records[k][max(0,mi-1)].extend(evaluate(rows,feat,*k))
    # Select one common configuration on training only; never select on test.
    eligible=[k for k in GRID if len(records[k][0])>=30]
    winner=max(eligible,key=lambda k: metrics(records[k][0],FEES[0])["net"]) if eligible else None
    baseline=(1.5,.56)
    def report(k):
        return {"volume_z":k[0],"tbr_long":k[1],"tbr_short":round(1-k[1],2),
                "splits":[{"base":metrics(t,FEES[0]),"stress":metrics(t,FEES[1])} for t in records[k]]}
    result={"status":"RETROSPECTIVE_PILOT","loaded":len(SYMBOLS)*len(MONTHS)-len(unavailable),
            "unavailable":unavailable,"baseline":report(baseline),"train_selected":report(winner) if winner else None,
            "deployment_authorized":False,"limitations":["No funding or latency","Not portfolio-weighted","Reused historical period; not independent","Next-open simulation differs from scanner published close","Grid selection exploratory"]}
    print("CALIBRATION_RESULT",json.dumps(result,sort_keys=True,allow_nan=False),flush=True)
    with open("scalp_5m_calibration_result.json","w") as f:
        json.dump(result,f,indent=2,allow_nan=False)
    if unavailable:
        raise SystemExit("Incomplete archive coverage; do not interpret as full pilot")


if __name__=="__main__":
    main()
