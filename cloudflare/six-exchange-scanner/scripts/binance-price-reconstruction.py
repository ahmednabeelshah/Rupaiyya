"""Bounded offline Binance public archive research, no live API calls."""
import csv, hashlib, io, json, math, statistics, sys, urllib.request, zipfile
from datetime import datetime, timezone
DAY="2025-01-15"
SYMBOLS=("BTCUSDT","LINKUSDT")
HOST="https://data.binance.vision/"
LIMIT=64*1024*1024
STEP=300000
PERIODS=(5,10,15)
class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        raise ValueError("redirect refused")
def get(path,limit):
    with urllib.request.build_opener(NoRedirect()).open(HOST+path,timeout=25) as r:
        data=r.read(limit+1)
    if len(data)>limit: raise ValueError("archive size cap")
    return data
def archive(symbol,kind):
    path=(f"data/futures/um/daily/aggTrades/{symbol}/{symbol}-aggTrades-{DAY}.zip" if kind=="aggTrades" else f"data/futures/um/daily/klines/{symbol}/5m/{symbol}-5m-{DAY}.zip")
    checksum=get(path+".CHECKSUM",1024).decode().split()[0]
    blob=get(path,LIMIT)
    digest=hashlib.sha256(blob).hexdigest()
    if digest!=checksum: raise ValueError("archive checksum mismatch")
    z=zipfile.ZipFile(io.BytesIO(blob))
    entries=z.infolist()
    if len(entries)!=1 or entries[0].file_size>512*1024*1024: raise ValueError("archive content cap")
    return z,entries[0],digest,len(blob)
def sampled(trades,start,seconds):
    """As-of last trade within bucket; sample immediately before each subinterval end."""
    out=[]; j=0; last=None
    for t in range(start+seconds*1000-1,start+STEP,seconds*1000):
        while j<len(trades) and trades[j][0]<=t:
            last=trades[j][1];j+=1
        if last is None: return None
        out.append(last)
    return (out[0],max(out),min(out),out[-1])
def candle(prices): return (prices[0],max(prices),min(prices),prices[-1])
def metrics(records):
    if not records: return {"matched_buckets":0}
    errs=[[abs(a[i]-b[i])/b[i]*10000 for a,b in records] for i in range(4)]
    def sign(c):return (c[3]>c[0])-(c[3]<c[0])
    def pct(i):return 100*sum(a[i]==b[i] for a,b in records)/len(records)
    return {"matched_buckets":len(records),"all_ohlc_exact_pct":100*sum(a==b for a,b in records)/len(records),"exact_high_pct":pct(1),"exact_low_pct":pct(2),"direction_match_pct":100*sum(sign(a)==sign(b) for a,b in records)/len(records),"mean_absolute_bps":dict(zip(("open","high","low","close"),map(statistics.mean,errs))),"p95_absolute_bps":dict(zip(("open","high","low","close"),(sorted(e)[math.ceil(.95*len(e))-1] for e in errs)))}
def run_symbol(symbol):
    start=int(datetime.fromisoformat(DAY).replace(tzinfo=timezone.utc).timestamp()*1000)
    refs={}; bins={}; hashes={}; sizes={}
    for kind in ("klines","aggTrades"):
        z,entry,digest,size=archive(symbol,kind)
        hashes[kind]=digest;sizes[kind]=size
        with z,z.open(entry) as raw:
            for i,row in enumerate(csv.reader(io.TextIOWrapper(raw,encoding="utf8"))):
                if i==0 and not row[0].isdigit(): continue
                if kind=="klines":
                    t=int(row[0]); p=tuple(map(float,row[1:5]))
                    if t%STEP or t in refs or not all(math.isfinite(x) and x>0 for x in p): raise ValueError("bad candle")
                    refs[t]=p
                else:
                    t=int(row[5]); price=float(row[1]);bucket=t//STEP*STEP
                    if not start<=t<start+86400000 or not math.isfinite(price) or price<=0: raise ValueError("bad trade")
                    series=bins.setdefault(bucket,[])
                    if series and t<series[-1][0]: raise ValueError("unordered trades")
                    series.append((t,price))
    if len(refs)!=288 or set(refs)!=set(range(start,start+86400000,STEP)): raise ValueError("reference coverage")
    baseline=[];samples={p:[] for p in PERIODS}
    for t,ref in sorted(refs.items()):
        trades=bins.get(t)
        if not trades:continue
        baseline.append((candle([x[1] for x in trades]),ref))
        for p in PERIODS:
            c=sampled(trades,t,p)
            if c is not None:samples[p].append((c,ref))
    return {"symbol":symbol,"date":DAY,"reference_buckets":len(refs),"trade_rows":sum(map(len,bins.values())),"archive_sha256":hashes,"archive_bytes":sizes,"full_trade_ohlc":metrics(baseline),"sampled":{str(p):{"bulk_requests_per_day":86400//p,**metrics(samples[p])} for p in PERIODS},"volume_reconstructed":False}
def selftest():
    assert sampled([(0,100),(1000,110),(4999,102),(5000,95),(299999,101)],0,5)==(102,102,95,101)
    assert sampled([(5000,100)],0,5) is None
    assert metrics([((100,110,90,101),(100,110,90,101))])["all_ohlc_exact_pct"]==100
    print("PRICE_RECONSTRUCTION_FIXTURES_PASS",flush=True)
if __name__=="__main__":
    selftest()
    if "--archive" in sys.argv:
        results=[]
        for s in SYMBOLS:
            try:
                result=run_symbol(s);results.append(result)
                print("PRICE_RECONSTRUCTION_SYMBOL "+json.dumps(result,separators=(",",":")),flush=True)
            except Exception as e:
                # Never retry an HTTP refusal, redirect, size, or integrity failure.
                print("PRICE_RECONSTRUCTION_REFUSED "+json.dumps({"symbol":s,"error":type(e).__name__,"http_status":getattr(e,"code",None)}),flush=True)
                break
        print("PRICE_RECONSTRUCTION_REPORT "+json.dumps({"results":results,"complete":len(results)==len(SYMBOLS),"live":False,"publish_enabled":False},separators=(",",":")),flush=True)
        if len(results)!=len(SYMBOLS):sys.exit(1)
