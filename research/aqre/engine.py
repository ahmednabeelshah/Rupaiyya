"""AQRE reference kernel: bounded, causal, research-only, no trading API."""
import hashlib
import itertools
import json
import math
import random
import statistics as st

VERSION = "aqre-v1"
MAX_ROWS = 100000
MAX_TRIALS = 32

def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()

def hypotheses():
    out = []
    for look, hold, filt, regime in itertools.product((12, 24), (3, 6), ("none", "volume"), ("trend", "volatility")):
        spec = {"version": VERSION, "family": "momentum_breakout", "lookback": look, "hold": hold, "filter": filt, "regime": regime, "market": "spot", "source_ids": ["doi:10.1016/j.jfineco.2011.11.003"], "formula": "close>prior_max_high and close>lag_close; regime=prior_mean_trend or low_realized_vol; volume=current>=1.5*prior_mean; enter next open, exit fixed horizon", "rights": "original implementation; bibliographic attribution only"}
        out.append({"id": digest(spec), **spec})
    return out

def validate(rows, step):
    if type(step) is not int or step <= 0 or not 80 <= len(rows) <= MAX_ROWS:
        raise ValueError("unsupported size/interval")
    prev = None
    for r in rows:
        if len(r) != 6 or type(r[0]) is not int or r[0] % step:
            raise ValueError("invalid bar timestamp")
        t,o,h,l,c,v = r
        if not all(type(x) in (int,float) and math.isfinite(x) for x in (o,h,l,c,v)) or not (0<l<=min(o,c)<=max(o,c)<=h and v>=0):
            raise ValueError("invalid OHLCV")
        if prev is not None and t != prev+step:
            raise ValueError("gap, duplicate or nonmonotone bar")
        prev = t

def features(rows, step, looks):
    validate(rows, step)
    # Calculated once per lookback and shared across all variants.
    f={}
    for n in sorted(set(looks)):
        if n not in (12,24):
            raise ValueError("unsupported lookback")
        a=[None]*len(rows)
        for i in range(n,len(rows)):
            p=rows[i-n:i]; cs=[x[4] for x in p]; prior_mean=st.mean(cs)
            ret=[math.log(cs[j]/cs[j-1]) for j in range(1,len(cs))]
            a[i]=(max(x[2] for x in p),cs[0],prior_mean,st.mean(x[5] for x in p),st.pstdev(ret))
        f[n]=a
    return f

def trades(rows, feat, spec, lo, hi, cost_bps):
    """Signal after current close; next open entry; non-overlap, no cross-split outcomes."""
    n,hold=spec["lookback"],spec["hold"]
    ans=[]; i=max(lo,n)
    while i+hold < hi:
        high,lag,mean,vmean,vol=feat[n][i]
        c,v=rows[i][4:6]
        regime=(c>mean if spec["regime"]=="trend" else vol<=0.025)
        if c>high and c>lag and regime and (spec["filter"]=="none" or (vmean>0 and v>=1.5*vmean)):
            net=rows[i+hold][4]/rows[i+1][1]-1-cost_bps/10000
            ans.append((rows[i+hold][0],net));i+=hold+1
        else:
            i+=1
    return ans

def metrics(values):
    r=[x[1] for x in values]
    gains=sum(x for x in r if x>0);loss=-sum(x for x in r if x<0)
    eq=peak=1.;dd=0.
    for x in r:
        eq*=max(0.,1+x);peak=max(peak,eq);dd=max(dd,1-eq/peak)
    return {"trades":len(r),"mean_net":st.mean(r) if r else None,"net_sum":sum(r),"profit_factor":gains/loss if loss else None,"win_rate":sum(x>0 for x in r)/len(r) if r else None,"drawdown":dd}

def block_test(values, block_ms, trials, seed=20261214):
    """Approximate one-sided block sign-randomization diagnostic, not a general Sharpe test.
    Requires symmetric independent block totals under the null; no automatic promotion."""
    if type(trials) is not int or trials<1 or type(block_ms) is not int or block_ms<=0:
        raise ValueError("invalid inference settings")
    b={}
    for t,r in values:
        k=t//block_ms;b[k]=b.get(k,0)+r
    x=list(b.values())
    if len(x)<30:
        return {"blocks":len(x),"p":None,"adjusted_p":None,"method":"insufficient blocks"}
    rng=random.Random(seed); obs=sum(x);n=4999
    k=sum(sum(v if rng.getrandbits(1) else -v for v in x)>=obs for _ in range(n))
    p=(1+k)/(n+1)
    return {"blocks":len(x),"p":p,"adjusted_p":min(1,p*trials),"method":"block sign randomization; Bonferroni; diagnostic only"}

def walk_forward(rows,step,cost_bps,stress_bps):
    if not (math.isfinite(cost_bps) and math.isfinite(stress_bps) and 0<cost_bps<stress_bps<=500):
        raise ValueError("positive cost and stress required")
    validate(rows,step)
    specs=hypotheses()
    if len(specs)>MAX_TRIALS:raise ValueError("trial budget")
    f=features(rows,step,[s["lookback"] for s in specs]);n=len(rows)
    cuts=[n*4//10,n*6//10,n*8//10,n]
    records=[]
    for s in specs:
        folds=[]
        for a,b in zip(cuts,cuts[1:]):
            # Hold-length embargo between expanding training and validation.
            train=trades(rows,f,s,0,a-s["hold"],stress_bps)
            valid=trades(rows,f,s,a,b,stress_bps)
            folds.append({"train":metrics(train),"validation":metrics(valid),"base_validation":metrics(trades(rows,f,s,a,b,cost_bps))})
        good=lambda m: m["trades"]>=10 and (m["mean_net"] or 0)>0 and (m["profit_factor"] or 0)>1.1 and m["drawdown"]<=.25
        passed=all(good(x[k]) for x in folds for k in ("train","validation"))
        score=min((x["validation"]["mean_net"] or 0) for x in folds)
        records.append({"id":s["id"],"folds":folds,"passed":passed,"score":score})
    chosen=sorted((x for x in records if x["passed"]),key=lambda x:(-x["score"],x["id"]))[:1]
    return {"version":VERSION,"development_digest":digest(rows),"development_end":rows[-1][0],"step":step,"trials":len(specs),"candidate_ids":[s["id"] for s in specs],"cost_bps":cost_bps,"stress_bps":stress_bps,"records":records,"locked_candidate":chosen[0]["id"] if chosen else None,"promotion_authorized":False}

def evaluate_holdout(locked,dev,holdout):
    """Caller must reserve the immutable holdout identity BEFORE opening the separate file."""
    if locked["development_digest"]!=digest(dev) or locked["development_end"]!=dev[-1][0]:
        raise ValueError("development identity mismatch")
    step=locked["step"];validate(holdout,step)
    if holdout[0][0] <= dev[-1][0]+6*step:
        raise ValueError("missing holdout embargo")
    specs=hypotheses()
    if locked["candidate_ids"]!=[s["id"] for s in specs] or locked["trials"]!=len(specs):
        raise ValueError("trial universe changed")
    s=next((s for s in specs if s["id"]==locked["locked_candidate"]),None)
    if s is None:
        return {"status":"DEVELOPMENT_REJECTED","promotion_authorized":False}
    f=features(holdout,step,[s["lookback"]])
    base=trades(holdout,f,s,0,len(holdout),locked["cost_bps"])
    stress=trades(holdout,f,s,0,len(holdout),locked["stress_bps"])
    m=metrics(stress);inf=block_test(stress,max(86400000,24*step),locked["trials"])
    passed=m["trades"]>=100 and (m["mean_net"] or 0)>0 and (m["profit_factor"] or 0)>1.2 and m["drawdown"]<=.20 and inf["adjusted_p"] is not None and inf["adjusted_p"]<.05
    return {"status":"PAPER_REVIEW_REQUIRED" if passed else "HOLDOUT_REJECTED","candidate":s["id"],"holdout_digest":digest(holdout),"base":metrics(base),"stress":m,"inference":inf,"promotion_authorized":False,"scope":"single spot series; costs supplied not independently verified; block diagnostic assumptions require review"}
