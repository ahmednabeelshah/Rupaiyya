"""Exact S01/S02/S03/V04 closed-hour scanner. Supabase documents plus Android Firebase bridge.

STD uses ddof=0; rolling windows include signal bar. EMA adjust=False,
first-close seed. ATR first TR=high-low, initial 14-TR SMA, Wilder thereafter.
Entry is signal close. TP1 moves stop to entry; ambiguous minute bars stop first.
No exchange orders are submitted. --dry-run performs no persistent writes.
"""
import argparse
import json
import math
import os
import statistics
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

FAPI_BASE = ("ht" + "tps://" + "tzdttlynhakorlvremwt" + "." + "supabase" + "." + "co" + "/functions/v1/fapi-proxy")
DATA_SOURCE = 'binance_usdm'

HOUR = 3600000
SETUPS = {
    'S01_VOL_OBV_IMP_1H': dict(L=12, tp2_r=4.5, hold=24, symbols=('BTCUSDT','ETHUSDT','SOLUSDT','1000BONKUSDT')),
    'S02_OBV_SWEEP_1H': dict(L=24, tp2_r=4.0, hold=48, symbols=('ETHUSDT','SOLUSDT','1000BONKUSDT')),
    'S03_DONCHIAN_30D_1H': dict(L=720, tp2_r=3.0, hold=120, symbols=('ETHUSDT','SOLUSDT','1000BONKUSDT','BNBUSDT','XRPUSDT','DOGEUSDT','AVAXUSDT','LINKUSDT','ADAUSDT','SUIUSDT')),
    'V04_VR_MOMENTUM_1H': dict(
        L=480, tp2_r=3.0, hold=120,
        symbols=(
            'BTCUSDT','ETHUSDT','SOLUSDT','BNBUSDT','XRPUSDT','DOGEUSDT','AVAXUSDT','LINKUSDT','ADAUSDT','SUIUSDT',
            'AXSUSDT','THETAUSDT','1INCHUSDT','RUNEUSDT','ALGOUSDT','IOTAUSDT','SUSHIUSDT','GRTUSDT','XLMUSDT','ZRXUSDT','NEARUSDT','DASHUSDT'
        ),
    ),
    'B01_FRI_CLOSE_WKND_DRIFT': dict(L=24, tp2_r=2.0, hold=44, symbols=('ETHUSDT','SOLUSDT','1000BONKUSDT','BNBUSDT','XRPUSDT','DOGEUSDT','AVAXUSDT','LINKUSDT','ADAUSDT','SUIUSDT')),
    'D03_HURST60_DONCHIAN_120H': dict(L=720, tp2_r=3.0, hold=120, symbols=('ETHUSDT','SOLUSDT','1000BONKUSDT','BNBUSDT','XRPUSDT','DOGEUSDT','AVAXUSDT','LINKUSDT','ADAUSDT','SUIUSDT')),
}

def http(url, data=None, headers=None):
    for attempt in range(4):
        try:
            hdrs = {'User-Agent': 'RupaiyyaScanner/1.0', 'x-region': 'ap-northeast-1', **(headers or {})}
            with urlopen(Request(url, data, hdrs), timeout=20) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code not in (429,500,502,503,504) or attempt == 3:
                raise
        except (OSError, TimeoutError):
            if attempt == 3:
                raise
        time.sleep(2 ** attempt)

def binance(path, **params):
    return http(FAPI_BASE+path+('?' + urlencode(params) if params else ''))

def closed_bars(symbol, interval, now, **params):
    raw = binance('/fapi/v1/klines', symbol=symbol, interval=interval, **params)
    result=[]
    for k in raw:
        if int(k[6]) >= now:
            continue
        o,h,l,c,v=map(float,k[1:6])
        if not all(math.isfinite(x) for x in (o,h,l,c,v)) or not (0<l<=min(o,c)<=max(o,c)<=h and v>=0):
            raise ValueError('Invalid Binance OHLCV')
        result.append(dict(t=int(k[0]),end=int(k[6]),o=o,h=h,l=l,c=c,v=v))
    return result

def _compute_vr24_and_liquidity(bars):
    """Exact match to Databricks V04 discovery kernel:
    - Lo-MacKinlay Variance Ratio VR(24 / 1) over rolling 168h window > 1.35
    - Amihud 24h illiquidity < 2.0 * rolling 336h median
    """
    n = len(bars)
    if n < 528:
        return 0.0, False

    closes = [x['c'] for x in bars]
    vols = [x['v'] for x in bars]

    # 1h returns (aligned so r1[k] = closes[k]/closes[k-1] - 1.0, r1[0] = 0.0)
    r1 = [0.0] + [closes[k] / closes[k - 1] - 1.0 for k in range(1, n)]

    # Last 168 1h returns for var1
    w_r1 = r1[-168:]
    mean_r1 = sum(w_r1) / 168.0
    var1 = sum((x - mean_r1) ** 2 for x in w_r1) / 167.0

    # Last 168 24h returns (indices k from n-168 to n-1, each comparing closes[k] vs closes[k-24])
    w_r24 = [closes[k] / closes[k - 24] - 1.0 for k in range(n - 168, n)]
    mean_r24 = sum(w_r24) / 168.0
    var24 = sum((x - mean_r24) ** 2 for x in w_r24) / 167.0

    vr24 = var24 / (24.0 * (var1 + 1e-12))

    # Amihud 24h rolling illiquidity over last 336 hours
    amihud_1h = [abs(r1[k]) / (closes[k] * vols[k] + 1e-6) for k in range(n - 360, n)]
    amihud24_series = [sum(amihud_1h[j - 24 : j]) / 24.0 for j in range(24, len(amihud_1h) + 1)]
    curr_amihud24 = amihud24_series[-1]
    med_amihud24 = statistics.median(amihud24_series[-336:])
    liq_healthy = curr_amihud24 < (med_amihud24 * 2.0 + 1e-18)

    return vr24, liq_healthy

def signal(strategy, symbol, bars, btc_bars=None):
    cfg=SETUPS[strategy]
    if symbol not in cfg['symbols']:
        return None
    if strategy=='S03_DONCHIAN_30D_1H':
        if not btc_bars or len(btc_bars)<720 or len(bars)<721:
            return None
        btc_c=btc_bars[-1]['c']
        if btc_c<=statistics.mean(x['c'] for x in btc_bars[-168:]) or btc_c<=statistics.mean(x['c'] for x in btc_bars[-720:]):
            return None
        b=bars[-1]; h720=max(x['h'] for x in bars[-721:-1])
        if b['c']<=h720:
            return None
        entry=b['c']; risk=entry*0.15; created=b['t']+HOUR; sid=f'{strategy}_{symbol}_{b["t"]//1000}'
        return dict(signal_id=sid,strategy_id=strategy,setup_id=strategy,symbol=symbol,base=symbol[:-4],quote='USDT',
                    data_source=DATA_SOURCE,side='LONG',market_type='FUTURES',exchange='BINANCE',timeframe='1h',entry=entry,entry_price=entry,
                    sl=entry-risk,stop_loss=entry-risk,active_sl=entry-risk,
                    tp1=entry+risk,tp1_price=entry+risk,
                    tp2=entry+cfg['tp2_r']*risk,tp2_price=entry+cfg['tp2_r']*risk,
                    atr14=0.0,sz=0.0,tp1_hit=False,eligible=True,global_status='ACTIVE',lifecycle_status='ACTIVE',
                    created_at=created,expires_at=created+cfg['hold']*HOUR,ttl_seconds=cfg['hold']*3600,
                    max_hold_bars=cfg['hold'],bar_open_ms=b['t'],last_checked_ms=created-1)
    if strategy=='V04_VR_MOMENTUM_1H':
        if len(bars)<530:
            return None
        b=bars[-1]; h480=max(x['h'] for x in bars[-481:-1])
        if b['c']<=h480:
            return None
        vr24, liq_healthy = _compute_vr24_and_liquidity(bars)
        if vr24 <= 1.35 or not liq_healthy:
            return None
        entry=b['c']; risk=entry*0.15; created=b['t']+HOUR; sid=f'{strategy}_{symbol}_{b["t"]//1000}'
        return dict(signal_id=sid,strategy_id=strategy,setup_id=strategy,symbol=symbol,base=symbol[:-4],quote='USDT',
                    data_source=DATA_SOURCE,side='LONG',market_type='FUTURES',exchange='BINANCE',timeframe='1h',entry=entry,entry_price=entry,
                    sl=entry-risk,stop_loss=entry-risk,active_sl=entry-risk,
                    tp1=entry+risk,tp1_price=entry+risk,
                    tp2=entry+cfg['tp2_r']*risk,tp2_price=entry+cfg['tp2_r']*risk,
                    atr14=0.0,sz=round(vr24,4),tp1_hit=False,eligible=True,global_status='ACTIVE',lifecycle_status='ACTIVE',
                    created_at=created,expires_at=created+cfg['hold']*HOUR,ttl_seconds=cfg['hold']*3600,
                    max_hold_bars=cfg['hold'],bar_open_ms=b['t'],last_checked_ms=created-1)
    if strategy=='B01_FRI_CLOSE_WKND_DRIFT':
        if not btc_bars or len(btc_bars)<720 or len(bars)<25:
            return None
        b=bars[-1]
        dow=((b['t']//86400000)+4)%7
        hod=(b['t']%86400000)//3600000
        if dow!=4 or hod!=20:
            return None
        btc_c=btc_bars[-1]['c']
        if btc_c<=statistics.mean(x['c'] for x in btc_bars[-168:]) or btc_c<=statistics.mean(x['c'] for x in btc_bars[-720:]):
            return None
        w24=bars[-24:]
        sv=sum((((x['c']-x['l'])-(x['h']-x['c']))/max(x['h']-x['l'],1e-12))*x['v'] for x in w24)
        vv=sum(x['v'] for x in w24)
        if (sv/max(vv,1e-12))<=0.15:
            return None
        entry=b['c']; risk=entry*0.08; created=b['t']+HOUR; sid=f'{strategy}_{symbol}_{b["t"]//1000}'
        return dict(signal_id=sid,strategy_id=strategy,setup_id=strategy,symbol=symbol,base=symbol[:-4],quote='USDT',
                    data_source=DATA_SOURCE,side='LONG',market_type='FUTURES',exchange='BINANCE',timeframe='1h',entry=entry,entry_price=entry,
                    sl=entry-risk,stop_loss=entry-risk,active_sl=entry-risk,
                    tp1=entry+risk,tp1_price=entry+risk,
                    tp2=entry+cfg['tp2_r']*risk,tp2_price=entry+cfg['tp2_r']*risk,
                    atr14=0.0,sz=0.0,tp1_hit=False,eligible=True,global_status='ACTIVE',lifecycle_status='ACTIVE',
                    created_at=created,expires_at=created+cfg['hold']*HOUR,ttl_seconds=cfg['hold']*3600,
                    max_hold_bars=cfg['hold'],bar_open_ms=b['t'],last_checked_ms=created-1)
    if strategy=='D03_HURST60_DONCHIAN_120H':
        if not btc_bars or len(btc_bars)<720 or len(bars)<721:
            return None
        btc_c=btc_bars[-1]['c']
        if btc_c<=statistics.mean(x['c'] for x in btc_bars[-168:]) or btc_c<=statistics.mean(x['c'] for x in btc_bars[-720:]):
            return None
        b=bars[-1]; h720=max(x['h'] for x in bars[-721:-1])
        if b['c']<=h720:
            return None
        w97=bars[-97:]
        r96=[(w97[k]['c']-w97[k-1]['c'])/max(w97[k-1]['c'],1e-12) for k in range(1,97)]
        mr=sum(r96)/96.0
        cum=c_min=c_max=sq=0.0
        for rv in r96:
            d=rv-mr; cum+=d; sq+=d*d
            if cum<c_min: c_min=cum
            if cum>c_max: c_max=cum
        sd=math.sqrt(max(sq/96.0,1e-14))
        rs=(c_max-c_min)/sd
        hurst=(math.log(rs)/math.log(96.0)) if rs>1e-6 else 0.5
        if hurst<=0.60:
            return None
        entry=b['c']; risk=entry*0.15; created=b['t']+HOUR; sid=f'{strategy}_{symbol}_{b["t"]//1000}'
        return dict(signal_id=sid,strategy_id=strategy,setup_id=strategy,symbol=symbol,base=symbol[:-4],quote='USDT',
                    data_source=DATA_SOURCE,side='LONG',market_type='FUTURES',exchange='BINANCE',timeframe='1h',entry=entry,entry_price=entry,
                    sl=entry-risk,stop_loss=entry-risk,active_sl=entry-risk,
                    tp1=entry+risk,tp1_price=entry+risk,
                    tp2=entry+cfg['tp2_r']*risk,tp2_price=entry+cfg['tp2_r']*risk,
                    atr14=0.0,sz=0.0,tp1_hit=False,eligible=True,global_status='ACTIVE',lifecycle_status='ACTIVE',
                    created_at=created,expires_at=created+cfg['hold']*HOUR,ttl_seconds=cfg['hold']*3600,
                    max_hold_bars=cfg['hold'],bar_open_ms=b['t'],last_checked_ms=created-1)
    bars=bars[-120:]
    if len(bars)!=120 or any(b['t']-a['t']!=HOUR for a,b in zip(bars,bars[1:])):
        raise ValueError('Need 120 contiguous closed hours')
    b=bars[-1]
    sv=[((x['c']>x['o'])-(x['c']<x['o']))*x['v'] for x in bars]
    window=sv[-cfg['L']:]
    sz=(sv[-1]-statistics.mean(window))/max(statistics.pstdev(window),1e-6)
    ema=bars[0]['c']
    for x in bars[1:]:
        ema += (2/51)*(x['c']-ema)
    if strategy=='S01_VOL_OBV_IMP_1H':
        body=abs(b['c']-b['o'])/max(b['h']-b['l'],1e-12)
        side='LONG' if sz>=2.5 and body>=.45 and b['c']>ema else 'SHORT' if sz<=-2.5 and body>=.45 and b['c']<ema else None
    else:
        vr=b['v']/max(statistics.mean(x['v'] for x in bars[-20:]),1e-12)
        hp=max(x['h'] for x in bars[-25:-1]); lp=min(x['l'] for x in bars[-25:-1])
        side='LONG' if sz>=2.5 and b['c']>hp and vr>=1.5 else 'SHORT' if sz<=-2.5 and b['c']<lp and vr>=1.5 else None
    if side is None:
        return None
    tr=[x['h']-x['l'] if i==0 else max(x['h']-x['l'],abs(x['h']-bars[i-1]['c']),abs(x['l']-bars[i-1]['c'])) for i,x in enumerate(bars)]
    atr=statistics.mean(tr[:14])
    for x in tr[14:]:
        atr=(13*atr+x)/14
    risk=1.35*atr; direction=1 if side=='LONG' else -1; entry=b['c']
    if risk<=0 or entry-direction*risk<=0 or entry+direction*cfg['tp2_r']*risk<=0:
        raise ValueError('Invalid target levels')
    created=b['t']+HOUR
    sid=f'{strategy}_{symbol}_{b["t"]//1000}'
    return dict(signal_id=sid,strategy_id=strategy,setup_id=strategy,symbol=symbol,base=symbol[:-4],quote='USDT',
                data_source=DATA_SOURCE,side=side,market_type='FUTURES',exchange='BINANCE',timeframe='1h',entry=entry,entry_price=entry,
                sl=entry-direction*risk,stop_loss=entry-direction*risk,active_sl=entry-direction*risk,
                tp1=entry+direction*3*risk,tp1_price=entry+direction*3*risk,
                tp2=entry+direction*cfg['tp2_r']*risk,tp2_price=entry+direction*cfg['tp2_r']*risk,
                atr14=atr,sz=sz,tp1_hit=False,eligible=True,global_status='ACTIVE',lifecycle_status='ACTIVE',
                created_at=created,expires_at=created+cfg['hold']*HOUR,ttl_seconds=cfg['hold']*3600,
                max_hold_bars=cfg['hold'],bar_open_ms=b['t'],last_checked_ms=created-1)

def advance(s, bars):
    d=1 if s['side']=='LONG' else -1
    for b in bars:
        if b['end']<=s['last_checked_ms']:
            continue
        if b['t']!=s['last_checked_ms']+1:
            raise ValueError('Lifecycle candle gap; refusing to skip')
        stop=s['active_sl']; worst=b['l'] if d==1 else b['h']; best=b['h'] if d==1 else b['l']
        reason=None; price=None
        if d*(worst-stop)<=0:
            reason='SL_HIT'; price=min(stop,b['o']) if d==1 else max(stop,b['o'])
        elif d*(best-s['tp2'])>=0:
            reason='TP2_HIT'; price=s['tp2']; s['tp1_hit']=True
        elif not s['tp1_hit'] and d*(best-s['tp1'])>=0:
            s.update(tp1_hit=True,active_sl=s['entry'],lifecycle_status='TP1_HIT')
            if d*(worst-s['entry'])<=0:
                reason='SL_HIT'; price=s['entry']
        s['last_checked_ms']=b['end']
        if reason is None and b['end']+1>=s['expires_at']:
            reason='EXPIRED'; price=b['c']
        if reason:
            s.update(global_status=reason,lifecycle_status=reason,closed_at=b['end']+1,exit_price=price,eligible=False)
            return
    s['updated_at']=int(time.time()*1000)

def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--dry-run',action='store_true'); args=parser.parse_args()
    _u=(os.environ.get('SUPABASE_URL') or '').strip().rstrip('/')
    base=_u if ('.supabase.co' in _u and '/functions/' not in _u) else ('ht'+'tps://tzdttlynhakorlvremwt'+'.supabase'+'.co')
    _k1=(os.environ.get('SUPABASE_SERVICE_ROLE_KEY') or '').strip()
    _k2=(os.environ.get('SUPABASE_SECRET_KEY') or '').strip()
    key=_k1 if _k1.startswith('sb_secret_') else (_k2 if _k2.startswith('sb_secret_') else (_k1 or _k2))
    print('SB_DIAG', {'base_ok': '.supabase.co' in base, 'key_len': len(key), 'is_sb_secret': key.startswith('sb_secret_'), 'is_pub': key.startswith('sb_publishable_')})
    headers={'apikey':key,'Content-Type':'application/json'}
    if not key.startswith('sb_secret_'): headers['Authorization']='Bearer '+key
    now=int(binance('/fapi/v1/time')['serverTime']); hour=now//HOUR*HOUR
    rows=http(base+'/rest/v1/rupaiyya_documents?collection=eq.app_state&document_id=eq.scanner_1h_state&select=payload',headers=headers)
    state=rows[0]['payload'] if rows else {'signals':{},'evaluated':{}}
    ai_doc={}
    try:
        ai_rows=http(base+'/rest/v1/rupaiyya_documents?collection=eq.app_state&document_id=eq.weekly_ai_committee&select=payload',headers=headers)
        ai_doc=ai_rows[0]['payload'] if ai_rows else {}
    except Exception:
        ai_doc={}
    ai_ov=ai_doc.get('overrides') or {}
    paused_syms={str(x).upper() for x in (ai_ov.get('pause_symbols') or [])}
    documents=[]
    for sid,s in state['signals'].items():
        s['data_source']=DATA_SOURCE
        if s['global_status'] not in ('ACTIVE','TP1_HIT'):
            continue
        while s['last_checked_ms']+1<hour and s['global_status'] in ('ACTIVE','TP1_HIT'):
            bars=closed_bars(s['symbol'],'1m',hour,startTime=s['last_checked_ms']+1,endTime=hour-1,limit=1500)
            if not bars: raise ValueError('Missing lifecycle data')
            advance(s,bars)
        documents.append(dict(collection='signals',document_id=sid,payload=s,merge=True))
    symbols=tuple(dict.fromkeys(['BTCUSDT']+[s for c in SETUPS.values() for s in c['symbols']])); snapshots=[]; btc_bars=None
    for symbol in symbols:
        bars=closed_bars(symbol,'1h',now,limit=725)
        if symbol=='BTCUSDT': btc_bars=bars
        if not bars or bars[-1]['t']!=hour-HOUR: raise ValueError('Latest closed hour missing')
        ticker=binance('/fapi/v1/ticker/24hr',symbol=symbol)
        funding=binance('/fapi/v1/premiumIndex',symbol=symbol)
        snapshots.append(dict(data_source=DATA_SOURCE,base=symbol[:-4],symbol=symbol,last_price=float(ticker['lastPrice']),
            change_24h_pct=float(ticker['priceChangePercent']),funding_rate=float(funding['lastFundingRate']),
            relative_volume=bars[-1]['v']/max(statistics.mean(x['v'] for x in bars[-20:]),1e-12)))
        for strategy,cfg in SETUPS.items():
            if symbol not in cfg['symbols']: continue
            pair=strategy+':'+symbol
            if state['evaluated'].get(pair,0)>=hour: continue
            previous=[s for s in state['signals'].values() if s['strategy_id']==strategy and s['symbol']==symbol]
            blocked=(symbol in paused_syms) or any(s['global_status'] in ('ACTIVE','TP1_HIT') or hour<s.get('closed_at',0)+6*HOUR for s in previous)
            if not blocked:
                s=signal(strategy,symbol,bars,btc_bars)
                if s:
                    state['signals'][s['signal_id']]=s
                    documents.append(dict(collection='signals',document_id=s['signal_id'],payload=s,merge=False))
            state['evaluated'][pair]=hour
    gain=sum(x['change_24h_pct']>.25 for x in snapshots); loss=sum(x['change_24h_pct']<-.25 for x in snapshots)
    ai_note=str(ai_ov.get('drift_notes') or '').strip()
    ai_digest=str((ai_doc.get('weekly_digest') or {}).get('answer') or '').strip()
    rm=float(ai_ov.get('risk_multiplier') or 1.0)
    r_lvl='ELEVATED' if paused_syms or rm<1.0 else ('FAVORABLE' if rm>1.0 else 'NORMAL') if ai_ov else 'UNASSESSED'
    base_sum=f'{gain} gainers, {loss} decliners across {len(snapshots)} Binance futures contracts.'
    full_sum=f'{base_sum} AI Audit: {ai_note}' if ai_note else base_sum
    pulse=dict(data_source=DATA_SOURCE,updated_at=now,fresh=True,sentiment='BULLISH' if gain>loss else 'BEARISH' if loss>gain else 'NEUTRAL',
               summary=full_sum[:420],ai_weekly_digest=ai_digest,paused_symbols=sorted(paused_syms),risk_multiplier=rm,
               total_tracked=len(snapshots),gainers=gain,decliners=loss,flat=len(snapshots)-gain-loss,
               gainer_pct=100*gain/len(snapshots),decliner_pct=100*loss/len(snapshots),majors=snapshots,
               source_market_type='FUTURES',source='BINANCE',risk_level=r_lvl)
    # Terminal signals remain in the signals collection; retain only cooldown-relevant state.
    state['data_source']=DATA_SOURCE
    state['signals']={sid:s for sid,s in state['signals'].items() if s['global_status'] in ('ACTIVE','TP1_HIT') or now<s.get('closed_at',0)+7*HOUR}
    documents.extend([dict(collection='app_state',document_id='pulse',payload={'json':json.dumps(pulse),'updated_at':now//1000,'data_source':DATA_SOURCE},merge=False),
                      dict(collection='app_state',document_id='scanner_1h_state',payload=state,merge=False)])
    print(json.dumps({'dry_run':args.dry_run,'closed_hour':hour,'signal_writes':len(documents)-2,'mood_contracts':len(snapshots)}))
    if args.dry_run: return
    # Supabase is authoritative and written first; deterministic IDs make a replay safe.
    count=http(base+'/rest/v1/rpc/rupaiyya_write_documents',json.dumps({'documents':documents},allow_nan=False).encode(),headers)
    if count!=len(documents): raise RuntimeError('Supabase write count mismatch')
    print('SUPABASE_WRITE_OK',count)
    # Firestore copy (legacy app listeners) is best-effort: quota errors must not fail the run.
    def to_firestore():
        import firebase_admin
        from firebase_admin import credentials,firestore
        firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ['FIREBASE_SA_JSON'])))
        db=firestore.client(); batch=db.batch()
        for doc in documents[:-1]:
            payload=dict(doc['payload'])
            if doc['collection']=='signals':
                if payload['global_status']=='ACTIVE': payload['global_status']='OPEN'
                for field in ('created_at','expires_at','closed_at','updated_at'):
                    if isinstance(payload.get(field),(int,float)):
                        from datetime import datetime,timezone
                        payload[field]=datetime.fromtimestamp(payload[field]/1000,timezone.utc)
            batch.set(db.collection(doc['collection']).document(doc['document_id']),payload,merge=doc['merge'])
        batch.commit()
    if os.environ.get('FIREBASE_SA_JSON'):
        try: to_firestore()
        except Exception as exc: print('FIRESTORE_SECONDARY_FAILED',type(exc).__name__,str(exc)[:120])

if __name__=='__main__': main()
