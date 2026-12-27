"""Public market snapshots and catalogue; no live strategy promotion."""
import json, math, os, re, time, statistics
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import ccxt
import sbdocs
from common_price_backend import price_documents

# Curated research universe. Unrecognized assets are withheld pending identity verification.
NAMES = dict(x.split('=', 1) for x in ('BTC=Bitcoin|ETH=Ethereum|BNB=BNB|SOL=Solana|XRP=XRP|DOGE=Dogecoin|ADA=Cardano|AVAX=Avalanche|LINK=Chainlink|DOT=Polkadot|LTC=Litecoin|BCH=Bitcoin Cash|TRX=TRON|NEAR=NEAR Protocol|ATOM=Cosmos|APT=Aptos|ARB=Arbitrum|OP=Optimism|SUI=Sui|FIL=Filecoin|INJ=Injective|WIF=dogwifhat|RENDER=Render|AAVE=Aave|BONK=Bonk|PEPE=Pepe|SHIB=Shiba Inu|APE=ApeCoin|CRV=Curve DAO|DYDX=dYdX|ENA=Ethena|EOS=EOS|ETC=Ethereum Classic|ETHFI=ether.fi|FET=Artificial Superintelligence Alliance|FTM=Fantom|GALA=Gala|HBAR=Hedera|JUP=Jupiter|LDO=Lido DAO|MKR=Maker|ONDO=Ondo|ORDI=ORDI|SAND=The Sandbox|SEI=Sei|STX=Stacks|TAO=Bittensor|TIA=Celestia|TON=Toncoin|UNI=Uniswap|WLD=Worldcoin|XLM=Stellar|POL=Polygon|S=Sonic|PENDLE=Pendle|SKY=Sky|BGB=Bitget Token|KCS=KuCoin Token|OKB=OKB|XMR=Monero|ZEC=Zcash|ICP=Internet Computer|ALGO=Algorand|VET=VeChain|RUNE=THORChain|LRC=Loopring|XTZ=Tezos|PYTH=Pyth Network|JTO=Jito|W=Kormhole|IMX=Immutable|GRT=The Graph|COMP=Compound|SNX=Synthetix|ENS=Ethereum Name Service|AR=Arweave|MANTA=Manta Network|STRK=Starknet|ZK=ZKsync|USDC=USD Coin|USDT=Tether|DAI=Dai').split('|'))
# Exclude ticker collisions until a verified asset mapping is available.
NAMES.pop('W', None)
ALIASES = {'XBT':'BTC','RNDR':'RENDER','MATIC':'POL','TONCOIN':'TON'}
VENUES = {'BINANCE':('binance','binanceusdm'),'BYBIT':('bybit','bybit'),'OKX':('okx','okx'),'BITGET':('bitget','bitget'),'MEXC':('mexc','mexc'),'GATE':('gateio','gateio'),'KUCOIN':('kucoin','kucoinfutures')}
NOW = int(time.time())

def number(v):
    try:
        x=float(v)
        return x if math.isfinite(x) else None
    except (TypeError,ValueError): return None

def identity(base):
    for prefix in ('1000000','100000','10000','1000'):
        if base.startswith(prefix) and base[len(prefix):] in {'PEPE','SHIB','BONK'}:
            return base[len(prefix):],float(prefix)
    return ALIASES.get(base,base),1.0

def quote_turnover(name, kind, ticker):
    value = number(ticker.get("quoteVolume"))
    if value is not None and value >= 0:
        return value
    raw = ticker.get("info") or {}
    field = {"BINANCE": "quoteVolume", "BYBIT": "turnover24h", "BITGET": "quoteVolume"}.get(name)
    value = number(raw.get(field)) if field else None
    if value is not None and value >= 0:
        return value
    if kind == "spot":
        base, vwap = number(ticker.get("baseVolume")), number(ticker.get("vwap"))
        if base is not None and base >= 0 and vwap is not None and vwap > 0:
            return number(base * vwap)
    return None

def venue(task):
    name, kind, cls = task
    try:
        ex=getattr(ccxt,"gate" if cls=="gateio" and hasattr(ccxt,"gate") else cls)({'enableRateLimit':True,'timeout':12000,'options':{'defaultType':'spot' if kind=='spot' else 'swap'}})
        markets=ex.load_markets()
        tickers=ex.fetch_tickers()
        funding = {}
        if kind == "futures" and ex.has.get("fetchFundingRates") is True:
            try:
                funding = ex.fetch_funding_rates() or {}
            except Exception as exc:
                print("FUNDING_UNAVAILABLE", name, type(exc).__name__)
        rows=[]
        for m in markets.values():
            if m.get('active') is not True or m.get('quote')!='USDT': continue
            if kind=='spot' and not m.get('spot'): continue
            if kind=='futures' and not (m.get('swap') and m.get('linear') and m.get('settle')=='USDT'): continue
            base=str(m.get('base','')).upper(); coin,mult=identity(base)
            if coin not in NAMES: continue
            t=tickers.get(m.get('symbol'),{}); last=number(t.get('last'))
            native=str(m.get('id','')).upper(); ts=number(t.get('timestamp'))
            if not last or last<=0 or not re.fullmatch(r'[A-Z0-9_.-]{2,50}',native): continue
            if ts is not None and not (NOW*1000-900000<=ts<=NOW*1000+300000): continue
            rate = None
            if kind == "futures":
                rate = number(funding.get(m["symbol"], {}).get("fundingRate"))
                if rate is None:
                    rate = number((t.get("info") or {}).get("fundingRate"))
            rows.append(dict(id=f'{name}:{kind}:{native}',exchange=name,market_type=kind.upper(),symbol=native,contract_id=native,base=base,quote='USDT',pair=base+'/USDT',coin_name=NAMES[coin],canonical_asset=coin,price_multiplier=mult,asset_class='crypto',active=True,last_price=last,change_24h_pct=number(t.get('percentage')),volume_24h=quote_turnover(name,kind,t),funding_rate=rate,high_24h=number(t.get('high')),low_24h=number(t.get('low')),quote_received_at=NOW*1000,exchange_timestamp=ts))
        print("MARKET_FIELD_COVERAGE", name, kind, "markets", len(rows),
              "volume", sum(r["volume_24h"] is not None for r in rows),
              "funding", sum(r["funding_rate"] is not None for r in rows))
        return name,kind,'OK' if rows else 'UNAVAILABLE',rows
    except Exception as e:
        msg=str(e).lower(); status='GEOBLOCKED' if '451' in msg or 'restricted location' in msg or 'restricted region' in msg else 'UNAVAILABLE'
        print(name,kind,status,type(e).__name__); return name,kind,status,[]

_fs=[None]

def firestore_set(doc,data,merge=True):
    """Best-effort secondary copy; Supabase stays authoritative."""
    if not os.environ.get('FIREBASE_SA_JSON'): return
    def go():
        if _fs[0] is None:
            import firebase_admin
            from firebase_admin import credentials, firestore
            firebase_admin.initialize_app(credentials.Certificate(json.loads(os.environ['FIREBASE_SA_JSON'])))
            _fs[0]=firestore.client()
        _fs[0].collection('app_state').document(doc).set(data,merge=merge)
    if _fs[0] is False: return
    if not sbdocs.firestore_best_effort(doc,go): _fs[0]=False

def put(doc,data,merge=True):
    sbdocs.write('app_state',doc,data,merge); firestore_set(doc,data,merge)

def main():
    # Duplicate-schedule guard: scalp_5m already calls this workflow every
    # five minutes; the standalone cron only doubles egress. See
    # sbdocs.standalone_schedule_run.
    if sbdocs.standalone_schedule_run('Rupaiyya Market Refresh'):
        print('Standalone market refresh schedule skipped; scalp_5m owns the cadence')
        return
    tasks=[(name,kind,ids[i]) for name,ids in VENUES.items() for i,kind in enumerate(('spot','futures'))]
    with ThreadPoolExecutor(max_workers=7) as pool: results=list(pool.map(venue,tasks))
    status=defaultdict(dict); rows=[]
    for name,kind,health,items in results: status[name][kind]=health; rows.extend(items); print(name,kind,health,len(items))
    def stale(doc, **extra):
        old=sbdocs.read('app_state',doc)
        try: payload=json.loads(old.get('json','{}'))
        except (ValueError,TypeError): payload={}
        if payload:
            payload.update(fresh=False,last_attempt_at=NOW*1000,**extra)
            put(doc,dict(json=json.dumps(payload)))
    if not rows:
        stale('catalogue',exchange_status=dict(status)); stale('pulse'); stale('composite')
        put('market_health',dict(status='UNAVAILABLE',updated_at=NOW,exchange_status=dict(status)),False); raise RuntimeError('No verified markets; old catalogue preserved')
    # Median per asset and market type. Avoid mixing spot with futures or bundled units.
    groups=defaultdict(dict)
    for r in rows:
        key=(r['canonical_asset'],r['market_type']); previous=groups[key].get(r['exchange'])
        if previous is None or (r['volume_24h'] or 0)>(previous['volume_24h'] or 0): groups[key][r['exchange']]=r
    composites=[]
    for (coin,kind),members in groups.items():
        if len(members)<2: continue
        vals=list(members.values()); mid=statistics.median(r['last_price']/r['price_multiplier'] for r in vals)
        good=[r for r in vals if abs(r['last_price']/r['price_multiplier']/mid-1)<=.02]
        if len(good)<2: continue
        changes=[r['change_24h_pct'] for r in good if r['change_24h_pct'] is not None]
        composites.append(dict(base=coin,market_type=kind,price=statistics.median(r['last_price']/r['price_multiplier'] for r in good),change_24h_pct=statistics.median(changes) if changes else None,sources=[r['exchange'] for r in good],received_at=NOW*1000))
    # Catalogue fits the Android parser and Firestore document size limit.
    ordered=sorted(rows,key=lambda r:(list(NAMES).index(r['canonical_asset']),r['market_type'],r['exchange']))
    cat=dict(updated_at=NOW*1000,count=len(rows),exchange_status=dict(status),markets=ordered[:1500],complete=False,fresh=True)
    while len(json.dumps(cat).encode())>850000: cat['markets']=cat['markets'][:-50]
    catalogue_data=dict(json=json.dumps(cat),updated_at=NOW)
    put('catalogue',catalogue_data)
    # Publish cross-venue reference prices from the in-memory catalogue.
    # Previously common_price_backend.py re-read the whole ~850 KB catalogue
    # document from Supabase every five minutes to compute these medians,
    # which alone plausibly exceeded the 5.5 GB/month egress quota. The
    # documents written are identical in format to that step's output.
    price_doc,health_doc,prices=price_documents(cat,int(time.time()*1000))
    put('scanner_common_prices',price_doc,False)
    put('scanner_health',health_doc,False)
    print('common_prices',health_doc['status'],len(prices))
    if composites:
        put('composite',dict(json=json.dumps(dict(updated_at=NOW*1000,prices=composites,mode='PAPER_REFERENCE')),updated_at=NOW))
        # Snapshots for research; not OHLCV, not live signals. Only one document per 5-minute bucket.
        sbdocs.write('paper_market_snapshots',str(NOW//300),dict(timestamp=NOW,prices=composites,mode='PAPER_REFERENCE'),False)
    else: stale('composite')
    spot=[x for x in composites if x['market_type']=='SPOT' and x['change_24h_pct'] is not None]
    if spot:
        up=sum(x['change_24h_pct']>.25 for x in spot); down=sum(x['change_24h_pct']<-.25 for x in spot); flat=len(spot)-up-down; total=len(spot)
        mood='BULLISH' if up>down*1.2 else 'BEARISH' if down>up*1.2 else 'NEUTRAL'
        majors=[dict(base=x['base'],last_price=x['price'],change_24h_pct=x['change_24h_pct']) for x in spot if x['base'] in {'BTC','ETH','BNB','SOL','XRP'}]
        risk=statistics.median(abs(x['change_24h_pct']) for x in spot)
        pulse=dict(updated_at=NOW*1000,fresh=True,sentiment=mood,summary=f'{up} of {total} verified coins are up in the last 24 hours.',total_tracked=total,gainers=up,decliners=down,flat=flat,gainer_pct=round(up*100/total,1),decliner_pct=round(down*100/total,1),majors=majors,risk_level='HIGH' if risk>=6 else 'MEDIUM' if risk>=3 else 'LOW',risk_method='median absolute 24h move',source_market_type='SPOT')
        pulse_data=dict(json=json.dumps(pulse),updated_at=NOW)
        put('pulse',pulse_data)
    else: stale('pulse')
    put('market_health',dict(updated_at=NOW,exchange_status=dict(status),verified_rows=len(rows),composites=len(composites),pulse_fresh=bool(spot)),False)
    print('rows',len(rows),'composites',len(composites),'pulse',len(spot))

if __name__=='__main__': main()
