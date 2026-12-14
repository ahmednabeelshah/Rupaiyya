export const STEP_MS = 300_000;
export const QUALITY_POLICY = "directional-confirmation-all-active-v2";
export const EXCHANGES = Object.freeze(["BINANCE", "BITGET", "GATE", "KUCOIN", "MEXC", "OKX"]);
export const DEFAULT_PARAMS = Object.freeze({
  tbr_long_min: 0.56, tbr_short_max: 0.44, vol_z_min: 1.5,
  sl_pct: 0.006, tp1_pct: 0.006, tp2_pct: 0.012, ttl_seconds: 900,
});
const finitePositive = (x) => Number.isFinite(Number(x)) && Number(x) > 0;
const ASSET_ALIASES = Object.freeze({ XBT: "BTC" });
function epochMs(value) {
  if(value===null||value===undefined||value==="") return NaN;
  const n=Number(value);
  if(Number.isFinite(n)&&n>0) return Math.floor(n>1e15?n/1e6:n>1e12?n:n*1000);
  const parsed=Date.parse(String(value||""));
  return Number.isFinite(parsed)?parsed:0;
}

export function validateParams(params = {}) {
  const p = { ...DEFAULT_PARAMS, ...params };
  const { tbr_long_min: hi, tbr_short_max: lo, vol_z_min: vz, sl_pct: sl,
    tp1_pct: tp1, tp2_pct: tp2, ttl_seconds: ttl } = p;
  if (![hi, lo, vz, sl, tp1, tp2, ttl].every(Number.isFinite) ||
      !(0 <= lo && lo < hi && hi <= 1 && vz >= 0 && sl > 0 && sl < 1 &&
        tp1 > 0 && tp1 <= tp2 && tp2 < 1 && ttl > 0 && ttl <= 86400)) {
    throw new TypeError("Invalid scanner quality parameters");
  }
  return p;
}

function activeUsdtPerpetual({ base, quote, settle, status, linear, perpetual, onboardMs }, nowMs) {
  return /^[A-Z0-9]{2,20}$/.test(base || "") && quote === "USDT" && settle === "USDT" &&
    status === "ACTIVE" && linear === true && perpetual === true &&
    Number.isSafeInteger(onboardMs) && onboardMs >= 0 && onboardMs <= Math.floor(nowMs / STEP_MS - 24) * STEP_MS;
}
function market(exchange, native, base, fields, nowMs) {
  if (!activeUsdtPerpetual(fields, nowMs) || typeof native !== "string" ||
      native.length > 40 || !/^[A-Z0-9_-]+$/.test(native)) return null;
  return { exchange, native, base, symbol: base + "USDT", quote: "USDT" };
}
export function discoverMarkets(exchange, raw, nowMs) {
  const out = [];
  const rows = exchange === "BINANCE" ? raw?.symbols :
    exchange === "BITGET" ? raw?.data :
    exchange === "GATE" ? raw :
    exchange === "KUCOIN" ? raw?.data :
    exchange === "MEXC" ? raw?.data :
    exchange === "OKX" ? raw?.data : null;
  if (!Array.isArray(rows)) throw new TypeError(exchange + " market inventory unavailable");
  for (const m of rows) {
    let native, base, quote, settle, status, linear, perpetual, onboardMs;
    if (exchange === "BINANCE") {
      native=m.symbol; base=m.baseAsset; quote=m.quoteAsset; settle=m.marginAsset;
      status=m.status==="TRADING"?"ACTIVE":"INACTIVE"; linear=m.underlyingType==="COIN";
      perpetual=m.contractType==="PERPETUAL"; onboardMs=Number(m.onboardDate);
    } else if (exchange === "BITGET") {
      native=m.symbol; base=m.baseCoin; quote=m.quoteCoin; settle=m.settleCoin;
      // Bitget's current contract inventory omits settleCoin and launchTime;
      // supportMarginCoins is its settlement-asset declaration.
      settle=settle || (Array.isArray(m.supportMarginCoins)&&m.supportMarginCoins.includes("USDT")?"USDT":null);
      status=m.symbolStatus==="normal"?"ACTIVE":"INACTIVE";
      linear=m.quoteCoin==="USDT"&&settle==="USDT";
      perpetual=m.symbolType==="perpetual" || m.expireDate==="" || m.expireDate==null;
      onboardMs=epochMs(m.launchTime || m.creationTime);
    } else if (exchange === "GATE") {
      native=m.name; base=m.name?.replace(/_USDT$/,""); quote="USDT"; settle=m.in_delisting===false?"USDT":null;
      status=m.in_delisting===false?"ACTIVE":"INACTIVE"; linear=m.type==="direct";
      perpetual=!!m.name?.endsWith("_USDT"); onboardMs=epochMs(m.create_time);
    } else if (exchange === "KUCOIN") {
      native=m.symbol; base=m.baseCurrency; quote=m.quoteCurrency; settle=m.settleCurrency;
      status=m.status==="Open"?"ACTIVE":"INACTIVE"; linear=m.isInverse===false;
      perpetual=!m.expireDate; onboardMs=epochMs(m.launchTime || m.listingTime);
    } else if (exchange === "MEXC") {
      native=m.symbol; base=m.baseCoin; quote=m.quoteCoin; settle=m.settleCoin;
      status=Number(m.state)===0?"ACTIVE":"INACTIVE";
      // Contract-detail exposes quoteCoin/settleCoin, not isInverse.
      linear=m.quoteCoin==="USDT"&&m.settleCoin==="USDT";
      perpetual=String(m.symbol||"").endsWith("_USDT"); onboardMs=Number(m.launchTime || m.createTime || 0);
      if (onboardMs && onboardMs < 1e12) onboardMs *= 1000;
    } else {
      native=m.instId;
      const family=typeof m.instFamily==="string"?m.instFamily.split("-"):[];
      base=m.baseCcy || (family.length===2?family[0]:"");
      quote=m.quoteCcy || (family.length===2?family[1]:"");
      settle=m.settleCcy;
      status=m.state==="live"?"ACTIVE":"INACTIVE"; linear=m.ctType==="linear";
      perpetual=m.instType==="SWAP"; onboardMs=epochMs(m.listTime);
    }
    if (!Number.isSafeInteger(onboardMs) || onboardMs < 0) onboardMs = 0;
    base=ASSET_ALIASES[base] || base;
    const item=market(exchange,native,base,{base,quote,settle,status,linear,perpetual,onboardMs},nowMs);
    if (item) out.push(item);
  }
  const seen = new Set();
  for (const m of out) {
    if (seen.has(m.native)) throw new TypeError(exchange + " duplicate native market");
    seen.add(m.native);
  }
  return out.sort((a,b)=>a.native.localeCompare(b.native));
}


export function filterPausedMarkets(markets, paused) {
  const blocked=paused instanceof Set?paused:new Set(paused||[]);
  const active=[],excluded=[];
  for(const m of markets) {
    if(blocked.has(m.symbol)||blocked.has(m.native)) excluded.push(m);
    else active.push(m);
  }
  return {active,paused:excluded.length};
}
function record(exchange, native, ts, side, price, size, tradeId) {
  ts=Number(ts); price=Number(price); size=Number(size);
  if (!Number.isSafeInteger(ts) || ts < 1e12 || !finitePositive(price) ||
      !finitePositive(size) || !["buy","sell"].includes(side)) return null;
  return { exchange, native, ts, side, price, size, trade_id:tradeId==null?null:String(tradeId) };
}
export function normalizeTrades(exchange, raw) {
  const out=[];
  try {
    if (exchange==="BINANCE") {
      const d=raw?.data || raw;
      if (d.e!=="aggTrade" && d.e!=="trade") return out;
      const r=record(exchange,d.s,d.T,d.m?"sell":"buy",d.p,d.q,d.a??d.t); if(r) out.push(r);
    } else if (exchange==="BITGET") {
      for (const d of raw?.data || []) {
        const r=record(exchange,d.instId || raw?.arg?.instId || raw?.arg?.symbol,d.ts || d.T,
          d.side || d.S,d.price || d.p,d.size || d.v,d.i??d.tradeId??d.trade_id); if(r) out.push(r);
      }
    } else if (exchange==="GATE") {
      const payload=raw?.result ?? raw?.data;
      for(const d of (Array.isArray(payload)?payload:[payload])) {
        if(!d) continue;
        const signed=Number(d.size);
        const r=record(exchange,d.contract||raw?.contract,
          Number(d.create_time_ms||d.time_ms||d.create_time*1000),
          signed>0?"buy":"sell",d.price,Math.abs(signed),d.id);
        if(r) out.push(r);
      }
    } else if (exchange==="KUCOIN") {
      const d=raw?.data || raw;
      const rawTs=Number(d.ts || d.time);
      const ts=rawTs>1e15?Math.floor(rawTs/1e6):rawTs>1e12?rawTs:rawTs*1000;
      const r=record(exchange,d.symbol || raw?.subject?.split(":").at(-1),ts,d.side,d.price,d.size,d.tradeId??d.matchId); if(r) out.push(r);
    } else if (exchange==="MEXC") {
      const d=raw?.data || raw;
      for (const t of (Array.isArray(d.deals)?d.deals:[d])) {
        const r=record(exchange,d.symbol || raw?.symbol,Number(t.t || t.ts),
          Number(t.T)===1?"buy":Number(t.T)===2?"sell":"",t.p,t.v,t.i??t.id??t.tradeId);
        if(r) out.push(r);
      }
    } else if (exchange==="OKX") {
      for (const d of raw?.data || []) {
        const r=record(exchange,d.instId || raw?.arg?.instId,d.ts,d.side,d.px,d.sz,d.tradeId); if(r) out.push(r);
      }
    }
  } catch { return []; }
  return out;
}

export function normalizeNativeCandle(exchange, raw) {
  if(exchange!=="BINANCE"||raw?.e!=="kline"||raw?.k?.i!=="5m"||raw.k.x!==true) return null;
  const k=raw.k,open_ms=Number(k.t),open=Number(k.o),high=Number(k.h),low=Number(k.l),
    close=Number(k.c),volume=Number(k.v),buy_volume=Number(k.V),trade_count=Number(k.n);
  if(!Number.isSafeInteger(open_ms)||open_ms%STEP_MS!==0||
    ![open,high,low,close,volume,buy_volume,trade_count].every(Number.isFinite)||
    open<=0||low<=0||high<Math.max(open,close)||low>Math.min(open,close)||
    volume<=0||buy_volume<0||buy_volume>volume||!Number.isSafeInteger(trade_count)||trade_count<1||
    typeof k.s!=="string") return null;
  return {native:k.s,bar:{open_ms,open,high,low,close,volume,buy_volume,
    sell_volume:volume-buy_volume,trade_count,final:true}};
}

export function updateCandle(candles, trade) {
  const bucket=Math.floor(trade.ts/STEP_MS)*STEP_MS;
  const last=candles.at(-1);
  if (last && bucket < last.open_ms) return { changed:false, closed:null };
  if (!last || bucket > last.open_ms) {
    const gap=!!last && bucket>last.open_ms+STEP_MS;
    const closed=last && last.open_ms+STEP_MS<=bucket?last:null;
    candles.push({open_ms:bucket,open:trade.price,high:trade.price,low:trade.price,
      close:trade.price,volume:trade.size,buy_volume:trade.side==="buy"?trade.size:0,
      sell_volume:trade.side==="sell"?trade.size:0,trade_count:1,final:false});
    while(candles.length>25) candles.shift();
    return {changed:true,closed,gap};
  }
  last.high=Math.max(last.high,trade.price); last.low=Math.min(last.low,trade.price);
  last.close=trade.price; last.volume+=trade.size;
  if(trade.side==="buy") last.buy_volume+=trade.size; else last.sell_volume+=trade.size;
  last.trade_count+=1;
  return {changed:true,closed:null};
}
export function finalizeCandles(candles, nowMs) {
  const latest=Math.floor(nowMs/STEP_MS)*STEP_MS-STEP_MS;
  return candles.filter(c=>c.open_ms<=latest && c.open_ms+STEP_MS<=nowMs)
    .slice(-24).map(c=>({...c,final:true}));
}
export function qualityConfirmation(closed, side) {
  if (!Array.isArray(closed)||closed.length!==24||!["LONG","SHORT"].includes(side)) return false;
  if(closed.some((bar,i)=>i>0&&bar.open_ms-closed[i-1].open_ms!==STEP_MS)) return false;
  const c=closed.at(-1), sign=side==="LONG"?1:-1;
  if (![c.open,c.high,c.low,c.close].every(Number.isFinite) || c.high<=c.low ||
      sign*(c.close-c.open)<=0 || Math.abs(c.close-c.open)/(c.high-c.low)<0.35) return false;
  const prior=closed.slice(0,-1).map(x=>x.close);
  const recent=prior.slice(-6).reduce((a,b)=>a+b,0)/6;
  const earlier=prior.slice(-12,-6).reduce((a,b)=>a+b,0)/6;
  const edge=prior.slice(-6);
  return sign*(recent-earlier)>0 && (side==="LONG"?c.close>Math.max(...edge):c.close<Math.min(...edge));
}
export function prefilterCandidate(market, candles, params=DEFAULT_PARAMS, nowMs=Date.now()) {
  const bars=finalizeCandles(candles,nowMs);
  if (bars.length!==24) return null;
  const last=bars.at(-1), prior=bars.slice(0,-1);
  const volumes=prior.map(x=>x.volume), mean=volumes.reduce((a,b)=>a+b,0)/volumes.length;
  const variance=volumes.reduce((a,b)=>a+(b-mean)**2,0)/volumes.length;
  const z=(last.volume-mean)/(Math.sqrt(variance)||1);
  if(z<params.vol_z_min) return null;
  const sides=["LONG","SHORT"].filter(side=>qualityConfirmation(bars,side));
  if(!sides.length) return null;
  return {market,sides,z,bar_open_ms:last.open_ms,close:last.close,volume:last.volume};
}

export function confirmDirectionalCandidate(preliminary, directional, params=DEFAULT_PARAMS) {
  if(!preliminary||!directional||directional.open_ms!==preliminary.bar_open_ms) return null;
  const {buy_volume,sell_volume}=directional;
  const volume=preliminary.volume;
  if(!Number.isFinite(volume)||volume<=0||!Number.isFinite(buy_volume)||!Number.isFinite(sell_volume)||
    buy_volume<0||sell_volume<0||Math.abs(buy_volume+sell_volume-volume)>volume*1e-9) return null;
  const tbr=buy_volume/volume;
  const side=tbr>=params.tbr_long_min?"LONG":tbr<=params.tbr_short_max?"SHORT":null;
  if(!preliminary.sides.includes(side)) return null;
  const {market,z,bar_open_ms,close}=preliminary;
  return {market,side,score:Math.min(z,6)*Math.abs(tbr-0.5),bar_open_ms,close,
    volume_z:Number(z.toFixed(6)),taker_buy_ratio:Number(tbr.toFixed(6))};
}

export function candidateFor(market, candles, params=DEFAULT_PARAMS, nowMs=Date.now()) {
  const preliminary=prefilterCandidate(market,candles,params,nowMs);
  if(!preliminary) return null;
  return confirmDirectionalCandidate(preliminary,
    candles.findLast(bar=>bar.open_ms===preliminary.bar_open_ms),params);
}

export async function scanCandidates(markets, readCandles, readDirectional, params, nowMs) {
  const confirmed=[];
  const metrics={markets:0,missing_candles:0,shortlisted:0,missing_directional:0};
  for(const market of markets) {
    metrics.markets++;
    const candles=await readCandles(market);
    if(!candles){metrics.missing_candles++;continue;}
    const preliminary=prefilterCandidate(market,candles,params,nowMs);
    if(!preliminary) continue;
    metrics.shortlisted++;
    const directional=await readDirectional(market,preliminary.bar_open_ms);
    if(!directional){metrics.missing_directional++;continue;}
    const candidate=confirmDirectionalCandidate(preliminary,directional,params);
    if(candidate) confirmed.push(candidate);
  }
  return {confirmed,metrics};
}

export function rankAndDeduplicate(candidates) {
  const sorted=[...candidates].sort((a,b)=>b.score-a.score||
    a.market.base.localeCompare(b.market.base)||a.market.exchange.localeCompare(b.market.exchange)||
    a.market.native.localeCompare(b.market.native));
  const seen=new Set(), out=[];
  for(const c of sorted) if(!seen.has(c.market.base)) { seen.add(c.market.base); out.push(c); }
  return out;
}
export function signalPayload(candidate, entry, nowMs, params=DEFAULT_PARAMS) {
  if(!finitePositive(entry)||!candidate||!["LONG","SHORT"].includes(candidate.side)) throw new TypeError("Invalid candidate");
  const sign=candidate.side==="LONG"?1:-1;
  const sl=entry*(1-sign*params.sl_pct), tp1=entry*(1+sign*params.tp1_pct), tp2=entry*(1+sign*params.tp2_pct);
  if(!(sl>0) || !(candidate.side==="LONG"?sl<entry&&entry<tp1&&tp1<=tp2:tp2<=tp1&&tp1<entry&&entry<sl))
    throw new TypeError("Invalid protective levels");
  const bucket=Math.floor(nowMs/STEP_MS);
  const created=new Date(nowMs).toISOString();
  return {
    signal_id:`${candidate.market.symbol}_${bucket}`, symbol:candidate.market.symbol,
    base:candidate.market.base,quote:"USDT",side:candidate.side,market_type:"FUTURES",
    exchange:candidate.market.exchange,timeframe:"5m",entry,entry_price:entry,
    sl,active_sl:sl,stop_loss:sl,tp1,tp1_price:tp1,tp2,tp2_price:tp2,tp1_hit:false,
    tbr:candidate.taker_buy_ratio,vol_z:candidate.volume_z,global_status:"OPEN",
    ttl_seconds:params.ttl_seconds,created_at:created,
    expires_at:new Date(nowMs+params.ttl_seconds*1000).toISOString(),
    signal_bar_open_ms:candidate.bar_open_ms,quality_policy:QUALITY_POLICY,
    validation_status:"UNVALIDATED",execution_mode:"SIGNAL_ONLY"
  };
}

export const WS = Object.freeze({
  BINANCE:"wss://fstream.binance.com/market/ws",
  BITGET:"wss://ws.bitget.com/v2/ws/public",
  GATE:"wss://fx-ws.gateio.ws/v4/ws/usdt",
  KUCOIN:"wss://ws-api-futures.kucoin.com/",
  MEXC:"wss://contract.mexc.com/edge",
  OKX:"wss://ws.okx.com:8443/ws/v5/public",
});
export function subscriptionMessages(exchange, markets) {
  const chunk=(a,n)=>Array.from({length:Math.ceil(a.length/n)},(_,i)=>a.slice(i*n,(i+1)*n));
  if(exchange==="BINANCE") return chunk(markets.map(m=>m.native.toLowerCase()+"@kline_5m"),100)
    .map((params,i)=>JSON.stringify({method:"SUBSCRIBE",params,id:i+1}));
  if(exchange==="BITGET") return chunk(markets.map(m=>({instType:"usdt-futures",topic:"publicTrade",symbol:m.native})),50)
    .map(args=>JSON.stringify({op:"subscribe",args}));
  if(exchange==="GATE") return chunk(markets.map(m=>m.native),50)
    .map((payload,i)=>JSON.stringify({time:Math.floor(Date.now()/1000),channel:"futures.trades",event:"subscribe",payload,id:i+1}));
  if(exchange==="KUCOIN") return markets.map(m=>JSON.stringify({id:crypto.randomUUID(),type:"subscribe",
    topic:`/contractMarket/execution:${m.native}`,privateChannel:false,response:true}));
  if(exchange==="MEXC") return markets.map(m=>JSON.stringify({method:"sub.deal",param:{symbol:m.native,reduce:false}}));
  if(exchange==="OKX") return chunk(markets.map(m=>({channel:"trades",instId:m.native})),50)
    .map(args=>JSON.stringify({op:"subscribe",args}));
  throw new TypeError("Unsupported exchange");
}
