import {
  EXCHANGES, WS, STEP_MS, DEFAULT_PARAMS, validateParams, discoverMarkets,
  normalizeTrades, updateCandle, finalizeCandles, candidateFor, rankAndDeduplicate,
  signalPayload, subscriptionMessages, filterPausedMarkets,
} from "./core.mjs";
import { readScannerConfiguration, publishCandidate } from "./supabase.mjs";

const HOSTS = new Set([
  "fstream.binance.com","api.binance.com","ws.bitget.com","api.bitget.com",
  "fx-ws.gateio.ws","api.gateio.ws","ws-api-futures.kucoin.com","push-futures.kucoin.com","api-futures.kucoin.com",
  "contract.mexc.com","www.okx.com","ws.okx.com",
]);
const CONTROL_PATHS = new Set(["/control/start","/control/stop","/health","/status"]);
const CACHE_VERSION=2;
const CACHE_FLUSH_MS=60_000;
const MARKET_REFRESH_MS=15*60_000;
const FEED_FRESH_MS=90_000;
const MAX_SOCKET_AGE_MS=14*60_000;
const RECONNECT_BASE_MS=1_000;
const RECONNECT_MAX_MS=60_000;
const ACTIVE_SIGNAL_POLICY="signal-only-no-orders";

function authorized(request, env) {
  const token=env.SCANNER_CONTROL_TOKEN;
  if(!token) return false;
  const header=request.headers.get("authorization")||"";
  return header==="Bearer "+token;
}
function safeHost(url) {
  const u=new URL(url);
  if(u.protocol!=="wss:" || !HOSTS.has(u.hostname)) throw new Error("Exchange host is not allowlisted");
  return u.toString();
}
function timeNow(){ return Date.now(); }
function exchangeRest(exchange) {
  const root={
    BINANCE:"https://fapi.binance.com/fapi/v1/exchangeInfo",
    BITGET:"https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES",
    GATE:"https://api.gateio.ws/api/v4/futures/usdt/contracts",
    KUCOIN:"https://api-futures.kucoin.com/api/v1/contracts/active",
    MEXC:"https://contract.mexc.com/api/v1/contract/detail",
    OKX:"https://www.okx.com/api/v5/public/instruments?instType=SWAP",
  }[exchange];
  if(!root) throw new Error("Unknown exchange");
  return root;
}
async function fetchInventory(exchange, nowMs) {
  const response=await fetch(exchangeRest(exchange),{headers:{"Accept":"application/json"},signal:AbortSignal.timeout(12000)});
  if(!response.ok) throw new Error(exchange+" market discovery HTTP "+response.status);
  return discoverMarkets(exchange,await response.json(),nowMs);
}
async function kucoinEndpoint() {
  const response=await fetch("https://api-futures.kucoin.com/api/v1/bullet-public",{method:"POST",
    headers:{"Accept":"application/json","Content-Type":"application/json"},body:"{}",signal:AbortSignal.timeout(8000)});
  if(!response.ok) throw new Error("KuCoin public token HTTP "+response.status);
  const body=await response.json();
  const data=body?.data, server=data?.instanceServers?.[0];
  if(body?.code!=="200000" || !data?.token || !server?.endpoint) throw new Error("KuCoin public token unavailable");
  const url=new URL(server.endpoint);
  if(!HOSTS.has(url.hostname)) throw new Error("KuCoin WebSocket host not allowlisted");
  url.searchParams.set("token",data.token);
  url.searchParams.set("connectId",crypto.randomUUID());
  return {url:url.toString(),pingMs:Math.max(5000,Number(server.pingInterval)||18000)};
}
async function socketUrl(exchange) {
  if(exchange==="KUCOIN") return kucoinEndpoint();
  return {url:safeHost(WS[exchange]),pingMs:exchange==="MEXC"?15_000:25_000};
}
function closeCodeRetry(code) { return code!==1000 && code!==1001; }

export class ScannerDO {
  constructor(ctx,env) {
    this.ctx=ctx; this.env=env; this.enabled=false; this.stopped=false;
    this.markets=Object.fromEntries(EXCHANGES.map(x=>[x,[]]));
    this.byNative=Object.fromEntries(EXCHANGES.map(x=>[x,new Map()]));
    this.candles=new Map(); this.latest=new Map(); this.recentTradeIds=new Map(); this.sockets=new Map();
    this.feed={}; this.pausedCounts=Object.fromEntries(EXCHANGES.map(x=>[x,0])); this.inventoryOk=Object.fromEntries(EXCHANGES.map(x=>[x,false])); this.reconnects={}; this.failures={}; this.lastRefresh=0; this.lastFlush=0;
    this.lastEvaluatedBucket=-1; this.startedAt=0; this.pausedSymbols=new Set(); this.initialized=false;
    this.ready=this.ctx.blockConcurrencyWhile(async()=>{await this.initialize();});
  }
  async initialize(){
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS scanner_cache (exchange TEXT PRIMARY KEY, version INTEGER NOT NULL, payload TEXT NOT NULL, updated_ms INTEGER NOT NULL)");
    for(const row of this.ctx.storage.sql.exec("SELECT exchange, version, payload FROM scanner_cache").toArray()){
      if(row.version!==CACHE_VERSION||!EXCHANGES.includes(row.exchange)) continue;
      try {
        const parsed=JSON.parse(row.payload);
        for(const [native,bars] of Object.entries(parsed||{})) {
          if(!bars||!Array.isArray(bars.candles)||bars.candles.length>25) continue;
          const safe=bars.candles.filter(c=>Number.isSafeInteger(c.open_ms)&&[c.open,c.high,c.low,c.close,c.volume,c.buy_volume,c.sell_volume].every(Number.isFinite));
          const key=row.exchange+":"+native;
          this.candles.set(key,safe);
          if(Array.isArray(bars.recent_ids)) this.recentTradeIds.set(key,bars.recent_ids.filter(x=>typeof x==="string").slice(-32));
        }
      } catch { this.failures.cache_restore=(this.failures.cache_restore||0)+1; }
    }
    this.initialized=true;
  }
  async fetch(request) {
    await this.ready;
    if(!authorized(request,this.env)) return new Response("Unauthorized",{status:401});
    const url=new URL(request.url);
    if(!CONTROL_PATHS.has(url.pathname)) return new Response("Not found",{status:404});
    if(url.pathname==="/health"||url.pathname==="/status") return Response.json(this.status());
    if(url.pathname==="/control/start"&&request.method==="POST") {
      if(this.env.SCANNER_ENABLED!=="true") return Response.json({enabled:false,reason:"SCANNER_ENABLED is not true"},{status:409});
      await this.start(); return Response.json(this.status());
    }
    if(url.pathname==="/control/stop"&&request.method==="POST") {
      await this.stop(); return Response.json(this.status());
    }
    return new Response("Method not allowed",{status:405});
  }
  status(){
    return {service:"rupaiyya-six-exchange-scanner",enabled:this.enabled,stopped:this.stopped,
      publish_enabled:this.env.PUBLISH_ENABLED==="true",policy:ACTIVE_SIGNAL_POLICY,
      exchanges:Object.fromEntries(EXCHANGES.map(x=>[x,{markets:this.markets[x]?.length||0,
        connected:!!this.sockets.get(x),last_message_ms:this.feed[x]?.last_message_ms||null,
        subscribed:this.feed[x]?.subscribed||0,reconnects:this.reconnects[x]||0,inventory_ok:this.inventoryOk[x]===true,paused:this.pausedCounts[x]||0,
        acknowledged:this.feed[x]?.acked?.size||0,last_error:this.feed[x]?.last_error||null}])),
      cache_series:this.candles.size,paused_symbols:this.pausedSymbols.size,started_at:this.startedAt||null};
  }
  async start(){
    if(this.enabled) return;
    this.enabled=true; this.stopped=false; this.startedAt=timeNow();
    await this.refreshMarkets(true);
    for(const exchange of EXCHANGES) {
      if(this.markets[exchange].length) await this.connect(exchange);
      else this.feed[exchange]={connected:true,subscribed:0,subscribed_ack:true,acked:new Set()};
    }
    await this.ctx.storage.setAlarm(timeNow()+10_000);
  }
  async stop(){
    this.stopped=true; this.enabled=false;
    for(const socket of this.sockets.values()) try{socket.close(1000,"operator stop");}catch{}
    this.sockets.clear();
    await this.flushCache();
    await this.ctx.storage.deleteAlarm();
  }
  async refreshMarkets(force=false){
    const now=timeNow();
    if(!force&&now-this.lastRefresh<MARKET_REFRESH_MS) return;
    const configuration=await readScannerConfiguration(this.env);
    this.pausedSymbols=configuration.paused;
    const inventories=await Promise.allSettled(EXCHANGES.map(x=>fetchInventory(x,now)));
    let failed=false;
    for(let i=0;i<EXCHANGES.length;i++){
      const ex=EXCHANGES[i],r=inventories[i];
      if(r.status!=="fulfilled") { this.inventoryOk[ex]=false; this.failures["inventory_"+ex]=(this.failures["inventory_"+ex]||0)+1; failed=true; continue; }
      this.inventoryOk[ex]=true;
      const filtered=filterPausedMarkets(r.value,this.pausedSymbols);
      this.pausedCounts[ex]=filtered.paused;
      this.markets[ex]=filtered.active;
      this.byNative[ex]=new Map(filtered.active.map(m=>[m.native,m]));
    }
    const activeKeys=new Set(EXCHANGES.flatMap(ex=>this.markets[ex].map(m=>ex+":"+m.native)));
    for(const key of this.candles.keys()) if(!activeKeys.has(key)) this.candles.delete(key);
    for(const key of this.latest.keys()) if(!activeKeys.has(key)) this.latest.delete(key);
    for(const key of this.recentTradeIds.keys()) if(!activeKeys.has(key)) this.recentTradeIds.delete(key);
    if(!failed) this.lastRefresh=now;
  }
  async connect(exchange){
    if(!this.enabled||this.stopped||this.sockets.get(exchange)) return;
    try {
      const options=await socketUrl(exchange);
      const ws=new WebSocket(safeHost(options.url));
      ws.binaryType="arraybuffer";
      this.sockets.set(exchange,ws);
      this.feed[exchange]={...(this.feed[exchange]||{}),connected:false,subscribed:0,subscribed_ack:false,last_error:null,
        opened_ms:timeNow(),ping_ms:options.pingMs,last_ping_ms:0};
      ws.addEventListener("open",()=>{
        if(!this.enabled||this.sockets.get(exchange)!==ws){try{ws.close(1000,"stale socket");}catch{}return;}
        this.feed[exchange].connected=true;
        this.subscribe(exchange,ws).catch(e=>this.failSocket(exchange,ws,e));
      });
      ws.addEventListener("message",event=>this.onMessage(exchange,event.data));
      ws.addEventListener("error",()=>{this.feed[exchange].last_error="socket_error";});
      ws.addEventListener("close",event=>{
        if(this.sockets.get(exchange)===ws)this.sockets.delete(exchange);
        if(this.feed[exchange]) this.feed[exchange].connected=false;
        if(this.enabled&&!this.stopped&&closeCodeRetry(event.code)) this.scheduleReconnect(exchange);
      });
    } catch(e) { this.failures["connect_"+exchange]=(this.failures["connect_"+exchange]||0)+1; this.scheduleReconnect(exchange); }
  }
  async subscribe(exchange,ws){
    const markets=this.markets[exchange]||[];
    const feed=this.feed[exchange];
    const messages=subscriptionMessages(exchange,markets);
    feed.expected=new Set(markets.map(m=>m.native));
    feed.acked=new Set();
    feed.pendingById=new Map();
    feed.pendingMexc=[];
    let subscribed=0;
    for(const msg of messages){
      if(this.sockets.get(exchange)!==ws||ws.readyState!==WebSocket.OPEN) return;
      const parsed=JSON.parse(msg);
      let nativeIds=[];
      if(exchange==="BINANCE") nativeIds=parsed.params.map(x=>x.split("@")[0].toUpperCase());
      else if(exchange==="BITGET") nativeIds=parsed.args.map(x=>x.symbol);
      else if(exchange==="GATE") nativeIds=parsed.payload;
      else if(exchange==="KUCOIN") nativeIds=[parsed.topic.split(":").at(-1)];
      else if(exchange==="MEXC") nativeIds=[parsed.param.symbol];
      else if(exchange==="OKX") nativeIds=parsed.args.map(x=>x.instId);
      const id=parsed.id;
      if(id!==undefined) feed.pendingById.set(String(id),nativeIds);
      if(exchange==="KUCOIN") feed.pendingById.set(String(parsed.id),nativeIds);
      if(exchange==="MEXC") feed.pendingMexc.push(nativeIds[0]);
      ws.send(msg);
      subscribed+=nativeIds.length;
      feed.subscribed=subscribed;
      // MEXC acknowledges without a request id, so keep exactly one outstanding
      // subscription at a time to associate success/failure with the correct market.
      const waitFor=exchange==="MEXC"?[nativeIds[0]]:nativeIds;
      await this.waitForAcks(exchange,waitFor,ws,8000);
      const delay=exchange==="BINANCE"?250:exchange==="OKX"||exchange==="BITGET"?350:
        exchange==="GATE"?100:exchange==="MEXC"?25:10;
      await new Promise(resolve=>setTimeout(resolve,delay));
    }
    feed.subscribed=subscribed;
    if(feed.expected.size!==feed.subscribed||feed.expected.size!==feed.acked.size)
      throw new Error("exchange subscription coverage mismatch");
    feed.subscribed_ack=true;
  }
  async waitForAcks(exchange,nativeIds,ws,timeoutMs){
    if(!nativeIds.length) return;
    const deadline=timeNow()+timeoutMs;
    while(timeNow()<deadline){
      if(this.sockets.get(exchange)!==ws||ws.readyState!==WebSocket.OPEN) throw new Error("socket closed while subscribing");
      const acked=this.feed[exchange]?.acked||new Set();
      if(nativeIds.every(id=>acked.has(id))) return;
      await new Promise(resolve=>setTimeout(resolve,25));
    }
    throw new Error(exchange+" subscription acknowledgement timeout");
  }
  acknowledge(exchange,raw){
    const feed=this.feed[exchange];
    if(!feed)return;
    let ids=[];
    if(exchange==="BINANCE"&&raw?.result===null&&raw?.id!==undefined)
      ids=feed.pendingById.get(String(raw.id))||[];
    else if(exchange==="BITGET"&&raw?.event==="subscribe")
      ids=[raw?.arg?.symbol||raw?.arg?.instId].filter(Boolean);
    else if(exchange==="GATE"&&raw?.event==="subscribe"&&raw?.result?.status==="success")
      ids=feed.pendingById.get(String(raw.id))||[];
    else if(exchange==="KUCOIN"&&raw?.type==="ack")
      ids=feed.pendingById.get(String(raw.id))||[];
    else if(exchange==="MEXC"&&raw?.channel==="rs.sub.deal"&&raw?.data==="success")
      ids=[feed.pendingMexc.shift()].filter(Boolean);
    else if(exchange==="OKX"&&raw?.event==="subscribe")
      ids=[raw?.arg?.instId].filter(Boolean);
    else if(raw?.event==="error"||raw?.channel==="rs.error")
      throw new Error(exchange+" rejected subscription");
    for(const id of ids) if(feed.expected?.has(id)) feed.acked.add(id);
    if(feed.expected?.size===feed.acked?.size) feed.subscribed_ack=true;
  }
  async failSocket(exchange,ws,error){
    this.feed[exchange].last_error=String(error?.message||error).slice(0,160);
    try{ws.close(1011,"subscription failure");}catch{}
  }
  async scheduleReconnect(exchange){
    const n=(this.reconnects[exchange]||0)+1; this.reconnects[exchange]=n;
    const delay=Math.min(RECONNECT_MAX_MS,RECONNECT_BASE_MS*2**Math.min(n-1,6));
    const jitter=Math.floor(Math.random()*Math.max(1,delay/4));
    await this.ctx.storage.setAlarm(timeNow()+delay+jitter);
  }
  onMessage(exchange,data){
    try{
      if(typeof data!=="string") {
        if(data instanceof ArrayBuffer) data=new TextDecoder().decode(data);
        else return;
      }
      if(data.length>2_000_000) throw new Error("oversized exchange message");
      const control=data.trim().toLowerCase();
      if(control==="ping"||control==="pong") {
        this.feed[exchange]={...(this.feed[exchange]||{}),last_message_ms:timeNow()};
        if(control==="ping") this.sockets.get(exchange)?.send("pong");
        return;
      }
      let raw=JSON.parse(data);
      this.feed[exchange]={...(this.feed[exchange]||{}),last_message_ms:timeNow()};
      if(timeNow()-(this.feed[exchange].opened_ms||timeNow())>60_000) this.reconnects[exchange]=0;
      if(exchange==="KUCOIN"&&raw?.type==="welcome") {
        this.feed[exchange].subscribed_ack=true;
        this.feed[exchange].last_message_ms=timeNow(); return;
      }
      if(exchange==="KUCOIN"&&raw?.type==="ping") {
        this.sockets.get(exchange)?.send(JSON.stringify({id:raw.id,type:"pong"}));
        return;
      }
      if(exchange==="MEXC"&&raw?.channel==="pong") return;
      try { this.acknowledge(exchange,raw); } catch(e) {
        this.feed[exchange].last_error=String(e?.message||e).slice(0,160);
        try{this.sockets.get(exchange)?.close(1008,"subscription rejected");}catch{}
        return;
      }
      if((exchange==="BINANCE"&&raw?.id!==undefined&&raw?.result===null)||
         (exchange==="BITGET"&&raw?.event==="subscribe")||
         (exchange==="GATE"&&raw?.event==="subscribe")||
         (exchange==="KUCOIN"&&raw?.type==="ack")||
         (exchange==="MEXC"&&raw?.channel==="rs.sub.deal")||
         (exchange==="OKX"&&raw?.event==="subscribe")) return;
      for(const trade of normalizeTrades(exchange,raw)){
        const market=this.byNative[exchange].get(trade.native);
        if(!market) continue;
        const key=exchange+":"+trade.native;
        if(trade.ts>timeNow()+5000||trade.ts<timeNow()-2*STEP_MS) continue;
        if(trade.trade_id!==null) {
          const recent=this.recentTradeIds.get(key)||[];
          if(recent.includes(trade.trade_id)) continue;
          recent.push(trade.trade_id);
          if(recent.length>32) recent.splice(0,recent.length-32);
          this.recentTradeIds.set(key,recent);
        }
        const bars=this.candles.get(key)||[];
        const update=updateCandle(bars,trade);
        this.candles.set(key,bars);
        this.latest.set(key,{price:trade.price,ts:trade.ts});
        if(update.gap) this.failures.candle_gap=(this.failures.candle_gap||0)+1;
      }
      if(exchange==="BITGET"||exchange==="OKX") raw=null;
    } catch {
      this.failures.invalid_message=(this.failures.invalid_message||0)+1;
    }
  }
  async pingAndRefresh(){
    const now=timeNow();
    if(now-this.lastRefresh>=MARKET_REFRESH_MS) {
      const old=Object.fromEntries(EXCHANGES.map(x=>[x,new Set(this.markets[x].map(m=>m.native))]));
      await this.refreshMarkets();
      for(const ex of EXCHANGES) {
        const current=new Set(this.markets[ex].map(m=>m.native));
        const changed=current.size!==old[ex].size||[...current].some(id=>!old[ex].has(id));
        if(changed) {
          const ws=this.sockets.get(ex);
          if(!current.size) {
            if(ws?.readyState===WebSocket.OPEN) try{ws.close(1012,"all markets paused or unavailable");}catch{}
            this.feed[ex]={connected:true,subscribed:0,subscribed_ack:true,acked:new Set()};
          } else if(ws?.readyState===WebSocket.OPEN) try{ws.close(1012,"market universe refreshed");}catch{}
          else if(this.enabled) await this.connect(ex);
        }
      }
    }
    for(const ex of EXCHANGES) {
      const ws=this.sockets.get(ex);
      if(this.markets[ex].length===0) {
        if(ws) try{ws.close(1012,"no eligible markets");}catch{}
        this.sockets.delete(ex);
        this.feed[ex]={connected:true,subscribed:0,subscribed_ack:true,acked:new Set()};
        continue;
      }
      const opened=this.feed[ex]?.opened_ms||now;
      if(ws&&ws.readyState===WebSocket.OPEN&&now-opened>=MAX_SOCKET_AGE_MS) {
        try{ws.close(1012,"scheduled 14m socket rotation");}catch{}
        continue;
      }
      if(!ws||ws.readyState!==WebSocket.OPEN) { this.sockets.delete(ex); await this.connect(ex); continue; }
      const feed=this.feed[ex]||{};
      if(now-(feed.last_ping_ms||0)>=(feed.ping_ms||25000)) {
        try {
          if(ex==="BITGET"||ex==="OKX") ws.send("ping");
          else if(ex==="GATE") ws.send(JSON.stringify({time:Math.floor(now/1000),channel:"futures.ping"}));
          else if(ex==="MEXC") ws.send(JSON.stringify({method:"ping"}));
          else if(ex==="KUCOIN") ws.send(JSON.stringify({id:String(now),type:"ping"}));
          this.feed[ex]={...feed,last_ping_ms:now};
        } catch { try{ws.close(1011,"heartbeat failed");}catch{} }
      }
    }
  }
  async flushCache(){
    const byExchange=Object.fromEntries(EXCHANGES.map(x=>[x,{}]));
    for(const [key,bars] of this.candles) {
      const idx=key.indexOf(":"); const ex=key.slice(0,idx),native=key.slice(idx+1);
      if(byExchange[ex]) byExchange[ex][native]={candles:bars.slice(-25),recent_ids:(this.recentTradeIds.get(key)||[]).slice(-32)};
    }
    const now=timeNow();
    for(const ex of EXCHANGES) {
      const payload=JSON.stringify(byExchange[ex]);
      this.ctx.storage.sql.exec("INSERT INTO scanner_cache(exchange,version,payload,updated_ms) VALUES(?,?,?,?) ON CONFLICT(exchange) DO UPDATE SET version=excluded.version,payload=excluded.payload,updated_ms=excluded.updated_ms",ex,CACHE_VERSION,payload,now);
    }
    this.lastFlush=now;
  }
  async evaluateBucket(now=timeNow()){
    const bucket=Math.floor(now/STEP_MS);
    if(bucket<=this.lastEvaluatedBucket) return;
    const config=await readScannerConfiguration(this.env);
    this.pausedSymbols=config.paused;
    const params=validateParams({...DEFAULT_PARAMS,...config.params});
    const candidates=[];
    for(const ex of EXCHANGES) {
      for(const market of this.markets[ex]) {
        const bars=this.candles.get(ex+":"+market.native);
        if(!bars||bars.length<24||this.pausedSymbols.has(market.symbol)||this.pausedSymbols.has(market.native)) continue;
        const c=candidateFor(market,bars,params,now);
        if(!c) continue;
        const quote=this.latest.get(ex+":"+market.native);
        if(!quote||now-quote.ts>30_000||Math.abs(quote.price/c.close-1)>0.0015) continue;
        candidates.push({...c,entry:quote.price});
      }
    }
    const ranked=rankAndDeduplicate(candidates);
    this.lastEvaluatedBucket=bucket;
    if(this.env.PUBLISH_ENABLED!=="true"||!ranked.length) return {candidate_count:ranked.length,published:false};
    if(EXCHANGES.some(ex=>!this.inventoryOk[ex]||!this.feed[ex]?.connected||
      this.feed[ex]?.subscribed!==this.markets[ex].length||
      !this.feed[ex]?.subscribed_ack||this.feed[ex]?.acked?.size!==this.markets[ex].length)) {
      return {candidate_count:ranked.length,published:false,reason:"incomplete_feed"};
    }
    const candidate=ranked[0];
    const payload=signalPayload(candidate,candidate.entry,now,params);
    const published=await publishCandidate(this.env,payload);
    return {candidate_count:ranked.length,published,signal_id:published?payload.signal_id:null};
  }
  async alarm(){
    await this.ready;
    if(!this.enabled||this.stopped)return;
    try {
      await this.pingAndRefresh();
      if(timeNow()-this.lastFlush>=CACHE_FLUSH_MS) await this.flushCache();
      if(timeNow()%STEP_MS<60_000) await this.evaluateBucket();
      for(const ex of EXCHANGES) {
        const feed=this.feed[ex]||{};
        if(feed.last_message_ms&&timeNow()-feed.last_message_ms>FEED_FRESH_MS) {
          try{this.sockets.get(ex)?.close(1012,"stale feed");}catch{}
        }
      }
    } catch { this.failures.alarm=(this.failures.alarm||0)+1; }
    await this.ctx.storage.setAlarm(timeNow()+10_000);
  }
}

export default {
  async fetch(request,env) {
    if(!authorized(request,env)) return new Response("Unauthorized",{status:401});
    const id=env.SCANNER.idFromName("global");
    return env.SCANNER.get(id).fetch(request);
  },
  async scheduled(_event,env,ctx) {
    if(env.SCANNER_ENABLED!=="true"||!env.SCANNER_CONTROL_TOKEN) return;
    const id=env.SCANNER.idFromName("global");
    ctx.waitUntil(env.SCANNER.get(id).fetch("https://internal/control/start",{
      method:"POST",headers:{authorization:"Bearer "+env.SCANNER_CONTROL_TOKEN}
    }));
  },
};
