import {
  EXCHANGES, WS, STEP_MS, DEFAULT_PARAMS, validateParams, discoverMarkets,
  normalizeTrades, normalizeNativeCandle, updateCandle, finalizeCandles, scanCandidates, rankAndDeduplicate,
  signalPayload, subscriptionMessages, filterPausedMarkets,
} from "./core.mjs";
import { readScannerConfiguration, publishCandidate } from "./supabase.mjs";
import { createHybridVenueClient } from "./venues.mjs";
import { HybridShadowCycle } from "./hybrid-runtime.mjs";
import { HybridCandleCache } from "./hybrid-cache.mjs";
import { collectClosedCandles } from "./candle-streams.mjs";

const HOSTS = new Set([
  "fstream.binance.com","api.binance.com","ws.bitget.com","api.bitget.com",
  "fx-ws.gateio.ws","api.gateio.ws","ws-api-futures.kucoin.com","push-futures.kucoin.com","api-futures.kucoin.com",
  "contract.mexc.com","www.okx.com","ws.okx.com",
]);
const CONTROL_PATHS = new Set(["/control/start","/control/stop","/health","/status"]);
const CACHE_VERSION=2;
const CACHE_FLUSH_MS=60_000;
const ALARM_INTERVAL_MS=15_000;
// Reserve at least ~40% of the Free request allowance and over 90% of the
// Free duration allowance for other Workers. The object also enforces its own
// hard ceilings; Free does not silently upgrade to paid service.
const MAX_ACTIVE_MS_PER_DAY=2*60*60*1000;
const MAX_INCOMING_MESSAGES_PER_DAY=1_000_000;
const MESSAGE_STOP_THRESHOLD=900_000;
const EXCHANGE_MESSAGE_STOP=150_000;
const MAX_ALARMS_PER_DAY=4_000;
const MAX_SCHEDULED_CONTROL_REQUESTS_PER_DAY=1_440;
const MAX_CACHE_BYTES=256*1024*1024;
const BUDGET_KEY="scanner_budget_v1";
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
export async function fetchInventory(exchange, nowMs) {
  const response=await fetch(exchangeRest(exchange),{headers:{"Accept":"application/json"},signal:AbortSignal.timeout(12000)});
  if(!response.ok) {
    const error=new Error(exchange+" market discovery HTTP "+response.status);
    error.status=response.status;
    const retry=Number(response.headers?.get("Retry-After"));
    error.retryMs=response.status===429&&Number.isFinite(retry)&&retry>0
      ?Math.min(retry*1000,60*60_000):response.status===429?15*60_000:
        response.status===403?60*60_000:0;
    throw error;
  }
  return discoverMarkets(exchange,await response.json(),nowMs);
}
async function kucoinEndpoint() {
  const response=await fetch("https://api-futures.kucoin.com/api/v1/bullet-public",{method:"POST",
    headers:{"Accept":"application/json","Content-Type":"application/json"},body:"{}",signal:AbortSignal.timeout(8000)});
  if(!response.ok) {
    const error=new Error("KuCoin public token HTTP "+response.status);
    if(response.status===429) {
      const seconds=Number(response.headers?.get("Retry-After"));
      error.retryMs=Number.isFinite(seconds)&&seconds>0?Math.min(seconds*1000,3600000):900000;
    }
    throw error;
  }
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
    this.feed={}; this.pausedCounts=Object.fromEntries(EXCHANGES.map(x=>[x,0])); this.inventoryOk=Object.fromEntries(EXCHANGES.map(x=>[x,false])); this.inventoryErrors={}; this.inventoryRetryAt={}; this.reconnects={}; this.reconnectAt={}; this.failures={}; this.lastRefresh=0; this.nextRefreshAt=0; this.inventoryRefreshFailures=0; this.lastFlush=0; this.supabaseReadAt=0;
    this.lastEvaluatedBucket=-1; this.startedAt=0; this.pausedSymbols=new Set(); this.initialized=false;
    this.budget={day:null,active_ms:0,running_since_ms:0,incoming_messages:0,incoming_by_exchange:{},alarm_count:0,
      cache_bytes:0,stop_reason:null,cache_flushes:0};
    this.stoppingForBudget=false;
    this.hybridMode=env.HYBRID_SHADOW_ENABLED==="true";
    this.hybridCycle=null; this.hybridBusy=false;
    this.hybridCache=new HybridCandleCache(this.ctx.storage.sql); this.legacyCacheBytes=0;
    this.ready=this.ctx.blockConcurrencyWhile(async()=>{await this.initialize();});
  }
  async initialize(){
    const saved=await this.ctx.storage.get(BUDGET_KEY);
    if(saved&&typeof saved==="object") this.budget={...this.budget,...saved};
    this.rollBudgetDay(timeNow());
    // A DO restart closes its sockets. Conservatively charge the persisted
    // active interval until recovery rather than undercounting Free usage.
    if(this.budget.running_since_ms){
      this.budget.active_ms+=Math.max(0,timeNow()-this.budget.running_since_ms);
      this.budget.running_since_ms=0;
      if(this.budget.active_ms>=MAX_ACTIVE_MS_PER_DAY) this.budget.stop_reason="daily_runtime_limit";
      await this.persistBudget();
    }
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS scanner_cache (exchange TEXT PRIMARY KEY, version INTEGER NOT NULL, payload TEXT NOT NULL, updated_ms INTEGER NOT NULL)");
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS scanner_status (singleton INTEGER PRIMARY KEY CHECK(singleton=1), payload TEXT NOT NULL, updated_ms INTEGER NOT NULL)");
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
    this.legacyCacheBytes=this.ctx.storage.sql.exec("SELECT payload FROM scanner_cache").toArray()
      .reduce((sum,row)=>sum+new TextEncoder().encode(row.payload||"").byteLength,0);
    try { this.hybridCache.initialize(Math.max(0,MAX_CACHE_BYTES-this.legacyCacheBytes)); }
    catch(e) { this.failures.hybrid_cache_restore=(this.failures.hybrid_cache_restore||0)+1;
      this.budget.stop_reason="daily_cache_size_limit"; }
    this.budget.cache_bytes=this.legacyCacheBytes+this.hybridCache.persistedSize;
    if(this.budget.cache_bytes>MAX_CACHE_BYTES)this.budget.stop_reason="daily_cache_size_limit";
    const savedStatus=this.ctx.storage.sql.exec("SELECT payload FROM scanner_status WHERE singleton=1").toArray()[0];
    if(savedStatus) {
      try { const prior=JSON.parse(savedStatus.payload); this.supabaseReadAt=prior?.supabase_shadow_read_at||0;
        if(this.hybridMode&&prior?.last_scan?.mode==="hybrid_shadow") {
          this.lastScanMetrics=prior.last_scan;
          if(prior.last_scan.phase!=="done") this.lastScanMetrics={...prior.last_scan,complete:false,reason:"runtime_restarted",phase:"done"};
        }
      } catch {}
    }
    await this.persistBudget();
    this.initialized=true;
  }
  utcDay(now=timeNow()){return new Date(now).toISOString().slice(0,10);}
  rollBudgetDay(now=timeNow()){
    const day=this.utcDay(now);
    if(this.budget.day===day) return;
    this.budget={day,active_ms:0,running_since_ms:this.enabled?now:0,incoming_messages:0,incoming_by_exchange:{},
      alarm_count:0,cache_bytes:this.budget.cache_bytes||0,stop_reason:null,cache_flushes:0};
  }
  activeMsToday(now=timeNow()){
    this.rollBudgetDay(now);
    return this.budget.active_ms+(this.budget.running_since_ms?Math.max(0,now-this.budget.running_since_ms):0);
  }
  async persistBudget(){await this.ctx.storage.put(BUDGET_KEY,this.budget);}
  async stopForBudget(reason){
    if(this.stoppingForBudget)return;
    this.stoppingForBudget=true;
    this.rollBudgetDay();
    this.budget.active_ms=this.activeMsToday();
    this.budget.running_since_ms=0;
    this.budget.stop_reason=reason;
    this.stopped=true; this.enabled=false;
    for(const socket of this.sockets.values())try{socket.close(1000,"free resource guard: "+reason);}catch{}
    this.sockets.clear();
    try{if(this.hybridMode) await this.saveHybridStatus(); else await this.flushCache();}catch{}
    await this.persistBudget();
    await this.ctx.storage.deleteAlarm();
    this.stoppingForBudget=false;
  }
  async enforceBudget(){
    this.rollBudgetDay();
    const active=this.activeMsToday();
    if(active>=MAX_ACTIVE_MS_PER_DAY){await this.stopForBudget("daily_runtime_limit");return true;}
    if(this.budget.incoming_messages>=MAX_INCOMING_MESSAGES_PER_DAY){await this.stopForBudget("daily_websocket_message_limit");return true;}
    if(this.budget.alarm_count>=MAX_ALARMS_PER_DAY){await this.stopForBudget("daily_alarm_limit");return true;}
    return false;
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
        subscribed:this.feed[x]?.subscribed||0,subscription_expected:this.feed[x]?.expected?.size||this.markets[x]?.length||0,
        subscription_cursor:this.feed[x]?.subscription_cursor||0,subscription_message_count:this.feed[x]?.subscription_message_count||0,
        reconnects:this.reconnects[x]||0,incoming_messages_today:this.budget.incoming_by_exchange?.[x]||0,
        exchange_message_limit:EXCHANGE_MESSAGE_STOP,inventory_ok:this.inventoryOk[x]===true,inventory_error:this.inventoryErrors[x]||null,
        paused:this.pausedCounts[x]||0,acknowledged:this.feed[x]?.acked?.size||0,last_close_code:this.feed[x]?.last_close_code||null,
        subscription_complete:!!this.feed[x]?.subscribed_ack&&this.feed[x]?.subscribed===(this.markets[x]?.length||0)&&
          this.feed[x]?.acked?.size===(this.markets[x]?.length||0),last_error:this.feed[x]?.last_error||null}])),
      last_scan:this.lastScanMetrics||null,cache_series:this.candles.size,
      hybrid_cache:{series:this.hybridCache.size,persisted_bytes:this.hybridCache.persistedSize,rows_written_since_restore:this.hybridCache.rowsWritten,rejected_on_restore:this.hybridCache.rejected},paused_symbols:this.pausedSymbols.size,started_at:this.startedAt||null,
      supabase_shadow_read_at:this.supabaseReadAt||null,
      resource_guard:{plan_target:"workers_free",utc_day:this.budget.day,active_ms_today:this.activeMsToday(),
        max_active_ms_per_day:MAX_ACTIVE_MS_PER_DAY,incoming_messages_today:this.budget.incoming_messages,
        max_incoming_messages_per_day:MAX_INCOMING_MESSAGES_PER_DAY,automatic_message_stop_at:MESSAGE_STOP_THRESHOLD,
        estimated_message_request_units:Math.ceil(this.budget.incoming_messages/20),
        alarm_count_today:this.budget.alarm_count,max_alarms_per_day:MAX_ALARMS_PER_DAY,
        estimated_total_request_units_upper_bound:Math.ceil(this.budget.incoming_messages/20)+this.budget.alarm_count+MAX_SCHEDULED_CONTROL_REQUESTS_PER_DAY,
        control_request_bound_per_day:MAX_SCHEDULED_CONTROL_REQUESTS_PER_DAY,
        cache_bytes:this.budget.cache_bytes,max_cache_bytes:MAX_CACHE_BYTES,
        cache_flushes_today:this.budget.cache_flushes,auto_stop_reason:this.budget.stop_reason}};
  }
  async start(){
    if(this.enabled) return;
    this.rollBudgetDay();
    if(this.budget.stop_reason||this.activeMsToday()>=MAX_ACTIVE_MS_PER_DAY||
       this.budget.incoming_messages>=MESSAGE_STOP_THRESHOLD||this.budget.cache_bytes>MAX_CACHE_BYTES)return;
    if(this.hybridMode&&this.env.PUBLISH_ENABLED==="true") throw new Error("Hybrid runtime is shadow-only");
    this.enabled=true; this.stopped=false; this.startedAt=timeNow();
    this.budget.running_since_ms=this.startedAt;
    await this.persistBudget();
    try {
      if(this.hybridMode) {
        this.hybridCycle=null;
        await this.ctx.storage.setAlarm(timeNow()+1000);
        return;
      }
      await this.refreshMarkets(true);
      for(const exchange of EXCHANGES) {
        if(this.markets[exchange].length) await this.connect(exchange);
        else this.feed[exchange]={connected:true,subscribed:0,subscribed_ack:true,acked:new Set()};
      }
      await this.ctx.storage.setAlarm(timeNow()+ALARM_INTERVAL_MS);
    } catch(e) {
      await this.stop();
      throw e;
    }
  }
  async stop(){
    this.rollBudgetDay();
    if(this.budget.running_since_ms)this.budget.active_ms=this.activeMsToday();
    this.budget.running_since_ms=0;
    this.stopped=true; this.enabled=false;
    for(const socket of this.sockets.values()) try{socket.close(1000,"operator stop");}catch{}
    this.sockets.clear();
    try{if(this.hybridMode) await this.saveHybridStatus(); else await this.flushCache();}finally{
      await this.persistBudget();
      await this.ctx.storage.deleteAlarm();
    }
  }
  async refreshMarkets(force=false){
    const now=timeNow();
    if(!force&&now<this.nextRefreshAt) return;
    const configuration=await readScannerConfiguration(this.env);
    this.supabaseReadAt=now;
    this.pausedSymbols=configuration.paused;
    const inventories=await Promise.allSettled(EXCHANGES.map(x=>
      now<(this.inventoryRetryAt[x]||0)?Promise.reject(new Error(x+" inventory cooldown")):fetchInventory(x,now)));
    let failed=false;
    for(let i=0;i<EXCHANGES.length;i++){
      const ex=EXCHANGES[i],r=inventories[i];
      if(r.status!=="fulfilled") {
        this.inventoryOk[ex]=false;
        this.inventoryErrors[ex]=String(r.reason?.message||r.reason||"inventory request failed").slice(0,160);
        if(r.reason?.retryMs) this.inventoryRetryAt[ex]=now+r.reason.retryMs;
        this.failures["inventory_"+ex]=(this.failures["inventory_"+ex]||0)+1;
        failed=true; continue;
      }
      this.inventoryErrors[ex]=null;
      this.inventoryRetryAt[ex]=0;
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
    this.lastRefresh=now;
    if(failed) {
      this.inventoryRefreshFailures++;
      this.nextRefreshAt=now+Math.min(MARKET_REFRESH_MS,60_000*2**Math.min(this.inventoryRefreshFailures-1,4));
    } else {
      this.inventoryRefreshFailures=0;
      this.nextRefreshAt=now+MARKET_REFRESH_MS;
    }
  }
  async connect(exchange){
    if(!this.enabled||this.stopped||this.sockets.get(exchange)||
       (this.budget.incoming_by_exchange?.[exchange]||0)>=EXCHANGE_MESSAGE_STOP) return;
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
      ws.addEventListener("message",event=>{
        if(this.sockets.get(exchange)===ws&&this.enabled&&!this.stopped)
          this.onMessage(exchange,event.data);
      });
      ws.addEventListener("error",()=>{if(this.sockets.get(exchange)===ws)this.feed[exchange].last_error="socket_error";});
      ws.addEventListener("close",event=>{
        if(this.sockets.get(exchange)!==ws) return;
        this.sockets.delete(exchange);
        if(this.feed[exchange]) {
          this.feed[exchange].connected=false;
          this.feed[exchange].last_close_code=Number(event.code)||0;
          if(event.code!==1000&&event.code!==1001)this.feed[exchange].last_error="socket_close_"+(Number(event.code)||0);
        }
        if(this.enabled&&!this.stopped&&closeCodeRetry(event.code)) this.scheduleReconnect(exchange);
      });
    } catch(e) { this.failures["connect_"+exchange]=(this.failures["connect_"+exchange]||0)+1; this.scheduleReconnect(exchange,e.retryMs||0); }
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
    feed.subscription_cursor=0;
    feed.subscription_message_count=messages.length;
    for(let messageIndex=0;messageIndex<messages.length;messageIndex++){
      const msg=messages[messageIndex];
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
      feed.subscription_cursor=messageIndex+1;
      const delay=exchange==="BINANCE"?250:exchange==="OKX"||exchange==="BITGET"?350:
        exchange==="GATE"?100:exchange==="MEXC"?25:10;
      await new Promise(resolve=>setTimeout(resolve,delay));
    }
    feed.subscribed=subscribed;
    if(feed.expected.size!==feed.subscribed||feed.expected.size!==feed.acked.size||feed.subscription_cursor!==feed.subscription_message_count)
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
    else if(exchange==="BITGET"&&raw?.event==="subscribe"&&(raw.code==null||String(raw.code)==="0"))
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
    if(raw?.id!==undefined&&ids.length) feed.pendingById?.delete(String(raw.id));
    // Readiness is set only by subscribe() after every sent batch is acknowledged.
  }
  async failSocket(exchange,ws,error){
    if(this.sockets.get(exchange)!==ws) return;
    this.feed[exchange].last_error=String(error?.message||error).slice(0,160);
    try{ws.close(1011,"subscription failure");}catch{}
  }
  async scheduleReconnect(exchange,minDelay=0){
    const n=(this.reconnects[exchange]||0)+1; this.reconnects[exchange]=n;
    const delay=Math.min(RECONNECT_MAX_MS,RECONNECT_BASE_MS*2**Math.min(n-1,6));
    const jitter=Math.floor(Math.random()*Math.max(1,delay/4));
    this.reconnectAt[exchange]=timeNow()+Math.max(delay+jitter,minDelay);
    await this.ctx.storage.setAlarm(Math.min(this.reconnectAt[exchange],timeNow()+ALARM_INTERVAL_MS));
  }
  onMessage(exchange,data){
    try{
      this.rollBudgetDay();
      this.budget.incoming_messages++;
      this.budget.incoming_by_exchange??={};
      const venueMessages=(this.budget.incoming_by_exchange[exchange]||0)+1;
      this.budget.incoming_by_exchange[exchange]=venueMessages;
      if(venueMessages>=EXCHANGE_MESSAGE_STOP){
        this.feed[exchange]={...(this.feed[exchange]||{}),subscribed_ack:false,last_error:"exchange_daily_message_limit"};
        try{this.sockets.get(exchange)?.close(1000,"exchange daily message limit");}catch{}
        void this.persistBudget();
        return;
      }
      if(this.budget.incoming_messages>=MESSAGE_STOP_THRESHOLD){
        this.budget.stop_reason="daily_websocket_message_limit";
        void this.stopForBudget("daily_websocket_message_limit");
        return;
      }
      if(this.budget.incoming_messages%512===0) void this.persistBudget().catch(()=>{this.failures.budget_persist=(this.failures.budget_persist||0)+1;});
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
      if(exchange==="BINANCE"&&raw?.e==="kline") {
        const native=normalizeNativeCandle(exchange,raw);
        if(!native||!this.byNative.BINANCE.has(native.native)) return;
        const bar=native.bar,now=timeNow();
        if(bar.open_ms+STEP_MS>now+5000||bar.open_ms+2*STEP_MS<now) return;
        const key="BINANCE:"+native.native,bars=this.candles.get(key)||[],last=bars.at(-1);
        if(last&&bar.open_ms<last.open_ms) return;
        if(last&&bar.open_ms===last.open_ms) bars[bars.length-1]=bar;
        else bars.push(bar);
        while(bars.length>25) bars.shift();
        this.candles.set(key,bars);
        this.latest.set(key,{price:bar.close,ts:bar.open_ms+STEP_MS-1});
        return;
      }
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
    if(now>=this.nextRefreshAt) {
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
      if(this.markets[ex].length===0||(this.budget.incoming_by_exchange?.[ex]||0)>=EXCHANGE_MESSAGE_STOP) {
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
      if(!ws||ws.readyState!==WebSocket.OPEN) {
        this.sockets.delete(ex);
        if(now>=(this.reconnectAt[ex]||0)){this.reconnectAt[ex]=0;await this.connect(ex);}
        continue;
      }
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
    const payloads=Object.fromEntries(EXCHANGES.map(ex=>[ex,JSON.stringify(byExchange[ex])]));
    const encoder=new TextEncoder();
    const totalBytes=Object.values(payloads).reduce((sum,payload)=>sum+encoder.encode(payload).byteLength,0);
    this.legacyCacheBytes=totalBytes;
    this.budget.cache_bytes=totalBytes+this.hybridCache.persistedSize;
    if(this.budget.cache_bytes>MAX_CACHE_BYTES)throw new Error("scanner cache exceeds Free resource ceiling");
    const now=timeNow();
    for(const ex of EXCHANGES) {
      const payload=payloads[ex];
      this.ctx.storage.sql.exec("INSERT INTO scanner_cache(exchange,version,payload,updated_ms) VALUES(?,?,?,?) ON CONFLICT(exchange) DO UPDATE SET version=excluded.version,payload=excluded.payload,updated_ms=excluded.updated_ms",ex,CACHE_VERSION,payload,now);
    }
    this.lastFlush=now;
    this.budget.cache_flushes++;
    await this.persistBudget();
    const status=this.status();
    this.ctx.storage.sql.exec("INSERT INTO scanner_status(singleton,payload,updated_ms) VALUES(1,?,?) ON CONFLICT(singleton) DO UPDATE SET payload=excluded.payload,updated_ms=excluded.updated_ms",JSON.stringify(status),now);
  }
  async evaluateBucket(now=timeNow()){
    const bucket=Math.floor(now/STEP_MS);
    if(bucket<=this.lastEvaluatedBucket) return;
    const config=await readScannerConfiguration(this.env);
    this.supabaseReadAt=timeNow();
    this.pausedSymbols=config.paused;
    const params=validateParams({...DEFAULT_PARAMS,...config.params});
    const markets=EXCHANGES.flatMap(ex=>this.markets[ex]).filter(market=>
      !this.pausedSymbols.has(market.symbol)&&!this.pausedSymbols.has(market.native));
    const barsFor=market=>this.candles.get(market.exchange+":"+market.native);
    const {confirmed,metrics}=await scanCandidates(markets,barsFor,
      (market,openMs)=>barsFor(market)?.findLast(bar=>bar.open_ms===openMs),params,now);
    this.lastScanMetrics=metrics;
    const candidates=[];
    for(const candidate of confirmed) {
      const {market}=candidate;
      const quote=this.latest.get(market.exchange+":"+market.native);
      if(!quote||now-quote.ts>30_000||Math.abs(quote.price/candidate.close-1)>0.0015) continue;
      candidates.push({...candidate,entry:quote.price});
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
  async saveHybridStatus(){
    try {
      const persisted=this.hybridCache.flush(Math.max(0,MAX_CACHE_BYTES-this.legacyCacheBytes));
      this.budget.cache_bytes=this.legacyCacheBytes+persisted.bytes;
      if(persisted.rows_written)this.budget.cache_flushes++;
    } catch(e) {
      this.budget.stop_reason="daily_cache_size_limit";
      if(this.hybridCycle){this.hybridCycle.reason="hybrid_cache_limit";this.hybridCycle.phase="done";}
      this.failures.hybrid_cache_flush=(this.failures.hybrid_cache_flush||0)+1;
    }
    if(this.hybridCycle) this.lastScanMetrics=this.hybridCycle.summary();
    if(this.lastScanMetrics?.mode==="hybrid_shadow"&&!this.enabled&&this.lastScanMetrics.phase!=="done") {
      this.lastScanMetrics={...this.lastScanMetrics,phase:"done",complete:false,reason:this.budget.stop_reason||"operator_stop"};
    }
    this.ctx.storage.sql.exec("INSERT INTO scanner_status(singleton,payload,updated_ms) VALUES(1,?,?) ON CONFLICT(singleton) DO UPDATE SET payload=excluded.payload,updated_ms=excluded.updated_ms",JSON.stringify(this.status()),timeNow());
  }
  async guardedHybridCandleStream(exchange,markets,openMs){
    this.rollBudgetDay();
    const available=Math.min(2000,MESSAGE_STOP_THRESHOLD-this.budget.incoming_messages,
      EXCHANGE_MESSAGE_STOP-(this.budget.incoming_by_exchange?.[exchange]||0));
    if(available<1||!this.enabled||this.stopped||this.activeMsToday()+8000>=MAX_ACTIVE_MS_PER_DAY)
      return {reason:"resource_limit",frames:0,bytes:0,bars:new Map()};
    // Reserve the whole bounded receive allowance before opening a socket.
    // A restart charges the reservation conservatively.
    this.budget.incoming_by_exchange??={};
    this.budget.incoming_messages+=available;
    this.budget.incoming_by_exchange[exchange]=(this.budget.incoming_by_exchange[exchange]||0)+available;
    await this.persistBudget();
    const result=await collectClosedCandles(exchange,markets,openMs,{durationMs:8000,maxFrames:available,
      onFrame:()=>this.enabled&&!this.stopped&&this.activeMsToday()<MAX_ACTIVE_MS_PER_DAY});
    const unused=Math.max(0,available-result.frames);
    this.budget.incoming_messages-=unused;this.budget.incoming_by_exchange[exchange]-=unused;
    await this.persistBudget();
    return result;
  }
  async hybridAlarm(){
    if(this.hybridBusy) return;
    this.hybridBusy=true;
    try {
      if(this.env.PUBLISH_ENABLED==="true") { await this.stop(); return; }
      if(!this.hybridCycle) {
        const config=await readScannerConfiguration(this.env);
        this.supabaseReadAt=timeNow();
        this.pausedSymbols=config.paused;
        const verified=this.env.HYBRID_CANDLE_STREAM_ENABLED==="true"?JSON.parse(this.env.HYBRID_STREAM_VERIFIED_MARKETS||"[]"):[];
        if(!Array.isArray(verified)||verified.some(x=>typeof x!=="string"))throw Error("Invalid verified candle stream allowlist");
        this.hybridCycle=new HybridShadowCycle(createHybridVenueClient({maxAttempts:1,candleCache:this.hybridCache,
          verifiedStreamMarkets:verified,streamCollector:verified.length?(...args)=>this.guardedHybridCandleStream(...args):null}),timeNow(),
          validateParams({...DEFAULT_PARAMS,...config.params}),config.paused);
      }
      if(!this.enabled||this.stopped) return;
      await this.hybridCycle.advance();
      if(!this.enabled||this.stopped) return;
      await this.saveHybridStatus();
      await this.persistBudget();
      if(this.hybridCycle.done) { await this.stop(); return; }
      await this.ctx.storage.setAlarm(timeNow()+1000);
    } catch(e) {
      this.failures.hybrid_alarm=(this.failures.hybrid_alarm||0)+1;
      if(this.hybridCycle) { this.hybridCycle.reason=String(e?.message||e).slice(0,160); this.hybridCycle.phase="done"; }
      await this.stop();
    } finally { this.hybridBusy=false; }
  }
  async alarm(){
    await this.ready;
    if(!this.enabled||this.stopped)return;
    this.rollBudgetDay();
    this.budget.alarm_count++;
    try {
      if(await this.enforceBudget())return;
      if(this.hybridMode) { await this.hybridAlarm(); return; }
      await this.pingAndRefresh();
      if(timeNow()-this.lastFlush>=CACHE_FLUSH_MS) await this.flushCache();
      if(timeNow()%STEP_MS<60_000) await this.evaluateBucket();
      for(const ex of EXCHANGES) {
        const feed=this.feed[ex]||{};
        if(feed.last_message_ms&&timeNow()-feed.last_message_ms>FEED_FRESH_MS) {
          try{this.sockets.get(ex)?.close(1012,"stale feed");}catch{}
        }
      }
    } catch(e) {
      this.failures.alarm=(this.failures.alarm||0)+1;
      if(String(e?.message||e).includes("Free resource ceiling")){
        await this.stopForBudget("daily_cache_size_limit"); return;
      }
    }
    await this.persistBudget();
    await this.ctx.storage.setAlarm(timeNow()+ALARM_INTERVAL_MS);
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
