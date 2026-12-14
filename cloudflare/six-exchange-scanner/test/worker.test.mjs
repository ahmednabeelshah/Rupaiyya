import test from "node:test";
import assert from "node:assert/strict";
import { ScannerDO, fetchInventory } from "../src/index.mjs";
import { parseScannerConfiguration, readScannerConfiguration, publishCandidate } from "../src/supabase.mjs";

class MemorySql {
  rows=new Map();
  statusRow=null;
  exec(query,...args) {
    if(query.startsWith("SELECT exchange")) return {toArray:()=>[...this.rows.values()]};
    if(query.startsWith("SELECT payload FROM scanner_cache")) return {toArray:()=>[...this.rows.values()].map(r=>({payload:r.payload}))};
    if(query.startsWith("INSERT INTO scanner_cache")) {
      const [exchange,version,payload,updated_ms]=args;
      this.rows.set(exchange,{exchange,version,payload,updated_ms});
    }
    if(query.startsWith("INSERT INTO scanner_status")) {
      const [payload,updated_ms]=args; this.statusRow={payload,updated_ms};
    }
    return {toArray:()=>[]};
  }
}
function makeCtx(sql=new MemorySql()) {
  const values=new Map();
  return {storage:{sql,values,alarm:null,async get(k){return values.get(k);},async put(k,v){values.set(k,structuredClone(v));},
      async setAlarm(t){this.alarm=t;},async deleteAlarm(){this.alarm=null;}},
    async blockConcurrencyWhile(fn){return fn();}};
}
const env={SCANNER_ENABLED:"false",PUBLISH_ENABLED:"false",SCANNER_CONTROL_TOKEN:"test-only"};

test("honors exchange cooldown and Retry-After without using substitute markets",async()=>{
  const old=globalThis.fetch;
  try {
    globalThis.fetch=async()=>({ok:false,status:429,headers:{get:()=>"120"}});
    await assert.rejects(fetchInventory("KUCOIN",Date.now()),e=>e.status===429&&e.retryMs===120000);
    globalThis.fetch=async()=>({ok:false,status:403,headers:{get:()=>null}});
    await assert.rejects(fetchInventory("BINANCE",Date.now()),e=>e.status===403&&e.retryMs===3600000);
  } finally { globalThis.fetch=old; }
});

test("control routes require a token and remain disabled by default",async()=>{
  const ctx=makeCtx(), obj=new ScannerDO(ctx,env);
  await obj.ready;
  const denied=await obj.fetch(new Request("https://internal/health"));
  assert.equal(denied.status,401);
  const start=await obj.fetch(new Request("https://internal/control/start",{method:"POST",headers:{authorization:"Bearer test-only"}}));
  assert.equal(start.status,409);
  assert.equal(obj.status().enabled,false);
  assert.equal(obj.status().publish_enabled,false);
});
test("startup fails closed and releases its runtime reservation when Supabase config is unavailable",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,{...env,SCANNER_ENABLED:"true"}); await obj.ready;
  await assert.rejects(()=>obj.start(),/publishable key is not configured/);
  assert.equal(obj.enabled,false);
  assert.equal(obj.budget.running_since_ms,0);
  assert.equal(ctx.storage.alarm,null);
});
test("Durable Object checkpoints and restores candle cache rows",async()=>{
  const sql=new MemorySql(),ctx=makeCtx(sql),obj=new ScannerDO(ctx,env);
  await obj.ready;
  obj.candles.set("BINANCE:BTCUSDT",[{open_ms:1_799_999_700_000,open:10,high:11,low:9,close:10,volume:5,buy_volume:3,sell_volume:2,trade_count:4,final:false}]);
  await obj.flushCache();
  assert.ok(sql.rows.has("BINANCE"));
  const restored=new ScannerDO(makeCtx(sql),env);
  await restored.ready;
  assert.equal(restored.candles.get("BINANCE:BTCUSDT")[0].buy_volume,3);
  assert.equal(restored.candles.size,1);
});
test("no public endpoint exposes run controls or candidate publication",async()=>{
  const obj=new ScannerDO(makeCtx(),env); await obj.ready;
  const unauthorized=await obj.fetch(new Request("https://internal/control/stop",{method:"POST"}));
  assert.equal(unauthorized.status,401);
  const unknown=await obj.fetch(new Request("https://internal/publish",{method:"POST",headers:{authorization:"Bearer test-only"}}));
  assert.equal(unknown.status,404);
});

test("honors canonical pause controls and fails closed on malformed control data",()=>{
  const cfg=parseScannerConfiguration([
    {document_id:"weekly_ai_committee",payload:{overrides:{pause_symbols:["BTCUSDT"]}}},
    {document_id:"pulse",payload:{json:JSON.stringify({paused_symbols:["XBTUSDT"]})}},
    {document_id:"scalp_5m_params",payload:{vol_z_min:2}},
  ]);
  assert.equal(cfg.paused.has("BTCUSDT"),true);
  assert.equal(cfg.params.vol_z_min,2);
  assert.throws(()=>parseScannerConfiguration([
    {document_id:"weekly_ai_committee",payload:{overrides:{pause_symbols:"BTCUSDT"}}},
  ]),/pause controls/);
  assert.throws(()=>parseScannerConfiguration([
    {document_id:"pulse",payload:{json:"not-json"}},
  ]),/pause configuration/);
});

test("deduplicates retried native trades before candle aggregation and restores the recent id ring",async()=>{
  const sql=new MemorySql(),obj=new ScannerDO(makeCtx(sql),env); await obj.ready;
  const now=Date.now();
  obj.byNative.BINANCE.set("BTCUSDT",{exchange:"BINANCE",native:"BTCUSDT",base:"BTC",symbol:"BTCUSDT"});
  const payload=JSON.stringify({e:"aggTrade",s:"BTCUSDT",T:now,p:"100",q:"2",m:false,a:987654});
  obj.onMessage("BINANCE",payload);
  obj.onMessage("BINANCE",payload);
  assert.equal(obj.candles.get("BINANCE:BTCUSDT")[0].volume,2);
  await obj.flushCache();
  const restored=new ScannerDO(makeCtx(sql),env); await restored.ready;
  assert.deepEqual(restored.recentTradeIds.get("BINANCE:BTCUSDT"),["987654"]);
  restored.byNative.BINANCE.set("BTCUSDT",{});
  restored.onMessage("BINANCE",payload);
  assert.equal(restored.candles.get("BINANCE:BTCUSDT")[0].volume,2);
});

test("answers exchange text and KuCoin JSON heartbeats",async()=>{
  const obj=new ScannerDO(makeCtx(),env); await obj.ready;
  const sent=[];
  obj.sockets.set("BITGET",{send:x=>sent.push(x)});
  obj.onMessage("BITGET","ping");
  assert.deepEqual(sent,["pong"]);
  obj.sockets.set("KUCOIN",{send:x=>sent.push(x)});
  obj.onMessage("KUCOIN",JSON.stringify({id:"hb-1",type:"ping"}));
  assert.deepEqual(JSON.parse(sent[1]),{id:"hb-1",type:"pong"});
});

test("shadow Supabase configuration uses the existing publishable key without write-capable auth",async()=>{
  const originalFetch=globalThis.fetch;
  let captured;
  globalThis.fetch=async(url,init)=>{
    captured={url,headers:init.headers};
    return {ok:true,status:200,async json(){return [{document_id:"pulse",payload:{json:'{"paused_symbols":["BTCUSDT"]}'}}]}};
  };
  try {
    const cfg=await readScannerConfiguration({SUPABASE_PUBLISHABLE_KEY:"sb_publishable_test"});
    assert.equal(cfg.paused.has("BTCUSDT"),true);
    assert.equal(captured.headers.apikey,"sb_publishable_test");
    assert.equal(captured.headers.Authorization,undefined);
    assert.match(captured.url,/tzdttlynhakorlvremwt\.supabase\.co\/rest\/v1\//);
  } finally { globalThis.fetch=originalFetch; }
});

test("shadow publication fails closed without a service-role secret",async()=>{
  await assert.rejects(()=>publishCandidate({SUPABASE_PUBLISHABLE_KEY:"sb_publishable_public"},{signal_id:"BTCUSDT_123456"}),/service-role secret/);
});

test("daily message limit automatically closes the shadow scanner",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,env); await obj.ready;
  obj.enabled=true; obj.budget.running_since_ms=Date.now();
  obj.budget.incoming_messages=899_999;
  const closed=[];
  obj.sockets.set("BINANCE",{close:(...args)=>closed.push(args)});
  obj.onMessage("BINANCE","ping");
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(obj.enabled,false);
  assert.equal(obj.budget.stop_reason,"daily_websocket_message_limit");
  assert.deepEqual(closed[0],[1000,"free resource guard: daily_websocket_message_limit"]);
  assert.equal(ctx.storage.alarm,null);
});

test("one busy exchange stops at its own persisted daily message budget",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,env); await obj.ready;
  obj.enabled=true; obj.budget.incoming_by_exchange={GATE:149999};
  const closed=[]; obj.sockets.set("GATE",{close:(...args)=>closed.push(args)});
  obj.onMessage("GATE","ping");
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(obj.budget.incoming_by_exchange.GATE,150000);
  assert.equal(obj.budget.incoming_messages,1);
  assert.equal(obj.feed.GATE.last_error,"exchange_daily_message_limit");
  assert.equal(closed[0][0],1000);
  const restored=new ScannerDO(ctx,env); await restored.ready;
  assert.equal(restored.budget.incoming_by_exchange.GATE,150000);
  assert.equal(restored.enabled,false);
});

test("daily alarm guard shuts down before the Free request budget can be exhausted",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,env); await obj.ready;
  obj.enabled=true; obj.budget.running_since_ms=Date.now(); obj.budget.alarm_count=3_999;
  const closed=[];
  obj.sockets.set("GATE",{close:(...args)=>closed.push(args)});
  await obj.alarm();
  assert.equal(obj.enabled,false);
  assert.equal(obj.budget.stop_reason,"daily_alarm_limit");
  assert.deepEqual(closed[0],[1000,"free resource guard: daily_alarm_limit"]);
  assert.equal(ctx.storage.alarm,null);
});

test("budget usage and cache footprint survive object restart",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,env); await obj.ready;
  obj.budget.incoming_messages=1234; obj.budget.active_ms=5678;
  await obj.persistBudget();
  const restored=new ScannerDO(ctx,env); await restored.ready;
  assert.equal(restored.budget.incoming_messages,1234);
  assert.equal(restored.budget.active_ms,5678);
  obj.candles.set("BINANCE:BTCUSDT",[{open_ms:1_799_999_700_000,open:10,high:11,low:9,close:10,volume:5,buy_volume:3,sell_volume:2,trade_count:4,final:false}]);
  await obj.flushCache();
  assert.ok(obj.budget.cache_bytes>0);
  assert.equal(obj.budget.cache_flushes,1);
  assert.equal(JSON.parse(ctx.storage.sql.statusRow.payload).service,"rupaiyya-six-exchange-scanner");
});


test("opt-in hybrid runtime starts through the actual DO without opening any legacy trade sockets",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,{...env,SCANNER_ENABLED:"true",HYBRID_SHADOW_ENABLED:"true"});
  await obj.ready; await obj.start();
  assert.equal(obj.enabled,true);assert.equal(obj.sockets.size,0);assert.ok(ctx.storage.alarm);
  await obj.stop();assert.equal(obj.enabled,false);assert.equal(ctx.storage.alarm,null);
});
test("hybrid runtime cannot start with publication enabled",async()=>{
  const ctx=makeCtx(),obj=new ScannerDO(ctx,{...env,SCANNER_ENABLED:"true",HYBRID_SHADOW_ENABLED:"true",PUBLISH_ENABLED:"true"});
  await obj.ready;await assert.rejects(obj.start(),/shadow-only/);
  assert.equal(obj.enabled,false);assert.equal(ctx.storage.alarm,null);
});
