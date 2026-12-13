import test from "node:test";
import assert from "node:assert/strict";
import { ScannerDO } from "../src/index.mjs";
import { parseScannerConfiguration } from "../src/supabase.mjs";

class MemorySql {
  rows=new Map();
  exec(query,...args) {
    if(query.startsWith("SELECT exchange")) return {toArray:()=>[...this.rows.values()]};
    if(query.startsWith("INSERT INTO scanner_cache")) {
      const [exchange,version,payload,updated_ms]=args;
      this.rows.set(exchange,{exchange,version,payload,updated_ms});
    }
    return {toArray:()=>[]};
  }
}
function makeCtx(sql=new MemorySql()) {
  return {storage:{sql,alarm:null,async setAlarm(t){this.alarm=t;},async deleteAlarm(){this.alarm=null;}},
    async blockConcurrencyWhile(fn){return fn();}};
}
const env={SCANNER_ENABLED:"false",PUBLISH_ENABLED:"false",SCANNER_CONTROL_TOKEN:"test-only"};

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
