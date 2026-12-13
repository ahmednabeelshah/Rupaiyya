import test from "node:test";
import assert from "node:assert/strict";
import { ScannerDO } from "../src/index.mjs";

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
