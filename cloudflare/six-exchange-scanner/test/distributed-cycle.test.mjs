import test from "node:test";
import {mkdtempSync,rmSync,readFileSync,writeFileSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import assert from "node:assert/strict";
import {EXCHANGES,STEP_MS} from "../src/core.mjs";
import {processStrategies,verify,withCycleCache} from "../scripts/distributed-cycle.mjs";
const now=1797220200000,bar=now-STEP_MS;
function snapshot(offset=0){
 const ctx={now:now+offset,bar:bar+offset,deadline:bar+offset+2*STEP_MS,fixture:true,paused:[]};
 return {ctx,metrics:{fixture:true},venues:EXCHANGES.map(ex=>({ex,ok:true,blocked:false,eligible:1,paused:0,rows:[{market:{exchange:ex,native:"TESTUSDT",base:"TEST",symbol:"TESTUSDT",quote:"USDT"},bars:Array.from({length:24},(_,i)=>({open_ms:ctx.bar-(23-i)*STEP_MS,open:100+i,high:101.5+i,low:99.5+i,close:101+i,volume:i===23?400:100}))}]}))};
}
test("six venues, same closed bucket and cross-venue deduplication across two simulated cycles",async()=>{
 for(const offset of [0,STEP_MS]){
  const report=await verify(processStrategies(snapshot(offset)));
  assert.equal(report.complete,true);assert.equal(report.ranked,1);
  assert.equal(report.bar,bar+offset);assert.equal(report.publish_enabled,false);
 }
});
test("stale or gapped window does not count as scanned",async()=>{
 const s=snapshot();s.venues[0].rows[0].bars[23].open_ms-=STEP_MS;
 const r=await verify(processStrategies(s));assert.equal(r.complete,false);assert.equal(r.venues[0].scanned,0);
});
test("duplicate inventory and mismatched cycle timestamp fail closed",()=>{
 const s=snapshot();s.venues[0].rows.push(s.venues[0].rows[0]);
 assert.throws(()=>processStrategies(s),/invalid market identity/);
 const t=snapshot();t.ctx.bar-=STEP_MS;
 assert.throws(()=>processStrategies(t),/invalid cycle/);
});
test("blocked venue receives no verification calls",async()=>{
 const s=snapshot();s.venues[0].blocked=true;
 const calls=[];const c={metrics:{},beginBatch(){},isVenueBlocked(){return false},async readDirectional(m,b){calls.push(m.exchange);return {open_ms:b,buy_volume:300,sell_volume:100}},async readQuote(){return {price:124,ts:now}}};
 const r=await verify(processStrategies(s),c);assert.equal(r.complete,false);assert.ok(!calls.includes(EXCHANGES[0]));
});
test("partial directional volume and stale quote are rejected",async()=>{
 const c={metrics:{},beginBatch(){},isVenueBlocked(){return false},async readDirectional(m,b){return {open_ms:b,buy_volume:300,sell_volume:m.exchange===EXCHANGES[0]?99:100}},async readQuote(){return {price:124,ts:now-31000}}};
 const r=await verify(processStrategies(snapshot()),c);assert.equal(r.complete,false);assert.equal(r.ranked,1);assert.equal(r.top.quote_accepted,false);assert.equal(r.venues[0].missing,1);
});

test("durable cache survives separate opens, rejects replay and corrupted data",async()=>{
 const dir=mkdtempSync(join(tmpdir(),"distributed-cache-")),path=join(dir,"state.json");
 try{
  const run=async offset=>{
   const state=snapshot(offset);
   return withCycleCache(state.ctx,path,async(c,cache)=>{
    assert.equal(cache.size,offset===0?0:6);
    return {snapshot:state,report:await verify(processStrategies(state),c)};
   });
  };
  const first=await run(0);assert.equal(first.cache.saved,6);assert.equal(first.cache.restored,0);
  const second=await run(STEP_MS);assert.equal(second.cache.restored,6);assert.equal(second.cache.previous_bar,bar);
  await assert.rejects(run(STEP_MS),/duplicate or out-of-order/);
  const old=JSON.parse(readFileSync(path,"utf8"));old.payload.rows[0].bars[0].volume++;
  writeFileSync(path,JSON.stringify(old));
  await assert.rejects(run(2*STEP_MS),/digest mismatch/);
 }finally{rmSync(dir,{recursive:true,force:true});}
});
test("ranking precedes quote and never falls back to another market",async()=>{
 const s=snapshot();
 for(const v of s.venues){v.rows[0].market.base=v.ex;v.rows[0].market.native=v.ex+"USDT";}
 const quotes=[];
 const c={metrics:{},beginBatch(){},isVenueBlocked(){return false},async readDirectional(m,b){return {open_ms:b,buy_volume:m.exchange==="BINANCE"?360:300,sell_volume:m.exchange==="BINANCE"?40:100}},async readQuote(m){quotes.push(m.exchange);return {price:124,ts:now+6000}}};
 const r=await verify(processStrategies(s),c);
 assert.deepEqual(quotes,["BINANCE"]);assert.equal(r.ranked,6);assert.equal(r.top.quote_accepted,false);assert.equal(r.publish_enabled,false);
});

test("acquisition failure identities are retained without counting failed bars",async()=>{
 const s=snapshot();
 s.venues[2].rows[0].bars=null;
 s.venues[2].rows[0].acquisition_failure="window_unavailable";
 s.venues[3].rows[0].bars=null;
 s.venues[3].rows[0].acquisition_failure="untrusted reason";
 const r=await verify(processStrategies(s));
 assert.equal(r.complete,false);
 assert.equal(r.venues[2].scanned,0);
 assert.deepEqual(r.venues[2].acquisition_failures,[{native:"TESTUSDT",reason:"window_unavailable"}]);
 assert.deepEqual(r.venues[3].acquisition_failures,[{native:"TESTUSDT",reason:"invalid_window"}]);
 assert.equal(r.publish_enabled,false);
});
