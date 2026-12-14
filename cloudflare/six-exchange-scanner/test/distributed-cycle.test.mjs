import test from "node:test";
import assert from "node:assert/strict";
import {EXCHANGES,STEP_MS} from "../src/core.mjs";
import {processStrategies,verify} from "../scripts/distributed-cycle.mjs";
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
 const r=await verify(processStrategies(snapshot()),c);assert.equal(r.complete,false);assert.equal(r.ranked,0);assert.equal(r.venues[0].missing,1);
});
