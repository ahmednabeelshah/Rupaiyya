import test from "node:test";
import assert from "node:assert/strict";
import { HybridShadowCycle } from "../src/hybrid-runtime.mjs";
import { EXCHANGES, STEP_MS, DEFAULT_PARAMS } from "../src/core.mjs";

const now = 100*STEP_MS+1000;
const market=(exchange,native)=>({exchange,native,base:native,symbol:native+"USDT"});
function bars(candidate) {
  return Array.from({length:24},(_,i)=>{
    const close=100+i;
    return {open_ms:Math.floor(now/STEP_MS)*STEP_MS-(24-i)*STEP_MS,
      open:close-1, high:close+0.1, low:close-1.1, close,
      volume:candidate&&i===23?100:1};
  });
}
function client() {
  const calls=[];
  let remaining=40;
  return {calls, metrics:{}, beginBatch(n){remaining=n;},requestsRemaining(){return remaining;},
    async discover(ex){remaining--;calls.push(["discover",ex]);return [market(ex,ex)];},
    async readCandles(m){remaining--;calls.push(["candles",m.native]);return bars(m.exchange==="BINANCE");},
    async readDirectional(m,open){remaining--;calls.push(["directional",m.native]);return {open_ms:open,buy_volume:90,sell_volume:10};},
    async readQuote(m){remaining--;calls.push(["quote",m.native]);return {price:123,ts:now};}
  };
}
test("actual runtime cycle discovers all six venues and only acquires shortlisted directional volume",async()=>{
  const c=client(), cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>now);
  await cycle.advance(); assert.equal(c.calls.filter(x=>x[0]==="discover").length,EXCHANGES.length);
  await cycle.advance(); assert.equal(c.calls.filter(x=>x[0]==="candles").length,EXCHANGES.length);
  assert.equal(c.calls.filter(x=>x[0]==="directional").length,0);
  await cycle.advance();
  assert.deepEqual(c.calls.filter(x=>x[0]==="directional"),[["directional","BINANCE"]]);
  assert.equal(cycle.summary().complete,true);
  assert.equal(cycle.summary().publish_enabled,false);
});
test("bucket deadline fails closed with unscanned markets",async()=>{
  let clock=now;
  const c=client(),cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>clock);
  await cycle.advance();
  clock=101*STEP_MS;
  await cycle.advance();
  assert.equal(cycle.done,true);
  assert.equal(cycle.summary().complete,false);
  assert.equal(cycle.summary().reason,"closed_bucket_deadline");
  assert.equal(c.calls.filter(x=>x[0]==="candles").length,0);
});
test("unreconciled directional volume cannot complete a scan",async()=>{
  const c=client();
  c.readDirectional=async(m,open)=>({open_ms:open,buy_volume:1,sell_volume:1});
  const cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>now);
  await cycle.advance();await cycle.advance();await cycle.advance();
  assert.equal(cycle.summary().complete,false);
  assert.equal(cycle.summary().venues.BINANCE.directional_unreconciled,1);
  assert.equal(cycle.summary().ranked_deduped,0);
});

test("non-Gate shortlisted markets use remaining request slots rather than wasting alarms",async()=>{
  const c=client();
  const cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>now);
  cycle.phase="directional";
  cycle.shortlist=Array.from({length:30},(_,i)=>({market:market("OKX","M"+i),bar_open_ms:cycle.latestOpen,volume:100}));
  // Deliberately unreconciled results consume one request each, no quotes.
  c.readDirectional=async(m,open)=>{await c.readCandles(m);return {open_ms:open,buy_volume:1,sell_volume:1};};
  await cycle.advance();
  assert.equal(cycle.directionalCursor,30);
  assert.equal(cycle.summary().venues.OKX.directional_unreconciled,30);
  assert.equal(cycle.summary().complete,false);
});

test("multi-group stream acquisition must finish before candle evaluation",async()=>{
  const c=client();c.hasStreamSource=true;let calls=0;c.prefetchClosed=async()=>++calls===3;
  const cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>now);
  await cycle.advance();
  for(let i=0;i<2;i++){await cycle.advance();assert.equal(cycle.phase,"stream_prefetch");}
  await cycle.advance();assert.equal(cycle.phase,"candles");
  assert.equal(c.calls.filter(x=>x[0]==="candles").length,0);
  await cycle.advance();assert.equal(c.calls.filter(x=>x[0]==="candles").length,EXCHANGES.length);
});

test("capacity lower bound exposes impossible REST-only full-universe scan",async()=>{
  const {restAlarmLowerBound,SUSTAINABLE_ALARMS_PER_CYCLE}=await import("../src/hybrid-runtime.mjs");
  assert.equal(SUSTAINABLE_ALARMS_PER_CYCLE,13);
  assert.equal(restAlarmLowerBound(4283),108);
  assert.equal(restAlarmLowerBound(4283)*288,31104);
});
test("warm whole-universe scoring batches are independent of unchanged 36 REST slots",async()=>{
  const c=client(),cycle=new HybridShadowCycle(c,now,DEFAULT_PARAMS,new Set(),()=>now);
  cycle.phase="candles";
  cycle.markets=Array.from({length:600},(_,i)=>market("OKX","M"+i));
  c.hasCurrentCandles=m=>Number(m.native.slice(1))<550;
  c.readCandles=async m=>{
    if(!c.hasCurrentCandles(m))c.calls.push(["cold",m.native]);
    return bars(false);
  };
  await cycle.advance();
  assert.equal(cycle.cursor,512);assert.equal(c.calls.length,0);
  await cycle.advance();
  assert.equal(cycle.cursor,586);assert.equal(c.calls.length,36);
  await cycle.advance();
  assert.equal(cycle.cursor,600);assert.equal(c.calls.length,50);
  assert.equal(cycle.summary().venues.OKX.stage1_scanned,600);
});
