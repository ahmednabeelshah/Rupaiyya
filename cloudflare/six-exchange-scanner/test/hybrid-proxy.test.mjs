import test from "node:test";
import assert from "node:assert/strict";
import {compareHybrid,budgets} from "../scripts/hybrid-proxy.mjs";
const STEP=300000,bar=1797230100000;
const row=(exchange,base,t,last=124,vol=400)=>({market:{exchange,base,native:base+"USDT",quote:"USDT",symbol:base+"USDT"},bars:Array.from({length:24},(_,i)=>({open_ms:t-(23-i)*STEP,open:100+i,close:i===23?last:101+i,high:i===23?Math.max(123,last)+0.5:101.5+i,low:i===23?Math.min(123,last)-0.5:99.5+i,volume:i===23?vol:100}))});
test("all four bounded arms use fixed budgets and reserve",()=>{
 const a={bar,rows:[row("BINANCE","BTC",bar),row("OKX","BTC",bar),row("GATE","ETH",bar)]};
 const b={bar:bar+STEP,rows:[row("BINANCE","BTC",bar+STEP),row("OKX","BTC",bar+STEP,140),row("GATE","ETH",bar+STEP)]};
 const r=compareHybrid(a,b);assert.deepEqual(r.arms.map(x=>x.cap_per_cycle),budgets);assert.equal(r.unique_groups,2);assert.equal(r.binance_inventory_present,true);assert.equal(r.arms[3].planned_requests_per_day,145728);assert(r.arms.every(x=>x.margin_to_cap>=0));assert.equal(r.confirmed_signal_recall,null);assert.equal(r.publish_enabled,false);
});
test("dynamic selection uses only price change, not strategy or current volume",()=>{
 const a={bar,rows:[row("BINANCE","BTC",bar),row("OKX","BTC",bar)]};
 const b={bar:bar+STEP,rows:[row("BINANCE","BTC",bar+STEP,124,400),row("OKX","BTC",bar+STEP,140,100)]};
 const r=compareHybrid(a,b);assert.equal(r.baseline_prefilter_pairs,1);assert.equal(r.arms[0].primary_prefilter_pairs,1);assert.equal(r.arms[0].dynamic_prefilter_pairs,0);
});
test("missing primary remains missing; new listings excluded; wrong time rejected",()=>{
 const a={bar,rows:[row("BINANCE","BTC",bar),row("OKX","BTC",bar)]};
 const b={bar:bar+STEP,rows:[row("OKX","BTC",bar+STEP,140),row("GATE","NEW",bar+STEP)]};
 const r=compareHybrid(a,b);assert.equal(r.observed_common_listings,1);assert.equal(r.arms[0].primary_available,0);assert.equal(r.arms[0].dynamic_prefilter_pairs,1);assert.throws(()=>compareHybrid(a,{...b,bar:bar+2*STEP}),/nonconsecutive/);
});
