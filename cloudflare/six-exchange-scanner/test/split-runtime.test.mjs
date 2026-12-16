import test from "node:test";
import assert from "node:assert/strict";
import {EXCHANGES,STEP_MS} from "../src/core.mjs";
import {planSplit,runSplitVenue,assembleSplitReceipts,RECEIPT_MAX} from "../src/split-runtime.mjs";
const now=1700000100000,bar=Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
const ctx={now,bar,deadline:bar+2*STEP_MS,fixture:true};
const inventory=Object.fromEntries(EXCHANGES.map(x=>[x,1]));
const market=exchange=>({exchange,native:"TESTUSDT",base:"TEST",symbol:"TESTUSDT",quote:"USDT"});
const bars=Array.from({length:24},(_,i)=>({open_ms:bar-(23-i)*STEP_MS,open:100+i,high:101.5+i,low:99.5+i,close:101+i,volume:i===23?400:100}));
function client(exchange,{stale=false,refuse=false}={}){
 const calls=[];return {calls,beginBatch(n){calls.push(n)},isVenueBlocked(){return refuse},async discover(){return [market(exchange)]},async readCandles(){return stale?bars.slice(0,-1):bars},async readDirectional(){return {open_ms:bar,buy_volume:300,sell_volume:100}}};
}
test("live plan preserves Binance refusal, reserves quote and models compact egress",()=>{
 const p=planSplit({...ctx,fixture:false},inventory);
 assert.equal(p.lanes.find(x=>x.exchange==="BINANCE").owner,"blocked");
 assert.equal(p.projection.edge_invocations,53568);assert.equal(p.projection.receipt_and_quote_bytes,(5*RECEIPT_MAX+1024)*8928);
 assert.equal(p.projection.capacity_verified,false);assert.equal(p.publish_enabled,false);
 assert.ok(p.lanes.reduce((s,x)=>s+x.verify,0)<600);
});
test("oversized or unknown inventory fails rather than silently truncating",()=>{
 assert.throws(()=>planSplit(ctx,{...inventory,GATE:5000}),/acquisition cap/);
 assert.throws(()=>planSplit(ctx,{...inventory,GATE:null}),/unverified inventory/);
});
test("all six fixture lanes preserve local windows and globally deduplicate",async()=>{
 const p=planSplit(ctx,inventory);
 const out=await Promise.all(EXCHANGES.map(ex=>runSplitVenue(p,ex,client(ex))));
 for(const x of out){assert.equal(x.windows.length,1);assert.equal(x.receipt.scanned,1);assert.ok(!Object.hasOwn(x.receipt,"windows"))}
 const r=assembleSplitReceipts(p,out.map(x=>x.receipt));
 assert.equal(r.complete,true);assert.equal(r.ranked,1);assert.equal(r.quote_request.market.base,"TEST");assert.equal(r.publish_enabled,false);
});
test("missing window and provider refusal fail closed, never quote",async()=>{
 const p=planSplit(ctx,inventory);
 const out=await Promise.all(EXCHANGES.map(ex=>runSplitVenue(p,ex,client(ex,{stale:ex==="GATE",refuse:ex==="OKX"}))));
 assert.equal(out.find(x=>x.receipt.exchange==="GATE").receipt.reason,"incomplete_acquisition");
 const r=assembleSplitReceipts(p,out.map(x=>x.receipt));assert.equal(r.complete,false);assert.equal(r.quote_request,null);
});
test("duplicate or stale receipt cannot be assembled",async()=>{
 const p=planSplit(ctx,inventory),out=await Promise.all(EXCHANGES.map(ex=>runSplitVenue(p,ex,client(ex))));
 const rs=out.map(x=>x.receipt);
 assert.throws(()=>assembleSplitReceipts(p,[rs[0],...rs.slice(0,5)]),/duplicate/);
 assert.throws(()=>assembleSplitReceipts(p,[{...rs[0],bar:bar-STEP_MS},...rs.slice(1)]),/identity/);
});
