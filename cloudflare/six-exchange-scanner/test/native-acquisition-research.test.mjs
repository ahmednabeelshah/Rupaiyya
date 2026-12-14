import test from "node:test";
import assert from "node:assert/strict";
import {OKXWindow,kucoinProCandidate} from "../src/native-acquisition-research.mjs";
const t=300000, native="ETH-USDT-SWAP";
const row=(id,count,ts,sz="2",side="buy")=>({instId:native,tradeId:String(id),count:String(count),ts:String(ts),sz,px:"10",side});
const packet=(...data)=>({arg:{channel:"trades",instId:native},data});
test("aggregated OKX trade sizes counted once; full boundaries and exact native volume required",()=>{
 const w=new OKXWindow(native,t);
 assert.ok(w.ingest(packet(row(10,1,t-1),row(13,3,t,"6"),row(14,1,t+299999,"4","sell"),row(15,1,t+300000))));
 assert.deepEqual(w.reconcile({open_ms:t,volume:10}),{open_ms:t,buy_volume:6,sell_volume:4,trade_count:4});
 assert.equal(w.reconcile({open_ms:t,volume:11}),null);
 assert.equal(w.reconcile({open_ms:t+300000,volume:10}),null);
});
test("OKX gaps, overlaps, bad fields and missing start/end witnesses fail closed",()=>{
 for(const next of [row(13,1,t),row(10,1,t),row(11,1,t,"0"),row(11,1,t-2)]){
  const w=new OKXWindow(native,t);w.ingest(packet(row(10,1,t-1)));assert.equal(w.ingest(packet(next)),false);assert.equal(w.reconcile({open_ms:t,volume:2}),null);
 }
 const w=new OKXWindow(native,t);w.ingest(packet(row(10,1,t),row(11,1,t+300000)));assert.equal(w.reconcile({open_ms:t,volume:2}),null);
 const v=new OKXWindow(native,t);v.ingest(packet(row(10,1,t-1),row(11,1,t)));assert.equal(v.reconcile({open_ms:t,volume:2}),null);
});
test("OKX preserves large trade IDs without Number rounding",()=>{
 const w=new OKXWindow(native,t);
 assert.ok(w.ingest(packet(row("9007199254740993",1,t-1),row("9007199254740995",2,t,"5"),row("9007199254740996",1,t+300000))));
 assert.equal(w.reconcile({open_ms:t,volume:5}).trade_count,2);
});
test("KuCoin Pro candidates require exact window, native symbol and strict flag",()=>{
 const d={s:"XBTUSDTM",i:"5min",S:true,O:300,C:600,o:"10",h:"12",l:"9",c:"11",v:"5"};
 const parse=(x,now=600001)=>kucoinProCandidate({T:"kline.FUTURES",d:{...d,...x}},"XBTUSDTM",t,now);
 assert.equal(parse({}).volume,5);
 for(const x of [{S:false},{S:"true"},{C:601},{s:"ETHUSDTM"},{i:"1min"},{v:"0"},{h:"8"}])assert.equal(parse(x),null);
 assert.equal(parse({},599999),null);
});
