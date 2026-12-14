import test from "node:test";
import assert from "node:assert/strict";
import {selectRepresentatives,compare} from "../scripts/universe-ab.mjs";
const step=300000,bar=1797230100000;
const m=(exchange,base,native=base+"USDT")=>({exchange,base,native,quote:"USDT",symbol:base+"USDT"});
const markets=[m("OKX","BTC"),m("BINANCE","BTC"),m("BINANCE","BNB"),m("MEXC","ONLY"),m("GATE","DUP"),m("BITGET","DUP"),m("OKX","1000ABC"),m("OKX","ABC")];
const row=(market,bar)=>({market,bars:Array.from({length:24},(_,i)=>({open_ms:bar-(23-i)*step,open:100+i,high:101.5+i,low:99.5+i,close:101+i,volume:i===23?400:100,buy_volume:i===23?300:75,sell_volume:i===23?100:25}))});
test("Binance takes precedence; non-Binance repeats are selected once; unique and multiplier names retained",()=>{
 const a=selectRepresentatives(markets);assert.equal(a.groups,6);assert.equal(a.duplicate_listings,2);assert.equal(a.binance_selected,2);
 assert.equal(a.selected.find(x=>x.base==="BTC").exchange,"BINANCE");assert.equal(a.selected.find(x=>x.base==="DUP").exchange,"BITGET");
 assert.deepEqual(a.selected,selectRepresentatives([...markets].reverse()).selected);assert(a.selected.some(x=>x.base==="1000ABC")&&a.selected.some(x=>x.base==="ABC"));
});
test("duplicate native listing and non-USDT reject; Binance absence is explicit",()=>{
 assert.throws(()=>selectRepresentatives([markets[0],markets[0]]),/duplicate/);
 assert.throws(()=>selectRepresentatives([{...markets[0],quote:"USD"}]),/identity/);
 assert.equal(selectRepresentatives(markets.filter(x=>x.exchange!=="BINANCE")).binance_inventory_present,false);
});
test("paired historical replay keeps prior selection, no fallback or lookahead on missing representative",()=>{
 const prior={bar,rows:markets.map(x=>row(x,bar))};
 const current={bar:bar+step,rows:markets.filter(x=>!(x.exchange==="BINANCE"&&x.base==="BTC")).map(x=>row(x,bar+step))};
 const r=compare(prior,current);assert.equal(r.baseline.targeted,8);assert.equal(r.representative.targeted,6);assert.equal(r.baseline.missing,1);assert.equal(r.representative.missing,1);assert.equal(r.representative.minimum_candle_requests_per_day,1728);assert.equal(r.candle_request_reduction_pct,25);assert.equal(r.publish_enabled,false);assert(r.shared_prefilter_pairs<=r.baseline_prefilter_pairs);
 assert.throws(()=>compare(prior,{...current,bar:bar+2*step}),/nonconsecutive/);
});
test("representative can lose prefilter opportunities; unrecorded direction never inferred",()=>{
 const prior={bar,rows:markets.map(x=>row(x,bar))};
 const current={bar:bar+step,rows:markets.map(x=>{const r=row(x,bar+step);if(x.exchange==="BINANCE"&&x.base==="BTC"){r.bars.at(-1).volume=100;r.bars.at(-1).buy_volume=75;r.bars.at(-1).sell_volume=25;}if(x.base==="ONLY"){delete r.bars.at(-1).buy_volume;delete r.bars.at(-1).sell_volume;}return r})};
 const r=compare(prior,current);assert(r.baseline_prefilter_pairs>0);assert(r.missed_prefilter_pairs>0);assert.equal(r.directional_data_complete,false);assert.equal(r.representative.confirmed<=r.baseline.confirmed,true);
});
