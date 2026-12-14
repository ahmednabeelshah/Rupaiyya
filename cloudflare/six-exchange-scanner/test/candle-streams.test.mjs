import test from "node:test";
import assert from "node:assert/strict";
import { normalizeClosedStreamBars, sameOHLCV, candleSubscriptions, collectClosedCandles } from "../src/candle-streams.mjs";
import { STEP_MS } from "../src/core.mjs";
const t=100*STEP_MS;
test("OKX only accepts native closed candles with contract volume",()=>{
  const row=[String(t),"10","12","9","11","5","0.5","55","1"];
  const raw={arg:{channel:"candle5m",instId:"ETH-USDT-SWAP"},data:[row,[...row.slice(0,8),"0"]]};
  const r=normalizeClosedStreamBars("OKX",raw);
  assert.equal(r.length,1);assert.equal(r[0].bar.volume,5);assert.equal(r[0].bar.open_ms,t);
  assert.equal(normalizeClosedStreamBars("OKX",{...raw,arg:{...raw.arg,channel:"candle1m"}}).length,0);
});
test("Gate requires explicit window close and interval",()=>{
  const base={t:t/1000,o:"10",h:"12",l:"9",c:"11",v:"5",n:"5m_ETH_USDT"};
  const raw={channel:"futures.candlesticks",event:"update",result:[{...base,w:false},{...base,w:true},{...base,w:true,n:"1m_ETH_USDT"}]};
  const r=normalizeClosedStreamBars("GATE",raw);assert.equal(r.length,1);assert.equal(r[0].native,"ETH_USDT");
  assert.ok(sameOHLCV(r[0].bar,{open_ms:t,open:10,high:12,low:9,close:11,volume:5}));
  assert.equal(sameOHLCV(r[0].bar,{...r[0].bar,volume:6}),false);
});
test("subscriptions are bounded and only request candles",()=>{
  const m=[{native:"ETH-USDT-SWAP"},{native:"AAVE-USDT-SWAP"}];
  assert.equal(candleSubscriptions("OKX",m)[0].args.length,2);
  assert.ok(candleSubscriptions("OKX",m)[0].args.every(a=>a.channel==="candle5m"));
  assert.throws(()=>candleSubscriptions("OKX",Array.from({length:33},(_,i)=>({native:"X"+i}))),/bounded/);
});
test("stream collector accepts only expected native and exact closed bucket",async()=>{
  const open=Math.floor(Date.now()/STEP_MS)*STEP_MS-STEP_MS;
  class Socket extends EventTarget{
    constructor(){super();queueMicrotask(()=>this.dispatchEvent(new Event("open")));}
    send(){queueMicrotask(()=>this.dispatchEvent(new MessageEvent("message",{data:JSON.stringify({arg:{channel:"candle5m",instId:"ETH-USDT-SWAP"},data:[[String(open),"10","12","9","11","5","0.5","55","1"]]})})));}
    close(){}
  }
  const r=await collectClosedCandles("OKX",[{native:"ETH-USDT-SWAP"}],open,{socketFactory:()=>new Socket(),durationMs:1000});
  assert.equal(r.reason,"complete");assert.equal(r.frames,1);assert.equal(r.bars.size,1);
});
