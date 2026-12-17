import test from "node:test";
import assert from "node:assert/strict";
import {WS,subscriptionMessages,normalizeNativeCandle} from "../src/core.mjs";
import {CLOSED_CANDLE_ENDPOINTS,collectClosedCandles} from "../src/candle-streams.mjs";
test("Binance regular market candle routes migrated, same host, no alternate endpoint",()=>{
 assert.equal(WS.BINANCE,"wss://fstream.binance.com/market/ws");
 assert.equal(CLOSED_CANDLE_ENDPOINTS.BINANCE,WS.BINANCE);
 assert.deepEqual(JSON.parse(subscriptionMessages("BINANCE",[{native:"BTCUSDT"}])[0]).params,["btcusdt@kline_5m"]);
});
test("mock closed candle collector uses migrated route and retains exact directional fields",async()=>{
 const open=Math.floor(Date.now()/300000)*300000-300000;
 const event={e:"kline",k:{s:"BTCUSDT",i:"5m",x:true,t:open,o:"100",h:"110",l:"90",c:"105",v:"10",V:"6",n:5}};
 let url, sent,closed=false;const handlers={};
 const result=await collectClosedCandles("BINANCE",[{native:"BTCUSDT"}],open,{socketFactory:u=>{
  url=u;const socket={addEventListener:(name,fn)=>{handlers[name]=fn},send:x=>{sent=JSON.parse(x)},close:()=>{closed=true}};
  queueMicrotask(()=>{handlers.open();handlers.message({data:JSON.stringify({...event,k:{...event.k,x:false}})});handlers.message({data:JSON.stringify(event)})});return socket;
 }});
 assert.equal(url,WS.BINANCE);assert.equal(result.reason,"complete");assert.equal(result.frames,2);assert.equal(result.bars.get("BTCUSDT").buy_volume,6);assert.equal(result.bars.get("BTCUSDT").sell_volume,4);assert(closed);assert.deepEqual(sent.params,["btcusdt@kline_5m"]);
 assert.equal(normalizeNativeCandle("BINANCE",{...event,k:{...event.k,x:false}}),null);
});
