import test from "node:test";
import assert from "node:assert/strict";
import { createHybridVenueClient, mergeRollingCandles } from "../src/venues.mjs";
import { STEP_MS } from "../src/core.mjs";

const response=(status,headers={})=>new Response("{}",{status,headers});
for (const status of [403,451,418,429]) {
  test("HTTP "+status+" stops the venue across all stages without proxy or retries",async()=>{
    const calls=[];
    const c=createHybridVenueClient({forceBinanceProxy:true,fetcher:async(url)=>{
      calls.push(url);
      return response(status,{"Retry-After":"120"});
    }});
    await assert.rejects(c.discover("BINANCE"),e=>e.status===status&&(status!==429||e.retryMs===120000));
    await assert.rejects(c.requestJson("BINANCE","https://fapi.binance.com/fapi/v1/klines",{stage:2}),e=>e.status===status);
    assert.equal(calls.length,1);
    assert.match(calls[0],/^https:\/\/fapi\.binance\.com\//);
    assert.equal(c.isVenueBlocked("BINANCE"),true);
    assert.equal(c.metrics.BINANCE.proxy_requests,0);
  });
}
test("Bitget HTTP 403 does not switch endpoints",async()=>{
  let calls=0;
  const c=createHybridVenueClient({fetcher:async()=>{calls++;return response(403);}});
  await assert.rejects(c.discover("BITGET"),e=>e.status===403);
  assert.equal(calls,1);
});
test("request budget counts every network attempt",async()=>{
  let calls=0;
  const c=createHybridVenueClient({fetcher:async()=>{calls++;return response(200);}});
  c.beginBatch(1);
  await c.requestJson("OKX","https://www.okx.com/api/v5/public/instruments");
  await assert.rejects(c.requestJson("OKX","https://www.okx.com/api/v5/public/instruments"),/budget exhausted/);
  assert.equal(calls,1);
  assert.equal(c.requestsRemaining(),0);
});
test("rolling candles require exactly contiguous closed buckets and reject gaps",()=>{
  const last=100*STEP_MS;
  const bars=Array.from({length:24},(_,i)=>({open_ms:last-(23-i)*STEP_MS,open:10,high:11,low:9,close:10,volume:5}));
  assert.deepEqual(mergeRollingCandles([],bars,last),bars);
  assert.equal(mergeRollingCandles([],bars.filter((_,i)=>i!==10),last),null);
  assert.deepEqual(mergeRollingCandles(bars,[{...bars.at(-1),open_ms:last+STEP_MS}],last),bars);
});
test("unverifiable quote timestamp remains invalid",async()=>{
  const c=createHybridVenueClient({fetcher:async()=>new Response(JSON.stringify({price:"100"}))});
  const quote=await c.readQuote({exchange:"BINANCE",native:"BTCUSDT"});
  assert.equal(Number.isFinite(quote.ts),false);
});


test("expired wall budget prevents outbound requests",async()=>{
  let calls=0;
  const c=createHybridVenueClient({deadlineMs:Date.now()-1,fetcher:async()=>{calls++;return response(200);}});
  await assert.rejects(c.discover("OKX"),/wall-time budget exhausted/);
  assert.equal(calls,0);
});
