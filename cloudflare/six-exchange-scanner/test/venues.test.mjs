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


test("OKX directional acquisition uses native contract units verified by live parity",async()=>{
  const open=100*STEP_MS;
  const c=createHybridVenueClient({fetcher:async url=>{
    assert.equal(new URL(url).searchParams.get("unit"),"1");
    return new Response(JSON.stringify({code:"0",data:[[String(open),"44178.54","36246.25"]]}));
  }});
  const d=await c.readDirectional({exchange:"OKX",native:"ETH-USDT-SWAP"},open);
  assert.equal(d.buy_volume,36246.25);assert.equal(d.sell_volume,44178.54);
  assert.ok(Math.abs(d.buy_volume+d.sell_volume-80424.79)<1e-8);
});
test("Gate uses bounded time-range trades and actual last-trade timestamp",async()=>{
  const open=100*STEP_MS;
  const c=createHybridVenueClient({fetcher:async url=>{
    const p=new URL(url).searchParams;assert.equal(p.has("last_id"),false);
    return new Response(JSON.stringify(p.get("limit")==="1"?[{price:"100",create_time_ms:open+STEP_MS+1000,contract:"ETH_USDT"}]:[
      {id:"1",create_time_ms:open+1000,size:"3",contract:"ETH_USDT"},
      {id:"2",create_time_ms:open+2000,size:"-2",contract:"ETH_USDT"},
      {id:"3",create_time_ms:open+STEP_MS,size:"8",contract:"ETH_USDT"}]));
  }});
  const m={exchange:"GATE",native:"ETH_USDT"};
  const d=await c.readDirectional(m,open);
  assert.equal(d.buy_volume,3);assert.equal(d.sell_volume,2);
  const q=await c.readQuote(m);assert.equal(q.ts,open+STEP_MS+1000);assert.equal(q.price,100);
});
test("verified closed stream updates complete warm window without REST request",async()=>{
  const now=1000*STEP_MS+1000,latest=Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
  const prior=Array.from({length:24},(_,i)=>({open_ms:latest-(24-i)*STEP_MS,open:10,high:11,low:9,close:10,volume:5}));
  const candleCache=new Map([["OKX:ETH-USDT-SWAP",prior]]);
  const bar={...prior.at(-1),open_ms:latest};
  const c=createHybridVenueClient({candleCache,verifiedStreamMarkets:["OKX:ETH-USDT-SWAP"],fetcher:async()=>{throw Error("unexpected REST");},streamCollector:async(ex,markets)=>({reason:"complete",frames:5,bytes:300,bars:new Map([[markets[0].native,bar]])})});
  const m={exchange:"OKX",native:"ETH-USDT-SWAP"};
  c.beginBatch(40);await c.prefetchClosed([m],now);
  assert.equal((await c.readCandles(m,now)).at(-1).open_ms,latest);
  assert.equal(c.metrics.OKX.stream_hits,1);assert.equal(c.metrics.OKX.stage1_requests,0);
});

test("Gate live fractional-second REST timestamps normalize to milliseconds",async()=>{
  const open=1797216000000;
  const market={exchange:"GATE",native:"ETH_USDT"};
  const c=createHybridVenueClient({fetcher:async url=>{
    const p=new URL(url).searchParams;
    return new Response(JSON.stringify(p.get("limit")==="1"?
      [{price:"1484.26",create_time_ms:1797216303.614,contract:market.native}]:
      [{id:"1",create_time_ms:1797216001.123,size:"3",contract:market.native},
       {id:"2",create_time_ms:1797216002000,size:"-2",contract:market.native},
       {id:"3",create_time_us:1797216300000000,size:"8",contract:market.native}]));
  }});
  const d=await c.readDirectional(market,open);
  assert.equal(d.buy_volume,3);assert.equal(d.sell_volume,2);
  assert.equal((await c.readQuote(market)).ts,1797216303614);
});

for(const mode of ["complete","truncated","wrong-volume","duplicate","refused","aggregate-complete"]){
  test("OKX exact bounded trade recovery: "+mode,async()=>{
    const open=100*STEP_MS,market={exchange:"OKX",native:"AAVE-USDT-SWAP"};
    const cache=new Map([["OKX:"+market.native,[{open_ms:open,volume:5}]]]);
    const calls=[];
    const trade=(id,ts,sz,side)=>({instId:market.native,tradeId:id,ts:String(ts),sz:String(sz),side});
    const rows=[trade("4",open+STEP_MS,99,"buy"),trade("3",open+2,2,"sell"),trade("2",open+1,3,"buy"),trade("1",open-1,99,"sell")];
    if(mode==="truncated")rows.pop();
    if(mode==="wrong-volume")rows[1].sz="1";
    if(mode==="duplicate")rows[1].tradeId="2";
    const c=createHybridVenueClient({candleCache:cache,fetcher:async url=>{
      calls.push(url);
      if(url.includes("taker-volume-contract")){
        if(mode==="refused")return response(451);
        return new Response(JSON.stringify({code:"0",data:[[String(open),"2",mode==="aggregate-complete"?"3":"1"]]}));
      }
      assert.equal(new URL(url).searchParams.get("limit"),"500");
      return new Response(JSON.stringify({code:"0",data:rows}));
    }});
    c.beginBatch(4);
    if(mode==="refused"){
      await assert.rejects(c.readDirectional(market,open),e=>e.status===451);
      assert.equal(calls.length,1);return;
    }
    const d=await c.readDirectional(market,open);
    if(mode==="complete"||mode==="aggregate-complete"){
      assert.equal(d.buy_volume,3);assert.equal(d.sell_volume,2);
      assert.equal(d.source,mode==="complete"?"okx_recent_trades_exact":"okx_taker_volume_unit_1");
    }else assert.equal(d,null);
    assert.equal(calls.length,mode==="aggregate-complete"?1:2);
    assert.ok(c.requestsRemaining()>=2);
  });
}
test("Gate trade requests opt into documented microsecond timestamps",async()=>{
  const open=1797216000000,market={exchange:"GATE",native:"ETH_USDT"};
  const c=createHybridVenueClient({fetcher:async(url,options)=>{
    assert.equal(options.headers.timeUnit,"microsecond");
    return new Response(JSON.stringify([
      {id:"1",contract:market.native,create_time_us:open*1000+1,size:"2"},
      {id:"2",contract:market.native,create_time_us:(open+STEP_MS)*1000-1,size:"-3"},
      {id:"3",contract:market.native,create_time_us:(open+STEP_MS)*1000,size:"99"}
    ]));
  }});
  const d=await c.readDirectional(market,open);
  assert.equal(d.buy_volume,2);assert.equal(d.sell_volume,3);
});

test("bulk stream plan visits every verified warm market across bounded groups",async()=>{
  const now=100*STEP_MS+1000,latest=99*STEP_MS;
  const markets=Array.from({length:70},(_,i)=>({exchange:"OKX",native:"M"+i+"-USDT-SWAP"}));
  const prior=Array.from({length:24},(_,i)=>({open_ms:latest-(24-i)*STEP_MS,open:10,high:11,low:9,close:10,volume:5}));
  const cache=new Map(markets.map(m=>["OKX:"+m.native,prior]));
  const groups=[];
  const c=createHybridVenueClient({candleCache:cache,verifiedStreamMarkets:markets.map(m=>"OKX:"+m.native),
    fetcher:async()=>{throw Error("unexpected REST");},
    streamCollector:async(ex,ms)=>{groups.push(ms.map(m=>m.native));return {reason:"complete",frames:ms.length,bytes:100,bars:new Map(ms.map(m=>[m.native,{...prior.at(-1),open_ms:latest}]))};}});
  for(let i=0;i<3;i++){c.beginBatch(40);assert.equal(await c.prefetchClosed(markets,now),i===2);}
  assert.deepEqual(groups.map(g=>g.length),[32,32,6]);
  assert.equal(new Set(groups.flat()).size,70);
  for(const m of markets)assert.equal((await c.readCandles(m,now)).at(-1).open_ms,latest);
  assert.equal(c.metrics.OKX.stage1_requests,0);
  assert.equal(c.metrics.OKX.stream_seeded,70);
});
test("Gate saturated minimum interval remains fail closed with diagnostic reason",async()=>{
  const c=createHybridVenueClient({fetcher:async()=>new Response(JSON.stringify(Array.from({length:1000},()=>({}))))});
  c.beginBatch(40);
  assert.equal(await c.readDirectional({exchange:"GATE",native:"ETH_USDT"},99*STEP_MS),null);
  assert.equal(c.metrics.GATE.directional_failure.reason,"gate_saturated_minimum_range");
  assert.ok(c.metrics.GATE.stage2_requests<=20);
});

test("Gate explicitly requests signed decimal sizes and candle volumes",async()=>{
  const open=1797216000000,market={exchange:"GATE",native:"ETH_USDT"};
  const c=createHybridVenueClient({fetcher:async(url,opts)=>{
    assert.equal(opts.headers["X-Gate-Size-Decimal"],"1");
    return new Response(JSON.stringify([
      {id:"1",contract:market.native,create_time_ms:open+1,size:"0.125"},
      {id:"2",contract:market.native,create_time_ms:open+2,size:"-0.375"}]));
  }});
  const d=await c.readDirectional(market,open);
  assert.equal(d.buy_volume,0.125);assert.equal(d.sell_volume,0.375);
});
test("Gate rejects invalid native size without coercion and records its shape",async()=>{
  const open=1797216000000,market={exchange:"GATE",native:"ETH_USDT"};
  for(const size of [true,null,"0","",{}, "1e2"]){
    const c=createHybridVenueClient({fetcher:async()=>new Response(JSON.stringify([{id:"1",contract:market.native,create_time_ms:open+1,size}]))});
    assert.equal(await c.readDirectional(market,open),null);
    assert.equal(c.metrics.GATE.directional_failure.reason,"gate_invalid_trade_size");
    assert.equal(c.metrics.GATE.directional_failure.size_type,typeof size);
  }
});
test("OKX pages older history by exclusive tradeId within four-slot reserve",async()=>{
  const open=100*STEP_MS,market={exchange:"OKX",native:"ETH-USDT-SWAP"};
  const trade=(id,ts,sz,side)=>({instId:market.native,tradeId:String(id),ts:String(ts),sz:String(sz),side});
  const recent=[trade(600,open+STEP_MS,9,"buy"),...Array.from({length:499},(_,i)=>trade(599-i,open+1000-i,1,"buy"))];
  const history=[trade(100,open+1,1,"sell"),trade(99,open-1,9,"sell")];
  const calls=[];
  const c=createHybridVenueClient({candleCache:new Map([["OKX:"+market.native,[{open_ms:open,volume:500}]]]),fetcher:async url=>{
    calls.push(url);
    if(url.includes("taker-volume-contract"))return new Response(JSON.stringify({code:"0",data:[]}));
    if(url.includes("history-trades")){
      const p=new URL(url).searchParams;
      assert.equal(p.get("after"),"101");assert.equal(p.get("type"),"1");assert.equal(p.get("limit"),"100");
      return new Response(JSON.stringify({code:"0",data:history}));
    }
    return new Response(JSON.stringify({code:"0",data:recent}));
  }});
  c.beginBatch(4);
  const d=await c.readDirectional(market,open);
  assert.equal(d.source,"okx_paginated_trades_exact");assert.equal(d.buy_volume,499);assert.equal(d.sell_volume,1);
  assert.equal(calls.length,3);assert.equal(c.requestsRemaining(),1);
});

test("OKX exact page normalization accepts unordered valid rows and rejects canonical duplicate ids",async()=>{
  const open=100*STEP_MS,market={exchange:"OKX",native:"ETH-USDT-SWAP"};
  const row=(id,ts,sz,side)=>({instId:market.native,tradeId:id,ts:String(ts),sz:String(sz),side});
  for(const duplicate of [false,true]){
    const rows=[row("2",open+1,3,"buy"),row("4",open+STEP_MS,9,"sell"),row(duplicate?"02":"3",open+2,2,"sell"),row("1",open-1,9,"buy")];
    const c=createHybridVenueClient({candleCache:new Map([["OKX:"+market.native,[{open_ms:open,volume:5}]]]),fetcher:async url=>new Response(JSON.stringify({code:"0",data:url.includes("taker-volume-contract")?[]:rows}))});
    c.beginBatch(4);
    const d=await c.readDirectional(market,open);
    if(duplicate){assert.equal(d,null);assert.equal(c.metrics.OKX.directional_failure.page_error,"duplicate_id");}
    else {assert.equal(d.buy_volume,3);assert.equal(d.sell_volume,2);}
    assert.equal(c.requestsRemaining(),2);
  }
});
