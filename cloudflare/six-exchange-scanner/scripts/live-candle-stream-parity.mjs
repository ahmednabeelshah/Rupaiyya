import { STEP_MS } from "../src/core.mjs";
import { createHybridVenueClient } from "../src/venues.mjs";
import { collectClosedCandles, sameOHLCV } from "../src/candle-streams.mjs";

// Explicitly restricted to the two venues with successful live REST discovery
// in run 49199661465. Binance access refusal is not retried.
const symbols={OKX:["ETH-USDT-SWAP","AAVE-USDT-SWAP"],GATE:["ETH_USDT","AAVE_USDT"]};
const started=Date.now(),cpuStart=process.cpuUsage();
let close=(Math.floor(started/STEP_MS)+1)*STEP_MS;
if(close-started<8000)close+=STEP_MS;
const target=close-STEP_MS;
await new Promise(r=>setTimeout(r,Math.max(0,close-12000-Date.now())));
const activeStart=Date.now();
const results=await Promise.all(Object.entries(symbols).map(async([exchange,names])=>{
  const markets=names.map(native=>({exchange,native}));
  const stream=await collectClosedCandles(exchange,markets,target,{durationMs:Math.min(25000,Math.max(1000,close+10000-Date.now())),maxFrames:4000});
  const {bars,...resource}=stream;
  const comparisons=[];
  if(Date.now()<close)await new Promise(r=>setTimeout(r,close-Date.now()+100));
  // No alternate route after a stream-level refusal or connection error.
  if(["connection_error","subscription_error","subscription_refused","resource_limit"].includes(resource.reason))
    return {exchange,stream:resource,comparisons,skipped_rest:"stream_refused_or_failed"};
  const c=createHybridVenueClient({maxAttempts:1,deadlineMs:Date.now()+75000});c.beginBatch(48);
  for(const market of markets){
    try{
      const streamBar=bars.get(market.native);
      let restBar=null,d=null,match=false,reconciles=false;
      const observations=[];
      // A final WS candle can precede REST confirmation or taker aggregation.
      // Observe at most three times on OKX, pinned to the same closed bucket;
      // never retry a refusal, error, or a Gate trade-history traversal.
      for(const delay of exchange==="OKX"?[0,10000,30000]:[0]){
        if(c.isVenueBlocked(exchange)||c.requestsRemaining()<3)break;
        if(Date.now()<close+delay)await new Promise(r=>setTimeout(r,close+delay-Date.now()));
        if(!restBar){
          const rest=await c.readCandles(market,close+1);
          restBar=rest?.at(-1)||null;
        }
        match=!!streamBar&&!!restBar&&sameOHLCV(streamBar,restBar);
        if(restBar&&!reconciles)d=await c.readDirectional(market,target);
        reconciles=!!d&&!!restBar&&d.open_ms===target&&
          Math.abs(d.buy_volume+d.sell_volume-restBar.volume)<=restBar.volume*1e-9;
        observations.push({elapsed_after_close_ms:Date.now()-close,rest_available:!!restBar,match,directional:d,reconciles});
        if(match&&reconciles)break;
      }
      const q=await c.readQuote(market);
      comparisons.push({native:market.native,stream:streamBar||null,rest:restBar,match,directional:d,
        reconciles,quote:q,observations});
    }catch(e){comparisons.push({native:market.native,error:String(e?.message||e),match:false});}
  }
  return {exchange,stream:resource,comparisons,http:c.metrics[exchange]};
}));
const cpu=process.cpuUsage(cpuStart);
console.log("LIVE_CANDLE_STREAM_REPORT "+JSON.stringify({target_open_ms:target,active_wall_ms:Date.now()-activeStart,wait_ms:activeStart-started,
  cpu_ms:(cpu.user+cpu.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,results}));
