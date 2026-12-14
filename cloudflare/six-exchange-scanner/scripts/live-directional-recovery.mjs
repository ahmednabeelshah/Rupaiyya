import { STEP_MS } from "../src/core.mjs";
import { createHybridVenueClient } from "../src/venues.mjs";

// Only previously accessible venues, no alternate route, no WS parity rerun.
// Use one newly closed bucket and one bounded attempt per symbol.
const symbols={OKX:["ETH-USDT-SWAP","AAVE-USDT-SWAP"],GATE:["ETH_USDT","AAVE_USDT"]};
const started=Date.now(),cpuStart=process.cpuUsage();
const close=(Math.floor(started/STEP_MS)+1)*STEP_MS;
const target=close-STEP_MS;
await new Promise(resolve=>setTimeout(resolve,Math.max(0,close+1000-Date.now())));
const activeStart=Date.now();
const results=await Promise.all(Object.entries(symbols).map(async([exchange,names])=>{
  const c=createHybridVenueClient({maxAttempts:1,deadlineMs:activeStart+60000});
  c.beginBatch(48);
  const comparisons=[];
  for(const native of names){
    if(c.isVenueBlocked(exchange))break;
    const market={exchange,native};
    try{
      const bars=await c.readCandles(market,close+1);
      const candle=bars?.at(-1)||null;
      if(!candle||candle.open_ms!==target){comparisons.push({native,candle_available:false,reconciles:false});continue;}
      const directional=await c.readDirectional(market,target);
      const reconciles=!!directional&&directional.open_ms===target&&
        Math.abs(directional.buy_volume+directional.sell_volume-candle.volume)<=candle.volume*1e-9;
      comparisons.push({native,candle,directional,reconciles,elapsed_after_close_ms:Date.now()-close});
    }catch(e){comparisons.push({native,reconciles:false,error:String(e?.message||e)});}
  }
  return {exchange,comparisons,http:c.metrics[exchange]};
}));
const cpu=process.cpuUsage(cpuStart);
console.log("LIVE_DIRECTIONAL_RECOVERY_REPORT "+JSON.stringify({target_open_ms:target,active_wall_ms:Date.now()-activeStart,wait_ms:activeStart-started,cpu_ms:(cpu.user+cpu.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,results}));
