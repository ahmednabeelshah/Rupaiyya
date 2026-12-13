import { STEP_MS } from "./core.mjs";

const BASE = "https://api.gateio.ws/api/v4/futures/usdt/";

export function gateRestSource(fetcher = fetch) {
  const metrics = {requests:0, bytes:0, elapsed_ms:0};
  async function read(path, params) {
    const started = performance.now();
    metrics.requests++;
    try {
      const response = await fetcher(BASE+path+"?"+new URLSearchParams(params), {
        signal:AbortSignal.timeout(8000), redirect:"error"
      });
      if(!response.ok) throw new Error("Gate "+path+" HTTP "+response.status);
      const bytes = await response.arrayBuffer();
      metrics.bytes += bytes.byteLength;
      const rows = JSON.parse(new TextDecoder().decode(bytes));
      if(!Array.isArray(rows)) throw new Error("Invalid Gate "+path+" response");
      return rows;
    } finally {
      metrics.elapsed_ms += performance.now()-started;
    }
  }
  function contract(market) {
    if(market.exchange!=="GATE"||! /^[A-Z0-9]+_USDT$/.test(market.native))
      throw new TypeError("Invalid Gate market");
    return market.native;
  }
  return {
    metrics,
    async readCandles(market,now) {
      const end=Math.floor(now/STEP_MS)*STEP_MS;
      const rows=await read("candlesticks",{contract:contract(market),interval:"5m",
        from:String((end-24*STEP_MS)/1000),to:String(end/1000-1)});
      const candles=rows.map(row=>({open_ms:Number(row.t)*1000,open:Number(row.o),
        high:Number(row.h),low:Number(row.l),close:Number(row.c),volume:Number(row.v)}))
        .sort((a,b)=>a.open_ms-b.open_ms);
      if(candles.length!==24||candles.some((bar,i)=>bar.open_ms!==end-(24-i)*STEP_MS||
        !Object.values(bar).every(Number.isFinite)||bar.volume<0||bar.low<=0||
        bar.high<Math.max(bar.open,bar.close)||bar.low>Math.min(bar.open,bar.close))) return null;
      return candles;
    },
    async readDirectional(market,openMs) {
      const rows=await read("contract_stats",{contract:contract(market),interval:"5m",
        from:String(openMs/1000),limit:"3"});
      const matches=rows.filter(row=>Number(row.time)*1000===openMs);
      if(matches.length!==1) return null;
      const row=matches[0];
      if(![row.long_taker_size,row.short_taker_size].every(value=>
        (typeof value==="number"||typeof value==="string"&&value.trim()!=="")&&
        Number.isFinite(Number(value))&&Number(value)>=0)) return null;
      return {open_ms:openMs,buy_volume:Number(row.long_taker_size),sell_volume:Number(row.short_taker_size)};
    }
  };
}
