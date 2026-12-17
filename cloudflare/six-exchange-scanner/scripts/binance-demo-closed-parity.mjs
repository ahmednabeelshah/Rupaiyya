// One live demo candle boundary. No production access, credentials, writes, or orders.
import {normalizeNativeCandle,STEP_MS} from "../src/core.mjs";
import {sameOHLCV} from "../src/candle-streams.mjs";
const symbols=["BTCUSDT","ETHUSDT","LINKUSDT","SOLUSDT","XRPUSDT","BNBUSDT","ADAUSDT","DOGEUSDT","AVAXUSDT","LTCUSDT"];
const start=Date.now(),cpu=process.cpuUsage(),bar=Math.floor(start/STEP_MS)*STEP_MS;
const allowed=new Set(symbols),bars=new Map(),conflicts=new Set(),provisional=new Set();
const out={environment:"binance-demo",target_bar:bar,symbols:symbols.length,connected:false,ack:false,frames:0,bytes:0,provisional_symbols:0,closed_symbols:0,rest_requests:0,rest_parity:0,rest_status:null,production_access_tested:false,publish_enabled:false};
let ws;
let reason;
await new Promise(resolve=>{
 let done=false;
 const timer=setTimeout(()=>finish("boundary_deadline"),Math.min(330000,bar+STEP_MS+25000-Date.now()));
 function finish(why){if(done)return;done=true;reason=why;clearTimeout(timer);try{ws?.close(1000,"bounded demo candle test")}catch{}resolve();}
 try{ws=new WebSocket("wss://demo-fstream.binance.com/market/ws")}catch{finish("connection_error");return}
 ws.addEventListener("open",()=>{out.connected=true;try{ws.send(JSON.stringify({method:"SUBSCRIBE",params:symbols.map(s=>s.toLowerCase()+"@kline_5m"),id:1}))}catch{finish("subscription_error")}});
 ws.addEventListener("message",e=>{
  if(done)return;
  if(typeof e.data!=="string")return;
  out.frames++;out.bytes+=Buffer.byteLength(e.data);
  if(out.frames>10000||out.bytes>8*1024*1024){finish("resource_cap");return}
  let raw;try{raw=JSON.parse(e.data)}catch{return}
  if(raw.code!==undefined||raw.error){finish("subscription_refused");return}
  if(raw.id===1&&raw.result===null)out.ack=true;
  if(raw.e!=="kline"||!allowed.has(raw.k?.s)||raw.k.i!=="5m"||raw.k.t!==bar)return;
  if(raw.k.x===false){provisional.add(raw.k.s);return}
  const x=normalizeNativeCandle("BINANCE",raw);
  if(!x||x.bar.open_ms!==bar||Date.now()<bar+STEP_MS||conflicts.has(x.native))return;
  if(bars.has(x.native)){
   const prior=bars.get(x.native);
   if(!sameOHLCV(prior,x.bar)||prior.buy_volume!==x.bar.buy_volume||prior.trade_count!==x.bar.trade_count){bars.delete(x.native);conflicts.add(x.native)}
  }else bars.set(x.native,x.bar);
  if(out.ack&&bars.size===symbols.length)finish("all_closed");
 });
 ws.addEventListener("error",()=>finish("connection_error"));
 ws.addEventListener("close",()=>finish("socket_closed"));
});
out.reason=reason;out.provisional_symbols=provisional.size;out.closed_symbols=bars.size;out.conflicts=conflicts.size;
out.stream_wall_ms=Date.now()-start;
const near=(a,b)=>Number.isFinite(a)&&Number.isFinite(b)&&Math.abs(a-b)<=Math.max(Math.abs(b)*1e-9,1e-12);
if(out.connected&&out.ack&&bars.size&&["all_closed","boundary_deadline"].includes(reason)){
 // Wait briefly for same-environment REST publication. Single request per observed symbol.
 await new Promise(r=>setTimeout(r,2000));
 for(const [s,b] of bars){
  try{
   const url=new URL("https://demo-fapi.binance.com/fapi/v1/klines");
   url.search=new URLSearchParams({symbol:s,interval:"5m",startTime:String(bar),endTime:String(bar+STEP_MS-1),limit:"1"});
   out.rest_requests++;
   const res=await fetch(url,{redirect:"error",signal:AbortSignal.timeout(5000)});
   out.rest_status=res.status;
   if(!res.ok){out.rest_failure="http_refusal_or_error";break}
   const text=await res.text();
   if(Buffer.byteLength(text)>65536){out.rest_failure="response_cap";break}
   const arr=JSON.parse(text),r=Array.isArray(arr)&&arr.length===1?arr[0]:null;
   if(!Array.isArray(r)||r.length<11||r[0]!==bar||r[6]!==bar+STEP_MS-1)continue;
   const rest={open_ms:r[0],open:Number(r[1]),high:Number(r[2]),low:Number(r[3]),close:Number(r[4]),volume:Number(r[5])};
   const buy=Number(r[9]),trades=Number(r[8]);
   if(sameOHLCV(b,rest)&&near(b.buy_volume,buy)&&near(b.sell_volume,rest.volume-buy)&&b.trade_count===trades)out.rest_parity++;
  }catch{out.rest_failure="transport_or_parse";break}
 }
}
out.wall_ms=Date.now()-start;const usage=process.cpuUsage(cpu);out.cpu_ms=(usage.user+usage.system)/1000;out.peak_rss_mib=process.resourceUsage().maxRSS/1024;
out.complete=out.connected&&out.ack&&bars.size===symbols.length&&out.rest_parity===symbols.length&&conflicts.size===0;
console.log("BINANCE_DEMO_CLOSED_REPORT "+JSON.stringify(out));
if(!out.complete)process.exitCode=1;
