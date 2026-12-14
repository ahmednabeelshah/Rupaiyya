import {OKXWindow,kucoinProCandidate} from "../src/native-acquisition-research.mjs";
import {createHybridVenueClient} from "../src/venues.mjs";
import {sameOHLCV} from "../src/candle-streams.mjs";
const STEP=300000, start=Date.now(), cpu=process.cpuUsage();
const sleep=ms=>new Promise(r=>setTimeout(r,Math.max(0,ms)));
const boundary=(Math.floor(start/STEP)+1)*STEP;
// The existing one-shot workflow allows 400 seconds, never extend it.
// Use current closing boundary for KuCoin; only start a full OKX bucket if it fits.
const fullFits=boundary-start<=65000 && boundary-start>=4000;
const results={};
async function collect({url,subs,until,handle,maxFrames=4000}){
 let ws,done=false,timer,frames=0,bytes=0,reason="deadline",connected=false;
 const begin=Date.now();
 return new Promise(resolve=>{
  function finish(why){if(done)return;done=true;reason=why;clearTimeout(timer);try{ws?.close(1000,"bounded research");}catch{}resolve({reason,connected,frames,bytes,wall_ms:Date.now()-begin});}
  timer=setTimeout(()=>finish("deadline"),Math.max(1,until-Date.now()));
  try{ws=new WebSocket(url);}catch{finish("connection_error");return;}
  ws.addEventListener("open",()=>{if(done)return;connected=true;try{for(const s of subs)ws.send(JSON.stringify(s));}catch{finish("subscription_error");}});
  ws.addEventListener("message",e=>{
    if(done)return;
    frames++;bytes+=typeof e.data==="string"?Buffer.byteLength(e.data):e.data?.size??e.data?.byteLength??0;
    if(frames>=maxFrames||bytes>=8*1024*1024){finish("resource_limit");return;}
    if(typeof e.data!=="string"){finish("unexpected_binary");return;}
    if(e.data==="pong")return;
    let x;try{x=JSON.parse(e.data);}catch{finish("invalid_json");return;}
    if(x.event==="error"||x.error||x.type==="error"||x.code&&String(x.code)!=="0"){finish("subscription_refused");return;}
    try{if(handle(x))finish("complete");}catch{finish("invalid_payload");}
  });
  ws.addEventListener("error",()=>finish("connection_error"));ws.addEventListener("close",()=>finish("socket_closed"));
 });
}
const client=createHybridVenueClient({maxAttempts:1,deadlineMs:start+390000});client.beginBatch(8);
async function kucoin(){
 const native="XBTUSDTM", target=boundary-STEP;
 await sleep(boundary-12000-Date.now());let candidate=null,conflict=false;
 const resource=await collect({url:"wss://x-push-futures.kucoin.com",subs:[{id:"1",action:"SUBSCRIBE",channel:"kline",tradeType:"FUTURES",symbol:native,interval:"5min"}],until:boundary+10000,maxFrames:2000,handle:x=>{
   const v=kucoinProCandidate(x,native,target,Date.now());
   if(v){if(candidate&&!sameOHLCV(candidate,v))conflict=true;candidate=v;}
   return false;
 }});
 if(!["deadline","complete"].includes(resource.reason))return {resource,match:false};
 const rest=(await client.readCandles({exchange:"KUCOIN",native},boundary+1))?.at(-1)||null;
 return {resource,candidate,rest,conflict,match:!conflict&&sameOHLCV(candidate,rest)};
}
async function okx(){
 if(!fullFits)return {skipped:"full_bucket_does_not_fit_existing_400s_wall_budget"};
 const native="ETH-USDT-SWAP",w=new OKXWindow(native,boundary);
 await sleep(boundary-10000-Date.now());
 // No extra HTTP history pages. Strict contiguous aggregated trade IDs and both
 // boundary witnesses required, then independent exact closed REST total.
 const resource=await collect({url:"wss://ws.okx.com/ws/v5/public",subs:[{op:"subscribe",args:[{channel:"trades",instId:native}]}],until:boundary+STEP+8000,maxFrames:4000,handle:x=>{
   if(x.arg?.channel==="trades"&&x.data){w.ingest(x);return !!w.failed||w.after;}
   return false;
 }});
 if(resource.reason!=="complete"||w.failed||!w.after)return {resource,window:w.diagnostic(),directional:null};
 const bar=(await client.readCandles({exchange:"OKX",native},boundary+STEP+1))?.at(-1)||null;
 return {resource,window:w.diagnostic(),bar,directional:w.reconcile(bar)};
}
await Promise.all([kucoin().then(x=>results.KUCOIN=x).catch(e=>results.KUCOIN={error:String(e)}),okx().then(x=>results.OKX=x).catch(e=>results.OKX={error:String(e)})]);
const used=process.cpuUsage(cpu);
console.log("NATIVE_ACQUISITION_REPORT "+JSON.stringify({results,wall_ms:Date.now()-start,cpu_ms:(used.user+used.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,http:client.metrics}));
