import {OKXWindow,kucoinProCandidate} from "../src/native-acquisition-research.mjs";
import {createHybridVenueClient} from "../src/venues.mjs";
import {sameOHLCV} from "../src/candle-streams.mjs";
const STEP=300000, start=Date.now(), cpu=process.cpuUsage();
const sleep=ms=>new Promise(r=>setTimeout(r,Math.max(0,ms)));
const boundary=(Math.floor(start/STEP)+1)*STEP;
// The existing one-shot workflow allows 400 seconds, never extend it.
// Use current closing boundary for KuCoin; only start a full OKX bucket if it fits.
const fullFits=boundary-start<=55000 && boundary-start>=4000;
const deadline=start+390000;
const results={};
// Retain the previous two-probe aggregate upper bounds even with four venues.
let totalFrames=0,totalBytes=0;const active=new Set();
function stopAll(){for(const stop of [...active])stop("aggregate_resource_limit");}
async function collect({url,subs,until,handle,maxFrames=4000,allowBinaryJSON=false,binaryDecoder=null}){
 if(totalFrames>=6000||totalBytes>=16*1024*1024)return {reason:"aggregate_resource_limit",connected:false,frames:0,bytes:0,wall_ms:0};
 let ws,done=false,timer,frames=0,bytes=0,reason="deadline",connected=false;
 const begin=Date.now();
 return new Promise(resolve=>{
  function finish(why){if(done)return;done=true;reason=why;clearTimeout(timer);active.delete(finish);try{ws?.close(1000,"bounded research");}catch{}resolve({reason,connected,frames,bytes,wall_ms:Date.now()-begin});}
  active.add(finish);
  timer=setTimeout(()=>finish("deadline"),Math.max(1,until-Date.now()));
  try{ws=new WebSocket(url);ws.binaryType="arraybuffer";}catch{finish("connection_error");return;}
  ws.addEventListener("open",()=>{if(done)return;connected=true;try{for(const s of subs)ws.send(JSON.stringify(s));}catch{finish("subscription_error");}});
  ws.addEventListener("message",e=>{
    if(done)return;
    const size=typeof e.data==="string"?Buffer.byteLength(e.data):e.data?.size??e.data?.byteLength??0;
    frames++;bytes+=size;totalFrames++;totalBytes+=size;
    if(totalFrames>=6000||totalBytes>=16*1024*1024){stopAll();return;}
    if(frames>=maxFrames||bytes>=8*1024*1024){finish("resource_limit");return;}
    let payload=e.data;
    if(typeof payload!=="string"&&binaryDecoder){
      try{const x=binaryDecoder(payload);if(x&&handle(x))finish("complete");}
      catch{finish("invalid_protobuf");}
      return;
    }
    // KuCoin documented JSON market data was previously sent in binary frames.
    // Accept only strict UTF-8 JSON; never guess compression or protobuf formats.
    if(typeof payload!=="string"){
      if(!allowBinaryJSON||!(payload instanceof ArrayBuffer)){finish("unexpected_binary");return;}
      try{payload=new TextDecoder("utf-8",{fatal:true}).decode(payload);}
      catch{finish("invalid_binary_utf8");return;}
    }
    if(payload==="pong")return;
    let x;try{x=JSON.parse(payload);}catch{finish("invalid_json");return;}
    if(!x||typeof x!=="object"||Array.isArray(x)){finish("invalid_json_shape");return;}
    if(x.result===false||x.result==="false"){finish("subscription_refused");return;}
    if(x.event==="error"||x.error||x.type==="error"||x.code&&String(x.code)!=="0"){finish("subscription_refused");return;}
    try{if(handle(x))finish("complete");}catch{finish("invalid_payload");}
  });
  ws.addEventListener("error",()=>finish("connection_error"));ws.addEventListener("close",()=>finish("socket_closed"));
 });
}
const client=createHybridVenueClient({maxAttempts:1,deadlineMs:deadline});client.beginBatch(8);
async function kucoin(){
 const native="XBTUSDTM", target=boundary-STEP;
 await sleep(boundary-12000-Date.now());let candidate=null,conflict=false;
 const resource=await collect({allowBinaryJSON:true,url:"wss://x-push-futures.kucoin.com",subs:[{id:"1",action:"SUBSCRIBE",channel:"kline",tradeType:"FUTURES",symbol:native,interval:"5min"}],until:boundary+10000,maxFrames:2000,handle:x=>{
   const v=kucoinProCandidate(x,native,target,Date.now());
   if(v){if(candidate&&!sameOHLCV(candidate,v))conflict=true;candidate=v;}
   return false;
 }});
 if(!["deadline","complete"].includes(resource.reason))return {resource,match:false};
 const rest=await closedBar("KUCOIN",native,target);
 return {resource,candidate,rest,conflict,match:!conflict&&sameOHLCV(candidate,rest)};
}
async function closedBar(exchange,native,target){
 for(const delay of [10000,30000]){
   const at=target+STEP+delay;
   if(Math.max(Date.now(),at)>=deadline-2000)break;
   await sleep(at-Date.now());
   const bars=await client.readCandles({exchange,native},target+STEP+1);
   const exact=bars?.find(x=>x.open_ms===target);
   if(exact)return exact;
   if(client.metrics?.[exchange]?.rate_limits||client.metrics?.[exchange]?.errors)break;
 }
 return null;
}
async function okx(){
 if(!fullFits)return {skipped:"full_bucket_does_not_fit_existing_400s_wall_budget",phase_ms:boundary-start,required_ms:boundary-start+STEP+30000,deadline_ms:390000};
 const native="ETH-USDT-SWAP",w=new OKXWindow(native,boundary);
 await sleep(boundary-10000-Date.now());
 // No extra HTTP history pages. Strict contiguous aggregated trade IDs and both
 // boundary witnesses required, then independent exact closed REST total.
 const resource=await collect({url:"wss://ws.okx.com/ws/v5/public",subs:[{op:"subscribe",args:[{channel:"trades",instId:native}]}],until:boundary+STEP+8000,maxFrames:4000,handle:x=>{
   if(x.arg?.channel==="trades"&&x.data){w.ingest(x);return !!w.failed||w.after;}
   return false;
 }});
 if(resource.reason!=="complete"||w.failed||!w.after)return {resource,window:w.diagnostic(),directional:null};
 const bar=await closedBar("OKX",native,boundary);
 return {resource,window:w.diagnostic(),bar,directional:w.reconcile(bar)};
}
// Bitget UTA incremental candle candidate: no closure assertion without
// independent exact closed REST parity. Probe only the previously accessible
// runner, no fallback endpoint or retries after refusal.
async function bitget(){
 const native="ETHUSDT", target=boundary-STEP;
 await sleep(boundary-12000-Date.now());
 let candidate=null,next=false,invalid=false;
 const resource=await collect({url:"wss://ws.bitget.com/v3/ws/public",subs:[{op:"subscribe",args:[{instType:"usdt-futures",topic:"kline",symbol:native,interval:"5m"}]}],until:boundary+10000,maxFrames:2000,handle:x=>{
   if(x.arg?.instType!=="usdt-futures"||x.arg?.topic!=="kline"||x.arg?.symbol!==native||x.arg?.interval!=="5m"||x.action!=="update"||!Array.isArray(x.data))return false;
   for(const row of x.data){
     if(typeof row.start!=="string"||!/^\d+$/.test(row.start))continue;
     const open_ms=Number(row.start);
     if(open_ms===boundary){next=true;continue;}
     if(open_ms!==target)continue;
     const fields=[row.open,row.high,row.low,row.close,row.volume];
     if(!fields.every(v=>typeof v==="string"&&/^(0|[1-9]\d*)(\.\d+)?$/.test(v)&&Number.isFinite(Number(v))&&Number(v)>0)){invalid=true;continue;}
     const [open,high,low,close,volume]=fields.map(Number);
     if(low>Math.min(open,close)||high<Math.max(open,close)){invalid=true;continue;}
     candidate={open_ms,open,high,low,close,volume};
   }
   return false;
 }});
 if(resource.reason!=="deadline")return {resource,match:false};
 const rest=await closedBar("BITGET",native,target);
 return {resource,candidate,rest,next,invalid,match:next&&!invalid&&sameOHLCV(candidate,rest)};
}
// Wire field mapping pinned to MEXC's official futures schema commit
// 033825833318b4bc3add4481997e9f76005c6483: ContractWrapper, WsKLine,
// QuotationEnums. Narrow bounded decoder; unknown wire types fail closed.
function fields(bytes){
 if(!(bytes instanceof Uint8Array)||bytes.length>8*1024*1024)throw Error("invalid buffer");
 let p=0;const out=new Map();
 const varint=()=>{let n=0n;for(let i=0;i<10;i++){if(p>=bytes.length)throw Error("truncated varint");const b=bytes[p++];if(i===9&&b>1)throw Error("overflow");n|=BigInt(b&127)<<BigInt(7*i);if(!(b&128))return n;}throw Error("overflow");};
 while(p<bytes.length){
   const tag=varint(),id=Number(tag>>3n),wire=Number(tag&7n);
   if(id<1||id>536870911||out.has(id))throw Error("invalid or duplicate field");
   let v;
   if(wire===0)v=varint();
   else if(wire===2){const n=varint();if(n>BigInt(bytes.length-p))throw Error("truncated bytes");v=bytes.subarray(p,p+Number(n));p+=Number(n);}
   else throw Error("unsupported wire");
   out.set(id,v);
   if(out.size>32)throw Error("too many fields");
 }
 return out;
}
const utf=v=>{if(!(v instanceof Uint8Array))throw Error("expected string");return new TextDecoder("utf-8",{fatal:true}).decode(v);};
function mexcFrame(buffer){
 if(!(buffer instanceof ArrayBuffer))throw Error("expected binary");
 const w=fields(new Uint8Array(buffer));
 if(utf(w.get(2))!=="push.kline")return null;
 if([...w.keys()].some(id=>![1,2,3,2101].includes(id)))throw Error("unexpected wrapper");
 const d=fields(w.get(2101)),native=utf(w.get(1));
 if(native!==utf(d.get(1))||d.get(2)!==3n||typeof d.get(3)!=="bigint")throw Error("wrong native or interval");
 const time=d.get(3)*1000n;
 if(time>BigInt(Number.MAX_SAFE_INTEGER))throw Error("invalid time");
 const values=[4,6,7,5,9].map(id=>utf(d.get(id)));
 if(!values.every(v=>/^(0|[1-9]\d*)(\.\d+)?$/.test(v)&&Number.isFinite(Number(v))&&Number(v)>0))throw Error("invalid values");
 const [open,high,low,close,volume]=values.map(Number),open_ms=Number(time);
 if(open_ms%STEP||low>Math.min(open,close)||high<Math.max(open,close))throw Error("invalid candle");
 return {native,open_ms,open,high,low,close,volume};
}
async function mexc(){
 const native="ETH_USDT",target=boundary-STEP;
 await sleep(boundary-12000-Date.now());
 let candidate=null,next=false;
 const resource=await collect({url:"wss://contract.mexc.com/edge?Trans-Protocol=Protobuf",subs:[{method:"sub.kline",param:{symbol:native,interval:"Min5"},gzip:false}],until:boundary+10000,maxFrames:2000,binaryDecoder:mexcFrame,handle:x=>{
   if(x.native!==native)return false;
   if(x.open_ms===boundary)next=true;
   else if(x.open_ms===target)candidate={open_ms:x.open_ms,open:x.open,high:x.high,low:x.low,close:x.close,volume:x.volume};
   return false;
 }});
 if(resource.reason!=="deadline")return {resource,match:false};
 const rest=await closedBar("MEXC",native,target);
 return {resource,candidate,rest,next,match:next&&sameOHLCV(candidate,rest)};
}
await Promise.all([mexc().then(x=>results.MEXC=x).catch(e=>results.MEXC={error:String(e)}),bitget().then(x=>results.BITGET=x).catch(e=>results.BITGET={error:String(e)}),kucoin().then(x=>results.KUCOIN=x).catch(e=>results.KUCOIN={error:String(e)}),okx().then(x=>results.OKX=x).catch(e=>results.OKX={error:String(e)})]);
const used=process.cpuUsage(cpu);
console.log("NATIVE_ACQUISITION_REPORT "+JSON.stringify({results,total_frames:totalFrames,total_stream_bytes:totalBytes,wall_ms:Date.now()-start,cpu_ms:(used.user+used.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,http:client.metrics}));
