// Real production PUBLIC market-data research on previously accessible venues only.
import {STEP_MS as STEP,EXCHANGES} from "../src/core.mjs";
import {normalizeClosedStreamBars,candleSubscriptions,CLOSED_CANDLE_ENDPOINTS,sameOHLCV} from "../src/candle-streams.mjs";
import {gateDecimalOptions,kucoinObserved,compareFields} from "../src/stream-parity-diagnostics.mjs";
import {createHybridVenueClient} from "../src/venues.mjs";
const start=Date.now(),cpu=process.cpuUsage(),deadline=start+390000;
const sleep=ms=>new Promise(r=>setTimeout(r,Math.max(0,ms)));
const assert=(x,m)=>{if(!x)throw Error(m)};
const VENUES=EXCHANGES.filter(e=>e!=="BINANCE"&&e!=="OKX");
const LIMIT=32,FRAME_LIMIT=6000,BYTE_LIMIT=16*1024*1024;
const perFrames=1200,perBytes=Math.floor(BYTE_LIMIT/5); // original per-venue caps, no reallocation
const client=createHybridVenueClient({maxAttempts:1,deadlineMs:deadline});
client.beginBatch(8);
const inventory={},results={BINANCE:{status:"prior_access_refusal",eligible:null,targeted:0,closed:0,rest_match:0},OKX:{status:"prior_32_of_32_closed_1_rest_match_not_repeated",eligible:null,targeted:0,closed:0,rest_match:0}};
await Promise.all(VENUES.map(async ex=>{
 try{inventory[ex]=await client.discover(ex,Date.now());}
 catch{results[ex]={status:"discovery_refused_or_failed",eligible:null,targeted:0,closed:0,rest_match:0};}
}));
// Keep same bounded probe window and aggregate limits.
// Use the earliest boundary with sufficient setup time, do not extend original wall limit.
const candidateBoundary= Math.ceil((Date.now()+18000)/STEP)*STEP;
const closeAt=candidateBoundary,bar=closeAt-STEP;
const out={mode:"real_public_market_data",target_bar:bar,full_market_requested:true,full_market_exercised:false,production_access_binance:false,limits:{markets_per_venue:LIMIT,frames:FRAME_LIMIT,stream_bytes:BYTE_LIMIT,http:8},venues:results,publish_enabled:false};
function sample(ms){
 const sorted=[...ms].sort((a,b)=>a.native.localeCompare(b.native));
 const preferred=["BTC","ETH","SOL","XRP","LINK"].map(b=>sorted.find(m=>m.base===b)).filter(Boolean);
 const chosen=new Map(preferred.map(m=>[m.native,m]));
 const rest=sorted.filter(m=>!chosen.has(m.native)),count=Math.min(LIMIT-chosen.size,rest.length);
 for(let i=0;i<count;i++){const m=rest[Math.floor(i*rest.length/count)];chosen.set(m.native,m)}
 return [...chosen.values()];
}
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

function plan(ex,markets){
 if(ex==="GATE"||ex==="OKX")return {url:CLOSED_CANDLE_ENDPOINTS[ex],subs:candleSubscriptions(ex,markets),pace:ex==="GATE"?120:0};
 if(ex==="BITGET")return {url:"wss://ws.bitget.com/v3/ws/public",subs:[{op:"subscribe",args:markets.map(m=>({instType:"usdt-futures",topic:"kline",symbol:m.native,interval:"5m"}))}],pace:0};
 if(ex==="KUCOIN")return {url:"wss://x-push-futures.kucoin.com",subs:markets.map((m,i)=>({id:String(i+1),action:"SUBSCRIBE",channel:"kline",tradeType:"FUTURES",symbol:m.native,interval:"5min"})),pace:200};
 if(ex==="MEXC")return {url:"wss://contract.mexc.com/edge?Trans-Protocol=Protobuf",subs:markets.map(m=>({method:"sub.kline",param:{symbol:m.native,interval:"Min5"},gzip:false})),pace:200};
 throw Error("unexpected venue");
}
function validOHLC(x){return x&&[x.open,x.high,x.low,x.close,x.volume].every(Number.isFinite)&&x.low>0&&x.high>=Math.max(x.open,x.close)&&x.low<=Math.min(x.open,x.close)&&x.volume>=0}
async function collect(ex,markets){
 const p=plan(ex,markets),allowed=new Set(markets.map(m=>m.native)),seen=new Set(),next=new Set(),closed=new Map(),candidates=new Map(),conflicts=new Set();
 const r={status:"started",eligible:inventory[ex].length,targeted:markets.length,connected:false,sent:0,frames:0,bytes:0,observed:0,closed:0,candidates:0,next_witness:0,rest_match:0,directional_verified:0,ack_frames:0,kucoin_flag_true:0,kucoin_flag_false:0,kucoin_invalid_data:0};
 function add(native,b,explicit){
  if(!allowed.has(native)||!validOHLC(b))return;
  if(b.open_ms===closeAt){next.add(native);return;}
  if(b.open_ms!==bar)return;
  seen.add(native);
  if(explicit){
   if(Date.now()<closeAt||conflicts.has(native))return;
   if(closed.has(native)&&!sameOHLCV(closed.get(native),b)){closed.delete(native);conflicts.add(native);return}
   closed.set(native,b);
  }else candidates.set(native,b);
 }
 await new Promise(resolve=>{
  let ws,done=false;
  const timer=setTimeout(()=>finish("boundary_deadline"),Math.max(1,closeAt+10000-Date.now()));
  function finish(reason){if(done)return;done=true;clearTimeout(timer);r.status=reason;try{ws?.close(1000,"bounded research")}catch{}resolve()}
  try{ws=ex==="GATE"?new WebSocket(p.url,gateDecimalOptions()):new WebSocket(p.url);ws.binaryType="arraybuffer"}catch{finish("connection_error");return;}
  ws.addEventListener("open",async()=>{r.connected=true;try{for(const msg of p.subs){if(done)return;ws.send(JSON.stringify(msg));r.sent++;if(p.pace)await sleep(p.pace)}}catch{finish("subscription_error")}});
  ws.addEventListener("message",e=>{
   if(done)return;
   const size=typeof e.data==="string"?Buffer.byteLength(e.data):e.data?.byteLength??0;
   r.frames++;r.bytes+=size;
   if(r.frames>=perFrames||r.bytes>=perBytes){finish("resource_cap");return;}
   try{
    if(ex==="MEXC"&&e.data instanceof ArrayBuffer){const x=mexcFrame(e.data);if(x)add(x.native,x,false);return;}
    let data=e.data;
    if(data instanceof ArrayBuffer&&ex==="KUCOIN")data=new TextDecoder("utf-8",{fatal:true}).decode(data);
    if(typeof data!=="string"){finish("unexpected_binary");return;}
    if(data==="ping"){ws.send("pong");return;}if(data==="pong")return;
    const x=JSON.parse(data);
    if(x.event==="subscribe"||x.type==="ack"||x.action==="ACK"||x.result?.status==="success")r.ack_frames++;
    if(x.event==="error"||x.error||x.type==="error"||x.result===false||x.result==="false"||(x.code!=null&&!["0","200000"].includes(String(x.code)))){finish("subscription_refused");return;}
    if(ex==="GATE"||ex==="OKX"){
      for(const {native,bar:b} of normalizeClosedStreamBars(ex,x))add(native,b,true);
      if(closed.size===markets.length)finish("all_closed");
    }else if(ex==="BITGET"&&x.arg?.topic==="kline"&&x.arg?.interval==="5m"&&x.arg?.instType==="usdt-futures"&&x.action==="update"&&Array.isArray(x.data)){
      for(const b of x.data)add(x.arg.symbol,{open_ms:Number(b.start),open:Number(b.open),high:Number(b.high),low:Number(b.low),close:Number(b.close),volume:Number(b.volume)},false);
    }else if(ex==="KUCOIN"){
      if(x.T==="kline.FUTURES"){
        const k=kucoinObserved(x);if(!k){r.kucoin_invalid_data++;return;}
        if(k.flag)r.kucoin_flag_true++;else r.kucoin_flag_false++;
        add(k.native,k.bar,false);
      }
    }
   }catch{finish("invalid_payload");}
  });
  ws.addEventListener("error",()=>finish("connection_error"));ws.addEventListener("close",()=>finish("socket_closed"));
 });
 r.observed=seen.size;r.closed=closed.size;r.candidates=candidates.size;r.next_witness=[...candidates.keys()].filter(k=>next.has(k)).length;r.conflicts=conflicts.size;
 return {r,closed,candidates,next};
}
const streams={};
if(closeAt+35000<=deadline){
 await sleep(closeAt-18000-Date.now());
 await Promise.all(VENUES.filter(ex=>inventory[ex]?.length&&!client.isVenueBlocked(ex)).map(async ex=>{
  const markets=sample(inventory[ex]);try{const x=await collect(ex,markets);streams[ex]=x;results[ex]=x.r;}catch{results[ex]={status:"collector_failure",eligible:inventory[ex].length,targeted:markets.length,closed:0,rest_match:0};}
 }));
 // Four discovery requests plus at most four exact same-venue independent checks.
 // Unverified candidates never counted as final; no second request after refusal.
 let restRemaining=4;
 for(const ex of ["GATE","MEXC","KUCOIN","BITGET"]){
  const x=streams[ex];if(!x||restRemaining<=0||client.isVenueBlocked(ex)||!["all_closed","boundary_deadline"].includes(x.r.status))continue;
  const row=[...x.closed].at(0)??[...x.candidates].find(([s])=>x.next.has(s));
  if(!row)continue;
  restRemaining--;
  try{
   await sleep(closeAt+10000-Date.now());
   const v=await client.readCandles({exchange:ex,native:row[0]},closeAt+1);
   const b=v?.find(b=>b.open_ms===bar);x.r.rest_detail={native:row[0],...compareFields(row[1],b)};x.r.rest_match=Number(x.r.rest_detail.match);
   x.r.rest_checked=1;
  }catch{x.r.rest_checked=1;x.r.rest_error=true;}
 }
}
for(const ex of VENUES)if(!results[ex])results[ex]={status:"not_exercised_within_budget",eligible:inventory[ex]?.length??null,targeted:0,closed:0,rest_match:0};
const r=Object.values(results);
out.eligible_accessible=r.reduce((n,v)=>n+(v.eligible??0),0);
out.targeted=r.reduce((n,v)=>n+v.targeted,0);out.native_closed=r.reduce((n,v)=>n+v.closed,0);out.rest_verified=r.reduce((n,v)=>n+v.rest_match,0);
out.frames=r.reduce((n,v)=>n+(v.frames??0),0);out.stream_bytes=r.reduce((n,v)=>n+(v.bytes??0),0);
out.complete=false;out.http=Object.fromEntries(EXCHANGES.map(ex=>[ex,{requests:client.metrics[ex].stage1_requests+client.metrics[ex].stage2_requests+client.metrics[ex].quote_requests,discovery_status:client.metrics[ex].discovery_status,errors:client.metrics[ex].errors,rate_limits:client.metrics[ex].rate_limits}]));
out.wall_ms=Date.now()-start;const used=process.cpuUsage(cpu);out.cpu_ms=(used.user+used.system)/1000;out.peak_rss_mib=process.resourceUsage().maxRSS/1024;
console.log("STREAM_REPAIR_REPORT "+JSON.stringify(out));
if(!out.targeted||out.frames>FRAME_LIMIT||out.stream_bytes>BYTE_LIMIT)process.exitCode=1;
