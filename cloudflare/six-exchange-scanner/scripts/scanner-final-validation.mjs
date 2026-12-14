// Consolidated unresolved-exchange validation. All existing guards retained.
import {normalizeClosedStreamBars,CLOSED_CANDLE_ENDPOINTS,sameOHLCV,candleSubscriptions} from "../src/candle-streams.mjs";
import {gateDecimalOptions,kucoinObserved,compareFields} from "../src/stream-parity-diagnostics.mjs";
import {createHybridVenueClient} from "../src/venues.mjs";
import {directionalParity} from "../src/stream-direction-probe.mjs";
import {STEP,LIMITS,ANCHORS,gatePlan,candidateEvidence,capacityBound} from "../src/scanner-final-validation.mjs";
const start=Date.now(),deadline=start+390000,cpu=process.cpuUsage(),sleep=ms=>new Promise(r=>setTimeout(r,Math.max(0,ms)));
const venues=Object.keys(LIMITS),clients=Object.fromEntries(venues.map(ex=>[ex,createHybridVenueClient({maxAttempts:1,deadlineMs:deadline})]));
for(const ex of venues)clients[ex].beginBatch(LIMITS[ex]);
const plans={},results={},streams={};
for(const [ex,names] of Object.entries(ANCHORS)){
 const markets=names.map(native=>({exchange:ex,native}));let subs,url,pace=0;
 if(ex==="OKX"){url=CLOSED_CANDLE_ENDPOINTS.OKX;subs=candleSubscriptions(ex,markets);}
 if(ex==="KUCOIN"){url="wss://x-push-futures.kucoin.com";subs=markets.map((m,i)=>({id:String(i+1),action:"SUBSCRIBE",channel:"kline",tradeType:"FUTURES",symbol:m.native,interval:"5min"}));pace=200;}
 if(ex==="BITGET"){url="wss://ws.bitget.com/v3/ws/public";subs=[{op:"subscribe",args:markets.map(m=>({instType:"usdt-futures",topic:"kline",symbol:m.native,interval:"5m"}))}];}
 if(ex==="MEXC"){url="wss://contract.mexc.com/edge?Trans-Protocol=Protobuf";subs=markets.map(m=>({method:"sub.kline",param:{symbol:m.native,interval:"Min5"},gzip:false}));pace=200;}
 plans[ex]={markets,subs,url,pace,reference:names[0],eligible:null,lead:ex==="OKX"?6000:18000};
}
try{const inventory=await clients.GATE.discover("GATE",Date.now());plans.GATE={...gatePlan(inventory),url:CLOSED_CANDLE_ENDPOINTS.GATE,pace:120,lead:25000};}catch{results.GATE={status:"discovery_failed_or_refused",targeted:0,closed:0};}
const closeAt=Math.ceil((Date.now()+25000)/STEP)*STEP,bar=closeAt-STEP;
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

const MAX_FRAMES=1200,MAX_BYTES=Math.floor(16*1024*1024/5);
const good=b=>b&&[b.open,b.high,b.low,b.close,b.volume].every(Number.isFinite)&&b.low>0&&b.high>=Math.max(b.open,b.close)&&b.low<=Math.min(b.open,b.close)&&b.volume>=0;
async function collect(ex,p){
 const active=Date.now(),allowed=new Set(p.markets.map(m=>m.native)),candidates=new Map(),closed=new Map(),next=new Set(),conflicts=new Set(),acks=new Set();
 const r={eligible:p.eligible,targeted:allowed.size,connected:false,sent:0,frames:0,bytes:0,observed:0,closed:0,next_witness:0,rest_checked:0,rest_accepted:0,rest_matched:0,directional_verified:0,samples:[]};
 const add=(native,b,explicit)=>{
  if(!allowed.has(native)||!good(b))return;
  if(b.open_ms===closeAt){next.add(native);return}
  if(b.open_ms!==bar)return;
  if(!explicit){candidates.set(native,b);return}
  if(Date.now()<closeAt||conflicts.has(native))return;
  if(closed.has(native)&&!sameOHLCV(closed.get(native),b)){closed.delete(native);conflicts.add(native);return}
  closed.set(native,b);
 };
 await new Promise(resolve=>{
  let ws,done=false;
  const timer=setTimeout(()=>finish("boundary_deadline"),Math.max(1,closeAt+(ex==="OKX"||ex==="GATE"?5000:10000)-Date.now()));
  function finish(status){if(done)return;done=true;clearTimeout(timer);r.status=status;try{ws?.close(1000,"bounded validation")}catch{}resolve()}
  try{ws=ex==="GATE"?new WebSocket(p.url,gateDecimalOptions()):new WebSocket(p.url);ws.binaryType="arraybuffer"}catch{finish("connection_error");return}
  ws.addEventListener("open",async()=>{r.connected=true;try{
   if(ex==="OKX")await sleep(closeAt-3000-Date.now());
   for(const msg of p.subs){if(done)return;if(Date.now()>=closeAt){r.late_subscription=true;return}ws.send(JSON.stringify(ex==="GATE"?{...msg,time:Math.floor(Date.now()/1000)}:msg));r.sent++;if(p.pace)await sleep(p.pace)}
  }catch{finish("subscription_error")}});
  ws.addEventListener("message",e=>{
   if(done)return;const size=typeof e.data==="string"?Buffer.byteLength(e.data):e.data?.byteLength??0;
   if(r.frames>=MAX_FRAMES||r.bytes+size>MAX_BYTES){finish("resource_cap");return}r.frames++;r.bytes+=size;
   try{
    if(ex==="MEXC"&&e.data instanceof ArrayBuffer){const x=mexcFrame(e.data);if(x)add(x.native,x,false);return}
    let data=e.data;if(ex==="KUCOIN"&&data instanceof ArrayBuffer)data=new TextDecoder("utf-8",{fatal:true}).decode(data);
    if(typeof data!=="string"){finish("unexpected_binary");return}
    if(data==="ping"){ws.send("pong");return}if(data==="pong")return;
    const x=JSON.parse(data);
    if(x.event==="error"||x.error||x.type==="error"||x.result===false||x.result==="false"||(x.code!=null&&!["0","200000"].includes(String(x.code)))){finish("subscription_refused");return}
    if(ex==="GATE"&&x.event==="subscribe"&&x.result?.status==="success"&&Number.isSafeInteger(x.id)&&x.id>=1&&x.id<=p.subs.length)acks.add(x.id);
    if(ex==="OKX"&&x.event==="subscribe"&&allowed.has(x.arg?.instId))acks.add(x.arg.instId);
    if(ex==="BITGET"&&x.event==="subscribe"&&allowed.has(x.arg?.symbol))acks.add(x.arg.symbol);
    if(ex==="GATE"||ex==="OKX"){for(const {native,bar:b} of normalizeClosedStreamBars(ex,x))add(native,b,true);if(closed.size===allowed.size)finish("all_closed")}
    else if(ex==="BITGET"&&x.arg?.topic==="kline"&&x.arg?.interval==="5m"&&x.arg?.instType==="usdt-futures"&&x.action==="update"&&Array.isArray(x.data)){
     for(const b of x.data)add(x.arg.symbol,{open_ms:Number(b.start),open:Number(b.open),high:Number(b.high),low:Number(b.low),close:Number(b.close),volume:Number(b.volume)},false);
    }else if(ex==="KUCOIN"&&x.T==="kline.FUTURES"){const k=kucoinObserved(x);if(k)add(k.native,k.bar,false)}
   }catch{finish("invalid_payload")}
  });
  ws.addEventListener("error",()=>finish("connection_error"));ws.addEventListener("close",()=>finish("socket_closed"));
 });
 Object.assign(r,{closed:closed.size,observed:candidates.size,next_witness:[...candidates.keys()].filter(k=>next.has(k)).length,acknowledged:acks.size,conflicts:conflicts.size,active_wall_ms:Date.now()-active});
 return {r,closed,candidates,next};
}
if(closeAt+55000<=deadline){
 await Promise.all(venues.filter(ex=>plans[ex]?.markets.length&&!clients[ex].isVenueBlocked(ex)).map(async ex=>{const p=plans[ex];await sleep(closeAt-p.lead-Date.now());try{streams[ex]=await collect(ex,p);results[ex]=streams[ex].r}catch{results[ex]={status:"collector_failed",targeted:p.markets.length,closed:0}}}));
 await sleep(closeAt+30000-Date.now());
 await Promise.all(venues.map(async ex=>{
  const x=streams[ex],p=plans[ex],client=clients[ex];if(!x||!["all_closed","boundary_deadline","resource_cap"].includes(x.r.status))return;
  const symbols=ex==="KUCOIN"?ANCHORS.KUCOIN:[p.reference];
  for(const native of symbols){
   if(!native||client.isVenueBlocked(ex)||client.requestsRemaining()<=0||Date.now()>=deadline-1000)break;
   const market={exchange:ex,native};x.r.rest_checked++;
   try{
    const rest=(await client.readCandles(market,closeAt+1))?.find(b=>b.open_ms===bar);
    const s=x.closed.get(native)??x.candidates.get(native);
    const e=candidateEvidence(s,rest,x.next.has(native)),detail=s?compareFields(s,rest):null;
    x.r.samples.push({native,...e,fields:detail?.fields??null,native_closed:x.closed.has(native)});
    if(e.accepted)x.r.rest_accepted++;if(e.ohlcv_match)x.r.rest_matched++;
    if(ex==="OKX"&&e.ohlcv_match&&x.closed.has(native)&&rest?.volume>0&&client.requestsRemaining()>0){
     x.r.directional_attempted=1;
     try{const d=await client.readDirectional(market,bar);x.r.directional=directionalParity(rest,d);x.r.directional_verified=Number(x.r.directional.nonzero_verified);if(!d)x.r.directional_failure=client.metrics[ex].directional_failure}catch{x.r.directional_failure=client.metrics[ex].directional_failure??{reason:"budget_or_request_failure"}}
    }
   }catch{x.r.samples.push({native,status:"REST_FAILED_OR_REFUSED"})}
  }
 }));
}
for(const ex of venues)if(!results[ex])results[ex]={status:"not_exercised_within_budget",targeted:0,closed:0};
results.BINANCE={status:"prior_access_refusal",targeted:0,closed:0};
const rs=Object.values(results),sum=k=>rs.reduce((n,r)=>n+(r[k]??0),0);
const http=Object.fromEntries(venues.map(ex=>{const m=clients[ex].metrics[ex];return [ex,{requests:m.stage1_requests+m.stage2_requests+m.quote_requests,errors:m.errors,rate_limits:m.rate_limits,bytes:m.bytes}]}));
const report={mode:"consolidated_unresolved_exchange_validation",target_bar:bar,venues:results,targeted:sum("targeted"),native_closed:sum("closed"),rest_checked:sum("rest_checked"),rest_accepted:sum("rest_accepted"),rest_matched:sum("rest_matched"),directional_verified:sum("directional_verified"),frames:sum("frames"),stream_bytes:sum("bytes"),http,http_requests:Object.values(http).reduce((n,x)=>n+x.requests,0),limits:{per_venue_frames:MAX_FRAMES,per_venue_bytes:MAX_BYTES,http:8,wall_ms:390000},capacity:{OKX:capacityBound(544),GATE:plans.GATE?capacityBound(plans.GATE.eligible):null,accessible_prior:capacityBound(4282),note:"Historical inventory counts except live Gate; one message per listing assumption for unbatched feeds, not a universal protocol lower bound."},wall_ms:Date.now()-start,cpu_ms:(process.cpuUsage(cpu).user+process.cpuUsage(cpu).system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,complete:false,publish_enabled:false};
console.log("SCANNER_FINAL_REPORT "+JSON.stringify(report));
if(!report.targeted||report.http_requests>8||report.frames>6000||report.stream_bytes>16*1024*1024)process.exitCode=1;
