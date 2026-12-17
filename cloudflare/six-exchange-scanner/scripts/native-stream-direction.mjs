// One boundary, real public market-data; no writes, fallback, retries or Binance.
import {STEP_MS as STEP} from "../src/core.mjs";
import {normalizeClosedStreamBars,CLOSED_CANDLE_ENDPOINTS,sameOHLCV} from "../src/candle-streams.mjs";
import {gateDecimalOptions,compareFields} from "../src/stream-parity-diagnostics.mjs";
import {scalePlan,PHASES,PER_FRAMES,PER_BYTES} from "../src/stream-phase-plan.mjs";
import {createHybridVenueClient} from "../src/venues.mjs";
import {subscriptionWait,SUBSCRIPTION_LEAD_MS,HTTP_PER_VENUE,directionalParity} from "../src/stream-direction-probe.mjs";
const start=Date.now(),cpu=process.cpuUsage(),deadline=start+390000;
const sleep=ms=>new Promise(r=>setTimeout(r,Math.max(0,ms)));
const venues=["OKX","GATE"],clients=Object.fromEntries(venues.map(ex=>[ex,createHybridVenueClient({maxAttempts:1,deadlineMs:deadline})]));
for(const client of Object.values(clients))client.beginBatch(HTTP_PER_VENUE);
const plans={},results={},streams={};
await Promise.all(venues.map(async ex=>{
 try{const ms=await clients[ex].discover(ex,Date.now());plans[ex]=scalePlan(ex,ms,Date.now())}
 catch{results[ex]={status:"discovery_failed_or_refused",eligible:null,targeted:0,closed:0}}
}));
const closeAt=Math.ceil((Date.now()+20000)/STEP)*STEP,bar=closeAt-STEP;
async function collect(ex,p){
 const allowed=new Set(p.selected.map(m=>m.native)),bars=new Map(),conflicts=new Set(),ack=new Set(),sentNative=new Set();
 const activeStart=Date.now();
 const r={eligible:p.eligible,targeted:p.selected.length,groups:p.groups.length,lead_ms:p.leadMs,connected:false,sent:0,sent_before_boundary:0,frames:0,pre_boundary_frames:0,post_boundary_frames:0,bytes:0,closed:0,acknowledged:0,rest_checked:0,rest_matched:0,directional_verified:0,parity:[]};
 if(!allowed.size)return {r:{...r,status:"empty_inventory"},bars};
 await new Promise(resolve=>{
  let ws,done=false;
  const timer=setTimeout(()=>finish("boundary_deadline"),Math.max(1,closeAt+5000-Date.now()));
  function finish(reason){if(done)return;done=true;clearTimeout(timer);r.status=reason;try{ws?.close(1000,"bounded native candle expansion")}catch{}resolve()}
  try{ws=ex==="GATE"?new WebSocket(CLOSED_CANDLE_ENDPOINTS[ex],gateDecimalOptions()):new WebSocket(CLOSED_CANDLE_ENDPOINTS[ex]);ws.binaryType="arraybuffer"}catch{finish("connection_error");return}
  ws.addEventListener("open",async()=>{
   r.connected=true;
   try{
    await sleep(subscriptionWait(ex,closeAt,Date.now()));
    if(done)return;
    r.first_subscription_ms_before_close=closeAt-Date.now();
    for(const g of p.groups){
     for(const s of g.subs){
      if(done)return;
      if(Date.now()>=closeAt){r.subscriptions_late=true;return;}
      ws.send(JSON.stringify(ex==="GATE"?{...s,time:Math.floor(Date.now()/1000)}:s));r.sent++;
      if(ex==="GATE")sentNative.add(s.payload[1]);else for(const a of s.args)sentNative.add(a.instId);
      r.sent_before_boundary=sentNative.size;
      if(ex==="GATE")await sleep(120);
     }
     if(ex==="OKX")await sleep(150);
    }
   }catch{finish("subscription_error")}
  });
  ws.addEventListener("message",e=>{
   if(done)return;
   const size=typeof e.data==="string"?Buffer.byteLength(e.data):e.data?.byteLength??0;
   if(r.frames>=PER_FRAMES||r.bytes+size>PER_BYTES){finish("resource_cap");return}
   r.frames++;r.bytes+=size;if(Date.now()<closeAt)r.pre_boundary_frames++;else r.post_boundary_frames++;
   if(typeof e.data!=="string"){finish("unexpected_binary");return}
   if(e.data==="ping"){try{ws.send("pong")}catch{finish("ping_error")}return}if(e.data==="pong")return;
   let x;try{x=JSON.parse(e.data)}catch{finish("invalid_json");return}
   if(x.event==="error"||x.error||x.result===false||(x.code!=null&&String(x.code)!=="0")){finish("subscription_refused");return}
   if(ex==="OKX"&&x.event==="subscribe"&&allowed.has(x.arg?.instId))ack.add(x.arg.instId);
   if(ex==="GATE"&&x.event==="subscribe"&&x.result?.status==="success"&&Number.isSafeInteger(x.id)&&x.id>=1&&x.id<=p.selected.length)ack.add(x.id);
   for(const {native,bar:b} of normalizeClosedStreamBars(ex,x)){
    if(!allowed.has(native)||!sentNative.has(native)||b.open_ms!==bar||Date.now()<closeAt||conflicts.has(native))continue;
    if(bars.has(native)&&!sameOHLCV(bars.get(native),b)){bars.delete(native);conflicts.add(native);continue}
    bars.set(native,b);
   }
   if(bars.size===allowed.size)finish("all_closed");
  });
  ws.addEventListener("error",()=>finish("connection_error"));ws.addEventListener("close",()=>finish("socket_closed"));
 });
 r.closed=bars.size;r.acknowledged=ack.size;r.conflicts=conflicts.size;r.active_wall_ms=Date.now()-activeStart;r.frames_per_closed=r.closed?r.frames/r.closed:null;
 r.group_coverage=p.groups.map(g=>({targeted:g.markets.length,closed:g.markets.filter(m=>bars.has(m.native)).length}));
 r.missing_targeted=p.selected.length-bars.size;r.untargeted=p.eligible-p.selected.length;
 return {r,bars};
}
if(closeAt+55000<=deadline){
 await Promise.all(venues.filter(ex=>plans[ex]&&!clients[ex].isVenueBlocked(ex)).map(async ex=>{
  await sleep(closeAt-plans[ex].leadMs-Date.now());
  try{streams[ex]=await collect(ex,plans[ex]);results[ex]=streams[ex].r}
  catch{results[ex]={status:"collector_failed",eligible:plans[ex].eligible,targeted:plans[ex].selected.length,closed:0}}
 }));
 // Let official OKX statistics settle. Use fixed middle symbol, no substitute.
 await sleep(closeAt+30000-Date.now());
 await Promise.all(venues.map(async ex=>{
  const x=streams[ex],client=clients[ex];if(!x||!["all_closed","boundary_deadline","resource_cap"].includes(x.r.status))return;
  const native=plans[ex].parity[Math.floor(plans[ex].parity.length/2)];
  if(!native||!x.bars.has(native)){x.r.parity.push({native,match:false,reason:"missing_stream_bar"});return}
  if(client.isVenueBlocked(ex)||Date.now()>=deadline-1000)return;
  x.r.rest_checked++;
  try{
   const market={exchange:ex,native};
   const v=await client.readCandles(market,closeAt+1);
   const rest=v?.find(b=>b.open_ms===bar),detail=compareFields(x.bars.get(native),rest);
   x.r.parity.push({native,...detail});
   if(!detail.match)return;
   x.r.rest_matched++;
   if(client.requestsRemaining()<=0)return;
   x.r.directional_attempted=1;
   try{
    const d=await client.readDirectional(market,bar);
    x.r.directional=directionalParity(rest,d);
    x.r.directional_verified=Number(x.r.directional.match);
    x.r.directional_nonzero_verified=Number(x.r.directional.nonzero_verified);
    if(!d)x.r.directional_failure=client.metrics[ex].directional_failure;
   }catch{ x.r.directional_failure=client.metrics[ex].directional_failure??{reason:"direction_request_failed_or_budget_exhausted"}; }
  }catch{x.r.parity.push({native,match:false,reason:"rest_failed"})}
 }));
}
for(const ex of venues)if(!results[ex])results[ex]={status:"not_exercised_within_budget",eligible:plans[ex]?.eligible??null,targeted:0,closed:0};
const rs=Object.values(results),sum=k=>rs.reduce((n,r)=>n+(r[k]??0),0),u=process.cpuUsage(cpu);
const out={mode:"late_subscription_direction_probe",target_bar:bar,venues:results,eligible:sum("eligible"),targeted:sum("targeted"),closed:sum("closed"),rest_checked:sum("rest_checked"),rest_matched:sum("rest_matched"),frames:sum("frames"),stream_bytes:sum("bytes"),directional_attempted:sum("directional_attempted"),directional_verified:sum("directional_verified"),directional_nonzero_verified:sum("directional_nonzero_verified"),http_requests:venues.reduce((n,ex)=>n+clients[ex].metrics[ex].stage1_requests+clients[ex].metrics[ex].stage2_requests+clients[ex].metrics[ex].quote_requests,0),http_metrics:Object.fromEntries(venues.map(ex=>[ex,{stage1:clients[ex].metrics[ex].stage1_requests,stage2:clients[ex].metrics[ex].stage2_requests,bytes:clients[ex].metrics[ex].bytes,errors:clients[ex].metrics[ex].errors,rate_limits:clients[ex].metrics[ex].rate_limits}])),limits:{phase_plan:PHASES,okx_subscription_lead_ms:SUBSCRIPTION_LEAD_MS,http_per_venue:HTTP_PER_VENUE,per_venue_frames:PER_FRAMES,per_venue_bytes:PER_BYTES,http:8,wall_ms:390000},wall_ms:Date.now()-start,cpu_ms:(u.user+u.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024,full_market_exercised:rs.every(r=>r.eligible!=null&&r.targeted===r.eligible),complete:false,publish_enabled:false};
console.log("STREAM_DIRECTION_REPORT "+JSON.stringify(out));
if(!out.targeted||out.frames>2*PER_FRAMES||out.stream_bytes>2*PER_BYTES||out.http_requests>8)process.exitCode=1;
