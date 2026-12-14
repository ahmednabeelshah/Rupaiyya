// Bounded development harness. No publication, credentials, proxy or recurring service.
import {readFileSync,writeFileSync,statSync,openSync,closeSync,unlinkSync,renameSync,fsyncSync} from "node:fs";
import {createHash} from "node:crypto";
import {EXCHANGES,STEP_MS,DEFAULT_PARAMS,filterPausedMarkets,prefilterCandidate,confirmDirectionalCandidate,rankAndDeduplicate} from "../src/core.mjs";
import {createHybridVenueClient,mapPool,VENUE_LIMITS,mergeRollingCandles} from "../src/venues.mjs";
const key=m=>m.exchange+":"+m.native;
const hash=x=>createHash("sha256").update(JSON.stringify(x)).digest("hex");
const latest=now=>Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
const active=ctx=>ctx.fixture||Date.now()<ctx.deadline;
const budget={acquire:4800,verify:600};
function assert(ok,msg){if(!ok)throw Error(msg);}
function resources(start,cpu){const c=process.cpuUsage(cpu);return {wall_ms:Math.round(performance.now()-start),cpu_ms:(c.user+c.system)/1000,peak_rss_mib:process.resourceUsage().maxRSS/1024};}
async function measured(fn){const t=performance.now(),c=process.cpuUsage();const out=await fn();return {...out,resources:resources(t,c)};}
function validateContext(ctx){assert(Number.isSafeInteger(ctx.now)&&ctx.bar===latest(ctx.now)&&ctx.deadline===ctx.bar+2*STEP_MS&&typeof ctx.fixture==="boolean","invalid cycle");}
function validateWindow(bars,bar){return Array.isArray(bars)&&bars.length===24&&bars.every((b,i)=>b.open_ms===bar-(23-i)*STEP_MS)&&!!mergeRollingCandles([],bars,bar);}
function fixtureClient(ctx){
 const markets=Object.fromEntries(EXCHANGES.map(ex=>[ex,Array.from({length:3},(_,i)=>({exchange:ex,native:"TEST"+i+"USDT",base:"TEST"+i,symbol:"TEST"+i+"USDT",quote:"USDT"}))]));
 return {metrics:{fixture:true},beginBatch(){},isVenueBlocked(){return false;},async discover(ex){return markets[ex];},
 async readCandles(m){return Array.from({length:24},(_,i)=>({open_ms:ctx.bar-(23-i)*STEP_MS,open:100+i,high:101.5+i,low:99.5+i,close:101+i,volume:i===23?400:100}));},
 async readDirectional(m,bar){return {open_ms:bar,buy_volume:300,sell_volume:100};},
 async readQuote(){return {price:124,ts:ctx.now};}};
}
function client(ctx,candleCache=new Map()){return ctx.fixture?fixtureClient(ctx):createHybridVenueClient({deadlineMs:ctx.deadline,maxAttempts:1,candleCache});}
// Single writer, explicit storage path, no provider or cross-runner persistence implied.
const CACHE_LIMIT=256*1024*1024;
export async function withCycleCache(ctx,path,run){
 validateContext(ctx);
 const lock=path+".lock",tmp=path+".next";
 const fd=openSync(lock,"wx",0o600);
 try{
  let previous=null;
  try{
   assert(statSync(path).size<=CACHE_LIMIT,"cache size exceeds guard");
   const envelope=JSON.parse(readFileSync(path,"utf8"));
   assert(envelope.digest===hash(envelope.payload),"cache digest mismatch");
   previous=envelope.payload;
   assert(previous.version===1&&previous.fixture===ctx.fixture&&Number.isSafeInteger(previous.bar)&&previous.bar%STEP_MS===0&&previous.bar<ctx.bar&&Array.isArray(previous.rows),"invalid, duplicate or out-of-order cache");
  }catch(e){if(e.code!=="ENOENT")throw e;}
  const cache=new Map(),seen=new Set();
  for(const row of previous?.rows||[]){
   const {market,bars}=row;
   assert(EXCHANGES.includes(market.exchange)&&typeof market.native==="string"&&market.native.length>0&&!seen.has(key(market))&&validateWindow(bars,previous.bar),"invalid cached market");
   seen.add(key(market));
   if(ctx.bar-previous.bar<=2*STEP_MS&&(ctx.fixture||market.exchange!=="BINANCE"))cache.set(key(market),bars);
  }
  const restored=cache.size;
  const result=await run(client(ctx,cache),cache);
  assert(result.snapshot.ctx.bar===ctx.bar&&result.snapshot.ctx.fixture===ctx.fixture,"cache cycle mismatch");
  const rows=result.snapshot.venues.filter(v=>v.ok&&!v.blocked).flatMap(v=>v.rows.filter(row=>validateWindow(row.bars,ctx.bar)));
  const payload={version:1,fixture:ctx.fixture,bar:ctx.bar,rows};
  const data=JSON.stringify({digest:hash(payload),payload});
  assert(Buffer.byteLength(data)<=CACHE_LIMIT,"cache size exceeds guard");
  const out=openSync(tmp,"wx",0o600);
  try{writeFileSync(out,data);fsyncSync(out);}finally{closeSync(out);}
  renameSync(tmp,path);
  return {...result,cache:{restored,previous_bar:previous?.bar??null,saved:rows.length,bytes:Buffer.byteLength(data)}};
 }finally{closeSync(fd);unlinkSync(lock);}
}
export async function acquire(ctx,c=client(ctx)){
 validateContext(ctx);c.beginBatch(budget.acquire);
 const venues=await Promise.all(EXCHANGES.map(async ex=>{
  // Binance previously refused 451; never retry from a different runner.
  if(!ctx.fixture&&ex==="BINANCE")return {ex,ok:false,blocked:true,reason:"prior_access_refusal",eligible:null,rows:[]};
  try{
   const all=await c.discover(ex,ctx.now), {active:markets,paused}=filterPausedMarkets(all,ctx.paused||[]);
   assert(new Set(markets.map(key)).size===markets.length,"duplicate market");
   const rows=await mapPool(markets,VENUE_LIMITS[ex].concurrency,async market=>{
    if(!active(ctx))return {market,bars:null,acquisition_failure:"deadline"};
    if(c.isVenueBlocked(ex))return {market,bars:null,acquisition_failure:"venue_blocked"};
    try{
     const bars=await c.readCandles(market,ctx.now);
     if(!bars)return {market,bars:null,acquisition_failure:c.isVenueBlocked(ex)?"venue_blocked":"window_unavailable"};
     return validateWindow(bars,ctx.bar)?{market,bars}:{market,bars:null,acquisition_failure:"invalid_window"};
    }catch{return {market,bars:null,acquisition_failure:c.isVenueBlocked(ex)?"venue_blocked":"read_error"};}
   });
   return {ex,ok:all.length>0,blocked:c.isVenueBlocked(ex),eligible:all.length,paused,rows};
  }catch(e){return {ex,ok:false,blocked:c.isVenueBlocked(ex),eligible:null,reason:String(e.message).slice(0,120),rows:[]};}
 }));
 return {ctx,venues,metrics:c.metrics};
}
export function processStrategies(snapshot){
 const {ctx,venues}=snapshot;validateContext(ctx);
 assert(venues.length===EXCHANGES.length&&new Set(venues.map(v=>v.ex)).size===EXCHANGES.length&&venues.every(v=>EXCHANGES.includes(v.ex)),"invalid inventory");
 const results=venues.map(v=>{
  const seen=new Set(),shortlist=[],acquisitionFailures=[];let scanned=0;
  const allowedFailures=new Set(["deadline","venue_blocked","window_unavailable","invalid_window","read_error"]);
  for(const {market,bars,acquisition_failure} of v.rows){
   assert(market.exchange===v.ex&&!seen.has(key(market)),"invalid market identity");seen.add(key(market));
   if(!validateWindow(bars,ctx.bar)){
    acquisitionFailures.push({native:market.native,reason:allowedFailures.has(acquisition_failure)?acquisition_failure:"invalid_window"});continue;
   }
   scanned++;
   const p=prefilterCandidate(market,bars,DEFAULT_PARAMS,ctx.now);if(p)shortlist.push(p);
  }
  return {ex:v.ex,ok:v.ok,blocked:v.blocked,eligible:v.eligible,paused:v.paused||0,targeted:v.rows.length,scanned,shortlist,acquisition_failures:acquisitionFailures};
 });
 return {ctx,source_hash:hash(snapshot),results,acquisition_metrics:structuredClone(snapshot.metrics),acquisition_resources:snapshot.resources};
}
export async function verify(processed,c=client(processed.ctx)){
 const {ctx,results}=processed;validateContext(ctx);c.beginBatch(budget.verify);
 const confirmed=[];
 const venues=await Promise.all(results.map(async v=>{
  let reconciled=0,quoteRejected=0,missing=0,confirmedCount=0;
  await mapPool(v.shortlist,VENUE_LIMITS[v.ex].dirConcurrency,async p=>{
   if(!active(ctx)||v.blocked||c.isVenueBlocked(v.ex)||p.bar_open_ms!==ctx.bar){missing++;return;}
   try{
    const d=await c.readDirectional(p.market,ctx.bar);
    if(!d||d.open_ms!==ctx.bar||!Number.isFinite(d.buy_volume)||!Number.isFinite(d.sell_volume)||d.buy_volume<0||d.sell_volume<0||Math.abs(d.buy_volume+d.sell_volume-p.volume)>p.volume*1e-9){missing++;return;}
    reconciled++;const candidate=confirmDirectionalCandidate(p,d,DEFAULT_PARAMS);if(!candidate)return;
    confirmed.push(candidate);confirmedCount++;
   }catch{missing++;}
  });
  const {shortlist,...summary}=v;return {...summary,shortlisted:shortlist.length,reconciled,missing,quoteRejected,confirmed:confirmedCount};
 }));
 const ranked=rankAndDeduplicate(confirmed);
 const top=ranked[0];let topQuote=null;
 // Production selects one candidate before checking its quote; never fall through.
 if(top&&active(ctx)&&!c.isVenueBlocked(top.market.exchange)){
  try{
   const q=await c.readQuote(top.market),now=ctx.fixture?ctx.now:Date.now();
   if(q&&Number.isFinite(q.price)&&q.price>0&&Number.isFinite(q.ts)&&now-q.ts>=-5000&&now-q.ts<=30000&&Math.abs(q.price/top.close-1)<=0.0015&&active(ctx))topQuote=q.price;
  }catch{}
  if(topQuote===null)venues.find(v=>v.ex===top.market.exchange).quoteRejected++;
 }
 const complete=active(ctx)&&venues.every(v=>v.ok&&!v.blocked&&v.targeted===v.eligible-v.paused&&v.scanned===v.targeted&&v.reconciled===v.shortlisted&&!v.missing);
 return {bar:ctx.bar,fixture:ctx.fixture,complete,publish_enabled:false,venues,ranked:ranked.length,top:top?{market:top.market,side:top.side,score:top.score,quote_accepted:topQuote!==null}:null,metrics:c.metrics,acquisition_metrics:processed.acquisition_metrics,acquisition_resources:processed.acquisition_resources,strategy_resources:processed.resources,finished_at:Date.now(),source_hash:processed.source_hash};
}
function load(path){const data=JSON.parse(readFileSync(path,"utf8"));assert(data.digest===hash(data.payload),"stage digest mismatch");return data.payload;}
function save(path,payload){writeFileSync(path,JSON.stringify({digest:hash(payload),payload}),{flag:"wx"});}
async function main(){
 const [stage,input,output]=process.argv.slice(2);
 if(stage==="fixture-acquire"){
  const now=Date.now();const ctx={now,bar:latest(now),deadline:latest(now)+2*STEP_MS,fixture:true,paused:[]};
  save(output,await measured(()=>acquire(ctx)));
 }else if(stage==="strategy"){save(output,await measured(()=>processStrategies(load(input))));}
 else if(stage==="verify"){
  const p=load(input);assert(p.ctx.fixture,"cross-runner live data disabled");
  const report=await measured(()=>verify(p));console.log("DISTRIBUTED_FIXTURE_REPORT "+JSON.stringify(report));assert(report.complete&&report.venues.every(v=>v.scanned===3)&&report.ranked===3,"fixture gate failed");
 }else if(stage==="live"||stage==="live-next"){
  assert(process.env.GITHUB_ACTIONS==="true"&&process.env.GITHUB_RUN_ATTEMPT==="1","bounded runner only");
  const first=Date.now(),next=Math.floor(first/STEP_MS)*STEP_MS+STEP_MS;
  // No request was made by the prior phase skip. Wait at most two minutes
  // before the single authorized bounded development cycle, never retry it.
  if(stage==="live-next"){
   const prior=Number(output);assert(input&&Number.isSafeInteger(prior)&&prior>0&&prior%STEP_MS===0,"prior checkpoint required");
   const expected=prior+STEP_MS,opens=expected+STEP_MS;
   assert(first<opens+STEP_MS-120000&&opens-first<=STEP_MS,"consecutive bucket unavailable");
   if(first<opens+2000)await new Promise(resolve=>setTimeout(resolve,opens+2000-first));
  }else if(next-first<120000)await new Promise(resolve=>setTimeout(resolve,next-first+2000));
  const now=Date.now(),bar=latest(now),ctx={now,bar,deadline:bar+2*STEP_MS,fixture:false,paused:[]};
  if(stage==="live-next")assert(bar===Number(output)+STEP_MS&&ctx.deadline-now>=120000,"consecutive bucket unavailable");
  if(ctx.deadline-now<120000){console.log("DISTRIBUTED_LIVE_SKIP insufficient bucket time");return;}
  const run=async c=>{
   const snapshot=await measured(()=>acquire(ctx,c));
   const processed=await measured(()=>processStrategies(snapshot));
   return {snapshot,report:await measured(()=>verify(processed,c))};
  };
  const result=input?await withCycleCache(ctx,input,run):await run(client(ctx));
  if(stage==="live-next")assert(result.cache?.previous_bar===Number(output)&&result.cache.restored>0,"consecutive restore missing");
  console.log("DISTRIBUTED_LIVE_REPORT "+JSON.stringify({...result.report,cache:result.cache}));
 }else if(stage==="fixture-cache"){
  const now=Number(output),ctx={now,bar:latest(now),deadline:latest(now)+2*STEP_MS,fixture:true,paused:[]};
  const result=await withCycleCache(ctx,input,async c=>{
   const snapshot=await measured(()=>acquire(ctx,c));
   return {snapshot,report:await measured(()=>verify(processStrategies(snapshot),c))};
  });
  assert(result.report.complete,"fixture cache cycle incomplete");
  console.log("DISTRIBUTED_CACHE_REPORT "+JSON.stringify({bar:ctx.bar,...result.cache,complete:result.report.complete,publish_enabled:false}));
 }else throw Error("unknown stage");
}
if(process.argv[1]&&import.meta.url===new URL("file://"+process.argv[1]).href)await main();
