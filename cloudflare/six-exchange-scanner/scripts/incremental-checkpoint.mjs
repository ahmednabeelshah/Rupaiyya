// Exact, bounded rolling-window checkpoint journal. No acquisition or publication.
import {createHash} from "node:crypto";
import {gzipSync,gunzipSync} from "node:zlib";
import {validateRecoveryRaw} from "./checkpoint-recovery.mjs";
export const STEP=300000,SEGMENT=48,SNAPSHOT_MAX=2*1024*1024,DELTA_MAX=128*1024,RAW_MAX=256*1024*1024;
const assert=(x,m)=>{if(!x)throw Error(m)};
const hash=b=>createHash("sha256").update(b).digest("hex");
const same=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
const key=r=>r.market.exchange+":"+r.market.native;
const modeOk=m=>m==="fixture"||m==="live";
const envelope=p=>Buffer.from(JSON.stringify({digest:hash(JSON.stringify(p)),payload:p}));
function parse(raw,mode){
 assert(Buffer.isBuffer(raw)&&raw.length<=RAW_MAX,"raw checkpoint cap");
 const p=JSON.parse(raw.toString("utf8")).payload;
 validateRecoveryRaw(raw,mode,p?.bar);
 // Require the canonical byte encoding emitted by withCycleCache.
 assert(raw.equals(envelope(p)),"noncanonical checkpoint");
 return p;
}
function revision(n){assert(Number.isSafeInteger(n)&&n>=1,"invalid revision");return n}
export function frameKind(rev){return (revision(rev)-1)%SEGMENT===0?"snapshot":"delta"}
export function makeFrame({mode,revision:rev,previous=null,next}){
 assert(modeOk(mode),"mode");revision(rev);
 const p=parse(next,mode),prior=previous?parse(previous,mode):null;
 assert((rev===1&&!prior)||(rev>1&&prior&&p.bar===prior.bar+STEP),"checkpoint sequence");
 const kind=frameKind(rev),base=prior?hash(previous):null,result=hash(next);
 let raw=next;
 if(kind==="delta"){
  const old=new Map(prior.rows.map((r,i)=>[key(r),i]));
  // Order of operations is the exact new inventory. Missing markets are removed,
  // changed metadata/history or new markets use a full replacement row.
  const ops=p.rows.map(r=>{
   const i=old.get(key(r)),o=prior.rows[i];
   return o&&same(o.market,r.market)&&same(o.bars.slice(1),r.bars.slice(0,-1))?[i,r.bars.at(-1)]:[null,r];
  });
  raw=Buffer.from(JSON.stringify({version:1,bar:p.bar,ops}));
 }
 const packed=gzipSync(raw);
 assert(packed.length<=(kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX),"checkpoint frame exceeds budget");
 return {mode,revision:rev,bar:p.bar,kind,base_digest:base,result_digest:result,packed_digest:hash(packed),packed};
}
export function applyFrame(frame,previous=null){
 assert(modeOk(frame.mode)&&frame.kind===frameKind(frame.revision)&&Number.isSafeInteger(frame.bar)&&frame.bar>0&&frame.bar%STEP===0,"frame metadata");
 assert(Buffer.isBuffer(frame.packed)&&frame.packed.length>0&&frame.packed.length<=(frame.kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX)&&hash(frame.packed)===frame.packed_digest,"frame digest or cap");
 const raw=gunzipSync(frame.packed,{maxOutputLength:RAW_MAX});
 if(previous)assert(hash(previous)===frame.base_digest&&parse(previous,frame.mode).bar+STEP===frame.bar,"frame predecessor");
 else assert(frame.kind==="snapshot","snapshot required");
 let next=raw;
 if(frame.kind==="delta"){
  assert(previous,"delta requires predecessor");
  const p=parse(previous,frame.mode),d=JSON.parse(raw.toString("utf8"));
  assert(d.version===1&&d.bar===frame.bar&&Array.isArray(d.ops),"delta metadata");
  const seen=new Set();
  const rows=d.ops.map(op=>{
   assert(Array.isArray(op)&&op.length===2,"delta operation");
   if(op[0]===null)return op[1];
   const i=op[0];assert(Number.isSafeInteger(i)&&i>=0&&i<p.rows.length&&!seen.has(i),"delta index");seen.add(i);
   const old=p.rows[i];return {market:old.market,bars:[...old.bars.slice(1),op[1]]};
  });
  next=envelope({version:1,fixture:p.fixture,bar:frame.bar,rows});
 }
 assert(hash(next)===frame.result_digest&&parse(next,frame.mode).bar===frame.bar,"result digest");
 return next;
}
// Store interface: read(mode, sinceRevision) must return one consistent ordered suffix.
// With a warm local cursor it transfers only unseen frames; cold/stale readers start
// at the latest compacted snapshot. Caller persists cursor+raw atomically.
export async function syncCheckpoint(store,mode,local=null){
 assert(modeOk(mode),"mode");
 if(local){revision(local.revision);parse(local.raw,mode)}
 const frames=await store.read(mode,local?.revision??0);
 assert(Array.isArray(frames)&&frames.length<=SEGMENT,"journal length");
 if(!frames.length)return local;
 let raw=local?.raw??null,rev=local?.revision??0;
 for(const f of frames){
  assert(f.mode===mode&&f.revision>rev,"journal order/mode");
  if(f.revision!==rev+1||!raw){assert(f.kind==="snapshot","journal gap");raw=null;}
  raw=applyFrame(f,raw);rev=f.revision;
 }
 return {revision:rev,raw,transferred:frames.reduce((n,f)=>n+f.packed.length,0)};
}
export async function appendCheckpoint(store,mode,local,next){
 const f=makeFrame({mode,revision:(local?.revision??0)+1,previous:local?.raw??null,next});
 const revision=await store.append(f);
 assert(revision===f.revision,"journal compare-and-swap conflict");
 return {revision,raw:next,packedBytes:f.packed.length,kind:f.kind};
}
// 31-day worst-case envelope, one warm consumer, four additional cold restores,
// conservative 1.5x binary-to-wire allowance plus 10% protocol margin.
export function budgetProjection(){
 const cycles=31*288,snapshots=Math.ceil(cycles/SEGMENT),deltas=cycles-snapshots;
 const retained=SNAPSHOT_MAX+(SEGMENT-1)*DELTA_MAX;
 const packed= snapshots*SNAPSHOT_MAX+deltas*DELTA_MAX+4*retained;
 return {cycles,snapshots,deltas,retained_bytes:retained,packed_bytes:packed,projected_wire_bytes:Math.ceil(packed*1.5*1.1),free_uncached_bytes:5e9,free_database_bytes:5e8};
}
