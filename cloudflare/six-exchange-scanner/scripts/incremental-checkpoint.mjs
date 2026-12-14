// Exact, bounded rolling-window checkpoint journal. No acquisition or publication.
import {createHash} from "node:crypto";
import {gzipSync,gunzipSync,brotliCompressSync,brotliDecompressSync,constants} from "node:zlib";
import {validateRecoveryRaw} from "./checkpoint-recovery.mjs";
export const STEP=300000,SEGMENT=48,SNAPSHOT_MAX=2*1024*1024,DELTA_MAX=128*1024,RAW_MAX=256*1024*1024;
const assert=(x,m)=>{if(!x)throw Error(m)};
const hash=b=>createHash("sha256").update(b).digest("hex");
const same=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
// Explicit alternate delta envelope; legacy gzip snapshots/deltas remain readable.
const BR_MAGIC=Buffer.from("RBD2"),BR3_MAGIC=Buffer.from("RBD3");
// Exact numeric transform: decimal integer ticks only when conversion roundtrips.
// Unknown keys, atypical precision, unsafe integers and noncanonical layouts use
// the literal candle unchanged. No quantization or floating-point subtraction.
const layouts=[
 ["open_ms","open","high","low","close","volume"],
 ["open_ms","open","high","low","close","volume","quote_volume"],
 ["open_ms","open","high","low","close","volume","base_volume","quote_volume"]
];
const keysEqual=(o,keys)=>same(Object.keys(o),keys);
function decimalParts(n){
 if(!Number.isFinite(n)||n<=0)return null;
 const m=/^(\d+)(?:\.(\d+))?(?:e([+-]?\d+))?$/.exec(String(n));
 return m?{digits:m[1]+(m[2]??""),scale:(m[2]?.length??0)-Number(m[3]??0)}:null;
}
const fromTicks=(n,scale)=>Number(String(n)+"e"+(-scale));
function ticks(n,scale){
 const p=decimalParts(n);if(!p)return null;
 const v=Number(p.digits+"e"+(scale-p.scale));
 return Number.isSafeInteger(v)&&fromTicks(v,scale)===n?v:null;
}
function encodeCandle(b,ts,ref){
 const layout=layouts.findIndex(keys=>keysEqual(b,keys));
 if(layout<0||b.open_ms!==ts)return b;
 const prices=[b.open,b.high,b.low,b.close],parts=prices.map(decimalParts);
 const reference=ref===null?null:decimalParts(ref);
 if(parts.some(x=>!x)||(ref!==null&&!reference))return b;
 const scale=Math.max(0,...parts.map(x=>x.scale),reference?.scale??0);
 if(scale>18)return b;
 const q=prices.map(n=>ticks(n,scale)),origin=ref===null?0:ticks(ref,scale);
 if(q.some(x=>x===null)||origin===null)return b;
 const diffs=[q[0]-origin,q[1]-q[0],q[2]-q[0],q[3]-q[0]];
 if(!diffs.every(Number.isSafeInteger))return b;
 const code=[layout,scale,...diffs,...layouts[layout].slice(5).map(k=>b[k])];
 return same(decodeCandle(code,ts,ref),b)?code:b;
}
function decodeCandle(code,ts,ref){
 if(!Array.isArray(code)){assert(code&&typeof code==="object","literal candle");return code;}
 const [layout,scale,d0,d1,d2,d3,...rest]=code;
 assert(Number.isSafeInteger(layout)&&layout>=0&&layout<layouts.length&&Number.isSafeInteger(scale)&&scale>=0&&scale<=18&&[d0,d1,d2,d3].every(Number.isSafeInteger)&&rest.length===layouts[layout].length-5,"compact candle");
 const origin=ref===null?0:ticks(ref,scale);
 assert(origin!==null,"compact reference");
 const open=origin+d0,values=[open,open+d1,open+d2,open+d3];
 assert(values.every(n=>Number.isSafeInteger(n)&&n>0),"compact price");
 const out={open_ms:ts,open:fromTicks(values[0],scale),high:fromTicks(values[1],scale),low:fromTicks(values[2],scale),close:fromTicks(values[3],scale)};
 for(let j=0;j<rest.length;j++)out[layouts[layout][5+j]]=rest[j];
 return out;
}
function compactOps(ops,prior,bar){
 return ops.map(op=>{
  if(op[0]===null){
   const r=op[1];
   if(!keysEqual(r,["market","bars"]))return op;
   return [null,r.market,r.bars.map((b,j)=>encodeCandle(b,bar-(23-j)*STEP,j===0?null:r.bars[j-1].close))];
  }
  const old=prior.rows[op[0]],last=encodeCandle(op[1],bar,old.bars[23].close);
  if(op.length===2)return [op[0],last];
  return [op[0],last,op[2].map(([j,b])=>[j,encodeCandle(b,bar-(23-j)*STEP,old.bars[j+1].close)]),op[3]];
 });
}
function expandOps(ops,prior,bar){
 return ops.map(op=>{
  assert(Array.isArray(op),"compact operation");
  if(op[0]===null){
   if(op.length===2)return op;
   assert(op.length===3&&Array.isArray(op[2])&&op[2].length===24,"compact replacement");
   const bars=[];
   for(let j=0;j<24;j++)bars.push(decodeCandle(op[2][j],bar-(23-j)*STEP,j===0?null:bars[j-1].close));
   return [null,{market:op[1],bars}];
  }
  const i=op[0];assert(Number.isSafeInteger(i)&&i>=0&&i<prior.rows.length&&(op.length===2||op.length===4),"compact index");
  const old=prior.rows[i],last=decodeCandle(op[1],bar,old.bars[23].close);
  if(op.length===2)return [i,last];
  assert(Array.isArray(op[2])&&op[2].length<=23,"compact patch");
  return [i,last,op[2].map(c=>{
   assert(Array.isArray(c)&&c.length===2&&Number.isSafeInteger(c[0])&&c[0]>=0&&c[0]<23,"compact patch index");
   const j=c[0];return [j,decodeCandle(c[1],bar-(23-j)*STEP,old.bars[j+1].close)];
  }),op[3]];
 });
}
function br(raw,magic,quality){
 return Buffer.concat([magic,brotliCompressSync(raw,{params:{[constants.BROTLI_PARAM_QUALITY]:quality}})]);
}
const capped=(packed,kind)=>packed.length<=(kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX);
function packDelta(raw,prior,p,old){
 const legacy=gzipSync(raw);
 if(capped(legacy,"delta"))return legacy;
 // Preserve the exact row order and every changed candle; no approximate prices,
 // dropped markets, arbitrary snapshot fallback, or increased transfer allowance.
 const ops=p.rows.map(r=>{
  const i=old.get(key(r)),o=prior.rows[i];
  if(!o)return [null,r];
  const changes=[];
  for(let j=0;j<23;j++)if(!same(o.bars[j+1],r.bars[j]))changes.push([j,r.bars[j]]);
  if(!changes.length&&same(o.market,r.market))return [i,r.bars[23]];
  const patch=[i,r.bars[23],changes,same(o.market,r.market)?null:r.market];
  // The expanded patch must reproduce exact JSON; otherwise keep full row.
  const bars=[...o.bars.slice(1),r.bars[23]];
  for(const [j,b] of changes)bars[j]=b;
  const reconstructed={market:patch[3]??o.market,bars};
  return same(reconstructed,r)&&JSON.stringify(patch).length<JSON.stringify([null,r]).length?patch:[null,r];
 });
 const sparse=Buffer.from(JSON.stringify({version:2,bar:p.bar,ops}));
 const candidates=[legacy,gzipSync(sparse,{level:9}),br(sparse,BR_MAGIC,5)];
 let best=candidates.reduce((a,b)=>b.length<a.length?b:a);
 if(capped(best,"delta"))return best;
 // Escalation is bounded by input size and quality; no unbounded search.
 // Keep the smallest exact candidate, preserve prior readers for v1/v2.
 if(sparse.length>8*1024*1024)return best;
 const compact=Buffer.from(JSON.stringify({version:3,bar:p.bar,ops:compactOps(ops,prior,p.bar)}));
 const stronger=[br(sparse,BR_MAGIC,9),br(compact,BR3_MAGIC,5),br(compact,BR3_MAGIC,9)];
 best=[best,...stronger].reduce((a,b)=>b.length<a.length?b:a);
 return best;
}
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
 let raw=next,packed;
 if(kind==="delta"){
  const old=new Map(prior.rows.map((r,i)=>[key(r),i]));
  // Order of operations is the exact new inventory. Missing markets are removed,
  // changed metadata/history or new markets use a full replacement row.
  const ops=p.rows.map(r=>{
   const i=old.get(key(r)),o=prior.rows[i];
   return o&&same(o.market,r.market)&&same(o.bars.slice(1),r.bars.slice(0,-1))?[i,r.bars.at(-1)]:[null,r];
  });
  raw=Buffer.from(JSON.stringify({version:1,bar:p.bar,ops}));
  packed=packDelta(raw,prior,p,old);
 }
 packed??=gzipSync(raw);
 if(!capped(packed,kind)){
  const error=Error("checkpoint frame exceeds budget");
  error.packedBytes=packed.length;
  throw error;
 }
 return {mode,revision:rev,bar:p.bar,kind,base_digest:base,result_digest:result,packed_digest:hash(packed),packed};
}
export function applyFrame(frame,previous=null){
 assert(modeOk(frame.mode)&&frame.kind===frameKind(frame.revision)&&Number.isSafeInteger(frame.bar)&&frame.bar>0&&frame.bar%STEP===0,"frame metadata");
 assert(Buffer.isBuffer(frame.packed)&&frame.packed.length>0&&frame.packed.length<=(frame.kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX)&&hash(frame.packed)===frame.packed_digest,"frame digest or cap");
 const magic=frame.packed.subarray(0,BR_MAGIC.length),compact=magic.equals(BR3_MAGIC),alternate=magic.equals(BR_MAGIC)||compact;
 assert(!alternate||frame.kind==="delta","alternate snapshot refused");
 const raw=alternate?brotliDecompressSync(frame.packed.subarray(BR_MAGIC.length),{maxOutputLength:RAW_MAX}):gunzipSync(frame.packed,{maxOutputLength:RAW_MAX});
 if(previous)assert(hash(previous)===frame.base_digest&&parse(previous,frame.mode).bar+STEP===frame.bar,"frame predecessor");
 else assert(frame.kind==="snapshot","snapshot required");
 let next=raw;
 if(frame.kind==="delta"){
  assert(previous,"delta requires predecessor");
  const p=parse(previous,frame.mode),d=JSON.parse(raw.toString("utf8"));
  assert((compact?d.version===3:alternate?d.version===2:d.version===1||d.version===2)&&d.bar===frame.bar&&Array.isArray(d.ops),"delta metadata");
  const ops=compact?expandOps(d.ops,p,frame.bar):d.ops;
  const seen=new Set();
  const rows=ops.map(op=>{
   assert(Array.isArray(op)&&(op.length===2||(d.version>=2&&op.length===4)),"delta operation");
   if(op[0]===null){assert(op.length===2,"replacement operation");return op[1];}
   const i=op[0];assert(Number.isSafeInteger(i)&&i>=0&&i<p.rows.length&&!seen.has(i),"delta index");seen.add(i);
   const old=p.rows[i];const bars=[...old.bars.slice(1),op[1]];
   if(op.length===2)return {market:old.market,bars};
   assert(Array.isArray(op[2])&&op[2].length<=23&&(op[3]===null||(op[3]&&typeof op[3]==="object"&&!Array.isArray(op[3]))),"delta patch");
   let last=-1;
   for(const change of op[2]){
    assert(Array.isArray(change)&&change.length===2&&Number.isSafeInteger(change[0])&&change[0]>last&&change[0]<23,"delta patch index");
    last=change[0];bars[last]=change[1];
   }
   const market=op[3]??old.market;
   assert(key({market})===key(old),"delta market identity");
   return {market,bars};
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
