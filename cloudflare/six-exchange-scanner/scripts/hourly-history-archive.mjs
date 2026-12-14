// Research-only 40h archive layer. Existing 24-bar strategy and SQL journal unchanged.
// No credentials, network calls, cron, or production publication in this module.
import {createHash} from "node:crypto";
import {gzipSync,gunzipSync} from "node:zlib";
import {retainCryptoHistory,RETENTION_BARS} from "../src/crypto-scope.mjs";
export const STEP=300000,HOUR=12*STEP,HOURLY_MAX=1200000,RAW_MAX=32*1024*1024;
const venues=new Set(["BINANCE","BITGET","GATE","KUCOIN","MEXC","OKX"]);
const check=(ok,msg)=>{if(!ok)throw Error(msg)};
const sha=b=>createHash("sha256").update(b).digest("hex");
const integer=n=>Number.isSafeInteger(n)&&n>=0;
const digest=s=>typeof s==="string"&&/^[a-f0-9]{64}$/.test(s);
const stamp=n=>integer(n)&&n%STEP===0;
const identity=m=>venues.has(m?.exchange)&&typeof m.native==="string"&&/^[A-Za-z0-9_.:-]{1,120}$/.test(m.native);
const key=m=>m.exchange+":"+m.native;
const ordered=(a,b)=>a<b?-1:a>b?1:0;
const equal=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
function candle(b){
 check(b&&typeof b==="object"&&stamp(b.open_ms),"invalid candle timestamp");
 const out={open_ms:b.open_ms,open:b.open,high:b.high,low:b.low,close:b.close,volume:b.volume};
 for(const k of ["base_volume","quote_volume"])if(Object.hasOwn(b,k)){check(Number.isFinite(b[k])&&b[k]>=0,"invalid optional volume");out[k]=b[k]}
 check(Object.keys(b).every(k=>Object.hasOwn(out,k)),"unsupported candle fields");
 retainCryptoHistory({asset_class:"crypto",bars:[out],latestOpenMs:b.open_ms});
 return out;
}
// Caller supplies authoritative closed observations and explicit crypto classification.
// Missing buckets stay missing. Reject future/unclosed data, duplicates with conflicts.
export function packHour({hour,now,rows}){
 check(integer(hour)&&hour%HOUR===0&&integer(now)&&now>=hour+HOUR&&Array.isArray(rows),"hour not closed");
 const index=new Map();
 for(const r of rows){
  if(r?.asset_class!=="crypto")continue;
  check(identity(r.market)&&Array.isArray(r.bars),"invalid market");
  const id=key(r.market);check(!index.has(id),"duplicate market");
  const by=new Map();
  for(const raw of r.bars){
   const b=candle(raw);check(b.open_ms>=hour&&b.open_ms<hour+HOUR,"outside hour");
   if(by.has(b.open_ms))check(equal(by.get(b.open_ms),b),"conflicting candle");
   by.set(b.open_ms,b);
  }
  if(by.size)index.set(id,{market:{exchange:r.market.exchange,native:r.market.native},asset_class:"crypto",bars:[...by.values()].sort((a,b)=>a.open_ms-b.open_ms)});
  else index.set(id,null);
 }
 const data={version:1,hour,rows:[...index.entries()].sort(([a],[b])=>ordered(a,b)).map(([,r])=>r).filter(Boolean)};
 const raw=Buffer.from(JSON.stringify(data));check(raw.length<=RAW_MAX,"raw archive cap");
 const packed=gzipSync(raw,{level:9});check(packed.length<=HOURLY_MAX,"hourly archive cap");
 const hash=sha(packed);
 return {descriptor:{hour,bytes:packed.length,sha256:hash,raw_sha256:sha(raw),path:"rupaiyya-history-v1/"+hour+"/"+hash+".json.gz"},packed};
}
export function unpackHour(d,packed){
 check(integer(d?.hour)&&d.hour%HOUR===0&&integer(d.bytes)&&d.bytes>0&&d.bytes<=HOURLY_MAX&&digest(d.sha256)&&digest(d.raw_sha256)&&d.path==="rupaiyya-history-v1/"+d.hour+"/"+d.sha256+".json.gz","invalid descriptor");
 check(Buffer.isBuffer(packed)&&packed.length===d.bytes&&sha(packed)===d.sha256,"archive digest");
 const raw=gunzipSync(packed,{maxOutputLength:RAW_MAX});check(sha(raw)===d.raw_sha256,"raw digest");
 const p=JSON.parse(raw.toString("utf8"));check(p.version===1&&p.hour===d.hour,"archive metadata");
 const rebuilt=packHour({hour:p.hour,now:p.hour+HOUR,rows:p.rows});
 check(rebuilt.descriptor.raw_sha256===d.raw_sha256,"noncanonical archive");
 return p.rows;
}
// Keep at most 41 overlapping hourly files, plus current hour's verified observations.
// Restoration deliberately does not interpolate missing data.
export function restoreHistory({latestOpenMs,archives,currentRows=[]}){
 check(stamp(latestOpenMs)&&Array.isArray(archives)&&archives.length<=41&&Array.isArray(currentRows),"invalid restore");
 const first=latestOpenMs-(RETENTION_BARS-1)*STEP,seenHours=new Set(),markets=new Map();
 const currentHour=Math.floor(latestOpenMs/HOUR)*HOUR;
 const add=r=>{
  if(r?.asset_class!=="crypto")return;
  check(identity(r.market)&&Array.isArray(r.bars),"invalid restore market");
  const k=key(r.market),entry=markets.get(k)??{market:{exchange:r.market.exchange,native:r.market.native},asset_class:"crypto",bars:[]};
  for(const raw of r.bars){const b=candle(raw);check(b.open_ms<=latestOpenMs,"future bar");if(b.open_ms>=first)entry.bars.push(b)}
  markets.set(k,entry);
 };
 for(const a of archives){
  const d=a?.descriptor;check(integer(d?.hour)&&d.hour+HOUR>first&&d.hour+HOUR<=latestOpenMs+STEP&&!seenHours.has(d.hour),"archive range or duplicate");
  seenHours.add(d.hour);for(const r of unpackHour(d,a.packed))add(r);
 }
 for(const r of currentRows){if(r?.asset_class!=="crypto")continue;check(Array.isArray(r.bars)&&r.bars.every(b=>stamp(b.open_ms)&&b.open_ms>=currentHour),"current hour range");add(r)}
 return [...markets.entries()].sort(([a],[b])=>ordered(a,b)).map(([,r])=>({...r,bars:retainCryptoHistory({asset_class:r.asset_class,bars:r.bars,latestOpenMs})})).filter(r=>r.bars.length);
}
// Account-wide quota evidence is required; no permissive defaults. Each hourly
// archive uses one upload and conservatively budgets one deletion as advanced.
// The Supabase estimate retains existing 128KiB delta ceiling + wire multiplier.
// A cold runner reading history every cycle is explicitly disallowed.
export function projectBudget({days=31,hourBytes=HOURLY_MAX,deltaBytes=131072,otherBlobStorage,otherBlobTransfer,otherBlobAdvanced,otherBlobSimple,otherSupabaseEgress,otherDatabaseBytes,liveDbReserve,fullRestores=4,warmCursor=false,hobbyEligible=false,quotaVerified=false,writerAuthorized=false}={}){
 const ns=[days,hourBytes,deltaBytes,otherBlobStorage,otherBlobTransfer,otherBlobAdvanced,otherBlobSimple,otherSupabaseEgress,otherDatabaseBytes,liveDbReserve,fullRestores];
 check(ns.every(integer)&&days>=1&&days<=31&&hourBytes>0&&hourBytes<=HOURLY_MAX&&deltaBytes>0&&deltaBytes<=131072,"missing or invalid quota inputs");
 const hours=days*24,cycles=hours*12,snapshots=Math.ceil(cycles/48),snapshotBytes=2*1024*1024;
 const projected={blobStorage:otherBlobStorage+41*hourBytes,blobTransfer:otherBlobTransfer+(hours+41*fullRestores)*hourBytes,blobAdvanced:otherBlobAdvanced+2*hours+41,blobSimple:otherBlobSimple+hours+41*fullRestores,supabaseEgress:otherSupabaseEgress+Math.ceil((snapshots*snapshotBytes+(cycles-snapshots)*deltaBytes+fullRestores*(snapshotBytes+47*deltaBytes))*1.65),database:otherDatabaseBytes+liveDbReserve,coldBlobTransfer:otherBlobTransfer+cycles*41*hourBytes};
 const limits={blobStorage:1e9,blobTransfer:10e9,blobAdvanced:2000,blobSimple:10000,supabaseEgress:5e9,database:5e8};
 const fits=Object.keys(limits).every(k=>projected[k]<=limits[k]*0.8);
 return {projected,limits,fits,admitted:fits&&warmCursor===true&&hobbyEligible===true&&quotaVerified===true&&writerAuthorized===true,production:false};
}
// Adapter contract only: dedicated private Blob store, scoped manifest CAS.
// Refuse before any I/O unless caller has an explicitly admitted budget.
// No automatic deletion: prune only after independently confirmed replacement.
export async function archiveHour({archive,manifest,blob,expectedRevision,budget}){
 check(budget?.admitted===true,"archive not admitted");
 check(integer(expectedRevision),"manifest revision");
 const d=archive?.descriptor;unpackHour(d,archive.packed);
 check(blob?.private===true&&typeof blob.putIfAbsent==="function"&&typeof blob.read==="function"&&typeof manifest?.commitHour==="function","private adapters required");
 await blob.putIfAbsent(d.path,archive.packed);
 unpackHour(d,await blob.read(d.path));
 const result=await manifest.commitHour({expectedRevision,descriptor:d});
 check(result?.revision===expectedRevision+1&&equal(result.descriptor,d),"manifest CAS refused");
 return result;
}
