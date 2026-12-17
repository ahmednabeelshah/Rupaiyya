// Explicit opt-in database adapter, no connection string, network call or production credentials by default.
// A caller supplies a parameterized PostgreSQL query function under a dedicated identity.
import {createHash} from "node:crypto";
import {gzipSync,gunzipSync} from "node:zlib";
import {mkdtempSync,readFileSync,writeFileSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {withCycleCache} from "./distributed-cycle.mjs";
const MAX_RAW=256*1024*1024,MAX_PACKED=8*1024*1024,STEP=300000;
const digest=b=>createHash("sha256").update(b).digest("hex");
const assert=(ok,msg)=>{if(!ok)throw Error(msg);};
const validMode=mode=>mode==="fixture"||mode==="live";
function inspect(raw,mode,bar){
 assert(Buffer.isBuffer(raw)&&raw.length>0&&raw.length<=MAX_RAW,"raw checkpoint size");
 const {payload,digest:inner}=JSON.parse(raw.toString("utf8"));
 assert(payload?.version===1&&payload.fixture===(mode==="fixture")&&payload.bar===bar&&Array.isArray(payload.rows)&&inner===digest(JSON.stringify(payload)),"checkpoint metadata or digest mismatch");
}
function integer(x){assert((typeof x==="number"||typeof x==="string")&&/^\d+$/.test(String(x))&&Number.isSafeInteger(Number(x)),"invalid checkpoint integer");return Number(x);}
export function createPostgresCheckpointStore(query){
 assert(typeof query==="function","explicit authorized query required");
 return {
  async load(mode){
   assert(validMode(mode),"invalid checkpoint mode");
   const {rows}=await query("select revision,bar,payload,digest from scanner_checkpoint_v1.state where mode=$1",[mode]);
   assert(Array.isArray(rows)&&rows.length<=1,"invalid checkpoint result");
   if(!rows.length)return null;
   const row=rows[0],bar=integer(row.bar),revision=integer(row.revision);
   assert(revision>0&&bar>0&&bar%STEP===0&&Buffer.isBuffer(row.payload)&&row.payload.length>0&&row.payload.length<=MAX_PACKED&&digest(row.payload)===row.digest,"invalid packed checkpoint");
   const raw=gunzipSync(row.payload,{maxOutputLength:MAX_RAW});inspect(raw,mode,bar);
   return {revision,bar,raw,packedBytes:row.payload.length};
  },
  async save(mode,expected,bar,raw){
   assert(validMode(mode)&&Number.isSafeInteger(expected)&&expected>=0&&Number.isSafeInteger(bar)&&bar>0&&bar%STEP===0,"invalid checkpoint write");
   inspect(raw,mode,bar);
   const packed=gzipSync(raw);assert(packed.length<=MAX_PACKED,"packed checkpoint size");
   const {rows}=await query("select scanner_checkpoint_v1.save_checkpoint($1,$2,$3,$4,$5) as revision",[mode,expected,bar,packed,digest(packed)]);
   assert(Array.isArray(rows)&&rows.length===1&&rows[0].revision!==null,"checkpoint revision conflict");
   const revision=integer(rows[0].revision);assert(revision===expected+1,"unexpected checkpoint revision");
   return {revision,packedBytes:packed.length};
  }
 };
}
// Recovery/fixture adapter only. No automatic scheduled full-checkpoint transfer.
// CAS rejects races; it is not an acquisition lease and never authorizes live requests.
export async function withSharedCycleCache(ctx,store,run){
 const mode=ctx.fixture?"fixture":"live";
 assert(ctx.fixture===true,"live shared checkpoint runner not authorized");
 const previous=await store.load(mode);
 assert(!previous||previous.bar<ctx.bar,"shared checkpoint replay");
 const dir=mkdtempSync(join(tmpdir(),"scanner-shared-")),path=join(dir,"state.json");
 try{
  if(previous)writeFileSync(path,previous.raw,{mode:0o600,flag:"wx"});
  const result=await withCycleCache(ctx,path,run);
  const saved=await store.save(mode,previous?.revision??0,ctx.bar,readFileSync(path));
  return {...result,shared_checkpoint:{revision:saved.revision,read_bytes:previous?.packedBytes??0,write_bytes:saved.packedBytes}};
 }finally{rmSync(dir,{recursive:true,force:true});}
}
