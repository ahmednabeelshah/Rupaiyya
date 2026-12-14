// Private Vercel Blob SDK + scoped TLS Postgres manifest transport.
// SDK supplied by a separately reviewed/pinned runtime; no import-side effects or schedules.
import {execFileSync} from "node:child_process";
import {createHash} from "node:crypto";
import {scopedPgEnv} from "./scoped-postgres.mjs";
import {HOURLY_MAX} from "./hourly-history-archive.mjs";
const check=(ok,m)=>{if(!ok)throw Error(m)};
const hash=b=>createHash("sha256").update(b).digest("hex");
const validDigest=s=>typeof s==="string"&&/^[a-f0-9]{64}$/.test(s);
const pathOK=p=>typeof p==="string"&&/^rupaiyya-history-v1\/[0-9]+\/[a-f0-9]{64}\.json\.gz$/.test(p);
const int=n=>Number.isSafeInteger(n)&&n>=0;
function validDescriptor(d){
 check(int(d?.hour)&&d.hour>0&&d.hour%3600000===0&&int(d.bytes)&&d.bytes>0&&d.bytes<=HOURLY_MAX&&validDigest(d.sha256)&&validDigest(d.raw_sha256)&&d.path==="rupaiyya-history-v1/"+d.hour+"/"+d.sha256+".json.gz","invalid history descriptor");
}
export function privateBlobAdapter({sdk,token,budget}){
 check(budget?.admitted===true&&typeof token==="string"&&token.length>0&&typeof sdk?.put==="function"&&typeof sdk?.get==="function","private Blob prerequisites");
 async function read(path){
  check(pathOK(path),"history path refused");
  let stream;try{const result=await sdk.get(path,{access:"private",token,abortSignal:AbortSignal.timeout(15000)});check(result?.statusCode===200&&result.stream,"private Blob read refused");stream=result.stream.getReader()}catch{throw Error("private Blob read refused")}
  const chunks=[];let bytes=0;
  try{while(true){const r=await stream.read();if(r.done)break;check(r.value instanceof Uint8Array,"invalid Blob chunk");bytes+=r.value.byteLength;check(bytes<=HOURLY_MAX,"Blob read cap");chunks.push(Buffer.from(r.value))}}catch{try{await stream.cancel()}catch{}throw Error("private Blob read failed or exceeded cap")}finally{stream.releaseLock()}
  const packed=Buffer.concat(chunks,bytes);check(bytes>0&&hash(packed)===path.split("/").at(-1).slice(0,64),"private Blob digest");return packed;
 }
 return {private:true,read,async putIfAbsent(path,packed){
  check(pathOK(path)&&Buffer.isBuffer(packed)&&packed.length>0&&packed.length<=HOURLY_MAX&&hash(packed)===path.split("/").at(-1).slice(0,64),"invalid Blob upload");
  // Never retry or overwrite after a refusal. Reconciliation must be explicit.
  let result;try{result=await sdk.put(path,packed,{access:"private",token,addRandomSuffix:false,allowOverwrite:false,contentType:"application/gzip",abortSignal:AbortSignal.timeout(15000)})}catch{throw Error("private Blob upload refused; reconcile existing object before retry")}
  check(result?.pathname===path,"private Blob upload identity");
 }};
}
export function postgresHistoryManifest({access,grantId,env=process.env,execute=execFileSync}){
 check(access==="read"||access==="write","history access");
 const role=access==="write"?"scanner_checkpoint_journal_writer_v1":"scanner_checkpoint_live_runner_v1";
 if(access==="write")check(int(grantId)&&grantId>0,"history grant required");
 const pgEnv=scopedPgEnv(role,env);
 function query(sql){
  let result;
  try{result=JSON.parse(execute("psql",["-X","-w","-A","-t","-v","ON_ERROR_STOP=1"],{input:sql+"\n",env:pgEnv,encoding:"utf8",timeout:30000,maxBuffer:262144,stdio:["pipe","pipe","pipe"]}))}catch{throw Error("history manifest SQL refused")}
  check(result.current_user===role&&result.session_user===role,"history manifest identity mismatch");return result.data;
 }
 const wrap=expr=>"select json_build_object('current_user',current_user,'session_user',session_user,'data',"+expr+");";
 return {async head(){return query(wrap("(select coalesce(max(revision),0) from scanner_history_v1.hour_manifest)"))},
 async commitHour({expectedRevision,descriptor:d}){
  check(access==="write"&&int(expectedRevision)&&expectedRevision<Number.MAX_SAFE_INTEGER,"manifest writer scope");
  validDescriptor(d);
  const rev=expectedRevision+1;
  const sql="with inserted as (insert into scanner_history_v1.hour_manifest(revision,grant_id,hour_ms,bytes,sha256,raw_sha256,path) select "+[rev,grantId,d.hour,d.bytes,"'"+d.sha256+"'","'"+d.raw_sha256+"'","'"+d.path+"'"].join(",")+" where current_user='"+role+"' and session_user='"+role+"' returning revision,hour_ms,bytes,sha256,raw_sha256,path) ";
  const result=query(sql+wrap("(select json_build_object('revision',revision,'descriptor',json_build_object('hour',hour_ms,'bytes',bytes,'sha256',sha256,'raw_sha256',raw_sha256,'path',path)) from inserted)"));
  check(result?.revision===rev&&result.descriptor?.hour===d.hour&&result.descriptor?.bytes===d.bytes&&result.descriptor?.sha256===d.sha256&&result.descriptor?.raw_sha256===d.raw_sha256&&result.descriptor?.path===d.path,"manifest receipt mismatch");return {revision:rev,descriptor:d};
 }};
}
