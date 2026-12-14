// Explicit one-shot acceptance CLI. Never schedules work or publishes.
import {readFileSync,statSync,writeFileSync} from "node:fs";
import {createHash} from "node:crypto";
import {postgresJournal,appendCheckpoint,syncCheckpoint} from "./postgres-journal.mjs";
import {RAW_MAX,STEP} from "./incremental-checkpoint.mjs";
const assert=(x,m)=>{if(!x)throw Error(m)};
const hash=b=>createHash("sha256").update(b).digest("hex");
const load=p=>{assert(p&&statSync(p).size<=RAW_MAX,"checkpoint path/size");return readFileSync(p)};
function metadata(raw){const p=JSON.parse(raw.toString("utf8")).payload;return {bar:p.bar,windows:p.rows.length,digest:hash(raw)}}
let stage="configuration";
const allowed=new Map([
 ["checkpoint frame exceeds budget","frame-budget"],
 ["not latest closed bucket","bucket-expired"],
 ["journal compare-and-swap conflict","cas-conflict"],
 ["scoped journal query refused","scoped-query"],
 ["journal identity mismatch","identity"],
 ["checkpoint sequence","sequence"],
 ["unexpected revision","revision"],
 ["unexpected bucket","bucket-mismatch"]
]);
try{
 const [op,...args]=process.argv.slice(2),mode="live";
 const access=["reader-preflight","recover"].includes(op)?"read":"write";
 const generation=Number(process.env.SCANNER_VALIDATION_GENERATION);
 assert(Number.isSafeInteger(generation)&&generation>=1&&generation<=4,"generation required");
 const store=postgresJournal({mode,access,generation});
 let out;
 if(op==="writer-preflight"||op==="reader-preflight"){
  await store.preflight();
  assert(await store.head()===null,"journal already exists");out={status:"empty"};
 }else if(op==="seed"||op==="advance"){
  stage="load";
  const raw=load(args[0]),m=metadata(raw);
  assert(m.bar===Math.floor(Date.now()/STEP)*STEP-STEP,"not latest closed bucket");
  const previous=op==="advance"?{revision:1,raw:load(args[1])}:null;
  stage="encode-or-append";
  const saved=await appendCheckpoint({...store,append:async f=>{
   stage="append";
   assert(m.bar===Math.floor(Date.now()/STEP)*STEP-STEP,"not latest closed bucket");
   return store.append(f);
  }},mode,previous,raw);
  assert(saved.revision===(op==="seed"?1:2)&&saved.kind===(op==="seed"?"snapshot":"delta"),"unexpected append");
  out={status:"persisted",revision:saved.revision,kind:saved.kind,packed_bytes:saved.packedBytes,...m};
 }else if(op==="recover"){
  const [revision,bar,path]=args;
  stage="recover";
  const value=await syncCheckpoint(store,mode);
  assert(value&&value.revision===Number(revision),"unexpected revision");
  const m=metadata(value.raw);assert(m.bar===Number(bar),"unexpected bucket");
  writeFileSync(path,value.raw,{mode:0o600,flag:"wx",flush:true});
  out={status:"recovered",revision:value.revision,transferred_bytes:value.transferred,...m};
 }else throw Error("invalid operation");
 console.log(JSON.stringify({...out,generation,publish_enabled:false}));
}catch(e){
 const reason=allowed.get(e?.message)??"validation-or-configuration";
 const report={stage,reason,publish_enabled:false};
 if(reason==="frame-budget"&&Number.isSafeInteger(e.packedBytes))report.packed_bytes=e.packedBytes;
 console.error("PRIVATE_JOURNAL_REFUSAL "+JSON.stringify(report));process.exitCode=1;
}
