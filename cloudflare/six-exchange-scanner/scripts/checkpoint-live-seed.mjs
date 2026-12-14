// Insert-only live checkpoint. Credentials are injected by the authorized runner.
import {execFileSync} from "node:child_process";
import {readFileSync,statSync} from "node:fs";
import {createHash} from "node:crypto";
import {gzipSync} from "node:zlib";
import {pathToFileURL} from "node:url";
import {validateRecoveryRaw,createScopedRecoveryQuery} from "./checkpoint-recovery.mjs";
import {createPostgresCheckpointStore} from "./shared-checkpoint.mjs";
const ROLE="scanner_checkpoint_live_seed_v1",MAX_RAW=256*1024*1024,MAX_PACKED=8*1024*1024;
const assert=(ok,msg)=>{if(!ok)throw Error(msg);};
const sha=b=>createHash("sha256").update(b).digest("hex");
export function createSeedExecutor(env=process.env,execute=execFileSync){
 assert(env.PGUSER===ROLE&&env.PGSSLMODE==="verify-full"&&env.PGDATABASE==="postgres"&&/^db\.[a-z0-9]+\.supabase\.co$/.test(env.PGHOST||"")&&env.PGSSLROOTCERT&&env.PGPASSWORD,"scoped seed identity and TLS required");
 const pgEnv={PATH:env.PATH,PGHOST:env.PGHOST,PGPORT:"5432",PGUSER:ROLE,PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:env.PGSSLROOTCERT,PGCONNECT_TIMEOUT:"10",PGPASSWORD:env.PGPASSWORD};
 return sql=>{
  let data;
  try{data=JSON.parse(execute("psql",["-X","-w","-A","-t","-v","ON_ERROR_STOP=1"],{input:sql+"\n",env:pgEnv,encoding:"utf8",timeout:30000,maxBuffer:16384,stdio:["pipe","pipe","pipe"]}));}catch{throw Error("scoped seed connection or insert failed");}
  assert(data.current_user===ROLE&&data.session_user===ROLE,"unexpected seed identity");
  return data;
 };
}
export function preflightSeed(execute){
 const r=execute("select json_build_object('current_user',current_user,'session_user',session_user,'empty',not exists(select 1 from scanner_checkpoint_v1.state where mode='live'));");
 assert(r.empty===true,"live checkpoint already exists");
 return {status:"empty",publish_enabled:false};
}
export function seedLive(raw,execute,now=Date.now()){
 assert(Buffer.isBuffer(raw)&&raw.length>0&&raw.length<=MAX_RAW,"invalid checkpoint size");
 const bar=JSON.parse(raw.toString("utf8")).payload?.bar;
 const windows=validateRecoveryRaw(raw,"live",bar);
 assert(Number.isSafeInteger(now)&&bar===Math.floor(now/300000)*300000-300000,"not the latest closed bucket");
 const packed=gzipSync(raw),digest=sha(packed);
 assert(packed.length<=MAX_PACKED,"packed checkpoint size");
 // Only fixed SQL plus validated numeric and hexadecimal literals; payload goes on stdin, never argv or logs.
 const sql="with inserted as (insert into scanner_checkpoint_v1.state(mode,revision,bar,payload,digest) select 'live',1,"+bar+",decode('"+packed.toString("hex")+"','hex'),'"+digest+"' where current_user='"+ROLE+"' and session_user='"+ROLE+"' on conflict (mode) do nothing returning revision) select json_build_object('current_user',current_user,'session_user',session_user,'revision',(select revision from inserted));";
 const result=execute(sql);
 assert(result.revision===1,"live seed conflict");
 return {status:"seeded",revision:1,bar,windows,packed_bytes:packed.length,digest,publish_enabled:false};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
 try{
  const [mode,path]=process.argv.slice(2);let result;
  if(mode==="reader-preflight"){
   const value=await createPostgresCheckpointStore(createScopedRecoveryQuery("live")).load("live");
   assert(value===null,"live checkpoint already exists");result={status:"empty",publish_enabled:false};
  }else if(mode==="preflight")result=preflightSeed(createSeedExecutor());
  else if(mode==="seed"){assert(path&&statSync(path).size<=MAX_RAW,"checkpoint size");result=seedLive(readFileSync(path),createSeedExecutor());}
  else throw Error("invalid operation");
  console.log(JSON.stringify(result));
 }catch{console.error("scoped live checkpoint operation refused");process.exitCode=1;}
}
