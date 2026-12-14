// Read-only checkpoint recovery. Never calls exchanges, writes the DB, or publishes.
import {createHash} from "node:crypto";
import {execFileSync} from "node:child_process";
import {mkdtempSync,writeFileSync,linkSync,rmSync} from "node:fs";
import {dirname,join} from "node:path";
import {pathToFileURL} from "node:url";
import {createPostgresCheckpointStore} from "./shared-checkpoint.mjs";
import {EXCHANGES,STEP_MS} from "../src/core.mjs";
import {mergeRollingCandles} from "../src/venues.mjs";
const assert=(ok,msg)=>{if(!ok)throw Error(msg);};
const role=mode=>"scanner_checkpoint_"+mode+"_runner_v1";
const readSql="select revision,bar,payload,digest from scanner_checkpoint_v1.state where mode=$1";
export function createScopedRecoveryQuery(mode,env=process.env,execute=execFileSync){
 assert(mode==="fixture"||mode==="live","invalid mode");
 assert(env.PGUSER===role(mode)&&env.PGSSLMODE==="verify-full","scoped runner and verified TLS required");
 assert(/^db\.[a-z0-9]+\.supabase\.co$/.test(env.PGHOST||"")&&env.PGDATABASE==="postgres"&&env.PGSSLROOTCERT,"explicit direct database and CA required");
 // Whitelist libpq settings; no service, URL, proxy, startup options or inherited credentials.
 const pgEnv={PATH:env.PATH,PGHOST:env.PGHOST,PGPORT:"5432",PGUSER:env.PGUSER,PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:env.PGSSLROOTCERT,PGCONNECT_TIMEOUT:"10"};
 if(env.PGPASSWORD)pgEnv.PGPASSWORD=env.PGPASSWORD;
 return async(sql,p)=>{
  assert(sql===readSql&&p.length===1&&p[0]===mode,"read-only scoped query required");
  const statement="select json_build_object('current_user',current_user,'session_user',session_user,'rows',coalesce((select json_agg(json_build_object('revision',revision::text,'bar',bar::text,'payload',encode(payload,'hex'),'digest',digest)) from scanner_checkpoint_v1.state where mode='"+mode+"'),'[]'::json))";
  let data;
  try{data=JSON.parse(execute("psql",["-X","-w","-A","-t","-v","ON_ERROR_STOP=1","-c",statement],{env:pgEnv,encoding:"utf8",timeout:20000,maxBuffer:20*1024*1024,stdio:["ignore","pipe","pipe"]}));}catch{throw Error("scoped checkpoint connection or read failed");}
  assert(data.current_user===role(mode)&&data.session_user===role(mode)&&Array.isArray(data.rows)&&data.rows.length<=1,"unexpected database identity or result");
  return {rows:data.rows.map(row=>({...row,payload:Buffer.from(row.payload,"hex")}))};
 };
}
export function validateRecoveryRaw(raw,mode,expectedBar){
 assert(Buffer.isBuffer(raw)&&raw.length>0&&raw.length<=256*1024*1024&&(mode==="fixture"||mode==="live")&&Number.isSafeInteger(expectedBar)&&expectedBar>0&&expectedBar%STEP_MS===0,"invalid recovery input");
 const envelope=JSON.parse(raw.toString("utf8"));
 assert(envelope.payload?.version===1&&envelope.payload.fixture===(mode==="fixture")&&envelope.payload.bar===expectedBar&&Array.isArray(envelope.payload.rows)&&envelope.digest===createHash("sha256").update(JSON.stringify(envelope.payload)).digest("hex"),"checkpoint envelope mismatch");
 const {payload}=JSON.parse(raw.toString("utf8")),seen=new Set();
 assert(payload.rows.length>0,"empty checkpoint");
 for(const {market,bars} of payload.rows){
  const k=market?.exchange+":"+market?.native;
  assert(EXCHANGES.includes(market?.exchange)&&typeof market.native==="string"&&market.native.length>0&&!seen.has(k)&&(mode==="fixture"||market.exchange!=="BINANCE"),"invalid recovery market");
  assert(Array.isArray(bars)&&bars.length===24&&bars.every((b,i)=>b.open_ms===expectedBar-(23-i)*STEP_MS)&&!!mergeRollingCandles([],bars,expectedBar),"invalid recovery window");
  seen.add(k);
 }
 return seen.size;
}
export async function recoverCheckpoint({mode,expectedBar,path,query}){
 assert((mode==="fixture"||mode==="live")&&Number.isSafeInteger(expectedBar)&&expectedBar>0&&expectedBar%STEP_MS===0&&typeof path==="string"&&path.length>0,"invalid recovery request");
 const value=await createPostgresCheckpointStore(query).load(mode);
 if(!value)return {status:"missing",mode,publish_enabled:false};
 assert(value.bar===expectedBar,"checkpoint bucket mismatch");
 const windows=validateRecoveryRaw(value.raw,mode,expectedBar);
 const dir=mkdtempSync(join(dirname(path),".checkpoint-recovery-"));
 try{const temp=join(dir,"state");writeFileSync(temp,value.raw,{mode:0o600,flag:"wx",flush:true});linkSync(temp,path);}finally{rmSync(dir,{recursive:true,force:true});}
 return {status:"recovered",mode,revision:value.revision,bar:value.bar,windows,packed_bytes:value.packedBytes,publish_enabled:false};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
 const [mode,bar,path]=process.argv.slice(2);
 try{const result=await recoverCheckpoint({mode,expectedBar:Number(bar),path,query:createScopedRecoveryQuery(mode)});console.log(JSON.stringify(result));if(result.status!=="recovered")process.exitCode=2;}catch{console.error("checkpoint recovery refused");process.exitCode=1;}
}
