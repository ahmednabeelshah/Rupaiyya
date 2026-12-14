// Explicit direct PostgreSQL TLS transport. No service key, credential output or schedules.
import {execFileSync} from "node:child_process";
import {appendCheckpoint,syncCheckpoint,SEGMENT,SNAPSHOT_MAX,DELTA_MAX} from "./incremental-checkpoint.mjs";
const writer="scanner_checkpoint_journal_writer_v1";
const reader=mode=>"scanner_checkpoint_"+mode+"_runner_v1";
const assert=(x,m)=>{if(!x)throw Error(m)};
const str=x=>{assert(typeof x==="string"&&/^[a-z0-9_-]+$/.test(x),"invalid literal");return "'"+x+"'"};
const num=x=>{assert(Number.isSafeInteger(x)&&x>=0,"invalid integer");return String(x)};
const digest=x=>{assert(typeof x==="string"&&/^[a-f0-9]{64}$/.test(x),"invalid digest");return str(x)};
export function postgresJournal({mode,access,env=process.env,execute=execFileSync}){
 assert((mode==="live"||mode==="fixture")&&(access==="read"||access==="write"),"journal mode/access");
 const role=access==="read"?reader(mode):writer;
 assert((access==="read"||mode==="live")&&env.PGUSER===role&&env.PGSSLMODE==="verify-full"&&env.PGDATABASE==="postgres"&&/^db\.[a-z0-9]+\.supabase\.co$/.test(env.PGHOST||"")&&env.PGSSLROOTCERT&&env.PGPASSWORD,"scoped journal credentials required");
 const pgEnv={PATH:env.PATH,PGHOST:env.PGHOST,PGPORT:"5432",PGUSER:role,PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:env.PGSSLROOTCERT,PGCONNECT_TIMEOUT:"10",PGPASSWORD:env.PGPASSWORD};
 function q(sql){
  let r;try{r=JSON.parse(execute("psql",["-X","-w","-A","-t","-v","ON_ERROR_STOP=1"],{input:sql+"\n",env:pgEnv,encoding:"utf8",timeout:30000,maxBuffer:16*1024*1024,stdio:["pipe","pipe","pipe"]}));}catch{throw Error("scoped journal query refused")}
  assert(r.current_user===role&&r.session_user===role,"journal identity mismatch");return r.data;
 }
 const wrap=expression=>"select json_build_object('current_user',current_user,'session_user',session_user,'data',"+expression+");";
 return {
  async head(){
   return q(wrap("(select row_to_json(x) from (select revision,bar,result_digest from scanner_checkpoint_v1.journal where mode="+str(mode)+" order by revision desc limit 1) x)"));
  },
  async read(m,since){
   assert(access==="read"&&m===mode,"reader scope");
   const rows=q(wrap("(select coalesce(json_agg(x order by revision),'[]'::json) from (select mode,revision,bar,kind,base_digest,result_digest,packed_digest,replace(encode(packed,'base64'),chr(10),'') as packed from scanner_checkpoint_v1.journal where mode="+str(mode)+" and revision>"+num(since)+" order by revision limit "+(SEGMENT+1)+") x)"));
   assert(Array.isArray(rows)&&rows.length<=SEGMENT,"journal result cap");
   return rows.map(r=>({...r,packed:Buffer.from(r.packed,"base64")}));
  },
  async append(f){
   assert(access==="write"&&f.mode===mode&&Buffer.isBuffer(f.packed)&&f.packed.length<=(f.kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX),"writer scope/cap");
   const sql="scanner_checkpoint_v1.append_journal("+[str(mode),num(f.revision),num(f.bar),str(f.kind),f.base_digest===null?"null":digest(f.base_digest),digest(f.result_digest),digest(f.packed_digest),"decode('"+f.packed.toString("hex")+"','hex')"].join(",")+")";
   return q(wrap("case when current_user="+str(role)+" and session_user="+str(role)+" then "+sql+" else null end"));
  }
 };
}
export {appendCheckpoint,syncCheckpoint};
