// Explicit direct or Session pooler PostgreSQL TLS transport. No service key, credential output or schedules.
import {execFileSync} from "node:child_process";
import {scopedPgEnv} from "./scoped-postgres.mjs";
import {appendCheckpoint,syncCheckpoint,SEGMENT,SNAPSHOT_MAX,DELTA_MAX} from "./incremental-checkpoint.mjs";
const writer="scanner_checkpoint_journal_writer_v1";
const reader=mode=>"scanner_checkpoint_"+mode+"_runner_v1";
const assert=(x,m)=>{if(!x)throw Error(m)};
const str=x=>{assert(typeof x==="string"&&/^[a-z0-9_-]+$/.test(x),"invalid literal");return "'"+x+"'"};
const num=x=>{assert(Number.isSafeInteger(x)&&x>=0,"invalid integer");return String(x)};
const digest=x=>{assert(typeof x==="string"&&/^[a-f0-9]{64}$/.test(x),"invalid digest");return str(x)};
export function postgresJournal({mode,access,env=process.env,execute=execFileSync,generation=null}){
 assert((mode==="live"||mode==="fixture")&&(access==="read"||access==="write"),"journal mode/access");
 assert(generation===null||(mode==="live"&&Number.isSafeInteger(generation)&&generation>=1&&generation<=4),"generation scope");
 const role=access==="read"?reader(mode):writer;
 const table=generation===null?"scanner_checkpoint_v1.journal":"scanner_checkpoint_v1.validation_journal";
 const scope=generation===null?"mode="+str(mode):"generation="+num(generation);
 assert(access==="read"||mode==="live","scoped journal credentials required");
 const pgEnv=scopedPgEnv(role,env);
 function q(sql){
  let r;try{r=JSON.parse(execute("psql",["-X","-w","-A","-t","-v","ON_ERROR_STOP=1"],{input:sql+"\n",env:pgEnv,encoding:"utf8",timeout:30000,maxBuffer:16*1024*1024,stdio:["pipe","pipe","pipe"]}));}catch{throw Error("scoped journal query refused")}
  assert(r.current_user===role&&r.session_user===role,"journal identity mismatch");return r.data;
 }
 const wrap=expression=>"select json_build_object('current_user',current_user,'session_user',session_user,'data',"+expression+");";
 return {
  async preflight(){
   assert(generation!==null,"generation required");
   const roleChecks="(select rolcanlogin and not rolsuper and not rolbypassrls and not rolcreaterole and not rolcreatedb and not rolreplication and not rolinherit from pg_roles where rolname=current_user)";
   const v=q(wrap("json_build_object('open',exists(select 1 from scanner_checkpoint_v1.validation_generation where generation="+num(generation)+" and clock_timestamp()>=opened_at and clock_timestamp()<expires_at),'safe_role',"+roleChecks+",'rls',(select relrowsecurity from pg_class where oid='"+table+"'::regclass),'payload',has_column_privilege('"+table+"','packed','SELECT'),'insert',has_table_privilege('"+table+"','INSERT'),'delete',has_table_privilege('"+table+"','DELETE'),'update',has_any_column_privilege('"+table+"','UPDATE'),'legacy_write',has_table_privilege('scanner_checkpoint_v1.journal','INSERT,DELETE,UPDATE'),'legacy_append',has_function_privilege('scanner_checkpoint_v1.append_journal(text,bigint,bigint,text,text,text,text,bytea)','EXECUTE'),'production_denied',not exists(select 1 from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname in ('public','auth','storage') and c.relkind in ('r','p','v','m','f') and (has_table_privilege(c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER') or has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES'))))"));
   assert(v.open&&v.safe_role&&v.rls&&v.production_denied&&v.payload===(access==="read")&&v.insert===(access==="write")&&!v.delete&&!v.update&&!v.legacy_write&&!v.legacy_append,"generation preflight refused");
  },
  async head(){
   return q(wrap("(select row_to_json(x) from (select revision,bar,result_digest from "+table+" where "+scope+" order by revision desc limit 1) x)"));
  },
  async read(m,since){
   assert(access==="read"&&m===mode,"reader scope");
   const rows=q(wrap("(select coalesce(json_agg(x order by revision),'[]'::json) from (select "+(generation===null?"mode":"'live' as mode")+",revision,bar,kind,base_digest,result_digest,packed_digest,replace(encode(packed,'base64'),chr(10),'') as packed from "+table+" where "+scope+" and revision>"+num(since)+" order by revision limit "+(SEGMENT+1)+") x)"));
   assert(Array.isArray(rows)&&rows.length<=(generation===null?SEGMENT:2),"journal result cap");
   return rows.map(r=>({...r,packed:Buffer.from(r.packed,"base64")}));
  },
  async append(f){
   assert(access==="write"&&f.mode===mode&&Buffer.isBuffer(f.packed)&&f.packed.length<=(f.kind==="snapshot"?SNAPSHOT_MAX:DELTA_MAX),"writer scope/cap");
   if(generation!==null){
    assert(f.revision===1||f.revision===2,"generation revision");
    const vals=[num(generation),num(f.revision),num(f.bar),str(f.kind),f.base_digest===null?"null":digest(f.base_digest),digest(f.result_digest),digest(f.packed_digest),"decode('"+f.packed.toString("hex")+"','hex')"].join(",");
    return q("with inserted as (insert into "+table+"(generation,revision,bar,kind,base_digest,result_digest,packed_digest,packed) select "+vals+" where current_user="+str(role)+" and session_user="+str(role)+" returning revision) "+wrap("(select revision from inserted)"));
   }
   const sql="scanner_checkpoint_v1.append_journal("+[str(mode),num(f.revision),num(f.bar),str(f.kind),f.base_digest===null?"null":digest(f.base_digest),digest(f.result_digest),digest(f.packed_digest),"decode('"+f.packed.toString("hex")+"','hex')"].join(",")+")";
   return q(wrap("case when current_user="+str(role)+" and session_user="+str(role)+" then "+sql+" else null end"));
  }
 };
}
export {appendCheckpoint,syncCheckpoint};
