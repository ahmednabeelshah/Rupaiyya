import test from "node:test";
import assert from "node:assert/strict";
import {scopedPgEnv} from "../scripts/scoped-postgres.mjs";
import {postgresJournal} from "../scripts/postgres-journal.mjs";
import {createScopedRecoveryQuery} from "../scripts/checkpoint-recovery.mjs";
import {createSeedExecutor} from "../scripts/checkpoint-live-seed.mjs";
const ref="abcdefghijklmnopqrst",role="scanner_checkpoint_live_runner_v1";
const env={PATH:"/usr/bin",PGHOST:"aws-0-ap-south-1.pooler.supabase.com",SCANNER_CHECKPOINT_PROJECT_REF:ref,PGUSER:role,PGDATABASE:"postgres",PGPORT:"5432",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/test/ca.pem",PGPASSWORD:"synthetic-only",PGHOSTADDR:"127.0.0.1",PGSERVICE:"bad",PGOPTIONS:"bad",PGPASSFILE:"bad",PGGSSENCMODE:"prefer"};
test("pooler routes with role suffix; explicit direct connection remains supported",()=>{
 const p=scopedPgEnv(role,env);
 assert.equal(p.PGUSER,role+"."+ref);assert.equal(p.PGPORT,"5432");assert.equal(p.PGSSLMODE,"verify-full");assert.equal(p.PGSSLROOTCERT,env.PGSSLROOTCERT);assert.equal(p.PGGSSENCMODE,"disable");
 for(const k of ["PGHOSTADDR","PGSERVICE","PGOPTIONS","PGPASSFILE","SCANNER_CHECKPOINT_PROJECT_REF"])assert.equal(p[k],undefined);
 assert.equal(scopedPgEnv(role,{...env,PGHOST:"db."+ref+".supabase.co"}).PGUSER,role);
});
test("invalid host, ref, role, port, TLS, CA and password fail before connecting",()=>{
 for(const change of [{PGHOST:"aws-0-ap-south-1.pooler.supabase.com.evil.test"},{PGHOST:"127.0.0.1"},{PGHOST:"aws-0-ap-south-1.pooler.supabase.com:5432"},{PGHOST:"db.other.supabase.co"},{SCANNER_CHECKPOINT_PROJECT_REF:""},{SCANNER_CHECKPOINT_PROJECT_REF:ref+".x"},{PGUSER:role+"."+ref},{PGUSER:"postgres"},{PGPORT:"6543"},{PGSSLMODE:"require"},{PGSSLROOTCERT:""},{PGPASSWORD:""},{PGDATABASE:"other"}])assert.throws(()=>scopedPgEnv(role,{...env,...change}),/scoped credentials/);
 assert.throws(()=>scopedPgEnv("postgres",{...env,PGUSER:"postgres"}),/scoped credentials/);
});
test("journal, legacy recovery and seed preserve bare SQL identity across pooler",async()=>{
 const execute=(r,data)=>(cmd,args,opts)=>{assert.equal(cmd,"psql");assert.equal(opts.env.PGUSER,r+"."+ref);assert.equal(opts.env.PGSSLMODE,"verify-full");assert.ok(args.every(a=>!a.includes(env.PGPASSWORD)));return JSON.stringify({current_user:r,session_user:r,...data})};
 const journal=postgresJournal({mode:"live",access:"read",env,execute:execute(role,{data:[]})});
 assert.deepEqual(await journal.read("live",0),[]);
 const query=createScopedRecoveryQuery("live",env,execute(role,{rows:[]}));
 assert.deepEqual(await query("select revision,bar,payload,digest from scanner_checkpoint_v1.state where mode=$1",["live"]),{rows:[]});
 const seed="scanner_checkpoint_live_seed_v1";
 assert.equal(createSeedExecutor({...env,PGUSER:seed},execute(seed,{empty:true}))("select 1").empty,true);
 const writer="scanner_checkpoint_journal_writer_v1";
 assert.equal(await postgresJournal({mode:"live",access:"write",env:{...env,PGUSER:writer},execute:execute(writer,{data:null})}).head(),null);
 const wrong=postgresJournal({mode:"live",access:"read",env,execute:()=>JSON.stringify({current_user:role,session_user:role+"."+ref,data:[]})});
 await assert.rejects(()=>wrong.read("live",0),/identity/);
 const refused=postgresJournal({mode:"live",access:"read",env,execute:()=>{throw Error(env.PGPASSWORD)}});
 await assert.rejects(()=>refused.head(),/^Error: scoped journal query refused$/);
});
