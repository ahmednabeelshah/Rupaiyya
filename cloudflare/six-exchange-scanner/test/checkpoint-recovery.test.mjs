import test from "node:test";
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {gzipSync} from "node:zlib";
import {mkdtempSync,readFileSync,existsSync,rmSync} from "node:fs";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {acquire} from "../scripts/distributed-cycle.mjs";
import {createScopedRecoveryQuery,recoverCheckpoint} from "../scripts/checkpoint-recovery.mjs";
const bar=1797220200000,step=300000;
const hash=b=>createHash("sha256").update(b).digest("hex");
const sql="select revision,bar,payload,digest from scanner_checkpoint_v1.state where mode=$1";
async function fixture(mode="fixture",mutate=()=>{}){
 const snapshot=await acquire({now:bar+step,bar,deadline:bar+2*step,fixture:true,paused:[]});
 const rows=snapshot.venues.filter(v=>mode==="fixture"||v.ex!=="BINANCE").flatMap(v=>v.rows);
 const payload={version:1,fixture:mode==="fixture",bar,rows};mutate(payload);
 const raw=Buffer.from(JSON.stringify({payload,digest:hash(JSON.stringify(payload))})),packed=gzipSync(raw);
 return {raw,row:{revision:"2",bar:String(bar),payload:packed,digest:hash(packed)}};
}
const env={PATH:"/usr/bin",PGHOST:"db.example.supabase.co",PGDATABASE:"postgres",PGUSER:"scanner_checkpoint_fixture_runner_v1",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/test/ca.pem",PGPASSWORD:"fake-secret",PGOPTIONS:"untrusted",PGSERVICE:"untrusted"};
test("scoped read accepts only correct authenticated identity, mode and TLS",async()=>{
 const {row}=await fixture();
 let calls=0;
 const query=createScopedRecoveryQuery("fixture",env,(cmd,args,opts)=>{
  calls++;assert.equal(cmd,"psql");assert.ok(args.includes("-X"));assert.ok(args.includes("-w"));assert.ok(args.every(x=>!x.includes("fake-secret")));
  assert.equal(opts.env.PGOPTIONS,undefined);assert.equal(opts.env.PGSERVICE,undefined);assert.equal(opts.env.PGSSLMODE,"verify-full");
  return JSON.stringify({current_user:env.PGUSER,session_user:env.PGUSER,rows:[{...row,payload:row.payload.toString("hex")}]});
 });
 assert.deepEqual((await query(sql,["fixture"])).rows,[row]);assert.equal(calls,1);
 await assert.rejects(query(sql,["live"]),/read-only/);await assert.rejects(query("delete from state",[]),/read-only/);assert.equal(calls,1);
 assert.throws(()=>createScopedRecoveryQuery("live",env),/scoped runner/);
 assert.throws(()=>createScopedRecoveryQuery("fixture",{...env,PGSSLMODE:"require"}),/verified TLS/);
 const wrong=createScopedRecoveryQuery("fixture",env,()=>JSON.stringify({current_user:env.PGUSER,session_user:"postgres",rows:[]}));
 await assert.rejects(wrong(sql,["fixture"]),/identity/);
});
test("recover fixture and synthetic live without acquiring or overwriting",async()=>{
 const dir=mkdtempSync(join(tmpdir(),"checkpoint-test-"));
 try{
  for(const mode of ["fixture","live"]){
   const {raw,row}=await fixture(mode),path=join(dir,mode);
   const opts={mode,expectedBar:bar,path,query:async(s,p)=>{assert.equal(s,sql);assert.deepEqual(p,[mode]);return {rows:[row]};}};
   const result=await recoverCheckpoint(opts);
   assert.equal(result.windows,mode==="fixture"?18:15);assert.equal(result.publish_enabled,false);assert.deepEqual(readFileSync(path),raw);
   await assert.rejects(recoverCheckpoint(opts),/EEXIST/);
  }
 }finally{rmSync(dir,{recursive:true,force:true});}
});
test("missing, stale, corrupt, gapped and refused checkpoints fail closed",async()=>{
 const dir=mkdtempSync(join(tmpdir(),"checkpoint-test-")),path=join(dir,"state");
 try{
  const base={mode:"live",expectedBar:bar,path};
  assert.equal((await recoverCheckpoint({...base,query:async()=>({rows:[]})})).status,"missing");
  const good=await fixture("live");
  await assert.rejects(recoverCheckpoint({...base,expectedBar:bar+step,query:async()=>({rows:[good.row]})}),/bucket mismatch/);
  await assert.rejects(recoverCheckpoint({...base,query:async()=>({rows:[{...good.row,digest:"bad"}]})}),/invalid packed/);
  for(const [mutate,re] of [[p=>p.rows[0].bars.pop(),/window/],[p=>p.rows.push(p.rows[0]),/market/],[p=>p.rows[0].market.exchange="BINANCE",/market/]]){
   const {row}=await fixture("live",mutate);
   await assert.rejects(recoverCheckpoint({...base,query:async()=>({rows:[row]})}),re);
  }
  assert.equal(existsSync(path),false);
 }finally{rmSync(dir,{recursive:true,force:true});}
});
