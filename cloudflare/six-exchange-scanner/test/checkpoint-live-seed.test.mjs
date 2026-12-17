import test from "node:test";
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {createSeedExecutor,preflightSeed,seedLive} from "../scripts/checkpoint-live-seed.mjs";
const role="scanner_checkpoint_live_seed_v1",bar=1797222900000;
const valid=()=>{
 const payload={version:1,fixture:false,bar,rows:[{market:{exchange:"GATE",native:"ETH_USDT",base:"ETH",symbol:"ETHUSDT",quote:"USDT"},bars:Array.from({length:24},(_,i)=>({open_ms:bar-(23-i)*300000,open:100,high:102,low:99,close:101,volume:100}))}]};
 return Buffer.from(JSON.stringify({payload,digest:createHash("sha256").update(JSON.stringify(payload)).digest("hex")}));
};
test("one-shot live seed checks actual closed window and uses insert-only SQL",()=>{
 const result=seedLive(valid(),sql=>{assert.match(sql,/on conflict \(mode\) do nothing/);assert.doesNotMatch(sql,/\b(update|delete)\b/i);return {revision:1};},bar+300001);
 assert.equal(result.windows,1);assert.equal(result.revision,1);assert.equal(result.publish_enabled,false);
});
test("seed refuses stale bucket, corruption, and conflicting row",()=>{
 const fail=()=>{throw Error("unexpected write");};
 assert.throws(()=>seedLive(valid(),fail,bar+600000),/latest closed/);
 const x=JSON.parse(valid());x.payload.rows[0].bars[0].volume=0;
 assert.throws(()=>seedLive(Buffer.from(JSON.stringify(x)),fail,bar+300001),/envelope/);
 assert.throws(()=>seedLive(valid(),()=>({revision:null}),bar+300001),/conflict/);
 assert.throws(()=>preflightSeed(()=>({empty:false})),/already exists/);
});
test("seed transport requires scoped identity, TLS and uses stdin not argv",()=>{
 const env={PGUSER:role,PGHOST:"db.example.supabase.co",PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/ca",PGPASSWORD:"synthetic-test-password",PGOPTIONS:"bad"};
 const q=createSeedExecutor(env,(cmd,args,opts)=>{assert.equal(cmd,"psql");assert.equal(opts.input,"select 1;\n");assert.ok(!args.includes(env.PGPASSWORD));assert.equal(opts.env.PGOPTIONS,undefined);return JSON.stringify({current_user:role,session_user:role,empty:true});});
 assert.equal(q("select 1;").empty,true);
 assert.throws(()=>createSeedExecutor({...env,PGSSLMODE:"require"}),/TLS/);
 assert.throws(()=>createSeedExecutor({...env,PGUSER:"postgres"}),/identity/);
 assert.throws(()=>createSeedExecutor(env,()=>JSON.stringify({current_user:"postgres",session_user:role}))("select 1;"),/identity/);
});
