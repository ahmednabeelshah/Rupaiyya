import test from "node:test";
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {makeFrame,applyFrame,syncCheckpoint,appendCheckpoint,budgetProjection,STEP,SEGMENT} from "../scripts/incremental-checkpoint.mjs";
import {postgresJournal} from "../scripts/postgres-journal.mjs";
const start=1797222900000;
const enc=p=>Buffer.from(JSON.stringify({digest:createHash("sha256").update(JSON.stringify(p)).digest("hex"),payload:p}));
const bar=(i,j)=>({open_ms:start+j*STEP,open:100+i/100+j/1000,high:101+i/100+j/1000,low:99+i/100+j/1000,close:100+i/100+j/1000,volume:100+(i*37+j*97+2400)%10000});
function fixture(n=6,t=0,mode="fixture",offset=0){
 return enc({version:1,fixture:mode==="fixture",bar:start+t*STEP,rows:Array.from({length:n},(_,k)=>{const i=k+offset;return {market:{exchange:"GATE",native:"TEST"+i+"_USDT",base:"TEST"+i,symbol:"TEST"+i+"USDT",quote:"USDT"},bars:Array.from({length:24},(_,j)=>bar(i,t-23+j))}})});
}
test("exact incremental roundtrip, removed/new/reordered markets and history correction",()=>{
 const a=fixture(6),p=JSON.parse(fixture(6,1,"fixture",1)).payload;
 p.rows.reverse();p.rows[0].bars[0].volume+=1;
 const b=enc(p),f=makeFrame({mode:"fixture",revision:2,previous:a,next:b});
 assert.equal(f.kind,"delta");assert.deepEqual(applyFrame(f,a),b);
 assert.throws(()=>applyFrame({...f,result_digest:"0".repeat(64)},a),/result digest/);
 assert.throws(()=>applyFrame(f,fixture(5)),/predecessor/);
 assert.throws(()=>makeFrame({mode:"live",revision:2,previous:a,next:b}),/envelope/);
 assert.throws(()=>makeFrame({mode:"fixture",revision:2,previous:a,next:fixture(6,2)}),/sequence/);
});
test("CAS, warm suffix, cold recovery and rotation across 50 cycles",async()=>{
 let frames=[],writes=0;
 const store={async read(mode,since){return frames.filter(f=>f.mode===mode&&f.revision>since)},async append(f){if(f.revision!==writes+1)return null;writes++;if(f.kind==="snapshot")frames=[];frames.push(f);return f.revision}};
 let local=null,reader=null,stale;
 for(let i=0;i<50;i++){
  local=await appendCheckpoint(store,"fixture",local,fixture(6,i));
  reader=await syncCheckpoint(store,"fixture",reader);
  assert.deepEqual(reader.raw,local.raw);
  if(i===0)stale=reader;
 }
 assert.equal(frames.length,2);assert.equal(frames[0].revision,49);
 assert.deepEqual((await syncCheckpoint(store,"fixture")).raw,local.raw);
 assert.deepEqual((await syncCheckpoint(store,"fixture",stale)).raw,local.raw);
 await assert.rejects(()=>appendCheckpoint(store,"fixture",stale,fixture(6,1)),/conflict/);
});
test("full-universe synthetic delta sizing, no live claims",()=>{
 const a=fixture(4136),b=fixture(4136,1);
 const f=makeFrame({mode:"fixture",revision:2,previous:a,next:b});
 assert.deepEqual(applyFrame(f,a),b);
 const p=budgetProjection();
 assert.ok(p.projected_wire_bytes<p.free_uncached_bytes);
 console.log("INCREMENTAL_BUDGET_REPORT "+JSON.stringify({...p,synthetic_delta_bytes:f.packed.length,synthetic_windows:4136,synthetic:true}));
});
test("scoped TLS transport rejects privilege or mode mismatch and suppresses secrets",async()=>{
 const env={PGUSER:"scanner_checkpoint_live_runner_v1",PGHOST:"db.example.supabase.co",PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/ca",PGPASSWORD:"test-only",PGOPTIONS:"bad"};
 const r=postgresJournal({mode:"live",access:"read",env,execute:(cmd,args,opts)=>{assert.equal(cmd,"psql");assert.ok(opts.input.includes("revision>2"));assert.equal(opts.env.PGOPTIONS,undefined);assert.ok(!args.includes(env.PGPASSWORD));return JSON.stringify({current_user:env.PGUSER,session_user:env.PGUSER,data:[]})}});
 assert.deepEqual(await r.read("live",2),[]);
 await assert.rejects(()=>r.read("fixture",0),/scope/);
 assert.throws(()=>postgresJournal({mode:"live",access:"read",env:{...env,PGUSER:"postgres"}}),/credentials/);
 assert.throws(()=>postgresJournal({mode:"live",access:"read",env:{...env,PGSSLMODE:"require"}}),/credentials/);
});
