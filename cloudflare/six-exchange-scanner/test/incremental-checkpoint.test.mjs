import test from "node:test";
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {gzipSync,gunzipSync,brotliCompressSync,constants} from "node:zlib";
import {makeFrame,applyFrame,syncCheckpoint,appendCheckpoint,budgetProjection,STEP,SEGMENT,DELTA_MAX} from "../scripts/incremental-checkpoint.mjs";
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

test("large metadata churn uses exact bounded sparse delta rather than full replacement",()=>{
 const a=fixture(4136),p=JSON.parse(fixture(4136,1)).payload;
 // Corrections and metadata changes force full-window replacements in v1.
 for(let i=0;i<700;i++){p.rows[i].market.symbol+="X";p.rows[i].bars[4].volume+=1;}
 const b=enc(p);
 const before=JSON.parse(a).payload;
 const legacy=gzipSync(Buffer.from(JSON.stringify({version:1,bar:p.bar,ops:p.rows.map((r,i)=>i<700?[null,r]:[i,r.bars[23]])})));
 assert.ok(legacy.length>DELTA_MAX,"fixture must exercise over-budget fallback");
 const f=makeFrame({mode:"fixture",revision:2,previous:a,next:b});
 assert.ok(f.packed.length<=DELTA_MAX);
 assert.deepEqual(applyFrame(f,a),b);
 console.log("DELTA_CHURN_FIXTURE "+JSON.stringify({legacy_bytes:legacy.length,corrected_bytes:f.packed.length,windows:4136,synthetic:true}));
});
test("incompressible new history refuses before writing and retains prior checkpoint",async()=>{
 const a=fixture(6),p=JSON.parse(fixture(4136,1)).payload;
 for(const r of p.rows)for(const b of r.bars)b.volume=parseInt(createHash("sha256").update(r.market.native+":"+b.open_ms).digest("hex").slice(0,12),16);
 let writes=0;const store={append:async()=>{writes++;return 2}};
 await assert.rejects(()=>appendCheckpoint(store,"fixture",{revision:1,raw:a},enc(p)),/frame exceeds budget/);
 assert.equal(writes,0);
 assert.deepEqual(applyFrame(makeFrame({mode:"fixture",revision:1,next:a})),a);
});

test("generation transport selects exact generation and restricts writer and reader",async()=>{
 const env={PGUSER:"scanner_checkpoint_live_runner_v1",PGHOST:"db.example.supabase.co",PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/ca",PGPASSWORD:"test-only"};
 const query=(role,data,check)=>(cmd,args,opts)=>{check(opts.input);return JSON.stringify({current_user:role,session_user:role,data})};
 const r=postgresJournal({mode:"live",access:"read",generation:1,env,execute:query(env.PGUSER,[],sql=>{assert.match(sql,/validation_journal where generation=1 and revision>0/);assert.doesNotMatch(sql,/append_journal\(/)})});
 assert.deepEqual(await r.read("live",0),[]);
 await assert.rejects(()=>r.read("fixture",0),/scope/);
 assert.throws(()=>postgresJournal({mode:"live",access:"read",generation:5,env}),/generation/);
 const writer="scanner_checkpoint_journal_writer_v1";
 const w=postgresJournal({mode:"live",access:"write",generation:2,env:{...env,PGUSER:writer},execute:query(writer,1,sql=>{assert.match(sql,/insert into scanner_checkpoint_v1.validation_journal/);assert.match(sql,/select 2,1,/);assert.doesNotMatch(sql,/delete from|update /i)})});
 const f=makeFrame({mode:"live",revision:1,next:fixture(6,0,"live")});assert.equal(await w.append(f),1);
 await assert.rejects(()=>w.read("live",0),/scope/);
});

function observedChurn(seed,coldSuccess=85){
 // Count and candle-field schemas calibrated to run 49224558618.
 // Deterministic synthetic values, NOT reconstructed exchange records.
 let state=seed>>>0;const rng=()=>{state=(Math.imul(state,1664525)+1013904223)>>>0;return state/4294967296};
 const n=4135,rows=[];
 const venues=[["BITGET",909],["GATE",1019],["KUCOIN",632],["MEXC",1041],["OKX",534]];
 let ix=0;
 function row(ex,i){
  const base="T"+i.toString(36).toUpperCase(),native=ex==="KUCOIN"?base+"USDTM":ex==="OKX"?base+"-USDT-SWAP":ex==="GATE"||ex==="MEXC"?base+"_USDT":base+"USDT";
  const scale=i%8,unit=10**scale;
  let price=Math.floor(10000+rng()*900000),bars=[];
  for(let j=0;j<25;j++){
   const o=price+Math.floor(rng()*7)-3,c=o+Math.floor(rng()*101)-50;
   const h=Math.max(o,c)+Math.floor(rng()*40),l=Math.min(o,c)-Math.floor(rng()*40);
   const b={open_ms:start+(j-23)*STEP,open:o/unit,high:h/unit,low:l/unit,close:c/unit,volume:Math.round(rng()*100000000)/1000};
   if(ex==="OKX")b.base_volume=Math.round(rng()*10000000)/10000;
   if(ex!=="KUCOIN")b.quote_volume=Math.round(rng()*100000000)/100;
   bars.push(b);price=c;
  }
  return {market:{exchange:ex,native,base,symbol:base+"USDT",quote:"USDT"},bars};
 }
 for(const [ex,count] of venues)for(let i=0;i<count;i++)rows.push(row(ex,ix++));
 const prior=rows.map(r=>({market:r.market,bars:r.bars.slice(0,24)}));
 // 147 cold reads were attempted; successful cold markets were not logged.
 // Simulate 85 or more successful returns and matching removals to net +11.
 const removed=new Set(Array.from({length:coldSuccess-11},(_,i)=>2020+i));
 const next=rows.filter((_,i)=>!removed.has(i)).map(r=>({market:r.market,bars:r.bars.slice(1)}));
 for(let i=0;i<coldSuccess;i++) {const r=row(i%2?"KUCOIN":"MEXC",ix++);next.push({market:r.market,bars:r.bars.slice(1)});}
 const a=enc({version:1,fixture:false,bar:start,rows:prior});
 const b=enc({version:1,fixture:false,bar:start+STEP,rows:next});
 const idx=new Map(prior.map((r,i)=>[r.market.native,i]));
 const ops=next.map(r=>idx.has(r.market.native)?[idx.get(r.market.native),r.bars[23]]:[null,r]);
 const legacy=Buffer.from(JSON.stringify({version:1,bar:start+STEP,ops})),sparse=Buffer.from(JSON.stringify({version:2,bar:start+STEP,ops}));
 const oldSize=Math.min(gzipSync(legacy).length,gzipSync(sparse,{level:9}).length,4+brotliCompressSync(sparse,{params:{[constants.BROTLI_PARAM_QUALITY]:5}}).length);
 return {a,b,oldSize};
}
test("observed-universe churn with variable precision and venue volume schemas stays exact",()=>{
 for(const seed of [12014,49224558]){
  const {a,b,oldSize}=observedChurn(seed,85);
  const t=performance.now(),f=makeFrame({mode:"live",revision:2,previous:a,next:b}),elapsed=performance.now()-t;
  assert.deepEqual(applyFrame(f,a),b);assert.ok(f.packed.length<=DELTA_MAX);
  assert.ok(elapsed<15000,"bounded compression runtime");
  console.log("OBSERVED_CHURN_FIXTURE "+JSON.stringify({seed,prior_windows:4135,next_windows:4146,cold_attempts:147,simulated_cold_success:85,prior_codec_bytes:oldSize,corrected_bytes:f.packed.length,encode_ms:Math.round(elapsed),synthetic:true}));
 }
});
test("v3 alternate decoder preserves exact fields, rejects damaged frames and remains backwards compatible",()=>{
 const {a,b}=observedChurn(12014,85);
 const f=makeFrame({mode:"live",revision:2,previous:a,next:b});
 assert.deepEqual(applyFrame(f,a),b);
 assert.equal(f.packed.subarray(0,4).toString(),"RBD3","compact alternate must be exercised");
 const bad={...f,packed:Buffer.from(f.packed)};bad.packed[bad.packed.length-1]^=1;
 assert.throws(()=>applyFrame(bad,a),/digest or cap/);
 assert.throws(()=>applyFrame({...f,result_digest:"0".repeat(64)},a),/result digest/);
 const small=fixture(6,0,"live"),next=fixture(6,1,"live");
 assert.deepEqual(applyFrame(makeFrame({mode:"live",revision:2,previous:small,next}),small),next);
});

test("stress all 147 observed cold reads as successful windows, exact or fail closed",async()=>{
 const {a,b,oldSize}=observedChurn(49224558,147);
 let writes=0,frame;
 const t=performance.now();
 try {
  await appendCheckpoint({append:async f=>{writes++;frame=f;return 2}},"live",{revision:1,raw:a},b);
 } catch(e) {
  assert.match(e.message,/frame exceeds budget/);assert.equal(writes,0);
  assert.ok(e.packedBytes>DELTA_MAX);
  console.log("COLD_MAX_STRESS "+JSON.stringify({cold_success:147,prior_codec_bytes:oldSize,corrected_bytes:e.packedBytes,refused:true,synthetic:true}));
  return;
 }
 assert.equal(writes,1);assert.deepEqual(applyFrame(frame,a),b);
 assert.ok(frame.packed.length<=DELTA_MAX);
 console.log("COLD_MAX_STRESS "+JSON.stringify({cold_success:147,prior_codec_bytes:oldSize,corrected_bytes:frame.packed.length,codec:frame.packed.subarray(0,4).toString(),encode_ms:Math.round(performance.now()-t),refused:false,synthetic:true}));
});
