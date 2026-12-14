import test from "node:test";
import assert from "node:assert/strict";
import {packHour,unpackHour,restoreHistory,projectBudget,archiveHour,STEP,HOUR} from "../scripts/hourly-history-archive.mjs";
const hour=HOUR*500000;
const market={exchange:"OKX",native:"BTC-USDT-SWAP"};
const bars=h=>Array.from({length:12},(_,i)=>({open_ms:h+i*STEP,open:10,high:12,low:9,close:11,volume:i}));
const row=(h,asset_class="crypto")=>({market,asset_class,bars:bars(h)});
const pack=h=>packHour({hour:h,now:h+HOUR,rows:[row(h)]});
const quota={otherBlobStorage:0,otherBlobTransfer:0,otherBlobAdvanced:0,otherBlobSimple:0,otherSupabaseEgress:0,otherDatabaseBytes:116922035,liveDbReserve:20000000,warmCursor:true,hobbyEligible:true,quotaVerified:true,writerAuthorized:true};
test("archive exact numeric values and gaps; excludes unclassified instruments",()=>{
 const a=packHour({hour,now:hour+HOUR,rows:[{...row(hour),bars:bars(hour).filter((_,i)=>i!==2)},{...row(hour,"unknown"),market:{exchange:"GATE",native:"BTC_USDT"}}]});
 const result=unpackHour(a.descriptor,a.packed);
 assert.equal(result.length,1);assert.equal(result[0].bars.length,11);assert.equal(result[0].bars[2].open_ms,hour+3*STEP);
 assert.deepEqual(result[0].bars,bars(hour).filter((_,i)=>i!==2));
});
test("invalid hour, future bars, conflicts and corrupted archive fail closed",()=>{
 assert.throws(()=>packHour({hour,now:hour+HOUR-1,rows:[row(hour)]}),/not closed/);
 assert.throws(()=>packHour({hour,now:hour+HOUR,rows:[row(hour+HOUR)]}),/outside hour/);
 assert.throws(()=>packHour({hour,now:hour+HOUR,rows:[{...row(hour),bars:[...bars(hour),{...bars(hour)[0],volume:99}]}]}),/conflicting/);
 const a=pack(hour),bad=Buffer.from(a.packed);bad[bad.length-1]^=1;
 assert.throws(()=>unpackHour(a.descriptor,bad),/digest/);
 assert.throws(()=>unpackHour({...a.descriptor,path:"foreign"},a.packed),/descriptor/);
});
test("40h rolling restoration with partial hour and exact gap behavior",()=>{
 const archives=Array.from({length:40},(_,i)=>pack(hour+i*HOUR));
 const current=hour+40*HOUR,latest=current+STEP;
 const result=restoreHistory({latestOpenMs:latest,archives,currentRows:[{...row(current),bars:bars(current).slice(0,2)}]});
 assert.equal(result[0].bars.length,480);assert.equal(result[0].bars[0].open_ms,latest-479*STEP);
 const gapped=restoreHistory({latestOpenMs:latest,archives:archives.filter((_,i)=>i!==20),currentRows:[{...row(current),bars:bars(current).slice(0,2)}]});
 assert.equal(gapped[0].bars.length,468);
 assert.throws(()=>restoreHistory({latestOpenMs:latest,archives:[archives[0],archives[0]]}),/duplicate/);
});
test("quota refuses unverified, non-Hobby, cold or over-budget operation",()=>{
 const result=projectBudget(quota);assert.equal(result.admitted,true);assert.ok(result.projected.coldBlobTransfer>result.limits.blobTransfer);
 assert.equal(projectBudget({...quota,warmCursor:false}).admitted,false);
 assert.equal(projectBudget({...quota,quotaVerified:false}).admitted,false);
 assert.equal(projectBudget({...quota,hobbyEligible:false}).admitted,false);
 assert.equal(projectBudget({...quota,writerAuthorized:false}).admitted,false);
 assert.equal(projectBudget({...quota,otherBlobAdvanced:500}).admitted,false);
 assert.throws(()=>projectBudget({}),/quota/);
});
test("private archive verifies durable bytes before manifest CAS; no I/O on refusal",async()=>{
 const archive=pack(hour),events=[],budget=projectBudget(quota);
 const blob={private:true,async putIfAbsent(path,packed){events.push("put");this.packed=Buffer.from(packed)},async read(){events.push("read");return this.packed}};
 const manifest={async commitHour({expectedRevision,descriptor}){events.push("cas");return {revision:expectedRevision+1,descriptor}}};
 await assert.rejects(archiveHour({archive,blob,manifest,expectedRevision:2,budget:{admitted:false}}),/admitted/);assert.deepEqual(events,[]);
 await assert.rejects(archiveHour({archive,blob:{...blob,private:false},manifest,expectedRevision:2,budget}),/private/);assert.deepEqual(events,[]);
 assert.equal((await archiveHour({archive,blob,manifest,expectedRevision:2,budget})).revision,3);assert.deepEqual(events,["put","read","cas"]);
 events.length=0;blob.read=async()=>Buffer.alloc(1);
 await assert.rejects(archiveHour({archive,blob,manifest,expectedRevision:3,budget}),/digest/);assert.deepEqual(events,["put"]);
});
