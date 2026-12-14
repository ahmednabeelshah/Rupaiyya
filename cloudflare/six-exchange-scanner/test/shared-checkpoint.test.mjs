import test from "node:test";
import assert from "node:assert/strict";
import {createHash} from "node:crypto";
import {createPostgresCheckpointStore,withSharedCycleCache} from "../scripts/shared-checkpoint.mjs";
import {acquire,processStrategies,verify} from "../scripts/distributed-cycle.mjs";
const STEP=300000,NOW=1797220200000;
function context(offset=0){const now=NOW+offset;return {now,bar:now-STEP,deadline:now+STEP,fixture:true,paused:[]};}
function fakeDatabase(){
 const data=new Map();
 const query=async(sql,p)=>{
  if(sql.startsWith("select revision"))return {rows:data.has(p[0])?[data.get(p[0])]:[]};
  const [mode,expected,bar,payload,digest]=p,old=data.get(mode);
  if((old?.revision??0)!==expected||(old&&old.bar>=bar))return {rows:[{revision:null}]};
  assert.equal(digest,createHash("sha256").update(payload).digest("hex"));
  const revision=expected+1;data.set(mode,{revision,bar,payload,digest});return {rows:[{revision}]};
 };return {query,data};
}
const runner=ctx=>async client=>{const snapshot=await acquire(ctx,client);return {snapshot,report:await verify(processStrategies(snapshot),client)};};
test("separate adapters resume compressed checkpoint and reject replay",async()=>{
 const db=fakeDatabase(),a=context(),b=context(STEP);
 const first=await withSharedCycleCache(a,createPostgresCheckpointStore(db.query),runner(a));
 assert.equal(first.cache.saved,18);assert.equal(first.shared_checkpoint.revision,1);
 assert.ok(first.shared_checkpoint.write_bytes<first.cache.bytes);
 const second=await withSharedCycleCache(b,createPostgresCheckpointStore(db.query),runner(b));
 assert.equal(second.cache.restored,18);assert.equal(second.shared_checkpoint.revision,2);
 assert.equal(second.report.publish_enabled,false);
 await assert.rejects(withSharedCycleCache(b,createPostgresCheckpointStore(db.query),runner(b)),/replay/);
 assert.equal(await createPostgresCheckpointStore(db.query).load("live"),null);
});
test("stale database revision cannot overwrite a newer checkpoint",async()=>{
 const db=fakeDatabase(),a=context(),b=context(STEP),store=createPostgresCheckpointStore(db.query);
 await withSharedCycleCache(a,store,runner(a));
 const old=await store.load("fixture");
 await withSharedCycleCache(b,store,runner(b));
 const newer=await store.load("fixture");
 await assert.rejects(store.save("fixture",old.revision,newer.bar,newer.raw),/revision conflict/);
 assert.equal((await store.load("fixture")).revision,2);
 await assert.rejects(store.save("live",0,newer.bar,newer.raw),/metadata or digest mismatch/);
});
test("corrupt database payload and unauthorized live mode fail closed",async()=>{
 const db=fakeDatabase(),a=context(),store=createPostgresCheckpointStore(db.query);
 await withSharedCycleCache(a,store,runner(a));
 db.data.get("fixture").payload[0]^=1;
 await assert.rejects(store.load("fixture"),/invalid packed checkpoint/);
 await assert.rejects(withSharedCycleCache({...a,fixture:false},store,()=>{throw Error("must not run")}),/not authorized/);
});
