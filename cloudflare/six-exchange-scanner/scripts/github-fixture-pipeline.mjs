// Offline integration of existing acquisition, strategy, directional verification and journal.
// Deliberately fixture-only: no runtime credentials, dispatch, network or production publication.
import {createHash} from "node:crypto";
import {acquire,processStrategies,verify} from "./distributed-cycle.mjs";
import {appendCheckpoint,syncCheckpoint,STEP} from "./incremental-checkpoint.mjs";
const digest=x=>createHash("sha256").update(JSON.stringify(x)).digest("hex");
export async function fixtureCheckpointCycle(ctx,store,local=null){
 if(ctx?.fixture!==true)throw Error("fixture-only pipeline");
 const restored=await syncCheckpoint(store,"fixture",local);
 if(restored){
  const prior=JSON.parse(restored.raw.toString("utf8")).payload;
  if(prior.bar+STEP!==ctx.bar)throw Error("checkpoint interval gap or replay");
 }
 const snapshot=await acquire(ctx);
 const processed=processStrategies(snapshot);
 const report=await verify(processed);
 if(!report.complete||report.publish_enabled!==false)throw Error("fixture pipeline incomplete");
 const payload={version:1,fixture:true,bar:ctx.bar,rows:snapshot.venues.flatMap(v=>v.rows.map(({market,bars})=>({market,bars})))};
 const raw=Buffer.from(JSON.stringify({digest:digest(payload),payload}));
 const state=await appendCheckpoint(store,"fixture",restored,raw);
 const independentlyRecovered=await syncCheckpoint(store,"fixture",null);
 if(independentlyRecovered?.revision!==state.revision||!independentlyRecovered.raw.equals(raw))throw Error("independent checkpoint recovery mismatch");
 return {state,report,restored_revision:restored?.revision??0,independent_recovery:true};
}
