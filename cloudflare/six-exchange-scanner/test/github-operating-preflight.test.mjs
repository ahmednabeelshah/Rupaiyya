import test from "node:test";
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {operatingProjection} from "../scripts/github-operating-preflight.mjs";
import {fixtureCheckpointCycle} from "../scripts/github-fixture-pipeline.mjs";
import {STEP} from "../scripts/incremental-checkpoint.mjs";
const evidence=JSON.parse(readFileSync(new URL("../evidence/distributed-live-49214198486.json",import.meta.url),"utf8"));
test("historical baseline distinguishes full acquisition, shortlist, observed request costs and unknown Binance",()=>{
 const p=operatingProjection(evidence.report);
 assert.equal(p.coverage.targeted,4282);assert.equal(p.coverage.scanned,4136);assert.equal(p.coverage.shortlisted,59);assert.equal(p.coverage.reconciled,55);
 assert.deepEqual(p.coverage.blocked,["BINANCE"]);assert.equal(p.requests.minimum_full_rest_per_day,1233216);
 assert.equal(p.requests.stage1_per_cycle,4287);assert.equal(p.requests.directional_per_cycle,63);assert.equal(p.requests.quote_per_cycle,1);
 assert.equal(p.requests.total_per_day,1253088);assert.equal(p.release.status,"HOLD");assert.equal(p.release.publish_enabled,false);
});
test("warm checkpoint budget is not a fresh-runner egress guarantee",()=>{
 const p=operatingProjection(evidence.report);assert.equal(p.checkpoint.warm_scenario_fits,true);assert.equal(p.checkpoint.cold_scenario_fits,false);
 assert.equal(p.checkpoint.shared_usage_verified,false);assert.equal(p.checkpoint.warm_cursor_guaranteed,false);
 assert.equal(operatingProjection(evidence.report,{otherUncachedBytes:3e9}).checkpoint.warm_scenario_fits,false);
});
test("reject fabricated or invalid coverage and missing venue metrics",()=>{
 const r=structuredClone(evidence.report);r.venues[1].scanned=r.venues[1].targeted+1;assert.throws(()=>operatingProjection(r),/invalid coverage/);
 const t=structuredClone(evidence.report);delete t.metrics.OKX;assert.throws(()=>operatingProjection(t),/missing venue/);
 assert.throws(()=>operatingProjection({...evidence.report,fixture:true}),/historical report/);
});
test("all three stages with actual compressed journal and independent recovery, warm/cold/replay",async()=>{
 let frames=[],revision=0;
 const store={async read(mode,since){return frames.filter(f=>f.mode===mode&&f.revision>since)},async append(f){if(f.revision!==revision+1)return null;revision++;if(f.kind==="snapshot")frames=[];frames.push(f);return revision}};
 const bar=1797248700000,ctx=i=>({fixture:true,bar:bar+i*STEP,now:bar+(i+1)*STEP,deadline:bar+(i+2)*STEP,paused:[]});
 const a=await fixtureCheckpointCycle(ctx(0),store);assert.equal(a.report.complete,true);assert.equal(a.state.revision,1);assert.equal(a.independent_recovery,true);
 const b=await fixtureCheckpointCycle(ctx(1),store,a.state);assert.equal(b.restored_revision,1);assert.equal(b.state.kind,"delta");assert.equal(b.state.revision,2);
 const c=await fixtureCheckpointCycle(ctx(2),store);assert.equal(c.restored_revision,2);assert.equal(c.report.publish_enabled,false);assert.equal(c.state.revision,3);
 await assert.rejects(()=>fixtureCheckpointCycle(ctx(2),store),/gap or replay/);
 await assert.rejects(()=>fixtureCheckpointCycle(ctx(4),store),/gap or replay/);
 await assert.rejects(()=>fixtureCheckpointCycle({...ctx(3),fixture:false},store),/fixture-only/);
 assert.equal(revision,3);
});
