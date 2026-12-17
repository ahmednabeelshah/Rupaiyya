// Offline sizing of the existing GitHub three-stage scanner; not an authorization or runtime.
import {EXCHANGES} from "../src/core.mjs";
import {budgetProjection,SNAPSHOT_MAX,DELTA_MAX,SEGMENT} from "./incremental-checkpoint.mjs";
import {readFileSync} from "node:fs";
import {pathToFileURL} from "node:url";
const whole=(n,label)=>{if(!Number.isSafeInteger(n)||n<0)throw Error("invalid "+label);return n};
const sum=(xs)=>xs.reduce((a,b)=>a+b,0);
export function operatingProjection(report,{days=31,otherUncachedBytes=0}={}){
 whole(days,"days");whole(otherUncachedBytes,"other egress");if(days<1||days>31)throw Error("invalid days");
 if(report?.fixture!==false||report.publish_enabled!==false||!Array.isArray(report.venues)||report.venues.length!==EXCHANGES.length||new Set(report.venues.map(v=>v.ex)).size!==EXCHANGES.length)throw Error("invalid historical report");
 const perVenue=EXCHANGES.map(ex=>{
  const v=report.venues.find(x=>x.ex===ex),m=report.metrics?.[ex];if(!v||!m)throw Error("missing venue");
  const eligible=v.eligible===null?null:whole(v.eligible,"eligible"),targeted=whole(v.targeted,"targeted"),scanned=whole(v.scanned,"scanned"),shortlisted=whole(v.shortlisted,"shortlisted"),reconciled=whole(v.reconciled,"reconciled");
  if((eligible!==null&&targeted>eligible)||scanned>targeted||shortlisted>scanned||reconciled>shortlisted)throw Error("invalid coverage counts");
  return {exchange:ex,blocked:v.blocked===true,eligible,targeted,scanned,shortlisted,reconciled,stage1:whole(m.stage1_requests,"stage1"),directional:whole(m.stage2_requests,"directional"),quote:whole(m.quote_requests,"quote")};
 });
 const n=k=>sum(perVenue.map(v=>v[k]??0)),cycles=days*288;
 const wall=[report.acquisition_resources,report.strategy_resources,report.resources].map(x=>{if(!Number.isFinite(x?.wall_ms)||x.wall_ms<0)throw Error("invalid wall time");return x.wall_ms});
 const warm=budgetProjection();const snapshots=Math.ceil(cycles/SEGMENT),deltas=cycles-snapshots;
 const warmPacked=snapshots*SNAPSHOT_MAX+deltas*DELTA_MAX+4*warm.retained_bytes;
 // Fresh hosted runners have no warm cursor guarantee. Account for each possible
 // segment prefix at frame-size caps, not an asserted actual traffic measurement.
 let coldPacked=0;
 for(let i=0;i<cycles;i++)coldPacked+=SNAPSHOT_MAX+(i%SEGMENT)*DELTA_MAX;
 const warmWire=Math.ceil(warmPacked*1.65),coldWire=Math.ceil(coldPacked*1.65);
 const limit=warm.free_uncached_bytes;
 return {mode:"offline_historical_projection",observed_bar:report.bar,days,perVenue,coverage:{targeted:n("targeted"),scanned:n("scanned"),shortlisted:n("shortlisted"),reconciled:n("reconciled"),blocked:perVenue.filter(v=>v.blocked).map(v=>v.exchange)},
 requests:{stage1_per_cycle:n("stage1"),directional_per_cycle:n("directional"),quote_per_cycle:n("quote"),stage1_per_day:n("stage1")*288,directional_and_quote_per_day:(n("directional")+n("quote"))*288,total_per_day:(n("stage1")+n("directional")+n("quote"))*288,minimum_full_rest_per_day:n("targeted")*288},
 runtime:{measured_stage_wall_ms:wall,projected_runner_minutes_per_day_excluding_setup:sum(wall)*288/60000,projected_runner_minutes_per_period_excluding_setup:sum(wall)*cycles/60000},
 checkpoint:{warm_wire_cap_projection:warmWire,cold_per_run_wire_cap_projection:coldWire,other_uncached_bytes:otherUncachedBytes,shared_uncached_limit:limit,warm_scenario_fits:warmWire+otherUncachedBytes<=limit,cold_scenario_fits:coldWire+otherUncachedBytes<=limit,shared_usage_verified:false,warm_cursor_guaranteed:false},
 release:{status:"HOLD",publish_enabled:false,recurring_enabled:false,reasons:["provider_permission_unconfirmed","full_inventory_and_direction_incomplete","fresh_runner_egress_unverified","shared_free_capacity_unverified","no_production_authorization"]}};
}
if(process.argv[1]&&import.meta.url===pathToFileURL(process.argv[1]).href){
 const input=JSON.parse(readFileSync(new URL("../evidence/distributed-live-49214198486.json",import.meta.url),"utf8"));
 console.log("GITHUB_OPERATING_PREFLIGHT "+JSON.stringify({source_run:input.run_id,...operatingProjection(input.report)}));
}
