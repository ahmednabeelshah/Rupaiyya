// Historical price-change proxy, not a live bulk-ticker or trading backtest.
import {EXCHANGES,STEP_MS,DEFAULT_PARAMS,prefilterCandidate} from "../src/core.mjs";
import {createHash} from "node:crypto";
import {postgresJournal} from "./postgres-journal.mjs";
import {applyFrame} from "./incremental-checkpoint.mjs";
import {selectRepresentatives} from "./universe-ab.mjs";
const key=m=>m.exchange+":"+m.native,group=m=>m.base+":"+m.quote;
const assert=(x,m)=>{if(!x)throw Error(m)};
const CAP=160000,CYCLES=288,RESERVE=100,BULK=6;
export const budgets=Object.freeze([100,200,300,400]);
assert((Math.max(...budgets)+RESERVE+BULK)*CYCLES<=CAP,"budget");
function valid(r,bar){return r&&Array.isArray(r.bars)&&r.bars.length===24&&r.bars.every((b,i)=>b.open_ms===bar-(23-i)*STEP_MS&&Number.isFinite(b.close)&&b.close>0)}
function movement(r){const b=r.bars;return Math.abs(Math.log(b.at(-1).close/b.at(-2).close))}
function pairs(rows,bar){const p=new Set();let shortlisted=0;
 for(const r of rows){if(!valid(r,bar))continue;const c=prefilterCandidate(r.market,r.bars,DEFAULT_PARAMS,bar+STEP_MS+1);if(c){shortlisted++;for(const side of c.sides)p.add(group(r.market)+":"+side)}}
 return {pairs:p,shortlisted};
}
export function compareHybrid(prior,current){
 assert(prior.bar+STEP_MS===current.bar,"nonconsecutive");
 const markets=prior.rows.map(r=>r.market),plan=selectRepresentatives(markets);
 const original=new Map(prior.rows.map(r=>[key(r.market),r]));
 const present=new Map(current.rows.map(r=>[key(r.market),r]));
 assert(original.size===prior.rows.length&&present.size===current.rows.length,"duplicate listing");
 const common=markets.map(m=>present.get(key(m))).filter(r=>valid(r,current.bar)&&group(r.market)===group(original.get(key(r.market)).market));
 const baseline=pairs(common,current.bar);
 const best=new Map(),byGroup=new Map(),rep=new Map(plan.selected.map(m=>[group(m),m]));
 for(const r of common){
  const g=group(r.market),v=movement(r);
  if(!byGroup.has(g))byGroup.set(g,[]);
  byGroup.get(g).push({row:r,v});
  const prev=best.get(g);
  if(!prev||v>prev.v||(v===prev.v&&key(r.market)<key(prev.row.market)))best.set(g,{row:r,v});
 }
 const rank=[...best].sort((a,b)=>b[1].v-a[1].v||a[0].localeCompare(b[0]));
 const arms=budgets.map(n=>{
  // Only closed-price changes rank the groups; no current volume, high/low,
  // strategy outcome or directional data may influence the pre-screen.
  const targets=rank.slice(0,n).map(([g])=>g);
  const primary=targets.map(g=>present.get(key(rep.get(g)))).filter(r=>valid(r,current.bar));
  const dynamic=targets.map(g=>best.get(g).row);
  const primaryPairs=pairs(primary,current.bar),dynamicPairs=pairs(dynamic,current.bar);
  const overlap=p=>[...p].filter(x=>baseline.pairs.has(x)).length;
  const primaryRecall=overlap(primaryPairs.pairs),dynamicRecall=overlap(dynamicPairs.pairs);
  const requests=(n+BULK+RESERVE)*CYCLES;
  return {cap_per_cycle:n,selected_groups:targets.length,primary_available:primary.length,primary_prefilter_pairs:primaryRecall,primary_recall_pct:baseline.pairs.size?100*primaryRecall/baseline.pairs.size:null,dynamic_prefilter_pairs:dynamicRecall,dynamic_recall_pct:baseline.pairs.size?100*dynamicRecall/baseline.pairs.size:null,planned_requests_per_day:requests,margin_to_cap:CAP-requests,bulk_and_verification_reserve_per_cycle:BULK+RESERVE};
 });
 return {scope:"historical close-to-close movement proxy; no actual ticker snapshots",prior_bar:prior.bar,bar:current.bar,baseline_listings:markets.length,observed_common_listings:common.length,unique_groups:plan.groups,rankable_groups:rank.length,binance_inventory_present:plan.binance_inventory_present,baseline_prefilter_pairs:baseline.pairs.size,baseline_shortlisted:baseline.shortlisted,arms,assumptions:"one candle request per selected coin, six bulk ticker requests and 100 combined verification/discovery/refresh calls per cycle; actual cold gaps, paging, request weights, cache and runtime unverified",confirmed_signal_recall:null,publish_enabled:false};
}
async function main(){
 assert(process.env.GITHUB_ACTIONS==="true"&&process.env.GITHUB_RUN_ATTEMPT==="1","bounded protected replay only");
 const frames=await postgresJournal({mode:"live",access:"read",generation:2}).read("live",0);
 assert(frames.length===2&&frames[0].revision===1&&frames[1].revision===2&&frames[0].kind==="snapshot"&&frames[1].kind==="delta","unexpected historical frames");
 const first=applyFrame(frames[0]),second=applyFrame(frames[1],first);
 const digest=x=>createHash("sha256").update(x).digest("hex");
 assert(digest(first)==="8b1fdce42737198debb80a61999294f161ff2714d0a6b312c2474dcf383cfe47"&&digest(second)==="884bfbfb82c28c4a8057b52d55e1f8d93ec3f69a1a1f0c92b724bfc956e28b3e","historical digest mismatch");
 const a=JSON.parse(first.toString("utf8")).payload,b=JSON.parse(second.toString("utf8")).payload;
 assert(!a.fixture&&!b.fixture&&a.rows.length===4133&&b.rows.length===4124,"unexpected inventory");
 console.log("HYBRID_PROXY_REPORT "+JSON.stringify({...compareHybrid(a,b),packed_read_bytes:frames.reduce((n,f)=>n+f.packed.length,0)}));
}
if(process.argv[1]&&import.meta.url===new URL("file://"+process.argv[1]).href)try{await main()}catch{console.error("HYBRID_PROXY_REFUSED");process.exitCode=1}
