// Research-only replay. Never fetch exchange data, write checkpoints, or publish.
import {EXCHANGES,STEP_MS,DEFAULT_PARAMS,prefilterCandidate,confirmDirectionalCandidate,rankAndDeduplicate} from "../src/core.mjs";
import {createHash} from "node:crypto";
import {postgresJournal} from "./postgres-journal.mjs";
import {applyFrame} from "./incremental-checkpoint.mjs";
const order=new Map(EXCHANGES.map((e,i)=>[e,i]));
const assert=(v,m)=>{if(!v)throw Error(m)};
const key=m=>m.exchange+":"+m.native;
const group=m=>m.base+":"+m.quote;
const rank=(a,b)=>order.get(a.exchange)-order.get(b.exchange)||a.native.localeCompare(b.native);
const sort=(a,b)=>group(a).localeCompare(group(b))||rank(a,b);
const day=288,cap=160000;
export function selectRepresentatives(markets){
 const seen=new Set(),groups=new Map();
 for(const m of markets){
  assert(order.has(m.exchange)&&typeof m.native==="string"&&m.native.length>0&&typeof m.base==="string"&&m.base.length>0&&m.quote==="USDT","invalid market identity");
  assert(!seen.has(key(m)),"duplicate listing");seen.add(key(m));
  const g=group(m);if(!groups.has(g))groups.set(g,[]);groups.get(g).push(m);
 }
 const selected=[...groups.values()].map(ms=>ms.sort(rank)[0]).sort(sort);
 return {selected,groups:groups.size,duplicate_listings:markets.length-selected.length,binance_selected:selected.filter(m=>m.exchange==="BINANCE").length,other_selected:selected.filter(m=>m.exchange!=="BINANCE").length,binance_inventory_present:markets.some(m=>m.exchange==="BINANCE")};
}
function score(markets,rows,bar){
 let missing=0,shortlisted=0,directionalKnown=0;const pairs=new Set(),confirmed=[];
 const index=new Map(rows.map(r=>[key(r.market),r]));
 assert(index.size===rows.length,"duplicate cached listing");
 for(const m of markets){
  const row=index.get(key(m));
  if(!row||group(m)!==group(row.market)||!Array.isArray(row.bars)||row.bars.length!==24||row.bars.at(-1)?.open_ms!==bar){missing++;continue}
  const p=prefilterCandidate(row.market,row.bars,DEFAULT_PARAMS,bar+STEP_MS+1);
  if(!p)continue;shortlisted++;
  for(const side of p.sides)pairs.add(group(m)+":"+side);
  const d=row.bars.at(-1);
  if(Number.isFinite(d.buy_volume)&&Number.isFinite(d.sell_volume)&&d.buy_volume>=0&&d.sell_volume>=0&&Math.abs(d.buy_volume+d.sell_volume-p.volume)<=p.volume*1e-9){
   directionalKnown++;const c=confirmDirectionalCandidate(p,d,DEFAULT_PARAMS);if(c)confirmed.push(c);
  }
 }
 return {targeted:markets.length,scanned:markets.length-missing,missing,shortlisted,pairs,directionalKnown,confirmed:rankAndDeduplicate(confirmed).length,minimum_candle_requests_per_day:markets.length*day};
}
export function compare(prior,current){
 assert(prior.bar+STEP_MS===current.bar,"nonconsecutive replay");
 assert(Array.isArray(prior.rows)&&Array.isArray(current.rows),"invalid rows");
 const universe=prior.rows.map(r=>r.market),plan=selectRepresentatives(universe);
 const a=score(plan.selected,current.rows,current.bar),b=score(universe,current.rows,current.bar);
 const shared=[...a.pairs].filter(p=>b.pairs.has(p)).length;
 const {pairs:ap,...as}=a,{pairs:bp,...bs}=b;
 return {bar:current.bar,prior_bar:prior.bar,scope:"observed-prior-cache-only",identity:"exact normalized base+USDT; ticker equivalence not independently verified",listing_count:universe.length,unique_base_groups:plan.groups,duplicates_removed:plan.duplicate_listings,binance_inventory_present:plan.binance_inventory_present,binance_selected:plan.binance_selected,other_selected:plan.other_selected,binance_only:{observed:universe.filter(m=>m.exchange==="BINANCE").length,reference_502_min_requests_per_day:502*day},baseline:bs,representative:as,candle_request_reduction_pct:universe.length?100*(1-plan.selected.length/universe.length):0,baseline_prefilter_pairs:bp.size,representative_prefilter_pairs:ap.size,shared_prefilter_pairs:shared,missed_prefilter_pairs:bp.size-shared,prefilter_recall_pct:bp.size?100*shared/bp.size:null,request_cap:cap,representative_over_minimum_cap:as.minimum_candle_requests_per_day>cap,directional_data_complete:a.directionalKnown===a.shortlisted&&b.directionalKnown===b.shortlisted,publish_enabled:false};
}
async function main(){
 assert(process.env.GITHUB_ACTIONS==="true"&&process.env.GITHUB_RUN_ATTEMPT==="1","bounded protected replay only");
 const store=postgresJournal({mode:"live",access:"read",generation:2});
 const frames=await store.read("live",0);
 assert(frames.length===2&&frames[0].revision===1&&frames[1].revision===2&&frames[0].kind==="snapshot"&&frames[1].kind==="delta","unexpected historical frames");
 const first=applyFrame(frames[0]),second=applyFrame(frames[1],first);
 const digest=raw=>createHash("sha256").update(raw).digest("hex");
 assert(digest(first)==="8b1fdce42737198debb80a61999294f161ff2714d0a6b312c2474dcf383cfe47"&&digest(second)==="884bfbfb82c28c4a8057b52d55e1f8d93ec3f69a1a1f0c92b724bfc956e28b3e","historical digest mismatch");
 const prior=JSON.parse(first.toString("utf8")).payload,current=JSON.parse(second.toString("utf8")).payload;
 assert(!prior.fixture&&!current.fixture&&prior.rows.length===4133&&current.rows.length===4124,"unexpected historical inventory");
 console.log("UNIVERSE_AB_REPORT "+JSON.stringify({...compare(prior,current),packed_read_bytes:frames.reduce((n,f)=>n+f.packed.length,0),binance_only_live_test:"not_exercised_prior_access_refusal",comparison_limit:"cached successful windows; missing listing inventory and fresh directional checks not replayed"}));
}
if(process.argv[1]&&import.meta.url===new URL("file://"+process.argv[1]).href)try{await main()}catch{console.error("UNIVERSE_AB_REFUSED");process.exitCode=1}
