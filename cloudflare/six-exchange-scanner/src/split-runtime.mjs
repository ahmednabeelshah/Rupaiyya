// Cross-runtime shadow prototype. Supabase venue lanes own full candle windows;
// Cloudflare consumes compact receipts, never full windows or credentials.
// A deployment must supply an authenticated, durable single-writer lease and
// private checkpoint adapter. This module does not grant capacity or deploy anything.
import {EXCHANGES,STEP_MS,DEFAULT_PARAMS,validateParams,filterPausedMarkets,prefilterCandidate,confirmDirectionalCandidate,rankAndDeduplicate} from "./core.mjs";
import {VENUE_LIMITS,mapPool,mergeRollingCandles} from "./venues.mjs";
export const RECEIPT_MAX=32768;
const QUOTE_MAX=1024,ACQUIRE_MAX=4800,VERIFY_MAX=600;
const assert=(ok,msg)=>{if(!ok)throw Error(msg)};
const integer=n=>Number.isSafeInteger(n)&&n>=0;
const size=x=>new TextEncoder().encode(JSON.stringify(x)).byteLength;
const key=m=>m.exchange+":"+m.native;
const active=(ctx,clock)=>ctx.fixture||clock()<ctx.deadline;
function context(ctx){assert(integer(ctx.now)&&ctx.bar===Math.floor(ctx.now/STEP_MS)*STEP_MS-STEP_MS&&ctx.deadline===ctx.bar+2*STEP_MS&&typeof ctx.fixture==="boolean","invalid bucket");}
function windowValid(bars,bar){return Array.isArray(bars)&&bars.length===24&&bars.every((b,i)=>b.open_ms===bar-(23-i)*STEP_MS)&&!!mergeRollingCandles([],bars,bar);}
export function planSplit(ctx,inventory,{blocked=[],days=31}={}){
 context(ctx);assert(integer(days)&&days>=1&&days<=31,"invalid days");
 assert(inventory&&Object.keys(inventory).length===EXCHANGES.length&&EXCHANGES.every(x=>Object.hasOwn(inventory,x)),"incomplete inventory");
 const denied=new Set(blocked);assert([...denied].every(x=>EXCHANGES.includes(x)),"invalid blocked venue");
 if(!ctx.fixture)denied.add("BINANCE"); // prior access refusal: never move it to another provider.
 const count=EXCHANGES.filter(x=>!denied.has(x)).length;assert(count>0,"no eligible venue");
 const lanes=EXCHANGES.map(exchange=>{
  const expected=inventory[exchange];
  if(denied.has(exchange))return {exchange,owner:"blocked",expected:null,acquire:0,verify:0};
  assert(integer(expected)&&expected>0,"unverified inventory");
  return {exchange,owner:"supabase",expected,acquire:expected+1,verify:Math.floor((VERIFY_MAX-1)/count)};
 });
 assert(lanes.reduce((s,x)=>s+x.acquire,0)<=ACQUIRE_MAX,"acquisition cap exceeded; no partial universe");
 const cycles=days*288;
 return {ctx,lanes,coordinator:"cloudflare",publish_enabled:false,release:"HOLD",projection:{
  cycles,edge_invocations:(count+1)*cycles,receipt_and_quote_bytes:(count*RECEIPT_MAX+QUOTE_MAX)*cycles,
  checkpoint_and_shared_usage_included:false,capacity_verified:false
 }};
}
export async function runSplitVenue(plan,exchange,client,{params=DEFAULT_PARAMS,paused=[],clock=Date.now}={}){
 const {ctx}=plan;context(ctx);params=validateParams(params);
 const lane=plan.lanes.find(x=>x.exchange===exchange);assert(lane,"unknown lane");
 const receipt={exchange,owner:lane.owner,bar:ctx.bar,eligible:null,paused:0,targeted:0,scanned:0,shortlisted:0,reconciled:0,blocked:false,reason:null,confirmed:[],publish_enabled:false};
 const windows=[];
 if(lane.owner==="blocked"){receipt.blocked=true;receipt.reason="prior_access_refusal";return {receipt,windows};}
 assert(lane.owner==="supabase"&&integer(lane.acquire)&&lane.acquire===lane.expected+1&&integer(lane.verify)&&lane.verify<=VERIFY_MAX-1,"invalid lane");
 if(!active(ctx,clock)){receipt.reason="deadline";return {receipt,windows};}
 client.beginBatch(lane.acquire);
 let inventory;
 try{inventory=await client.discover(exchange,ctx.now);}catch{receipt.blocked=client.isVenueBlocked(exchange);receipt.reason="discovery_failed";return {receipt,windows};}
 assert(Array.isArray(inventory)&&inventory.every(m=>m.exchange===exchange)&&new Set(inventory.map(key)).size===inventory.length,"invalid market inventory");
 receipt.eligible=inventory.length;
 const filtered=filterPausedMarkets(inventory,paused);
 receipt.paused=filtered.paused;receipt.targeted=filtered.active.length;
 if(inventory.length!==lane.expected){receipt.reason="inventory_changed";return {receipt,windows};}
 const prelim=[];
 const rows=await mapPool(filtered.active,VENUE_LIMITS[exchange].concurrency,async market=>{
  if(!active(ctx,clock)||client.isVenueBlocked(exchange))return null;
  try{const bars=await client.readCandles(market,ctx.now);return windowValid(bars,ctx.bar)?{market,bars}:null;}catch{return null;}
 });
 for(const row of rows){if(!row)continue;windows.push(row);receipt.scanned++;const p=prefilterCandidate(row.market,row.bars,params,ctx.now);if(p)prelim.push(p);}
 receipt.shortlisted=prelim.length;
 // Do not transfer or verify partial coverage as if the whole venue were scanned.
 receipt.blocked=client.isVenueBlocked(exchange);
 if(receipt.blocked||receipt.scanned!==receipt.targeted||!active(ctx,clock)){receipt.reason=receipt.blocked?"venue_blocked":"incomplete_acquisition";return {receipt,windows};}
 client.beginBatch(lane.verify);
 const directional=await mapPool(prelim,VENUE_LIMITS[exchange].dirConcurrency,async p=>{
  if(!active(ctx,clock)||client.isVenueBlocked(exchange))return null;
  try{const d=await client.readDirectional(p.market,ctx.bar);if(!d||d.open_ms!==ctx.bar||!Number.isFinite(d.buy_volume)||!Number.isFinite(d.sell_volume)||d.buy_volume<0||d.sell_volume<0||Math.abs(d.buy_volume+d.sell_volume-p.volume)>p.volume*1e-9)return null;
   return {candidate:confirmDirectionalCandidate(p,d,params)};
  }catch{return null;}
 });
 for(const d of directional){if(!d)continue;receipt.reconciled++;if(d.candidate)receipt.confirmed.push(d.candidate);}
 receipt.blocked=client.isVenueBlocked(exchange);
 if(receipt.blocked||receipt.reconciled!==receipt.shortlisted||!active(ctx,clock))receipt.reason=receipt.blocked?"venue_blocked":"incomplete_direction";
 if(size(receipt)>RECEIPT_MAX){receipt.confirmed=[];receipt.reason="receipt_budget_exceeded";}
 assert(size(receipt)<=RECEIPT_MAX,"receipt exceeds hard cap");
 return {receipt,windows}; // windows stay with the venue's PRIVATE checkpoint adapter.
}
export function assembleSplitReceipts(plan,receipts,clock=Date.now){
 context(plan.ctx);assert(Array.isArray(receipts)&&receipts.length===EXCHANGES.length&&new Set(receipts.map(x=>x.exchange)).size===EXCHANGES.length,"missing or duplicate venue receipt");
 let complete=active(plan.ctx,clock);const candidates=[],seen=new Set();
 for(const lane of plan.lanes){
  const r=receipts.find(x=>x.exchange===lane.exchange);
  assert(r&&r.owner===lane.owner&&r.bar===plan.ctx.bar&&r.publish_enabled===false&&size(r)<=RECEIPT_MAX&&Array.isArray(r.confirmed),"invalid receipt identity");
  assert([r.paused,r.targeted,r.scanned,r.shortlisted,r.reconciled].every(integer)&&r.scanned<=r.targeted&&r.shortlisted<=r.scanned&&r.reconciled<=r.shortlisted&&r.confirmed.length<=r.reconciled,"invalid receipt counts");
  if(lane.owner==="blocked"){assert(r.blocked===true&&r.confirmed.length===0,"blocked venue receipt invalid");complete=false;continue;}
  if(r.eligible!==lane.expected||r.targeted!==r.eligible-r.paused||r.scanned!==r.targeted||r.reconciled!==r.shortlisted||r.blocked||r.reason)complete=false;
  for(const c of r.confirmed){
   assert(c.market?.exchange===lane.exchange&&typeof c.market.native==="string"&&typeof c.market.base==="string"&&c.bar_open_ms===plan.ctx.bar&&["LONG","SHORT"].includes(c.side)&&Number.isFinite(c.score)&&c.score>=0&&Number.isFinite(c.close)&&c.close>0&&!seen.has(key(c.market)),"invalid candidate receipt");
   seen.add(key(c.market));candidates.push(c);
  }
 }
 const ranked=rankAndDeduplicate(candidates);
 return {bar:plan.ctx.bar,complete,ranked:ranked.length,diagnostic_top:ranked[0]??null,quote_request:complete&&ranked.length?{owner:"supabase",market:ranked[0].market,bar:plan.ctx.bar}:null,publish_enabled:false,release:"HOLD"};
}
