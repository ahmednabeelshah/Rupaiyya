// Fixed, tiny, network-free smoke test. No live input, credentials or writes.
import {EXCHANGES,STEP_MS} from "./core.mjs";
import {planSplit,runSplitVenue,assembleSplitReceipts} from "./split-runtime.mjs";
const now=1700000100000,bar=Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
export const ctx={now,bar,deadline:bar+2*STEP_MS,fixture:true};
const inventory=Object.fromEntries(EXCHANGES.map(x=>[x,1]));
export const plan=planSplit(ctx,inventory);
const market=exchange=>({exchange,native:"TESTUSDT",base:"TEST",symbol:"TESTUSDT",quote:"USDT"});
const bars=Array.from({length:24},(_,i)=>({open_ms:bar-(23-i)*STEP_MS,open:100+i,high:101.5+i,low:99.5+i,close:101+i,volume:i===23?400:100}));
const client=exchange=>({beginBatch(){},isVenueBlocked(){return false},async discover(){return [market(exchange)]},async readCandles(){return bars},async readDirectional(){return {open_ms:bar,buy_volume:300,sell_volume:100}}});
export async function fixtureLane(exchange){const r=await runSplitVenue(plan,exchange,client(exchange));return r.receipt}
export async function fixtureReport(){const receipts=await Promise.all(EXCHANGES.map(fixtureLane));const result=assembleSplitReceipts(plan,receipts);if(!result.complete||result.ranked!==1||receipts.some(r=>r.scanned!==1||r.reconciled!==1))throw Error("fixture failed");return {fixture:true,passed:true,venues:receipts.length,scanned:receipts.reduce((n,r)=>n+r.scanned,0),ranked:result.ranked,publish_enabled:false,live_enabled:false};}
