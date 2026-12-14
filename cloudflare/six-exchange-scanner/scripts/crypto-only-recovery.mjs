// One bounded read-only retry of the exact prior missing listings, no Binance refusal retry.
// No DB write, publication, recurring job or altered strategy window.
import {createHybridVenueClient,mapPool,VENUE_LIMITS} from "../src/venues.mjs";
import {discoverMarkets,STEP_MS} from "../src/core.mjs";
import {classifyInventory} from "../src/crypto-scope.mjs";
import {readFileSync} from "node:fs";
const source=JSON.parse(readFileSync(new URL("../evidence/missing-markets-49295506721.json",import.meta.url),"utf8"));
const endpoints={KUCOIN:"https://api-futures.kucoin.com/api/v1/contracts/active",MEXC:"https://contract.mexc.com/api/v1/contract/detail",OKX:"https://www.okx.com/api/v5/public/instruments?instType=SWAP"};
const now=Date.now(),bar=Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
const c=createHybridVenueClient({maxAttempts:1,deadlineMs:Math.min(now+90000,bar+2*STEP_MS)});
c.beginBatch(153);
const venues=await Promise.all(Object.entries(endpoints).map(async([ex,url])=>{
 const targets=source.missing[ex];let classified;
 try{const raw=await c.requestJson(ex,url,{stage:1});classified=classifyInventory(ex,discoverMarkets(ex,raw,now),raw)}
 catch{return {ex,targets:targets.length,inventory_unavailable:true,results:targets.map(native=>({native,status:"inventory_unavailable"}))}}
 const index=new Map(classified.map(x=>[x.market.native,x]));
 const results=await mapPool(targets,VENUE_LIMITS[ex].concurrency,async native=>{
  const entry=index.get(native);
  if(!entry)return {native,status:"not_eligible"};
  if(entry.asset_class!=="crypto")return {native,status:entry.asset_class==="noncrypto"?"excluded_noncrypto":"classification_unknown"};
  try{const bars=await c.readCandles(entry.market,now);return {native,status:bars?.length===24&&bars.at(-1).open_ms===bar?"recovered":"window_unavailable"}}
  catch{return {native,status:c.isVenueBlocked(ex)?"venue_refused":"window_unavailable"}}
 });
 return {ex,targets:targets.length,inventory_classes:Object.fromEntries(["crypto","noncrypto","unknown"].map(k=>[k,classified.filter(v=>v.asset_class===k).length])),results};
}));
console.log("CRYPTO_RECOVERY_REPORT "+JSON.stringify({source_run:source.run_id,bar,venues,binance:"prior_451_refusal_not_retried",requests:153-c.requestsRemaining(),publish_enabled:false,database_written:false}));
