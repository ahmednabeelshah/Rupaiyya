import {candleSubscriptions} from "./candle-streams.mjs";
export const STEP=300000, BARS_DAY=288, FRAMES_DAY=150000, HTTP_DAY=160000, ACTIVE_DAY=7200;
export const LIMITS=Object.freeze({OKX:2,GATE:2,KUCOIN:2,BITGET:1,MEXC:1});
export const ANCHORS=Object.freeze({OKX:Object.freeze(["ETH-USDT-SWAP"]),KUCOIN:Object.freeze(["XBTUSDTM","LINKUSDTM"]),BITGET:Object.freeze(["BTCUSDT","ETHUSDT","LINKUSDT","SOLUSDT"]),MEXC:Object.freeze(["BTC_USDT","ETH_USDT","LINK_USDT","SOL_USDT"])});
export function gatePlan(inventory){
 const sorted=[...inventory].sort((a,b)=>a.native.localeCompare(b.native));
 if(sorted.some(m=>m.exchange!=="GATE")||new Set(sorted.map(m=>m.native)).size!==sorted.length)throw Error("invalid inventory");
 const n=Math.min(192,sorted.length),selected=Array.from({length:n},(_,i)=>sorted[Math.floor(i*sorted.length/n)]);
 let id=0;const subs=[];
 for(let i=0;i<n;i+=32)subs.push(...candleSubscriptions("GATE",selected.slice(i,i+32)).map(s=>({...s,id:++id})));
 return {eligible:sorted.length,markets:selected,subs,reference:selected[Math.floor(n/2)]?.native??null};
}
export function candidateEvidence(stream,rest,next){
 const names=["open","high","low","close","volume"];
 const valid=b=>!!b&&Number.isSafeInteger(b.open_ms)&&b.open_ms%STEP===0&&names.every(k=>Number.isFinite(b[k]))&&b.low>0&&b.low<=Math.min(b.open,b.close)&&b.high>=Math.max(b.open,b.close)&&b.volume>=0;
 if(!valid(rest))return {status:"REST_MISSING",accepted:false,ohlcv_match:false,volume_ratio:null,explicit_finality:false};
 const aligned=valid(stream)&&stream.open_ms===rest.open_ms;
 const eq=k=>aligned&&Math.abs(stream[k]-rest[k])<=Math.max(Math.abs(rest[k])*1e-9,1e-12);
 return {status:"REST_AUTHORITY_ONLY",accepted:true,ohlcv_match:names.every(eq),price_match:names.slice(0,4).every(eq),volume_ratio:aligned&&rest.volume>0?stream.volume/rest.volume:null,next_witness:next===true,explicit_finality:false};
}
export function capacityBound(eligible){
 if(!Number.isSafeInteger(eligible)||eligible<0)throw Error("invalid inventory");
 const oneFramePerListing=eligible*BARS_DAY;
 return {eligible,minimum_frames_if_one_per_listing:oneFramePerListing,frame_cap:FRAMES_DAY,over_frame_cap:oneFramePerListing>FRAMES_DAY,maximum_listings_at_one_frame:Math.floor(FRAMES_DAY/BARS_DAY),single_market_rest_requests:eligible*BARS_DAY,http_cap:HTTP_DAY,over_http_cap:eligible*BARS_DAY>HTTP_DAY,active_seconds_per_boundary:ACTIVE_DAY/BARS_DAY};
}
