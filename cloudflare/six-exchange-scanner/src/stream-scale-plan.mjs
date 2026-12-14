import {candleSubscriptions} from "./candle-streams.mjs";
// Preserve the existing 32-market subscription group; four groups per venue.
export const MAX_MARKETS=128, GROUP=32, PER_FRAMES=1200, PER_BYTES=Math.floor(16*1024*1024/5);
export function scalePlan(exchange,inventory,now){
 if(!["OKX","GATE"].includes(exchange))throw Error("unsupported venue");
 const sorted=[...inventory].sort((a,b)=>a.native.localeCompare(b.native));
 if(sorted.some(m=>m.exchange!==exchange)||new Set(sorted.map(m=>m.native)).size!==sorted.length)throw Error("invalid inventory");
 const n=Math.min(MAX_MARKETS,sorted.length);
 const selected=Array.from({length:n},(_,i)=>sorted[Math.floor(i*sorted.length/n)]);
 const groups=[];let id=0;
 for(let i=0;i<n;i+=GROUP){
  const markets=selected.slice(i,i+GROUP);
  const subs=candleSubscriptions(exchange,markets,now).map(s=>exchange==="GATE"?{...s,id:++id}:s);
  groups.push({markets,subs});
 }
 const parity=[0,Math.floor(n/2),n-1].filter(i=>i>=0&&i<n);
 return {eligible:sorted.length,selected,groups,parity:[...new Set(parity)].map(i=>selected[i].native)};
}
