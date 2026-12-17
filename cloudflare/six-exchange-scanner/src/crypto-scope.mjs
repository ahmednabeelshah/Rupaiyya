// Conservative crypto-only classification. Never infer asset class from a ticker alone.
export const RETENTION_HOURS=40;
export const RETENTION_BARS=RETENTION_HOURS*12;
const upper=x=>typeof x==="string"?x.toUpperCase():"";
const category=(value,allowed)=>allowed.includes(upper(value))?"crypto":value==null||value===""?"unknown":"noncrypto";
export function assetClass(exchange,row){
 if(!row||typeof row!=="object")return "unknown";
 if(exchange==="BINANCE")return category(row.underlyingType,["COIN","CRYPTO"]);
 if(exchange==="KUCOIN")return category(row.marketType,["CRYPTO"]);
 if(exchange==="OKX")return String(row.instCategory??"")==="1"?"crypto":row.instCategory==null||row.instCategory===""?"unknown":"noncrypto";
 if(exchange==="BITGET"){
  if(upper(row.isRwa)==="YES"||upper(row.isReality)==="YES")return "noncrypto";
  const t=upper(row.symbolType);
  if(["STOCK","METAL","COMMODITY","FOREX","ETF","INDEX"].includes(t))return "noncrypto";
  if(t==="CRYPTO"||upper(row.instrumentType)==="CRYPTO")return "crypto";
  return "unknown";
 }
 if(exchange==="MEXC"){
  if([1,2].includes(Number(row.typeLabel)))return "noncrypto";
  // Documented sector tags, not exhaustive. Positive crypto-specific tags only.
  const tags=Array.isArray(row.conceptPlate)?row.conceptPlate:[];
  if(tags.some(t=>typeof t==="string"&&/(?:^|[-_])(stock|stocks|etf|tradfi|commodity|commodities|forex|metal|metals)(?:$|[-_])/i.test(t)))return "noncrypto";
  if(tags.some(t=>["mc-trade-zone-layer2","mc-trade-zone-pow"].includes(t)))return "crypto";
  return "unknown";
 }
 // Gate contract type is linear/inverse, not an underlying classification.
 return "unknown";
}
export function classifyInventory(exchange,markets,raw){
 const rows=exchange==="BINANCE"?raw?.symbols:exchange==="GATE"?raw:raw?.data;
 if(!Array.isArray(rows))throw Error("inventory unavailable");
 const native=row=>exchange==="OKX"?row.instId:exchange==="GATE"?row.name:row.symbol;
 const byNative=new Map();
 for(const row of rows){const k=native(row);if(typeof k!=="string")continue;if(byNative.has(k))throw Error("duplicate inventory");byNative.set(k,row)}
 return markets.map(m=>({market:m,asset_class:assetClass(exchange,byNative.get(m.native))}));
}
// Separate research retention policy: preserve the existing 24-bar strategy window.
// Retain only genuinely observed, closed bars for a previously classified market.
// Do not impute holes or treat a 480-bar range as complete.
export function retainCryptoHistory({asset_class,bars,latestOpenMs}){
 const STEP=300000;
 if(!Number.isSafeInteger(latestOpenMs)||latestOpenMs%STEP!==0||!Array.isArray(bars))throw Error("invalid history");
 if(asset_class!=="crypto")return [];
 const first=latestOpenMs-(RETENTION_BARS-1)*STEP;
 const byOpen=new Map();
 for(const b of bars){
  if(!Number.isSafeInteger(b?.open_ms)||b.open_ms%STEP!==0||b.open_ms<first||b.open_ms>latestOpenMs)continue;
  if(![b.open,b.high,b.low,b.close,b.volume].every(Number.isFinite)||b.low<=0||b.open<=0||b.close<=0||b.high<Math.max(b.open,b.close)||b.low>Math.min(b.open,b.close)||b.volume<0)throw Error("invalid candle");
  const prev=byOpen.get(b.open_ms);
  if(prev&&JSON.stringify(prev)!==JSON.stringify(b))throw Error("conflicting history");
  byOpen.set(b.open_ms,b);
 }
 return [...byOpen.values()].sort((a,b)=>a.open_ms-b.open_ms);
}
