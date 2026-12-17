import { STEP_MS, normalizeNativeCandle } from "./core.mjs";

// Only feeds with an explicit native closed-window flag. Other venues stay on
// verified REST until an independently reconciled decoder is available.
export const CLOSED_CANDLE_ENDPOINTS=Object.freeze({
  BINANCE:"wss://fstream.binance.com/market/ws",
  OKX:"wss://ws.okx.com/ws/v5/business",
  GATE:"wss://fx-ws.gateio.ws/v4/ws/usdt",
});
const num=x=>typeof x==="number"||(typeof x==="string"&&x.trim()!=="")?Number(x):NaN;
function barOf(open_ms,open,high,low,close,volume) {
  const b={open_ms:num(open_ms),open:num(open),high:num(high),low:num(low),close:num(close),volume:num(volume)};
  if(!Number.isSafeInteger(b.open_ms)||b.open_ms%STEP_MS!==0||
     ![b.open,b.high,b.low,b.close,b.volume].every(Number.isFinite)||
     b.low<=0||b.high<Math.max(b.open,b.close)||b.low>Math.min(b.open,b.close)||b.volume<0)return null;
  return b;
}
export function normalizeClosedStreamBars(exchange,raw) {
  if(exchange==="BINANCE") {
    const x=normalizeNativeCandle("BINANCE",raw?.data||raw);
    return x?[x]:[];
  }
  if(exchange==="OKX"&&raw?.arg?.channel==="candle5m"&&typeof raw.arg.instId==="string"&&Array.isArray(raw.data)){
    return raw.data.filter(r=>Array.isArray(r)&&r[8]==="1").map(r=>({native:raw.arg.instId,bar:barOf(r[0],r[1],r[2],r[3],r[4],r[5])})).filter(x=>x.bar);
  }
  if(exchange==="GATE"&&raw?.channel==="futures.candlesticks"&&raw.event==="update"&&Array.isArray(raw.result)){
    return raw.result.filter(r=>r?.w===true&&typeof r.n==="string"&&r.n.startsWith("5m_")).map(r=>({native:r.n.slice(3),bar:barOf(num(r.t)*1000,r.o,r.h,r.l,r.c,r.v)})).filter(x=>x.bar);
  }
  return [];
}
export function sameOHLCV(a,b){
  return !!a&&!!b&&a.open_ms===b.open_ms&&["open","high","low","close","volume"].every(k=>
    Number.isFinite(a[k])&&Number.isFinite(b[k])&&Math.abs(a[k]-b[k])<=Math.max(Math.abs(b[k])*1e-9,1e-12));
}
export function candleSubscriptions(exchange,markets,now=Date.now()){
  const symbols=[...new Set(markets.map(m=>m.native))];
  if(!symbols.length||symbols.length>32||symbols.some(s=>typeof s!=="string"||!/^[A-Za-z0-9_-]{1,100}$/.test(s)))throw Error("Invalid bounded candle subscription");
  if(exchange==="BINANCE")return [{method:"SUBSCRIBE",params:symbols.map(s=>s.toLowerCase()+"@kline_5m"),id:1}];
  if(exchange==="OKX")return [{op:"subscribe",args:symbols.map(instId=>({channel:"candle5m",instId}))}];
  if(exchange==="GATE")return symbols.map((native,i)=>({time:Math.floor(now/1000),channel:"futures.candlesticks",event:"subscribe",payload:["5m",native],id:i+1}));
  throw Error("Unsupported explicit-closure candle stream");
}
export async function collectClosedCandles(exchange,markets,openMs,options={}){
  const url=CLOSED_CANDLE_ENDPOINTS[exchange];
  if(!url||!Number.isSafeInteger(openMs)||openMs%STEP_MS!==0)throw Error("Invalid candle stream target");
  const allowed=new Set(markets.map(m=>m.native));
  const subscriptions=candleSubscriptions(exchange,markets);
  const durationMs=Math.min(Math.max(1000,options.durationMs||8000),25000);
  const maxFrames=Math.min(Math.max(1,options.maxFrames||2000),10000);
  const maxBytes=8*1024*1024;
  const factory=options.socketFactory||((u)=>new WebSocket(u));
  const bars=new Map(),conflicts=new Set();
  const result={connected:false,frames:0,bytes:0,sent:0,elapsed_ms:0,reason:null,bars};
  const start=Date.now();
  return new Promise(resolve=>{
    let ws,timer,done=false;
    function finish(reason){
      if(done)return;
      done=true;clearTimeout(timer);result.reason=reason;result.elapsed_ms=Date.now()-start;
      try{ws?.close(1000,"bounded candle collection finished");}catch{}
      resolve(result);
    }
    timer=setTimeout(()=>finish("deadline"),durationMs);
    try{ws=factory(url);ws.binaryType="arraybuffer";}catch{finish("connection_error");return;}
    ws.addEventListener("open",async()=>{
      if(done)return;
      result.connected=true;
      try{
        for(const msg of subscriptions){
          if(done)return;
          ws.send(JSON.stringify(msg));result.sent++;
          if(exchange==="GATE")await new Promise(r=>setTimeout(r,120));
        }
      }catch{finish("subscription_error");}
    });
    ws.addEventListener("message",e=>{
      if(done)return;
      const size=typeof e.data==="string"?new TextEncoder().encode(e.data).byteLength:
        e.data instanceof ArrayBuffer?e.data.byteLength:0;
      result.frames++;result.bytes+=size;
      if(result.frames>maxFrames||result.bytes>maxBytes||options.onFrame?.(size)===false){finish("resource_limit");return;}
      if(typeof e.data!=="string")return;
      if(e.data==="pong"||e.data==="ping"){if(e.data==="ping")try{ws.send("pong");result.sent++;}catch{}return;}
      let raw;try{raw=JSON.parse(e.data);}catch{return;}
      if(raw?.event==="error"||raw?.error||raw?.code&&exchange==="BINANCE"){finish("subscription_refused");return;}
      for(const {native,bar} of normalizeClosedStreamBars(exchange,raw)){
        if(!allowed.has(native)||bar.open_ms!==openMs||bar.open_ms+STEP_MS>Date.now()||conflicts.has(native))continue;
        if(bars.has(native)&&!sameOHLCV(bars.get(native),bar)){bars.delete(native);conflicts.add(native);continue;}
        bars.set(native,bar);
      }
      if(bars.size===allowed.size)finish("complete");
    });
    ws.addEventListener("error",()=>finish("connection_error"));
    ws.addEventListener("close",()=>finish("socket_closed"));
  });
}
