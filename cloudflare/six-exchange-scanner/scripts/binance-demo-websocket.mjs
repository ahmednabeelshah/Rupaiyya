// Demo only: no production fallback, orders, credentials, or retries.
import {normalizeNativeCandle,STEP_MS} from "../src/core.mjs";
const url="wss://demo-fstream.binance.com/market/ws";
const out={environment:"binance-demo",route:"/market/ws",connected:false,ack:false,frames:0,bytes:0,valid_provisional:0,valid_closed:0,reason:null,production_access_tested:false,publish_enabled:false};
const start=Date.now();
const ws=new WebSocket(url);
let finished=false;
function finish(reason){
 if(finished)return;finished=true;clearTimeout(timer);out.reason=reason;out.wall_ms=Date.now()-start;
 try{ws.close(1000,"bounded demo probe")}catch{}
 console.log("BINANCE_DEMO_REPORT "+JSON.stringify(out));
 if(!out.connected||!out.ack||out.valid_provisional+out.valid_closed===0)process.exitCode=1;
}
const timer=setTimeout(()=>finish("deadline"),20000);
ws.addEventListener("open",()=>{
 out.connected=true;
 try{ws.send(JSON.stringify({method:"SUBSCRIBE",params:["btcusdt@kline_5m"],id:1}))}catch{finish("subscription_error")}
});
ws.addEventListener("message",e=>{
 if(finished)return;
 if(typeof e.data!=="string")return;
 out.frames++;out.bytes+=Buffer.byteLength(e.data);
 if(out.frames>100||out.bytes>262144){finish("cap");return}
 let raw;try{raw=JSON.parse(e.data)}catch{return}
 if(raw.code!==undefined||raw.error){finish("subscription_refused");return}
 if(raw.id===1&&raw.result===null)out.ack=true;
 if(raw.e==="kline"&&raw.k?.s==="BTCUSDT"&&raw.k?.i==="5m"&&typeof raw.k.x==="boolean"){
   // Validate shape using existing decoder, only true final bars are counted closed.
   const b=normalizeNativeCandle("BINANCE",{...raw,k:{...raw.k,x:true}});
   if(b&&b.bar.open_ms%STEP_MS===0){
     if(raw.k.x&&b.bar.open_ms+STEP_MS<=Date.now())out.valid_closed++;
     else if(!raw.k.x)out.valid_provisional++;
   }
 }
 if(out.ack&&out.valid_provisional+out.valid_closed>=3)finish("protocol_sample");
});
ws.addEventListener("error",()=>finish("connection_error"));
ws.addEventListener("close",()=>finish("socket_closed"));
