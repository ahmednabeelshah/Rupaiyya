import test from "node:test";
import assert from "node:assert/strict";
import {createServer} from "node:http";
import {gateDecimalOptions,kucoinObserved,compareFields} from "../src/stream-parity-diagnostics.mjs";
test("Gate decimal header actually reaches Node WebSocket upgrade request",async()=>{
 const server=createServer();let header;
 server.on("upgrade",(req,socket)=>{header=req.headers["x-gate-size-decimal"];socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")});
 await new Promise(r=>server.listen(0,"127.0.0.1",r));
 try{
  const w=new WebSocket("ws://127.0.0.1:"+server.address().port,gateDecimalOptions());
  await new Promise((resolve,reject)=>{const t=setTimeout(()=>reject(Error("handshake timeout")),3000);w.addEventListener("error",()=>{clearTimeout(t);resolve()},{once:true})});
  assert.equal(header,"1");
 }finally{await new Promise(r=>server.close(r))}
});
test("KuCoin flag remains metadata, candidate needs correct interval and timestamps",()=>{
 const x={T:"kline.FUTURES",d:{s:"XBTUSDTM",i:"5min",O:1800000000,C:1800000300,S:false,o:"100",h:"102",l:"99",c:"101",v:"123.5"}};
 const k=kucoinObserved(x);assert.equal(k.flag,false);assert.equal(k.bar.volume,123.5);assert.equal(kucoinObserved({...x,d:{...x.d,C:1800000301}}),null);
 assert.equal(kucoinObserved({...x,d:{...x.d,S:true}}).flag,true);
});
test("field-level parity rejects volume precision mismatch and missing reference",()=>{
 const x={open_ms:1800000000000,open:100,high:102,low:99,close:101,volume:123.5};
 const d=compareFields({...x,volume:123},x);assert.equal(d.match,false);assert.equal(d.fields.volume.equal,false);assert.equal(d.fields.close.equal,true);assert.equal(compareFields(x,x).match,true);assert.equal(compareFields(x,null).available,false);
});
