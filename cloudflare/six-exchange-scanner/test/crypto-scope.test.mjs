import test from "node:test";
import assert from "node:assert/strict";
import {assetClass,classifyInventory,retainCryptoHistory,RETENTION_BARS} from "../src/crypto-scope.mjs";
test("explicit category and noncrypto evidence; missing categories never imply crypto",()=>{
 assert.equal(assetClass("BINANCE",{underlyingType:"COIN"}),"crypto");
 assert.equal(assetClass("KUCOIN",{marketType:"CRYPTO"}),"crypto");
 assert.equal(assetClass("KUCOIN",{marketType:"STOCK"}),"noncrypto");
 assert.equal(assetClass("OKX",{instCategory:"1"}),"crypto");
 assert.equal(assetClass("OKX",{}),"unknown");
 assert.equal(assetClass("BITGET",{symbolType:"crypto",isRwa:"YES"}),"noncrypto");
 assert.equal(assetClass("BITGET",{symbolType:"perpetual"}),"unknown");
 assert.equal(assetClass("GATE",{name:"BTC_USDT",type:"direct"}),"unknown");
 assert.equal(assetClass("MEXC",{typeLabel:0}),"unknown");
 assert.equal(assetClass("MEXC",{typeLabel:2,conceptPlate:["mc-trade-zone-pow"]}),"noncrypto");
 assert.equal(assetClass("MEXC",{conceptPlate:["mc-trade-zone-pow"]}),"crypto");
});
test("classifies exact venue identity and rejects ambiguous duplicate inventory",()=>{
 const m={exchange:"OKX",native:"BTC-USDT-SWAP"};
 assert.deepEqual(classifyInventory("OKX",[m],{data:[{instId:m.native,instCategory:"1"}]}),[{market:m,asset_class:"crypto"}]);
 assert.throws(()=>classifyInventory("OKX",[m],{data:[{instId:m.native},{instId:m.native}]}),/duplicate/);
});
test("40-hour retention is independent from 24-bar strategy; no filled gaps",()=>{
 const latest=1797254100000,step=300000;
 const bars=Array.from({length:500},(_,i)=>({open_ms:latest-(499-i)*step,open:1,high:2,low:1,close:2,volume:3}));
 assert.equal(RETENTION_BARS,480);
 const kept=retainCryptoHistory({asset_class:"crypto",bars,latestOpenMs:latest});
 assert.equal(kept.length,480);assert.equal(kept[0].open_ms,latest-479*step);
 assert.equal(retainCryptoHistory({asset_class:"crypto",bars:bars.filter(b=>b.open_ms!==latest-step),latestOpenMs:latest}).length,479);
 assert.deepEqual(retainCryptoHistory({asset_class:"unknown",bars,latestOpenMs:latest}),[]);
 assert.throws(()=>retainCryptoHistory({asset_class:"crypto",bars:[...bars,{...bars.at(-1),volume:4}],latestOpenMs:latest}),/conflicting history/);
});
