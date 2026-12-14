import test from "node:test";
import assert from "node:assert/strict";
import {scalePlan,MAX_MARKETS,PER_FRAMES} from "../src/stream-scale-plan.mjs";
const inv=(exchange,n)=>Array.from({length:n},(_,i)=>({exchange,native:"COIN"+String(i).padStart(4,"0")+(exchange==="GATE"?"_USDT":"-USDT-SWAP")}));
test("full inventory denominator preserved; four distinct 32-symbol groups",()=>{
 const p=scalePlan("OKX",inv("OKX",542),0);
 assert.equal(p.eligible,542);assert.equal(p.selected.length,MAX_MARKETS);assert.equal(new Set(p.selected.map(m=>m.native)).size,128);
 assert.deepEqual(p.groups.map(g=>g.markets.length),[32,32,32,32]);assert.equal(p.groups.flatMap(g=>g.subs).length,4);assert.equal(p.parity.length,3);assert.equal(PER_FRAMES,1200);
});
test("Gate unique subscription IDs, decimal setting separate",()=>{
 const p=scalePlan("GATE",inv("GATE",1019),0);const s=p.groups.flatMap(g=>g.subs);
 assert.equal(s.length,128);assert.equal(new Set(s.map(x=>x.id)).size,128);assert.equal(s.at(-1).id,128);
});
test("small/empty inventory and duplicates",()=>{
 assert.equal(scalePlan("OKX",[],0).groups.length,0);assert.equal(scalePlan("OKX",inv("OKX",1),0).parity.length,1);
 assert.throws(()=>scalePlan("OKX",[...inv("OKX",1),...inv("OKX",1)],0));assert.throws(()=>scalePlan("BINANCE",[],0));
});
