import test from "node:test";
import assert from "node:assert/strict";
import {scalePlan,PHASES,PER_FRAMES,PER_BYTES} from "../src/stream-phase-plan.mjs";
const inv=(exchange,n)=>Array.from({length:n},(_,i)=>({exchange,native:"C"+String(i).padStart(4,"0")+(exchange==="GATE"?"_USDT":"-USDT-SWAP")}));
test("OKX expands to 256 in eight 32-market groups with six-second lead",()=>{
 const p=scalePlan("OKX",inv("OKX",542),0);
 assert.equal(p.eligible,542);assert.equal(p.selected.length,256);assert.equal(p.leadMs,6000);assert.equal(p.groups.length,8);
 assert(p.groups.every(g=>g.markets.length===32&&g.subs[0].args.length===32));
 assert.equal(new Set(p.selected.map(m=>m.native)).size,256);
});
test("Gate 160 markets preserve single-market subscription, pacing window and IDs",()=>{
 const p=scalePlan("GATE",inv("GATE",1019),0);
 assert.equal(p.selected.length,160);assert.equal(p.leadMs,20000);assert.equal(p.groups.length,5);
 const s=p.groups.flatMap(g=>g.subs);assert.equal(new Set(s.map(v=>v.id)).size,160);
 assert(s.every(v=>v.payload.length===2&&v.payload[0]==="5m"));assert(160*120<PHASES.GATE.leadMs);
});
test("same resource caps; empty and malformed inventories fail closed",()=>{
 assert.equal(PER_FRAMES,1200);assert.equal(PER_BYTES,3355443);assert.equal(scalePlan("OKX",[],0).selected.length,0);
 assert.throws(()=>scalePlan("OKX",[...inv("OKX",1),...inv("OKX",1)],0));assert.throws(()=>scalePlan("BINANCE",[],0));
});
