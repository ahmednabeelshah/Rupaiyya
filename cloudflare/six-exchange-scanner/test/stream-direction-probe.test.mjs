import test from "node:test";
import assert from "node:assert/strict";
import {subscriptionWait,directionalParity,HTTP_PER_VENUE} from "../src/stream-direction-probe.mjs";
test("preconnect then wait to subscribe at 3s lead; Gate pacing unchanged",()=>{
 assert.equal(subscriptionWait("OKX",10000,4000),3000);
 assert.equal(subscriptionWait("OKX",10000,8000),0);
 assert.equal(subscriptionWait("GATE",10000,4000),0);
 assert.equal(HTTP_PER_VENUE*2,8);
});
test("direction volume is exact within numerical tolerance, including fractional contracts",()=>{
 const b={open_ms:300000,volume:0.3};
 assert.equal(directionalParity(b,{open_ms:300000,buy_volume:.1,sell_volume:.2,source:"native"}).nonzero_verified,true);
 assert.equal(directionalParity(b,{open_ms:300000,buy_volume:.1,sell_volume:.1}).match,false);
});
test("wrong time, negative, nonnumeric and absent sides fail closed",()=>{
 const b={open_ms:300000,volume:2};
 for(const d of [null,{open_ms:0,buy_volume:1,sell_volume:1},{open_ms:300000,buy_volume:-1,sell_volume:3},{open_ms:300000,buy_volume:"1",sell_volume:1},{open_ms:300000,buy_volume:NaN,sell_volume:2}])assert.equal(directionalParity(b,d).match,false);
});
test("zero totals not counted as nonzero directional evidence",()=>{
 const r=directionalParity({open_ms:0,volume:0},{open_ms:0,buy_volume:0,sell_volume:0});assert.equal(r.match,true);assert.equal(r.nonzero_verified,false);
});
