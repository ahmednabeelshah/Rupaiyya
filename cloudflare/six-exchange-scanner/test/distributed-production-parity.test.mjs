// Offline comparison against actual legacy scanner function bodies; no imports that initialize production services.
import test from "node:test";
import assert from "node:assert/strict";
import {execFileSync} from "node:child_process";
import {fileURLToPath} from "node:url";
import {EXCHANGES,STEP_MS,DEFAULT_PARAMS} from "../src/core.mjs";
import {processStrategies,verify} from "../scripts/distributed-cycle.mjs";
const legacy=fileURLToPath(new URL("../../../scanner_5m.py",import.meta.url));
const python=`
import ast, json, math, sys, time
from types import SimpleNamespace
source=ast.parse(open(sys.argv[1],encoding="utf-8").read())
fixture=json.load(sys.stdin)
wanted={"closed_window","quality_confirmation","validate_params","scan_5m_signals"}
nodes=[n for n in source.body if isinstance(n,ast.FunctionDef) and n.name in wanted]
for n in source.body:
    if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id in {"STEP_MS","QUALITY_POLICY","DEFAULT_PARAMS"} for t in n.targets):
        nodes.append(n)
assert len(nodes)==7
def fetch(symbols,now_ms,dynamic):
    for sym in symbols:
        result=closed_window(fixture["bars"][sym],now_ms)
        yield sym,("OK",result) if result is not None else ("INVALID_OR_STALE",None)
env=dict(math=math,time=time,json=json,store=SimpleNamespace(exists=lambda _:False),fetch_universe_bars=fetch)
exec(compile(ast.Module(body=nodes,type_ignores=[]),sys.argv[1],"exec"),env)
# No backend, publication, quote, cooldown, or external network calls are available.
env["closed_window"] and None
closed_window=env["closed_window"]
params=dict(env["DEFAULT_PARAMS"],symbols=list(fixture["bars"]))
assert {k:v for k,v in params.items() if k!="symbols"}==fixture["defaults"]
env["scan_5m_signals"](params,publish=False,now_ms=fixture["now"])
`;
test("distributed candidate selection matches actual production diagnostic on shared native Binance fixtures",async()=>{
 const now=1797220200000,bar=now-STEP_MS;
 const ctx={now,bar,deadline:bar+2*STEP_MS,fixture:true,paused:[]};
 const specs=[["AAA",1,400,300],["BBB",-1,400,100],["CCC",1,100,75],["DDD",1,400,200],["EEE",1,400,300],["FFF",1,400,360]];
 const native={},directional={};
 const rows=specs.map(([base,trend,lastVolume,buy])=>{
  const market={exchange:"BINANCE",base,native:base+"USDT",symbol:base+"USDT",quote:"USDT"};
  const bars=Array.from({length:24},(_,i)=>{
   const open=100+trend*i,close=open+trend;
   return {open_ms:bar-(23-i)*STEP_MS,open,close,high:Math.max(open,close)+0.5,low:Math.min(open,close)-0.5,volume:i===23?lastVolume:100};
  });
  native[market.native]=bars.map((b,i)=>[b.open_ms,b.open,b.high,b.low,b.close,b.volume,b.open_ms+STEP_MS-1,0,0,i===23?buy:50]);
  directional[market.native]={open_ms:bar,buy_volume:buy,sell_volume:lastVolume-buy};
  return {market,bars};
 });
 const snapshot={ctx,metrics:{fixture:true},venues:EXCHANGES.map(ex=>({ex,ok:ex==="BINANCE",blocked:ex!=="BINANCE",eligible:ex==="BINANCE"?rows.length:null,paused:0,rows:ex==="BINANCE"?rows:[]}))};
 const c={metrics:{fixture:true},beginBatch(){},isVenueBlocked(){return false},async readDirectional(m){return directional[m.native]},async readQuote(m){return {price:rows.find(r=>r.market.native===m.native).bars.at(-1).close,ts:now}}};
 const result=await verify(processStrategies(snapshot),c);
 const output=execFileSync("python3",["-c",python,legacy],{input:JSON.stringify({now,bars:native,defaults:DEFAULT_PARAMS}),encoding:"utf8"});
 const evidence=JSON.parse(output.split("\n").find(l=>l.startsWith("SCANNER_5M_EVIDENCE ")).slice("SCANNER_5M_EVIDENCE ".length));
 const stats=JSON.parse(output.split("\n").find(l=>l.startsWith("SCANNER_5M_RESULT ")).slice("SCANNER_5M_RESULT ".length));
 const top=evidence.markets.find(m=>m.decision==="TOP_CANDIDATE");
 assert.equal(result.ranked,stats.qualified);
 assert.equal(result.top.market.native,top.symbol);
 assert.equal(result.top.side,top.side);
 assert.equal(result.top.quote_accepted,true);
 assert.equal(result.complete,false); // other venues intentionally absent
 assert.equal(result.publish_enabled,false);
 assert.equal(stats.signal_writes,0);
});
