import { DEFAULT_PARAMS, rankAndDeduplicate, scanCandidates } from "../src/core.mjs";
import { gateRestSource } from "../src/gate-rest.mjs";

const symbols=[...new Set(process.argv.slice(2))];
if(!symbols.length||symbols.length>5||symbols.some(symbol=>! /^[A-Z0-9]+_USDT$/.test(symbol)))
  throw new Error("Provide one to five Gate USDT contracts");

const source=gateRestSource();
const markets=symbols.map(native=>({exchange:"GATE",native,base:native.slice(0,-5)}));
const started=performance.now();
const now=Date.now();
const result=await scanCandidates(markets,market=>source.readCandles(market,now),
  source.readDirectional,DEFAULT_PARAMS,now);
console.log(JSON.stringify({
  ...result.metrics,
  ...source.metrics,
  processing_and_network_ms:performance.now()-started,
  ranked:rankAndDeduplicate(result.confirmed)
}));
