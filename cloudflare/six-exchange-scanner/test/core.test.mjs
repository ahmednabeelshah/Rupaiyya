import test from "node:test";
import assert from "node:assert/strict";
import {
  EXCHANGES, DEFAULT_PARAMS, discoverMarkets, normalizeTrades, updateCandle,
  qualityConfirmation, candidateFor, rankAndDeduplicate, signalPayload, subscriptionMessages, filterPausedMarkets,
  STEP_MS, validateParams, normalizeNativeCandle, scanCandidates, finalizeCandles,
} from "../src/core.mjs";

const NOW=1_800_000_000_000;
const OLD=1_600_000_000_000;
const fixtures={
  BINANCE:{symbols:[{symbol:"BTCUSDT",baseAsset:"BTC",quoteAsset:"USDT",marginAsset:"USDT",
    status:"TRADING",underlyingType:"COIN",contractType:"PERPETUAL",onboardDate:OLD},
    {symbol:"BTCUSDC",baseAsset:"BTC",quoteAsset:"USDC",marginAsset:"USDC",status:"TRADING",
      underlyingType:"COIN",contractType:"PERPETUAL",onboardDate:OLD}]},
  BITGET:{data:[{symbol:"BTCUSDT",baseCoin:"BTC",quoteCoin:"USDT",supportMarginCoins:["USDT"],
    symbolStatus:"normal",symbolType:"perpetual",launchTime:""}]},
  GATE:[{name:"BTC_USDT",in_delisting:false,type:"direct",create_time:String(Math.floor(OLD/1000))}],
  KUCOIN:{data:[{symbol:"XBTUSDTM",baseCurrency:"XBT",quoteCurrency:"USDT",settleCurrency:"USDT",
    status:"Open",isInverse:false,expireDate:null,listingTime:String(OLD)}]},
  MEXC:{data:[{symbol:"BTC_USDT",baseCoin:"BTC",quoteCoin:"USDT",settleCoin:"USDT",
    state:0}]},
  OKX:{data:[{instId:"BTC-USDT-SWAP",instFamily:"BTC-USDT",baseCcy:"",quoteCcy:"",settleCcy:"USDT",
    state:"live",ctType:"linear",instType:"SWAP",listTime:String(OLD)}]},
};
test("discovers eligible linear USDT perpetuals from each exchange without a top-N cap",()=>{
  for(const ex of EXCHANGES) assert.equal(discoverMarkets(ex,fixtures[ex],NOW).length,1,ex);
  assert.equal(discoverMarkets("KUCOIN",fixtures.KUCOIN,NOW)[0].base,"BTC");
  const many=Array.from({length:1200},(_,i)=>({name:"C"+i+"_USDT",in_delisting:false,type:"direct",create_time:String(Math.floor(OLD/1000))}));
  assert.equal(discoverMarkets("GATE",many,NOW).length,1200);
});
test("rejects malformed and duplicate exchange inventories instead of truncating",()=>{
  assert.throws(()=>discoverMarkets("OKX",{data:null},NOW),/inventory unavailable/);
  const raw={...fixtures.BINANCE,symbols:[fixtures.BINANCE.symbols[0],fixtures.BINANCE.symbols[0]]};
  assert.throws(()=>discoverMarkets("BINANCE",raw,NOW),/duplicate/);
});
test("accepts currently documented Bitget, MEXC and OKX live inventory schemas",()=>{
  assert.equal(discoverMarkets("BITGET",fixtures.BITGET,NOW)[0].symbol,"BTCUSDT");
  assert.equal(discoverMarkets("MEXC",fixtures.MEXC,NOW)[0].symbol,"BTCUSDT");
  const okx=discoverMarkets("OKX",fixtures.OKX,NOW)[0];
  assert.equal(okx.base,"BTC");
  assert.equal(okx.symbol,"BTCUSDT");
});
test("parses native aggressive side for all six venue trade formats",()=>{
  const cases=[
    ["BINANCE",{e:"aggTrade",s:"BTCUSDT",T:NOW,p:"100",q:"2",m:true},"sell"],
    ["BITGET",{arg:{instId:"BTCUSDT"},data:[{instId:"BTCUSDT",ts:String(NOW),side:"buy",price:"100",size:"2"}]},"buy"],
    ["GATE",{channel:"futures.trades",event:"update",result:[{contract:"BTC_USDT",create_time_ms:NOW,price:"100",size:-2}]},"sell"],
    ["KUCOIN",{type:"message",subject:"match",data:{symbol:"XBTUSDTM",ts:String(NOW*1_000_000),side:"buy",price:"100",size:"2"}},"buy"],
    ["MEXC",{channel:"push.deal",symbol:"BTC_USDT",data:{deals:[{t:NOW,p:"100",v:"2",T:2}]}},"sell"],
    ["OKX",{arg:{channel:"trades",instId:"BTC-USDT-SWAP"},data:[{instId:"BTC-USDT-SWAP",ts:String(NOW),side:"buy",px:"100",sz:"2"}]},"buy"],
  ];
  for(const [ex,raw,side] of cases) {
    const rows=normalizeTrades(ex,raw);
    assert.equal(rows.length,1,ex);
    assert.equal(rows[0].side,side,ex);
    assert.equal(rows[0].price,100,ex);
  }
});
test("accepts only final Binance five-minute bars with genuine taker volume",()=>{
  const raw={e:"kline",k:{s:"BTCUSDT",i:"5m",x:true,t:NOW,o:"100",h:"110",l:"90",c:"105",v:"10",V:"6",n:12}};
  assert.equal(normalizeNativeCandle("BINANCE",raw).bar.buy_volume,6);
  assert.equal(normalizeNativeCandle("BINANCE",{...raw,k:{...raw.k,x:false}}),null);
  assert.equal(normalizeNativeCandle("BINANCE",{...raw,k:{...raw.k,V:"11"}}),null);
});
test("rejects non-finite, invalid-side and malformed trades",()=>{
  assert.equal(normalizeTrades("OKX",{data:[{instId:"BTC-USDT-SWAP",ts:String(NOW),side:"unknown",px:"NaN",sz:"1"}]}).length,0);
  assert.throws(()=>validateParams({...DEFAULT_PARAMS,tbr_long_min:0.4}),/Invalid/);
});
test("persists full-volume 5m candles and marks gaps without fabricating bars",()=>{
  const bars=[];
  updateCandle(bars,{ts:NOW,price:10,size:2,side:"buy"});
  updateCandle(bars,{ts:NOW+1000,price:12,size:3,side:"sell"});
  assert.deepEqual([bars[0].open,bars[0].high,bars[0].low,bars[0].close,bars[0].volume,bars[0].buy_volume,bars[0].sell_volume],
    [10,12,10,12,5,2,3]);
  const next=NOW+STEP_MS*2;
  const res=updateCandle(bars,{ts:next,price:13,size:1,side:"buy"});
  assert.equal(res.gap,true);
  assert.equal(bars.length,2);
  assert.equal(bars[1].open_ms,Math.floor(next/STEP_MS)*STEP_MS);
});
test("applies contiguous closed-bar confirmation and preserves strict body/range filter",()=>{
  const bars=Array.from({length:24},(_,i)=>({open_ms:NOW-STEP_MS*(24-i),open:100+i,high:102+i,low:99+i,
    close:101+i,volume:i===23?10:1,buy_volume:i===23?10:1,sell_volume:0}));
  bars[23]={...bars[23],open:123,high:126,low:122,close:125};
  assert.equal(qualityConfirmation(bars,"LONG"),true);
  const gap=bars.map(x=>({...x})); gap[12].open_ms+=1;
  assert.equal(qualityConfirmation(gap,"LONG"),false);
  const weak=bars.map(x=>({...x})); weak[23]={...weak[23],open:124.8,high:126,low:122,close:125};
  assert.equal(qualityConfirmation(weak,"LONG"),false);
  const market=discoverMarkets("BINANCE",fixtures.BINANCE,NOW)[0];
  assert.equal(candidateFor(market,bars,DEFAULT_PARAMS,NOW-STEP_MS),null);
  assert.ok(candidateFor(market,bars,DEFAULT_PARAMS,NOW));
});
test("globally ranks and deduplicates candidates by exact canonical base",()=>{
  const market=(exchange,base)=>({exchange,base,native:base+"USDT",symbol:base+"USDT"});
  const ranked=rankAndDeduplicate([
    {market:market("OKX","BTC"),score:1},{market:market("BINANCE","BTC"),score:2},
    {market:market("GATE","ETH"),score:1.5},
  ]);
  assert.deepEqual(ranked.map(x=>x.market.exchange),["BINANCE","GATE"]);
});
test("builds the existing signal schema and correct directional protective prices",()=>{
  const market=discoverMarkets("BINANCE",fixtures.BINANCE,NOW)[0];
  const p=signalPayload({market,side:"LONG",bar_open_ms:NOW-STEP_MS,volume_z:2,taker_buy_ratio:0.8},100,NOW);
  assert.equal(p.signal_id,"BTCUSDT_"+Math.floor(NOW/STEP_MS));
  assert.equal(p.global_status,"OPEN");
  assert.equal(p.exchange,"BINANCE");
  assert.ok(p.sl<100&&p.tp1>100&&p.tp2>p.tp1);
  const short=signalPayload({market,side:"SHORT",bar_open_ms:NOW-STEP_MS,volume_z:2,taker_buy_ratio:0.2},100,NOW);
  assert.ok(short.tp2<short.tp1&&short.tp1<100&&short.sl>100);
});
test("subscribes every discovered market with no arbitrary list truncation",()=>{
  for(const ex of EXCHANGES) {
    const markets=Array.from({length:1200},(_,i)=>({native:"C"+i+"USDT"}));
    const messages=subscriptionMessages(ex,markets);
    assert.ok(messages.length>0);
    const total=messages.reduce((sum,text)=>{
      const x=JSON.parse(text);
      if(ex==="BINANCE") return sum+x.params.length;
      if(ex==="BITGET"||ex==="OKX") return sum+x.args.length;
      if(ex==="GATE") return sum+x.payload.length;
      return sum+1;
    },0);
    assert.equal(total,markets.length,ex);
  }
});

test("parses the currently documented Bitget public-trade message shape",()=>{
  const rows=normalizeTrades("BITGET",{arg:{instType:"usdt-futures",symbol:"BTCUSDT",topic:"publicTrade"},
    data:[{p:"100",S:"sell",T:String(NOW),v:"0.25"}]});
  assert.equal(rows.length,1);
  assert.equal(rows[0].side,"sell");
  assert.equal(rows[0].size,0.25);
  assert.equal(rows[0].native,"BTCUSDT");
});
test("keeps a future listing out until sufficient 24-bar history is possible",()=>{
  const recent=NOW-60*60*1000;
  const body={symbols:[{symbol:"NEWUSDT",baseAsset:"NEW",quoteAsset:"USDT",marginAsset:"USDT",
    status:"TRADING",underlyingType:"COIN",contractType:"PERPETUAL",onboardDate:recent}]};
  assert.equal(discoverMarkets("BINANCE",body,NOW).length,0);
});

test("pause controls exclude exact canonical or native identities without fuzzy matching",()=>{
  const markets=[{symbol:"BTCUSDT",native:"XBTUSDTM"},{symbol:"ETHUSDT",native:"ETH_USDT"}];
  const result=filterPausedMarkets(markets,new Set(["BTCUSDT","ETH_USDT"]));
  assert.equal(result.active.length,0);
  assert.equal(result.paused,2);
  assert.equal(filterPausedMarkets(markets,new Set(["BTC"])).active.length,2);
});

test("preserves all directional trades in a batched Gate frame",()=>{
  const rows=normalizeTrades("GATE",{result:[
    {contract:"BTC_USDT",create_time_ms:NOW,price:"10",size:"2",id:1},
    {contract:"BTC_USDT",create_time_ms:NOW,price:"11",size:"-3",id:2}
  ]});
  assert.deepEqual(rows.map(({side,size})=>[side,size]),[["buy",2],["sell",3]]);
});

test("requests the KuCoin acknowledgement required by subscription pacing",()=>{
  const [message]=subscriptionMessages("KUCOIN",[{native:"XBTUSDTM"}]);
  assert.equal(JSON.parse(message).response,true);
});

test("OHLCV shortlist preserves original candidates across six venues",async(t)=>{
  const markets=EXCHANGES.flatMap(exchange=>Array.from({length:500},(_,i)=>({
    exchange,native:String(i),base:String(i)
  })));
  const fixtures=new Map(markets.map((market,i)=>{
    const sign=i%2?1:-1;
    const bars=Array.from({length:24},(_,j)=>{
      const close=100+sign*j;
      const volume=j===23&&i%10<4?10:1;
      const buy_volume=volume*(i%3===0?0.5:sign===1?0.8:0.2);
      return {open_ms:NOW-STEP_MS*(24-j),open:close-sign,high:close+0.2,
        low:Math.min(close,close-sign)-0.2,close,volume,buy_volume,sell_volume:volume-buy_volume};
    });
    if(i%17===0) bars[0].open_ms-=STEP_MS;
    return [market,bars];
  }));
  const original=markets.flatMap(market=>{
    const bars=finalizeCandles(fixtures.get(market),NOW);
    const last=bars.at(-1), ratio=last.buy_volume/last.volume;
    const side=ratio>=DEFAULT_PARAMS.tbr_long_min?"LONG":ratio<=DEFAULT_PARAMS.tbr_short_max?"SHORT":null;
    // Fixture prior volumes are all 1, so the original z-score is volume minus 1.
    return last.volume-1>=DEFAULT_PARAMS.vol_z_min&&side&&qualityConfirmation(bars,side)?[{market,side}]:[];
  });
  let reads=0;
  const start=performance.now();
  const result=await scanCandidates(markets,market=>fixtures.get(market).map(
    ({buy_volume,sell_volume,...ohlcv})=>ohlcv),
    market=>{reads++;return fixtures.get(market).at(-1);},DEFAULT_PARAMS,NOW);
  assert.deepEqual(result.confirmed.map(({market,side})=>({market,side})),original);
  assert.ok(original.length>0);
  assert.equal(reads,result.metrics.shortlisted);
  assert.ok(reads<markets.length/2);
  t.diagnostic(JSON.stringify({markets:markets.length,directionalReads:reads,
    matchingCandidates:original.length,localMilliseconds:Math.round(performance.now()-start)}));
});
