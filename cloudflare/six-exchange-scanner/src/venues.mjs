import { EXCHANGES, STEP_MS, discoverMarkets } from "./core.mjs";
import { CLOSED_CANDLE_ENDPOINTS } from "./candle-streams.mjs";

export const BINANCE_DIRECT_BASE = "https://fapi.binance.com";
export const DEFAULT_HEADERS = Object.freeze({
  Accept: "application/json",
  "User-Agent": "RupaiyyaScanner/1.0 (+https://github.com/ahmednabeelshah/Rupaiyya)",
});

export const VENUE_LIMITS = Object.freeze({
  BINANCE: { rps: 12, concurrency: 6, dirRps: 12, dirConcurrency: 6 },
  BITGET: { rps: 14, concurrency: 6, dirRps: 0.9, dirConcurrency: 1 },
  GATE: { rps: 18, concurrency: 8, dirRps: 10, dirConcurrency: 4 },
  KUCOIN: { rps: 8, concurrency: 4, dirRps: 6, dirConcurrency: 2 },
  MEXC: { rps: 12, concurrency: 6, dirRps: 8, dirConcurrency: 4 },
  OKX: { rps: 14, concurrency: 6, dirRps: 4, dirConcurrency: 2 },
});

const MAX_GATE_TRADE_PAGES = 20;
const GATE_TRADE_LIMIT = 1000;

export class TokenBucketLimiter {
  constructor(rps) {
    this.minIntervalMs = Math.max(1, Math.ceil(1000 / Math.max(0.1, rps)));
    this.nextAt = 0;
    this.blockedUntil = 0;
  }

  backoff(ms) {
    const until = Date.now() + Math.max(0, ms);
    if (until > this.blockedUntil) this.blockedUntil = until;
  }

  async wait() {
    while (true) {
      const now = Date.now();
      const target = Math.max(this.nextAt, this.blockedUntil);
      if (now >= target) {
        this.nextAt = now + this.minIntervalMs;
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, Math.min(target - now, 250)));
    }
  }
}

export async function mapPool(items, concurrency, worker) {
  const results = new Array(items.length);
  let cursor = 0;
  const count = Math.min(Math.max(1, concurrency), items.length);
  await Promise.all(
    Array.from({ length: count }, async () => {
      while (true) {
        const index = cursor++;
        if (index >= items.length) return;
        results[index] = await worker(items[index], index);
      }
    }),
  );
  return results;
}

function parseRetryMs(response, fallbackMs = 10_000) {
  const header = response?.headers?.get?.("Retry-After");
  if (header == null || header === "") return fallbackMs;
  const seconds = Number(header);
  if (Number.isFinite(seconds) && seconds >= 0) return seconds * 1000;
  const date = Date.parse(header);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : fallbackMs;
}

function validBar(bar) {
  return (
    bar &&
    Number.isSafeInteger(bar.open_ms) &&
    bar.open_ms % STEP_MS === 0 &&
    [bar.open, bar.high, bar.low, bar.close, bar.volume].every(Number.isFinite) &&
    bar.low > 0 &&
    bar.open > 0 && bar.close > 0 && bar.high >= bar.low &&
    bar.volume >= 0 &&
    bar.low <= Math.min(bar.open, bar.close) &&
    bar.high >= Math.max(bar.open, bar.close)
  );
}

export function mergeRollingCandles(cached, incoming, latestOpenMs) {
  const byOpen = new Map();
  for (const bar of cached || []) {
    if (validBar(bar) && bar.open_ms <= latestOpenMs) byOpen.set(bar.open_ms, bar);
  }
  for (const bar of incoming || []) {
    if (validBar(bar) && bar.open_ms <= latestOpenMs) byOpen.set(bar.open_ms, bar);
  }
  const sorted = [...byOpen.values()].sort((a, b) => a.open_ms - b.open_ms);
  if (sorted.length < 24) return null;
  const window = sorted.slice(-24);
  for (let i = 0; i < 24; i++) {
    if (window[i].open_ms !== latestOpenMs - (23 - i) * STEP_MS) return null;
  }
  return window;
}

function normalizeBitgetV3Contracts(raw) {
  const rows = raw?.data;
  if (!Array.isArray(rows)) return raw;
  return {
    data: rows.map((row) => ({
      symbol: row.symbol,
      baseCoin: row.baseCoin,
      quoteCoin: row.quoteCoin,
      settleCoin: row.quoteCoin === "USDT" ? "USDT" : row.settleCoin,
      supportMarginCoins: ["USDT"],
      symbolStatus: row.status === "online" || row.symbolStatus === "normal" ? "normal" : row.status,
      symbolType: row.symbolType || "perpetual",
      launchTime: row.launchTime || row.listTime || "",
    })),
  };
}

function gateTradeTime(row) {
  // Gate REST returns create_time_ms as fractional Unix seconds in live responses
  // (run 49200380438), while other payloads use integer epoch milliseconds.
  if(row?.create_time_us!=null)return Number(row.create_time_us)/1000;
  if(row?.create_time_ms!=null){
    const raw=Number(row.create_time_ms);
    if(!Number.isFinite(raw)||raw<=0)return NaN;
    return raw>=1e9&&raw<1e10?Math.round(raw*1000):raw;
  }
  return row?.create_time!=null?Number(row.create_time)*1000:NaN;
}
export function createHybridVenueClient(options = {}) {
  const fetcher = options.fetcher || fetch;
  const limits = options.limits || VENUE_LIMITS;
  const candleCache = options.candleCache || new Map();
  const verifiedStreamMarkets = new Set(options.verifiedStreamMarkets || []);
  const streamedKeys = new Set();
  let streamPlan = null;

  // Access and rate-limit refusals are terminal for this bounded client session.
  const blockedVenues = new Map();
  let remainingRequests = Infinity;
  const beginBatch = (limit) => {
    if (!Number.isSafeInteger(limit) || limit < 0) throw new RangeError("Invalid request budget");
    remainingRequests = limit;
  };
  const stage1Limiters = Object.fromEntries(
    EXCHANGES.map((ex) => [ex, new TokenBucketLimiter(limits[ex].rps)]),
  );
  const stage2Limiters = Object.fromEntries(
    EXCHANGES.map((ex) => [ex, new TokenBucketLimiter(limits[ex].dirRps)]),
  );

  const metrics = Object.fromEntries(
    EXCHANGES.map((ex) => [
      ex,
      {
        stage1_requests: 0,
        stage2_requests: 0,
        quote_requests: 0,
        proxy_requests: 0,
        bytes: 0,
        content_length_bytes: 0,
        content_length_unknown: 0,
        rate_limits: 0,
        errors: 0,
        cache_hits: 0,
        stream_connections: 0,
        stream_frames: 0,
        stream_bytes: 0,
        stream_hits: 0,
        stream_seeded: 0,
        stream_groups_planned: 0,
        stream_groups_attempted: 0,
        directional_failure: null,
        incremental_reads: 0,
        cold_reads: 0,
        elapsed_ms: 0,
        discovery_status: null,
        discovery_source: null,
      },
    ]),
  );

  async function requestJson(exchange, url, { stage = 1, headers = DEFAULT_HEADERS, timeoutMs = 10_000, maxAttempts = 2 } = {}) {
    const limiter = stage === 2 ? stage2Limiters[exchange] : stage1Limiters[exchange];
    const stat = metrics[exchange];
    let lastErr = null;
    maxAttempts = Math.min(maxAttempts, options.maxAttempts ?? 2);
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      if (blockedVenues.has(exchange)) throw blockedVenues.get(exchange);
      if (Date.now() >= (options.deadlineMs ?? Infinity)) throw new Error("Hybrid wall-time budget exhausted");
      if (remainingRequests <= 0) throw new Error("Hybrid request budget exhausted");
      await limiter.wait();
      if (Date.now() >= (options.deadlineMs ?? Infinity)) throw new Error("Hybrid wall-time budget exhausted");
      if (blockedVenues.has(exchange)) throw blockedVenues.get(exchange);
      if (remainingRequests <= 0) throw new Error("Hybrid request budget exhausted");
      remainingRequests--;
      const started = performance.now();
      if (stage === 2) stat.stage2_requests++;
      else if (stage === 3) stat.quote_requests++;
      else stat.stage1_requests++;
      try {
        const res = await fetcher(url, {
          headers: exchange === "GATE" ? {...headers, "X-Gate-Size-Decimal":"1"} : headers,
          signal: AbortSignal.timeout(Math.max(1, Math.min(timeoutMs, (options.deadlineMs ?? Infinity) - Date.now()))),
          redirect: "error",
        });
        const buf = await res.arrayBuffer();
        stat.bytes += buf.byteLength;
        const length = res.headers?.get?.("Content-Length");
        if (length != null && /^\d+$/.test(length) && Number.isSafeInteger(Number(length))) stat.content_length_bytes += Number(length);
        else stat.content_length_unknown++;
        const text = new TextDecoder().decode(buf);
        if ([403, 451, 418, 429].includes(res.status)) {
          const rateLimited = res.status === 418 || res.status === 429;
          if (rateLimited) stat.rate_limits++;
          const error = Object.assign(new Error(`${exchange} HTTP ${res.status}`), {
            status: res.status,
            retryMs: rateLimited ? parseRetryMs(res, 15 * 60_000) : 60 * 60_000,
          });
          blockedVenues.set(exchange, error);
          stat.errors++;
          throw error;
        }
        if (!res.ok) {
          throw Object.assign(new Error(`${exchange} HTTP ${res.status}`), {
            status: res.status,
            body: text.slice(0, 200),
          });
        }
        return JSON.parse(text);
      } catch (err) {
        lastErr = err;
        if (blockedVenues.has(exchange)) throw blockedVenues.get(exchange);
        if (err?.status === 400 || err?.status === 404) {
          stat.errors++;
          throw err;
        }
        if (attempt + 1 >= maxAttempts) {
          stat.errors++;
          throw err;
        }
        await new Promise((r) => setTimeout(r, 400 * (attempt + 1)));
      } finally {
        stat.elapsed_ms += performance.now() - started;
      }
    }
    throw lastErr;
  }

  async function binanceGet(pathWithQuery, opts = {}) {
    return requestJson("BINANCE", BINANCE_DIRECT_BASE + pathWithQuery, opts);
  }

  async function discover(exchange, nowMs = Date.now()) {
    const stat = metrics[exchange];
    try {
      let raw;
      if (exchange === "BINANCE") {
        raw = await binanceGet("/fapi/v1/exchangeInfo", { stage: 1, timeoutMs: 12_000 });
        stat.discovery_source = "direct";
      } else if (exchange === "BITGET") {
        raw = await requestJson(
          "BITGET",
          "https://api.bitget.com/api/v2/mix/market/contracts?productType=USDT-FUTURES",
          { stage: 1, timeoutMs: 12_000 },
        );
        stat.discovery_source = "v2_mix_contracts";
      } else if (exchange === "GATE") {
        raw = await requestJson("GATE", "https://api.gateio.ws/api/v4/futures/usdt/contracts", {
          stage: 1,
          timeoutMs: 12_000,
        });
        stat.discovery_source = "v4_contracts";
      } else if (exchange === "KUCOIN") {
        raw = await requestJson("KUCOIN", "https://api-futures.kucoin.com/api/v1/contracts/active", {
          stage: 1,
          timeoutMs: 12_000,
        });
        stat.discovery_source = "v1_contracts_active";
      } else if (exchange === "MEXC") {
        raw = await requestJson("MEXC", "https://contract.mexc.com/api/v1/contract/detail", {
          stage: 1,
          timeoutMs: 12_000,
        });
        stat.discovery_source = "v1_contract_detail";
      } else if (exchange === "OKX") {
        raw = await requestJson("OKX", "https://www.okx.com/api/v5/public/instruments?instType=SWAP", {
          stage: 1,
          timeoutMs: 12_000,
        });
        stat.discovery_source = "v5_instruments";
      } else {
        throw new TypeError("Unsupported exchange: " + exchange);
      }
      const markets = discoverMarkets(exchange, raw, nowMs);
      stat.discovery_status = "OK";
      return markets;
    } catch (err) {
      stat.discovery_status = String(err?.message || err).slice(0, 140);
      throw err;
    }
  }

  // Plan every allowlisted warm market, not only the first 32 of each venue.
  // At most one group per venue per alarm; existing socket/frame/time guards
  // remain in the supplied collector. A rejected venue is never retried.
  async function prefetchClosed(markets,nowMs) {
    if(!options.streamCollector||!verifiedStreamMarkets.size)return true;
    const latest=Math.floor(nowMs/STEP_MS)*STEP_MS-STEP_MS;
    if(!streamPlan||streamPlan.latest!==latest){
      streamedKeys.clear();
      const queues=new Map();
      for(const exchange of EXCHANGES){
        if(!CLOSED_CANDLE_ENDPOINTS[exchange]||blockedVenues.has(exchange))continue;
        const selected=markets.filter(m=>{
          const key=m.exchange+":"+m.native,prior=candleCache.get(key);
          return m.exchange===exchange&&verifiedStreamMarkets.has(key)&&
            Array.isArray(prior)&&prior.length===24&&prior.at(-1).open_ms===latest-STEP_MS&&
            !!mergeRollingCandles([],prior,latest-STEP_MS);
        });
        const groups=[];
        for(let i=0;i<selected.length;i+=32)groups.push(selected.slice(i,i+32));
        queues.set(exchange,groups);
        metrics[exchange].stream_groups_planned=groups.length;
      }
      streamPlan={latest,queues};
    }
    for(const [exchange,groups] of streamPlan.queues){
      if(blockedVenues.has(exchange)){groups.length=0;continue;}
      if(!groups.length||remainingRequests<1)continue;
      if(Date.now()>=(options.deadlineMs??Infinity))break;
      const selected=groups.shift();
      remainingRequests--;
      const stat=metrics[exchange];stat.stream_connections++;stat.stream_groups_attempted++;
      const result=await options.streamCollector(exchange,selected,latest);
      stat.stream_frames+=result.frames||0;stat.stream_bytes+=result.bytes||0;
      if(["connection_error","subscription_error","subscription_refused","resource_limit"].includes(result.reason)){
        blockedVenues.set(exchange,new Error(exchange+" candle stream "+result.reason));groups.length=0;continue;
      }
      for(const market of selected){
        const key=exchange+":"+market.native,bar=result.bars?.get(market.native);
        if(!bar||bar.open_ms!==latest)continue;
        const merged=mergeRollingCandles(candleCache.get(key),[bar],latest);
        if(merged){candleCache.set(key,merged);streamedKeys.add(key);stat.stream_seeded++;}
      }
    }
    return [...streamPlan.queues.values()].every(groups=>!groups.length);
  }

  async function readCandles(market, nowMs = Date.now()) {
    const latestOpenMs = Math.floor(nowMs / STEP_MS) * STEP_MS - STEP_MS;
    const key = market.exchange + ":" + market.native;
    const prior = candleCache.get(key) || null;
    const cached = Array.isArray(prior) && prior.length===24 && Number.isSafeInteger(prior.at(-1)?.open_ms)
      ? mergeRollingCandles([],prior,prior.at(-1).open_ms) : null;
    const canIncremental =
      Array.isArray(cached) &&
      cached.length >= 23 &&
      cached.at(-1).open_ms >= latestOpenMs - 2 * STEP_MS &&
      cached.at(-1).open_ms <= latestOpenMs;

    if (cached && cached.length === 24 && cached.at(-1).open_ms === latestOpenMs) {
      metrics[market.exchange].cache_hits++;
      if(streamedKeys.has(key))metrics[market.exchange].stream_hits++;
      return cached;
    }
    const fetchBars = canIncremental ? 4 : 26;
    metrics[market.exchange][canIncremental ? "incremental_reads" : "cold_reads"]++;
    const endMs = latestOpenMs + STEP_MS;
    const startMs = endMs - fetchBars * STEP_MS;

    let incoming = [];
    if (market.exchange === "BINANCE") {
      const rows = await binanceGet(
        `/fapi/v1/klines?${new URLSearchParams({
          symbol: market.native,
          interval: "5m",
          limit: String(fetchBars),
          endTime: String(endMs-1),
        })}`,
        { stage: 1 },
      );
      if (!Array.isArray(rows)) return null;
      incoming = rows
        .filter((k) => Array.isArray(k) && Number(k[6]) === Number(k[0]) + STEP_MS - 1 && Number(k[0]) <= latestOpenMs)
        .map((k) => {
          const volume = Number(k[5]);
          const buyVolume = Number(k[9]);
          return {
            open_ms: Number(k[0]),
            open: Number(k[1]),
            high: Number(k[2]),
            low: Number(k[3]),
            close: Number(k[4]),
            volume,
            quote_volume: Number(k[7]),
            buy_volume: buyVolume,
            sell_volume: volume - buyVolume,
            trade_count: Number(k[8]),
          };
        });
    } else if (market.exchange === "OKX") {
      const body = await requestJson(
        "OKX",
        `https://www.okx.com/api/v5/market/candles?${new URLSearchParams({
          instId: market.native,
          bar: "5m",
          limit: String(fetchBars),
        })}`,
        { stage: 1 },
      );
      if (body?.code !== "0" || !Array.isArray(body.data)) return null;
      incoming = body.data
        .filter((r) => Array.isArray(r) && r[8] === "1" && Number(r[0]) <= latestOpenMs)
        .map((r) => ({
          open_ms: Number(r[0]),
          open: Number(r[1]),
          high: Number(r[2]),
          low: Number(r[3]),
          close: Number(r[4]),
          volume: Number(r[5]),
          base_volume: Number(r[6]),
          quote_volume: Number(r[7]),
        }));
    } else if (market.exchange === "BITGET") {
      const body = await requestJson(
        "BITGET",
        `https://api.bitget.com/api/v2/mix/market/candles?${new URLSearchParams({
          productType: "USDT-FUTURES",
          symbol: market.native,
          granularity: "5m",
          limit: String(fetchBars),
        })}`,
        { stage: 1 },
      );
      if (body?.code !== "00000" || !Array.isArray(body.data)) return null;
      incoming = body.data
        .filter((r) => Array.isArray(r) && Number(r[0]) <= latestOpenMs)
        .map((r) => ({
          open_ms: Number(r[0]),
          open: Number(r[1]),
          high: Number(r[2]),
          low: Number(r[3]),
          close: Number(r[4]),
          volume: Number(r[5]),
          quote_volume: Number(r[6]),
        }));
    } else if (market.exchange === "GATE") {
      const rows = await requestJson(
        "GATE",
        `https://api.gateio.ws/api/v4/futures/usdt/candlesticks?${new URLSearchParams({
          contract: market.native,
          interval: "5m",
          from: String(Math.floor(startMs / 1000)),
          to: String(Math.floor(endMs / 1000) - 1),
        })}`,
        { stage: 1 },
      );
      if (!Array.isArray(rows)) return null;
      incoming = rows
        .map((r) => ({
          open_ms: Number(r.t) * 1000,
          open: Number(r.o),
          high: Number(r.h),
          low: Number(r.l),
          close: Number(r.c),
          volume: Number(r.v),
          quote_volume: Number(r.sum),
        }))
        .filter((b) => b.open_ms <= latestOpenMs);
    } else if (market.exchange === "KUCOIN") {
      const body = await requestJson(
        "KUCOIN",
        `https://api-futures.kucoin.com/api/v1/kline/query?${new URLSearchParams({
          symbol: market.native,
          granularity: "5",
          from: String(startMs),
          to: String(endMs),
        })}`,
        { stage: 1 },
      );
      if (body?.code !== "200000" || !Array.isArray(body.data)) return null;
      incoming = body.data
        .filter((r) => Array.isArray(r) && Number(r[0]) <= latestOpenMs)
        .map((r) => ({
          open_ms: Number(r[0]),
          open: Number(r[1]),
          high: Number(r[2]),
          low: Number(r[3]),
          close: Number(r[4]),
          volume: Number(r[5]),
        }));
    } else if (market.exchange === "MEXC") {
      const body = await requestJson(
        "MEXC",
        `https://contract.mexc.com/api/v1/contract/kline/${encodeURIComponent(market.native)}?${new URLSearchParams({
          interval: "Min5",
          start: String(Math.floor(startMs / 1000)),
          end: String(Math.floor(endMs / 1000)),
        })}`,
        { stage: 1 },
      );
      const d = body?.data;
      if (!body?.success || !d || !Array.isArray(d.time)) return null;
      for (let i = 0; i < d.time.length; i++) {
        const openMs = Number(d.time[i]) * 1000;
        if (openMs > latestOpenMs) continue;
        incoming.push({
          open_ms: openMs,
          open: Number(d.open?.[i]),
          high: Number(d.high?.[i]),
          low: Number(d.low?.[i]),
          close: Number(d.close?.[i]),
          volume: Number(d.vol?.[i]),
          quote_volume: Number(d.amount?.[i]),
        });
      }
    } else {
      throw new TypeError("Unsupported exchange: " + market.exchange);
    }

    const merged = mergeRollingCandles(cached, incoming, latestOpenMs);
    if (merged) candleCache.set(key, merged);
    return merged;
  }

  async function readDirectional(market, openMs) {
    const key = market.exchange + ":" + market.native;
    const cachedBar = candleCache.get(key)?.findLast((b) => b.open_ms === openMs) || null;
    metrics[market.exchange].directional_failure=null;
    const fail=(reason,details={})=>{metrics[market.exchange].directional_failure={native:market.native,open_ms:openMs,reason,...details};return null;};

    if (market.exchange === "BINANCE") {
      if (
        cachedBar &&
        Number.isFinite(cachedBar.buy_volume) &&
        Number.isFinite(cachedBar.sell_volume)
      ) {
        return {
          open_ms: openMs,
          buy_volume: cachedBar.buy_volume,
          sell_volume: cachedBar.sell_volume,
          source: "binance_native_kline",
        };
      }
      return null;
    }

    if (market.exchange === "GATE") {
      // Gate deprecated last_id. A saturated time window must be bisected,
      // not accepted as complete or paginated using the obsolete parameter.
      const closeMs=openMs+STEP_MS;
      const pending=[[Math.floor(openMs/1000),Math.floor(closeMs/1000)]];
      const seen=new Set();
      let pages=0,buyVolume=0,sellVolume=0,tradeCount=0;
      while(pending.length){
        if(++pages>MAX_GATE_TRADE_PAGES)return fail("gate_page_cap",{pages:pages-1,pending:pending.length,trade_count:tradeCount});
        const [from,to]=pending.pop();
        const params={contract:market.native,from:String(from),to:String(to),limit:String(GATE_TRADE_LIMIT)};
        const rows=await requestJson("GATE",
          "https://api.gateio.ws/api/v4/futures/usdt/trades?"+new URLSearchParams(params),
          {stage:2,maxAttempts:1,headers:{...DEFAULT_HEADERS,timeUnit:"microsecond"}});
        if(!Array.isArray(rows))return fail("gate_invalid_response",{pages});
        if(rows.length>=GATE_TRADE_LIMIT){
          if(to-from<=1)return fail("gate_saturated_minimum_range",{pages,from,to,rows:rows.length});
          const mid=Math.floor((from+to)/2);
          pending.push([from,mid],[mid,to]);continue;
        }
        for(const row of rows){
          const id=row?.id;
          if(id==null||(typeof id==="number"&&!Number.isSafeInteger(id)))return fail("gate_invalid_trade_id",{pages});
          if(row.contract!=null&&row.contract!==market.native)return fail("gate_contract_mismatch",{pages});
          const ts=gateTradeTime(row);
          if(!Number.isFinite(ts)||ts<from*1000||ts>=(to+1)*1000)return fail("gate_timestamp_outside_range",{pages,from,to,ts:Number.isFinite(ts)?ts:null});
          if(ts<openMs||ts>=closeMs)continue;
          const idKey=String(id);if(seen.has(idKey))continue;seen.add(idKey);
          // Gate native decimal contract quantity: preserve sign and fraction. Never coerce null, boolean or empty values.
          const rawSize=row.size;
          const signed=typeof rawSize==="number"||typeof rawSize==="string"&&/^-?\d+(?:\.\d+)?$/.test(rawSize)?Number(rawSize):NaN;
          if(!Number.isFinite(signed)||signed===0)return fail("gate_invalid_trade_size",{pages,size_type:typeof rawSize,size_value:typeof rawSize==="string"||typeof rawSize==="number"?String(rawSize).slice(0,80):null});
          if(signed>0)buyVolume+=signed;else sellVolume-=signed;
          tradeCount++;
        }
      }
      if(!tradeCount&&cachedBar?.volume>0)return fail("gate_empty_nonzero_candle",{pages});
      return {open_ms:openMs,buy_volume:buyVolume,sell_volume:sellVolume,trade_count:tradeCount,source:"gate_bounded_time_range_trades"};
    }

    if (market.exchange === "OKX") {
      // Live run 49199661465: unit 1 matches native contract candle volume on ETH and AAVE; unit 2 is quote currency.
      const unit = "1";
      const body = await requestJson(
        "OKX",
        `https://www.okx.com/api/v5/rubik/stat/taker-volume-contract?${new URLSearchParams({
          instId: market.native,
          period: "5m",
          unit: String(unit),
        })}`,
        { stage: 2, maxAttempts: 1 },
      );
      const match = body?.code === "0" && Array.isArray(body.data)
        ? body.data.find((r) => Array.isArray(r) && Number(r[0]) === openMs) : null;
      const sellVolume = match ? Number(match[1]) : NaN;
      const buyVolume = match ? Number(match[2]) : NaN;
      const valid = Number.isFinite(buyVolume) && Number.isFinite(sellVolume) && buyVolume >= 0 && sellVolume >= 0;
      const aggregate = valid ? {open_ms:openMs,buy_volume:buyVolume,sell_volume:sellVolume,
        source:"okx_taker_volume_unit_1"} : null;
      if (!cachedBar || (aggregate && Math.abs(buyVolume+sellVolume-cachedBar.volume)<=cachedBar.volume*1e-9)) return aggregate;
      // Run 49200896215: statistics remained short of the final candle after +30s.
      // Keep the existing four-slot reserve: aggregate, recent page, at most one
      // documented history page, and one quote attempt. Never infer a side.
      if (remainingRequests < 1) return fail("okx_recovery_budget");
      const trades = await requestJson("OKX",
        "https://www.okx.com/api/v5/market/trades?"+new URLSearchParams({instId:market.native,limit:"500"}),
        {stage:2,maxAttempts:1});
      if (trades?.code !== "0" || !Array.isArray(trades.data) || !trades.data.length || trades.data.length>500) return fail("okx_invalid_trade_response");
      const closeMs=openMs+STEP_MS, seen=new Set();
      let buy=0,sell=0,minTs=Infinity,maxTs=-Infinity,count=0,lastId=null,pages=1;
      let pageError=null;
      const consume=(rows,limit)=>{
        if(!Array.isArray(rows)||!rows.length||rows.length>limit){pageError="invalid_length";return false;}
        // The API defines an exclusive older tradeId cursor, not a response
        // array ordering contract. Validate before sorting; keep exact volume,
        // unique identity, chronological boundaries and cross-page progress.
        const parsed=[];
        for(const row of rows){
          const ts=Number(row?.ts),size=Number(row?.sz),id=row?.tradeId;
          if(row?.instId!==market.native){pageError="wrong_instrument";return false;}
          if(typeof row.ts!=="string"||!/^\d+$/.test(row.ts)||!Number.isSafeInteger(ts)||ts<=0){pageError="invalid_timestamp";return false;}
          if(typeof id!=="string"||!/^\d{1,40}$/.test(id)){pageError="invalid_id";return false;}
          if(typeof row.sz!=="string"||!/^\d+(?:\.\d+)?$/.test(row.sz)||!Number.isFinite(size)||size<=0){pageError="invalid_size";return false;}
          if(!["buy","sell"].includes(row.side)){pageError="invalid_side";return false;}
          const key=BigInt(id).toString();
          if(seen.has(key)){pageError="duplicate_id";return false;}
          seen.add(key);parsed.push({id,key,ts,size,side:row.side});
        }
        parsed.sort((a,b)=>BigInt(a.key)>BigInt(b.key)?-1:BigInt(a.key)<BigInt(b.key)?1:0);
        for(const row of parsed){
          if(lastId!==null&&BigInt(row.id)>=BigInt(lastId)){pageError="cursor_nonprogress";return false;}
          if(row.ts>minTs){pageError="timestamp_order";return false;}
          lastId=row.id;minTs=Math.min(minTs,row.ts);maxTs=Math.max(maxTs,row.ts);
          if(row.ts<openMs||row.ts>=closeMs)continue;
          if(row.side==="buy")buy+=row.size;else sell+=row.size;
          count++;
        }
        return true;
      };
      if(!consume(trades.data,500))return fail("okx_invalid_trade_page",{pages,page_error:pageError});
      // Only use the spare slot when the caller still has the original four-slot reserve.
      // The cursor is exclusive (older trade IDs), so overlap or non-progress fails closed.
      if(minTs>openMs && remainingRequests>=2 && trades.data.length===500){
        const history=await requestJson("OKX",
          "https://www.okx.com/api/v5/market/history-trades?"+new URLSearchParams({instId:market.native,type:"1",after:lastId,limit:"100"}),
          {stage:2,maxAttempts:1});
        pages++;
        if(history?.code!=="0"||!consume(history.data,100))return fail("okx_invalid_trade_page",{pages,page_error:pageError||"history_response"});
      }
      if(minTs>openMs||maxTs<closeMs||Math.abs(buy+sell-cachedBar.volume)>cachedBar.volume*1e-9)return fail("okx_incomplete_trade_window",{pages,min_ts:minTs,max_ts:maxTs,trade_count:count,trade_volume:buy+sell,candle_volume:cachedBar.volume});
      return {open_ms:openMs,buy_volume:buy,sell_volume:sell,trade_count:count,source:pages===1?"okx_recent_trades_exact":"okx_paginated_trades_exact"};
    }

    if (market.exchange === "BITGET") {
      const body = await requestJson(
        "BITGET",
        `https://api.bitget.com/api/v3/market/futures-active-buy-sell?${new URLSearchParams({
          symbol: market.native,
          period: "5m",
        })}`,
        { stage: 2 },
      );
      if (body?.code !== "00000" || !Array.isArray(body.data)) return null;
      const match = body.data.find((r) => Number(r?.ts) === openMs);
      if (!match) return null;
      const buyVolume = Number(match.buyVolume);
      const sellVolume = Number(match.sellVolume);
      if (!Number.isFinite(buyVolume) || !Number.isFinite(sellVolume) || buyVolume < 0 || sellVolume < 0) return null;
      return {
        open_ms: openMs,
        buy_volume: buyVolume,
        sell_volume: sellVolume,
        source: "bitget_active_buy_sell",
      };
    }

    if (market.exchange === "KUCOIN") {
      const body = await requestJson(
        "KUCOIN",
        `https://api-futures.kucoin.com/api/v1/trade/history?${new URLSearchParams({
          symbol: market.native,
        })}`,
        { stage: 2 },
      );
      if (body?.code !== "200000" || !Array.isArray(body.data) || !body.data.length) return null;
      const closeMs = openMs + STEP_MS;
      let minTs = Infinity;
      let buyVolume = 0;
      let sellVolume = 0;
      let tradeCount = 0;
      const seen = new Set();
      for (const t of body.data) {
        const rawTs = Number(t.ts ?? t.time);
        const tsMs = rawTs > 1e15 ? Math.floor(rawTs / 1e6) : rawTs > 1e12 ? rawTs : rawTs * 1000;
        if (!Number.isFinite(tsMs)) return null;
        if (tsMs < minTs) minTs = tsMs;
        if (tsMs < openMs || tsMs >= closeMs) continue;
        const tid = t.tradeId != null ? String(t.tradeId) : null;
        if (tid && seen.has(tid)) continue;
        if (tid) seen.add(tid);
        const size = Number(t.size);
        if (!Number.isFinite(size) || size <= 0) return null;
        if (t.side === "buy") buyVolume += size;
        else if (t.side === "sell") sellVolume += size;
        else return null;
        tradeCount++;
      }
      if (minTs > openMs) return null;
      return {
        open_ms: openMs,
        buy_volume: buyVolume,
        sell_volume: sellVolume,
        trade_count: tradeCount,
        source: "kucoin_trade_history_exact",
      };
    }

    if (market.exchange === "MEXC") {
      const body = await requestJson(
        "MEXC",
        `https://contract.mexc.com/api/v1/contract/deals/${encodeURIComponent(market.native)}`,
        { stage: 2 },
      );
      if (!body?.success || !Array.isArray(body.data) || !body.data.length) return null;
      const closeMs = openMs + STEP_MS;
      let minTs = Infinity;
      let buyVolume = 0;
      let sellVolume = 0;
      let tradeCount = 0;
      for (const t of body.data) {
        const tsMs = Number(t.t);
        if (!Number.isFinite(tsMs)) return null;
        if (tsMs < minTs) minTs = tsMs;
        if (tsMs < openMs || tsMs >= closeMs) continue;
        const size = Number(t.v);
        if (!Number.isFinite(size) || size <= 0) return null;
        if (Number(t.T) === 1) buyVolume += size;
        else if (Number(t.T) === 2) sellVolume += size;
        else return null;
        tradeCount++;
      }
      if (minTs > openMs) return null;
      return {
        open_ms: openMs,
        buy_volume: buyVolume,
        sell_volume: sellVolume,
        trade_count: tradeCount,
        source: "mexc_deals_exact",
      };
    }

    return null;
  }

  async function readQuote(market) {
    if (market.exchange === "BINANCE") {
      const q = await binanceGet(`/fapi/v1/ticker/price?${new URLSearchParams({ symbol: market.native })}`, {
        stage: 3,
      });
      return { price: Number(q?.price), ts: Number(q?.time) };
    }
    if (market.exchange === "OKX") {
      const b = await requestJson(
        "OKX",
        `https://www.okx.com/api/v5/market/ticker?${new URLSearchParams({ instId: market.native })}`,
        { stage: 3, maxAttempts: 1 },
      );
      const r = b?.data?.[0];
      return { price: Number(r?.last), ts: Number(r?.ts) };
    }
    if (market.exchange === "BITGET") {
      const b = await requestJson(
        "BITGET",
        `https://api.bitget.com/api/v2/mix/market/ticker?${new URLSearchParams({
          productType: "USDT-FUTURES",
          symbol: market.native,
        })}`,
        { stage: 3 },
      );
      const r = b?.data?.[0];
      return { price: Number(r?.lastPr), ts: Number(r?.ts) };
    }
    if (market.exchange === "GATE") {
      // The ticker response does not carry an exchange trade timestamp.
      // Use the latest genuine trade instead of fabricating quote freshness.
      const rows=await requestJson("GATE","https://api.gateio.ws/api/v4/futures/usdt/trades?"+
        new URLSearchParams({contract:market.native,limit:"1"}),{stage:3});
      const r=Array.isArray(rows)&&rows.length===1?rows[0]:null;
      if(!r||(r.contract!=null&&r.contract!==market.native))return null;
      return {price:Number(r.price),ts:gateTradeTime(r)};
    }
    if (market.exchange === "KUCOIN") {
      const b = await requestJson(
        "KUCOIN",
        `https://api-futures.kucoin.com/api/v1/ticker?${new URLSearchParams({ symbol: market.native })}`,
        { stage: 3 },
      );
      const r = b?.data;
      const rawTs = Number(r?.ts);
      const ts = rawTs > 1e15 ? Math.floor(rawTs / 1e6) : rawTs;
      return { price: Number(r?.price), ts };
    }
    if (market.exchange === "MEXC") {
      const b = await requestJson(
        "MEXC",
        `https://contract.mexc.com/api/v1/contract/ticker?${new URLSearchParams({ symbol: market.native })}`,
        { stage: 3 },
      );
      const r = b?.data;
      return { price: Number(r?.lastPrice), ts: Number(r?.timestamp) };
    }
    return null;
  }

  return {
    metrics,
    candleCache,
    discover,
    readCandles,
    hasCurrentCandles(market,nowMs){
      const latest=Math.floor(nowMs/STEP_MS)*STEP_MS-STEP_MS;
      const prior=candleCache.get(market.exchange+":"+market.native);
      return !blockedVenues.has(market.exchange)&&Array.isArray(prior)&&prior.length===24&&prior.at(-1)?.open_ms===latest&&!!mergeRollingCandles([],prior,latest);
    },
    prefetchClosed,
    hasStreamSource: Boolean(options.streamCollector&&verifiedStreamMarkets.size),
    readDirectional,
    readQuote,
    requestJson,
    beginBatch,
    requestsRemaining: () => remainingRequests,
    isVenueBlocked: (exchange) => blockedVenues.has(exchange),
    isBinanceUsingProxy: () => false,
  };
}
