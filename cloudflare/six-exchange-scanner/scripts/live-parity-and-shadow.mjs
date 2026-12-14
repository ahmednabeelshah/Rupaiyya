import {
  EXCHANGES,
  STEP_MS,
  DEFAULT_PARAMS,
  prefilterCandidate,
  confirmDirectionalCandidate,
  rankAndDeduplicate,
} from "../src/core.mjs";
import { createHybridVenueClient, mapPool, VENUE_LIMITS } from "../src/venues.mjs";

const args = new Map(
  process.argv.slice(2).map((arg) => {
    const idx = arg.indexOf("=");
    return idx > 0 ? [arg.slice(0, idx), arg.slice(idx + 1)] : [arg, "true"];
  }),
);
const mode = args.get("--mode") || "parity";
const maxPerExchange = Number(args.get("--max-per-exchange") || "0");
const maxRequests = Number(args.get("--max-requests") || "0");
const maxWallMs = Number(args.get("--max-wall-ms") || (mode === "parity" ? "90000" : "250000"));
if (!Number.isSafeInteger(maxWallMs) || maxWallMs < 1000 || maxWallMs > 280000) throw new Error("Invalid wall-time limit");
if (!Number.isSafeInteger(maxRequests) || maxRequests < 1 || maxRequests > 10000) {
  throw new Error("Explicit --max-requests=1..10000 required for live probes");
}
if (!Number.isSafeInteger(maxPerExchange) || maxPerExchange < 0) throw new Error("Invalid --max-per-exchange");

async function runParityProbe(session = null) {
  const started = performance.now();
  const cpuStart = process.cpuUsage();
  const nowMs = session?.nowMs ?? Date.now();
  const latestOpenMs = Math.floor(nowMs / STEP_MS) * STEP_MS - STEP_MS;
  const client = session?.client ?? createHybridVenueClient({deadlineMs: nowMs+maxWallMs});
  if (!session) client.beginBatch(maxRequests);

  const discovery = {};
  const marketsByExchange = {};
  await Promise.all(
    EXCHANGES.map(async (ex) => {
      try {
        const list = await client.discover(ex, nowMs);
        marketsByExchange[ex] = list;
        discovery[ex] = {
          ok: true,
          eligible: list.length,
          source: client.metrics[ex].discovery_source,
        };
      } catch (err) {
        marketsByExchange[ex] = [];
        discovery[ex] = { ok: false, error: String(err?.message || err) };
      }
    }),
  );

  const parity = {};
  await Promise.all(
    EXCHANGES.map(async (ex) => {
      const list = marketsByExchange[ex];
      if (!list.length) {
        parity[ex] = { skipped: true };
        return;
      }
      const samples = [
        list.find((m) => m.base === "ETH") || list[0],
        list.find((m) => m.base === "AAVE") || list[Math.floor(list.length / 2)] || list[0],
      ].filter((m, idx, arr) => arr.findIndex((x) => x.native === m.native) === idx);

      const sampleResults = [];
      for (const market of samples) {
        let bars = null;
        let candleErr = null;
        try {
          bars = await client.readCandles(market, nowMs);
        } catch (e) {
          candleErr = String(e?.message || e);
        }
        const last = bars?.at(-1) || null;
        const entry = {
          native: market.native,
          bars: bars?.length || 0,
          candle_err: candleErr,
          open_ms: last?.open_ms || null,
          candle_vol: last?.volume ?? null,
          candle_base_vol: last?.base_volume ?? null,
          candle_quote_vol: last?.quote_volume ?? null,
        };

        if (last) {
          if (ex === "OKX") {
            entry.okx_units = {};
            for (const unit of ["0", "1", "2"]) {
              try {
                const body = await client.requestJson(
                  "OKX",
                  `https://www.okx.com/api/v5/rubik/stat/taker-volume-contract?${new URLSearchParams({
                    instId: market.native,
                    period: "5m",
                    unit,
                  })}`,
                  { stage: 2 },
                );
                const row = body?.data?.find((r) => Number(r[0]) === last.open_ms);
                if (row) {
                  const s = Number(row[1]);
                  const b = Number(row[2]);
                  entry.okx_units[unit] = { ts: Number(row[0]), buy: b, sell: s, sum: b + s };
                }
              } catch (e) {
                entry.okx_units[unit] = { error: String(e?.message || e) };
              }
            }
          } else if (ex === "BITGET") {
            try {
              const dir = await client.readDirectional(market, last.open_ms);
              entry.directional = dir ? { ...dir, sum: dir.buy_volume + dir.sell_volume } : null;
            } catch (e) {
              entry.directional_err = String(e?.message || e);
            }
            try {
              const fills = await client.requestJson(
                "BITGET",
                `https://api.bitget.com/api/v2/mix/market/fills-history?${new URLSearchParams({
                  productType: "USDT-FUTURES",
                  symbol: market.native,
                  startTime: String(last.open_ms),
                  endTime: String(last.open_ms + STEP_MS - 1),
                  limit: "1000",
                })}`,
                { stage: 2 },
              );
              const rows = Array.isArray(fills?.data) ? fills.data : [];
              let b = 0;
              let s = 0;
              let minTs = Infinity;
              for (const r of rows) {
                const ts = Number(r.ts);
                if (ts < minTs) minTs = ts;
                if (ts < last.open_ms || ts >= last.open_ms + STEP_MS) continue;
                const sz = Number(r.size);
                if (r.side === "buy") b += sz;
                else if (r.side === "sell") s += sz;
              }
              entry.bitget_fills = { count: rows.length, minTs, buy: b, sell: s, sum: b + s };
            } catch (e) {
              entry.bitget_fills = { error: String(e?.message || e) };
            }
          } else if (ex === "GATE") {
            try {
              const dir = await client.readDirectional(market, last.open_ms);
              entry.directional = dir
                ? {
                    ...dir,
                    sum: dir.buy_volume + dir.sell_volume,
                    rel_diff: last.volume > 0 ? Math.abs(dir.buy_volume + dir.sell_volume - last.volume) / last.volume : 0,
                  }
                : null;
            } catch (e) {
              entry.directional_err = String(e?.message || e);
            }
            try {
              const stats = await client.requestJson(
                "GATE",
                `https://api.gateio.ws/api/v4/futures/usdt/contract_stats?${new URLSearchParams({
                  contract: market.native,
                  interval: "5m",
                  from: String(last.open_ms / 1000),
                  limit: "3",
                })}`,
                { stage: 2 },
              );
              const row = Array.isArray(stats) ? stats.find((r) => Number(r.time) * 1000 === last.open_ms) : null;
              entry.gate_contract_stats = row
                ? {
                    long_taker_size: Number(row.long_taker_size),
                    short_taker_size: Number(row.short_taker_size),
                    sum: Number(row.long_taker_size) + Number(row.short_taker_size),
                  }
                : null;
            } catch (e) {
              entry.gate_contract_stats = { error: String(e?.message || e) };
            }
          } else {
            try {
              const dir = await client.readDirectional(market, last.open_ms);
              entry.directional = dir
                ? {
                    ...dir,
                    sum: dir.buy_volume + dir.sell_volume,
                    rel_diff: last.volume > 0 ? Math.abs(dir.buy_volume + dir.sell_volume - last.volume) / last.volume : 0,
                  }
                : null;
            } catch (e) {
              entry.directional_err = String(e?.message || e);
            }
          }
          try {
            entry.quote = await client.readQuote(market);
          } catch (e) {
            entry.quote = { error: String(e?.message || e) };
          }
        }
        if (last) {
          const dir = ex === "OKX" ? entry.okx_units?.["2"] : entry.directional;
          const buy = dir?.buy_volume ?? dir?.buy;
          const sell = dir?.sell_volume ?? dir?.sell;
          entry.directional_reconciles = Number.isFinite(buy) && Number.isFinite(sell) && buy >= 0 && sell >= 0 &&
            Math.abs(buy + sell - last.volume) <= last.volume * 1e-9;
        }
        sampleResults.push(entry);
      }
      parity[ex] = sampleResults;
    }),
  );

  const cpu = process.cpuUsage(cpuStart);
  const mem = process.memoryUsage();
  console.log(
    "LIVE_PARITY_REPORT " +
      JSON.stringify({
        mode: "parity",
        timestamp_utc: new Date().toISOString(),
        latest_closed_bar_ms: latestOpenMs,
        discovery,
        parity,
        metrics: client.metrics,
        resources: {
          wall_ms: Math.round(performance.now() - started),
          cpu_user_ms: Math.round(cpu.user / 1000),
          cpu_system_ms: Math.round(cpu.system / 1000),
          rss_mb: Number((mem.rss / 1048576).toFixed(2)),
          peak_rss_mb: Number((process.resourceUsage().maxRSS / 1024).toFixed(2)),
          heap_used_mb: Number((mem.heapUsed / 1048576).toFixed(2)),
        },
      }),
  );
  return {discovery, marketsByExchange};
}

async function runShadowScan(session = null) {
  const started = performance.now();
  const cpuStart = process.cpuUsage();
  const nowMs = session?.nowMs ?? Date.now();
  const client = session?.client ?? createHybridVenueClient({deadlineMs: nowMs+maxWallMs});
  if (!session) client.beginBatch(maxRequests);

  const venueSummary = {};
  const allConfirmed = [];

  await Promise.all(
    EXCHANGES.map(async (ex) => {
      const exStart = performance.now();
      let markets = [];
      try {
        if (session) {
          if (!session.discovery[ex]?.ok) throw Error(session.discovery[ex]?.error || "Discovery unavailable");
          if (client.isVenueBlocked(ex)) throw Error("Venue refused requests during parity; no retry");
          markets = session.marketsByExchange[ex];
        } else markets = await client.discover(ex, nowMs);
      } catch (err) {
        venueSummary[ex] = { discovery_ok: Boolean(session?.discovery[ex]?.ok), eligible_total: session?.marketsByExchange[ex]?.length || 0, targeted: session?.marketsByExchange[ex]?.length || 0, stage1_scanned: 0, stage1_missing: session?.marketsByExchange[ex]?.length || 0, error: String(err?.message || err), ...client.metrics[ex] };
        return;
      }
      const target = maxPerExchange > 0 ? markets.slice(0, maxPerExchange) : markets;
      let scanned = 0;
      let missingCandles = 0;
      const shortlisted = [];

      await mapPool(target, VENUE_LIMITS[ex].concurrency, async (market) => {
        try {
          const bars = await client.readCandles(market, nowMs);
          if (!bars) {
            missingCandles++;
            return;
          }
          scanned++;
          const prelim = prefilterCandidate(market, bars, DEFAULT_PARAMS, nowMs);
          if (prelim) shortlisted.push(prelim);
        } catch {
          missingCandles++;
        }
      });

      let missingDirectional = 0;
      let unreconciledDirectional = 0;
      const confirmed = [];

      await mapPool(shortlisted, VENUE_LIMITS[ex].dirConcurrency, async (prelim) => {
        try {
          const dir = await client.readDirectional(prelim.market, prelim.bar_open_ms);
          if (!dir) {
            missingDirectional++;
            return;
          }
          const cand = confirmDirectionalCandidate(prelim, dir, DEFAULT_PARAMS);
          if (!cand) {
            if (Math.abs(dir.buy_volume + dir.sell_volume - prelim.volume) > prelim.volume * 1e-9) {
              unreconciledDirectional++;
            }
            return;
          }
          const quote = await client.readQuote(prelim.market);
          if (
            !quote ||
            !Number.isFinite(quote.price) ||
            !Number.isFinite(quote.ts) ||
            Math.abs(quote.price / cand.close - 1) > 0.0015 ||
            Math.abs(Date.now() - quote.ts) > 30_000
          ) {
            return;
          }
          confirmed.push({ ...cand, entry: quote.price });
        } catch {
          missingDirectional++;
        }
      });

      allConfirmed.push(...confirmed);
      venueSummary[ex] = {
        discovery_ok: true,
        eligible_total: markets.length,
        targeted: target.length,
        stage1_scanned: scanned,
        stage1_missing: missingCandles,
        stage1_shortlisted: shortlisted.length,
        stage2_missing_directional: missingDirectional,
        stage2_unreconciled: unreconciledDirectional,
        stage2_confirmed: confirmed.length,
        elapsed_ms: Math.round(performance.now() - exStart),
        ...client.metrics[ex],
      };
    }),
  );

  const ranked = rankAndDeduplicate(allConfirmed);
  const cpu = process.cpuUsage(cpuStart);
  const mem = process.memoryUsage();
  console.log(
    "LIVE_SHADOW_REPORT " +
      JSON.stringify({
        mode: "shadow",
        publish_enabled: false,
        pinned_bar_open_ms: Math.floor(nowMs / STEP_MS) * STEP_MS - STEP_MS,
        finished_within_bucket: Date.now() < (Math.floor(nowMs / STEP_MS) + 1) * STEP_MS,
        timestamp_utc: new Date().toISOString(),
        venues: venueSummary,
        totals: {
          eligible: Object.values(venueSummary).reduce((s, v) => s + (v.eligible_total || 0), 0),
          scanned: Object.values(venueSummary).reduce((s, v) => s + (v.stage1_scanned || 0), 0),
          shortlisted: Object.values(venueSummary).reduce((s, v) => s + (v.stage1_shortlisted || 0), 0),
          confirmed: allConfirmed.length,
          ranked_deduped: ranked.length,
        },
        top_candidates: ranked.slice(0, 5),
        resources: {
          wall_ms: Math.round(performance.now() - started),
          cpu_user_ms: Math.round(cpu.user / 1000),
          cpu_system_ms: Math.round(cpu.system / 1000),
          rss_mb: Number((mem.rss / 1048576).toFixed(2)),
          peak_rss_mb: Number((process.resourceUsage().maxRSS / 1024).toFixed(2)),
          heap_used_mb: Number((mem.heapUsed / 1048576).toFixed(2)),
        },
      }),
  );
}

if (mode === "combined") {
  const nowMs = Date.now();
  const deadlineMs = Math.min(nowMs + maxWallMs, (Math.floor(nowMs / STEP_MS) + 1) * STEP_MS);
  const client = createHybridVenueClient({deadlineMs,maxAttempts:1});
  client.beginBatch(maxRequests);
  const discovery = await runParityProbe({nowMs,client});
  await runShadowScan({nowMs,client,...discovery});
} else if (mode === "shadow") await runShadowScan();
else if (mode === "parity") await runParityProbe();
else throw new Error("Invalid mode");
