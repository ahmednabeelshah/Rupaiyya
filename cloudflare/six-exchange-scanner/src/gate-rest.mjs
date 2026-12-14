import { STEP_MS } from "./core.mjs";

const BASE = "https://api.gateio.ws/api/v4/futures/usdt/";
const HEADERS = {
  Accept: "application/json",
  "User-Agent": "RupaiyyaScanner/1.0 (+https://github.com/ahmednabeelshah/Rupaiyya)",
};
const MAX_TRADE_PAGES = 20;
const TRADE_PAGE_LIMIT = 1000;

export function gateRestSource(fetcher = fetch) {
  const metrics = { requests: 0, bytes: 0, elapsed_ms: 0, trade_pages: 0 };

  async function read(path, params) {
    const started = performance.now();
    metrics.requests++;
    try {
      const response = await fetcher(BASE + path + "?" + new URLSearchParams(params), {
        headers: HEADERS,
        signal: AbortSignal.timeout(10_000),
        redirect: "error",
      });
      if (!response.ok) throw new Error("Gate " + path + " HTTP " + response.status);
      const bytes = await response.arrayBuffer();
      metrics.bytes += bytes.byteLength;
      const rows = JSON.parse(new TextDecoder().decode(bytes));
      if (!Array.isArray(rows)) throw new Error("Invalid Gate " + path + " response");
      return rows;
    } finally {
      metrics.elapsed_ms += performance.now() - started;
    }
  }

  function contract(market) {
    if (market.exchange !== "GATE" || !/^[A-Z0-9]+_USDT$/.test(market.native)) {
      throw new TypeError("Invalid Gate market");
    }
    return market.native;
  }

  return {
    metrics,
    async readCandles(market, now) {
      const end = Math.floor(now / STEP_MS) * STEP_MS;
      const rows = await read("candlesticks", {
        contract: contract(market),
        interval: "5m",
        from: String((end - 24 * STEP_MS) / 1000),
        to: String(end / 1000 - 1),
      });
      const candles = rows
        .map((row) => ({
          open_ms: Number(row.t) * 1000,
          open: Number(row.o),
          high: Number(row.h),
          low: Number(row.l),
          close: Number(row.c),
          volume: Number(row.v),
          quote_volume: Number(row.sum),
        }))
        .filter((bar) => bar.open_ms < end)
        .sort((a, b) => a.open_ms - b.open_ms);
      if (
        candles.length !== 24 ||
        candles.some(
          (bar, i) =>
            bar.open_ms !== end - (24 - i) * STEP_MS ||
            ![bar.open, bar.high, bar.low, bar.close, bar.volume].every(Number.isFinite) ||
            bar.volume < 0 ||
            bar.low <= 0 ||
            bar.high < Math.max(bar.open, bar.close) ||
            bar.low > Math.min(bar.open, bar.close),
        )
      ) {
        return null;
      }
      return candles;
    },

    // Exact directional volume from Gate's executed futures trades endpoint.
    // Paginates backwards via last_id across [openMs, openMs + STEP_MS) and
    // fails closed if pagination exceeds MAX_TRADE_PAGES without completing.
    async readDirectional(market, openMs) {
      const symbol = contract(market);
      const fromSec = Math.floor(openMs / 1000);
      const toSec = Math.floor((openMs + STEP_MS) / 1000);
      const closeMs = openMs + STEP_MS;
      const seenIds = new Set();
      let buyVolume = 0;
      let sellVolume = 0;
      let tradeCount = 0;
      let lastId = null;
      let completed = false;

      for (let page = 0; page < MAX_TRADE_PAGES; page++) {
        metrics.trade_pages++;
        const params = {
          contract: symbol,
          from: String(fromSec),
          to: String(toSec),
          limit: String(TRADE_PAGE_LIMIT),
        };
        if (lastId !== null) params.last_id = String(lastId);
        const rows = await read("trades", params);
        if (!rows.length) {
          completed = true;
          break;
        }
        let minId = null;
        let sawBeforeWindow = false;
        for (const row of rows) {
          const id = row?.id;
          if (id === undefined || id === null) return null;
          const idKey = String(id);
          if (seenIds.has(idKey)) continue;
          seenIds.add(idKey);
          const numId = Number(id);
          if (Number.isSafeInteger(numId) && (minId === null || numId < minId)) minId = numId;
          const tsMs = Number(row.create_time_ms ?? Number(row.create_time) * 1000);
          if (!Number.isFinite(tsMs)) return null;
          if (tsMs < openMs) {
            sawBeforeWindow = true;
            continue;
          }
          if (tsMs >= closeMs) continue;
          const signed = Number(row.size);
          if (!Number.isFinite(signed) || signed === 0) return null;
          if (signed > 0) buyVolume += signed;
          else sellVolume += Math.abs(signed);
          tradeCount++;
        }
        if (rows.length < TRADE_PAGE_LIMIT || sawBeforeWindow) {
          completed = true;
          break;
        }
        if (minId === null || (lastId !== null && minId >= lastId)) return null;
        lastId = minId;
      }

      if (!completed) return null;
      return {
        open_ms: openMs,
        buy_volume: buyVolume,
        sell_volume: sellVolume,
        trade_count: tradeCount,
        source: "gate_trades_exact",
      };
    },
  };
}
