import {
  EXCHANGES, STEP_MS, filterPausedMarkets, prefilterCandidate,
  confirmDirectionalCandidate, rankAndDeduplicate,
} from "./core.mjs";
import { mapPool } from "./venues.mjs";

// The Free plan allows 50 external subrequests per invocation and six
// simultaneous outbound connections. Reserve at least ten calls for controls.
export const HYBRID_BATCH_REQUESTS = 40;
const CANDLE_BATCH = 36;
// Cache-only work needs no external requests. Bound it independently from
// the unchanged REST allowance; stop early at the existing bucket deadline.
// This cap is a research limit, not a claim about measured Workers CPU.
const CACHE_SCAN_BATCH = 512;
// A five-minute service must reserve room for discovery, acquisition, scoring and direction.
// 13 is the conservative per-cycle allowance: 13 * 288 = 3744, leaving 256 for recovery.
export const SUSTAINABLE_ALARMS_PER_CYCLE = Math.floor(4000 / 288);
export function restAlarmLowerBound(marketCount, requestCap=HYBRID_BATCH_REQUESTS) {
  if(!Number.isSafeInteger(marketCount)||marketCount<0||!Number.isSafeInteger(requestCap)||requestCap<1)throw new RangeError("invalid capacity inputs");
  return Math.ceil(marketCount/requestCap);
}
const CONCURRENCY = 6;
const MAX_GATE_DIRECTIONAL_PLUS_QUOTE = 21;
// Non-Gate adapters use at most one directional and one quote request;
// reserve four slots conservatively (two attempts each). Gate can traverse 20 pages.
const directionalReserve = exchange => exchange === "GATE" ? MAX_GATE_DIRECTIONAL_PLUS_QUOTE : 4;

export class HybridShadowCycle {
  constructor(client, now, params, paused, clock = Date.now) {
    this.client = client;
    this.now = now;
    this.clock = clock;
    this.params = params;
    this.paused = paused;
    this.latestOpen = Math.floor(now / STEP_MS) * STEP_MS - STEP_MS;
    this.deadline = this.latestOpen + 2 * STEP_MS;
    this.phase = "discovery";
    this.reason = null;
    this.markets = [];
    this.shortlist = [];
    this.confirmed = [];
    this.cursor = 0;
    this.directionalCursor = 0;
    this.stats = Object.fromEntries(EXCHANGES.map(ex => [ex, {
      discovery_ok: false, eligible: 0, paused: 0, targeted: 0,
      stage1_scanned: 0, stage1_missing: 0, shortlisted: 0,
      directional_reconciled: 0, directional_missing: 0,
      directional_unreconciled: 0, quote_rejected: 0, confirmed: 0,
    }]));
  }
  get done() { return this.phase === "done"; }
  expire() { this.reason = "closed_bucket_deadline"; this.phase = "done"; }
  async advance() {
    if (this.done) return;
    if (this.clock() >= this.deadline) { this.expire(); return; }
    this.client.beginBatch(HYBRID_BATCH_REQUESTS);
    if (this.phase === "discovery") {
      const results = await Promise.allSettled(EXCHANGES.map(ex => this.client.discover(ex, this.now)));
      const lists = results.map((r, i) => {
        const s = this.stats[EXCHANGES[i]];
        if (r.status !== "fulfilled") {
          s.error = String(r.reason?.message || r.reason).slice(0, 160);
          return [];
        }
        s.eligible = r.value.length;
        const filtered = filterPausedMarkets(r.value, this.paused);
        s.discovery_ok = r.value.length > 0;
        s.paused = filtered.paused;
        s.targeted = filtered.active.length;
        return filtered.active;
      });
      // Interleave venues so one large inventory cannot starve the other five.
      for (let i = 0; i < Math.max(0, ...lists.map(x => x.length)); i++) {
        for (const list of lists) if (list[i]) this.markets.push(list[i]);
      }
      this.phase = this.client.hasStreamSource ? "stream_prefetch" : "candles";
      if (!this.markets.length) { this.reason = "no_eligible_markets"; this.phase = "done"; }
    } else if (this.phase === "stream_prefetch") {
      const complete=await this.client.prefetchClosed(this.markets,this.now);
      if(complete!==false)this.phase="candles";
    } else if (this.phase === "candles") {
      // A fixed 36-market slice used to spend an alarm even on fully warm
      // windows. Keep at most 36 REST-eligible markets per alarm, while
      // processing a bounded cache-only prefix without extra subrequests.
      const batch=[];
      let cold=0;
      for(let i=this.cursor;i<this.markets.length&&batch.length<CACHE_SCAN_BATCH&&this.clock()<this.deadline;i++){
        const market=this.markets[i];
        const warm=this.client.hasCurrentCandles?.(market,this.now)===true;
        if(!warm&&cold>=CANDLE_BATCH)break;
        if(!warm)cold++;
        batch.push(market);
      }
      await mapPool(batch, CONCURRENCY, async market => {
        const s = this.stats[market.exchange];
        if (this.clock() >= this.deadline) { s.stage1_missing++; return; }
        try {
          const bars = await this.client.readCandles(market, this.now);
          if (!bars || bars.length !== 24 || bars.at(-1).open_ms !== this.latestOpen) {
            s.stage1_missing++; return;
          }
          s.stage1_scanned++;
          const preliminary = prefilterCandidate(market, bars, this.params, this.now);
          if (preliminary) { s.shortlisted++; this.shortlist.push(preliminary); }
        } catch { s.stage1_missing++; }
      });
      this.cursor += batch.length;
      if (this.cursor === this.markets.length) {
        this.phase = "directional";
        // Stable priority independent of asynchronous completion order.
        this.shortlist.sort((a,b) => b.z-a.z || a.market.exchange.localeCompare(b.market.exchange) ||
          a.market.native.localeCompare(b.market.native));
        if (!this.shortlist.length) this.phase = "done";
      }
    } else if (this.phase === "directional") {
      while (this.directionalCursor < this.shortlist.length &&
             this.client.requestsRemaining() >= directionalReserve(this.shortlist[this.directionalCursor].market.exchange) &&
             this.clock() < this.deadline) {
        const preliminary = this.shortlist[this.directionalCursor++];
        const s = this.stats[preliminary.market.exchange];
        let d;
        try { d = await this.client.readDirectional(preliminary.market, preliminary.bar_open_ms); }
        catch { s.directional_missing++; continue; }
        if (!d) { s.directional_missing++; continue; }
        if (d.open_ms !== preliminary.bar_open_ms ||
            !Number.isFinite(d.buy_volume) || !Number.isFinite(d.sell_volume) ||
            d.buy_volume < 0 || d.sell_volume < 0 ||
            Math.abs(d.buy_volume + d.sell_volume - preliminary.volume) > preliminary.volume * 1e-9) {
          s.directional_unreconciled++; continue;
        }
        s.directional_reconciled++;
        const candidate = confirmDirectionalCandidate(preliminary, d, this.params);
        if (!candidate) continue;
        let quote;
        try { quote = await this.client.readQuote(preliminary.market); }
        catch { s.quote_rejected++; continue; }
        if (!quote || !Number.isFinite(quote.price) || quote.price <= 0 ||
            !Number.isFinite(quote.ts) || Math.abs(this.clock()-quote.ts) > 30_000 ||
            Math.abs(quote.price / candidate.close - 1) > 0.0015 ||
            this.clock() >= this.deadline) {
          s.quote_rejected++; continue;
        }
        s.confirmed++;
        this.confirmed.push({...candidate,entry:quote.price});
      }
      if (this.directionalCursor === this.shortlist.length) this.phase = "done";
    }
    if (this.clock() >= this.deadline) this.expire();
  }
  summary() {
    const stats = Object.values(this.stats);
    const complete = this.done && !this.reason && stats.every(s => s.discovery_ok &&
      s.stage1_scanned === s.targeted && s.stage1_missing === 0 &&
      s.directional_reconciled === s.shortlisted &&
      s.directional_missing === 0 && s.directional_unreconciled === 0);
    return { mode:"hybrid_shadow", publish_enabled:false, phase:this.phase,
      complete, reason:this.reason, latest_closed_bar_ms:this.latestOpen,
      wall_ms:Math.max(0,this.clock()-this.now), stage1_attempted:this.cursor,
      capacity_plan:{sustainable_alarms_per_cycle:SUSTAINABLE_ALARMS_PER_CYCLE,rest_only_lower_bound:restAlarmLowerBound(this.markets.length),rest_only_fits:restAlarmLowerBound(this.markets.length)<=SUSTAINABLE_ALARMS_PER_CYCLE},
      directional_attempted:this.directionalCursor, venues:this.stats,
      ranked_deduped:rankAndDeduplicate(this.confirmed).length,
      requests_and_decoded_bytes:this.client.metrics };
  }
}
