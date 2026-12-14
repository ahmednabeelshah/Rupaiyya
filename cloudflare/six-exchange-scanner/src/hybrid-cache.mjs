import { EXCHANGES, STEP_MS } from "./core.mjs";
import { mergeRollingCandles } from "./venues.mjs";

const VERSION=1;
const SHARDS=32;
const RETENTION_MS=48*60*60*1000;
const bytes=s=>new TextEncoder().encode(s).byteLength;
function shardFor(key) {
  if(typeof key!=="string" || key.length>160) throw new TypeError("Invalid hybrid cache key");
  const split=key.indexOf(":");
  const ex=key.slice(0,split), native=key.slice(split+1);
  if(!EXCHANGES.includes(ex)||!native) throw new TypeError("Invalid hybrid market key");
  let hash=2166136261;
  for(const c of native) hash=Math.imul(hash^c.charCodeAt(0),16777619);
  return ex+":"+((hash>>>0)%SHARDS);
}
function validWindow(bars,now) {
  if(!Array.isArray(bars)||bars.length!==24) return null;
  const last=bars.at(-1)?.open_ms;
  if(!Number.isSafeInteger(last)||last+STEP_MS>now||last<now-RETENTION_MS) return null;
  // A persisted cache must be a complete consecutive window of valid native
  // OHLCV bars. Never use a stale or partially restored window as a fresh bar.
  const checked=mergeRollingCandles([],bars,last);
  if(!checked) return null;
  return checked.map(b=>{
    const bar={open_ms:b.open_ms,open:b.open,high:b.high,low:b.low,close:b.close,volume:b.volume};
    for(const field of ["quote_volume","base_volume","trade_count"])
      if(Number.isFinite(b[field])&&b[field]>=0)bar[field]=b[field];
    if(Number.isFinite(b.buy_volume)&&Number.isFinite(b.sell_volume)&&b.buy_volume>=0&&b.sell_volume>=0&&
       Math.abs(b.buy_volume+b.sell_volume-b.volume)<=b.volume*1e-9) {
      bar.buy_volume=b.buy_volume;bar.sell_volume=b.sell_volume;
    }
    return bar;
  });
}
export class HybridCandleCache extends Map {
  constructor(sql,clock=Date.now) {
    super();
    this.sql=sql;this.clock=clock;this.shards=new Map();this.dirty=new Set();
    this.persistedBytes=new Map();this.rowsWritten=0;this.rejected=0;
  }
  initialize(maxBytes) {
    this.sql.exec("CREATE TABLE IF NOT EXISTS hybrid_candle_cache (shard TEXT PRIMARY KEY, version INTEGER NOT NULL, payload TEXT NOT NULL, updated_ms INTEGER NOT NULL)");
    const rows=this.sql.exec("SELECT shard, version, payload FROM hybrid_candle_cache").toArray();
    let total=0;
    for(const row of rows) {const size=bytes(row.payload||"");this.persistedBytes.set(row.shard,size);total+=size;}
    if(total>maxBytes) throw new Error("Hybrid cache exceeds Free resource ceiling");
    for(const row of rows) {
      if(row.version!==VERSION) {this.rejected++;this.dirty.add(row.shard);continue;}
      try {
        const values=JSON.parse(row.payload);
        if(!Array.isArray(values))throw Error("invalid payload");
        for(const pair of values) {
          if(!Array.isArray(pair)||pair.length!==2||shardFor(pair[0])!==row.shard) {this.rejected++;this.dirty.add(row.shard);continue;}
          const window=validWindow(pair[1],this.clock());
          if(!window){this.rejected++;this.dirty.add(row.shard);continue;}
          this.addWindow(pair[0],window,row.shard);
        }
      } catch {this.rejected++;this.dirty.add(row.shard);}
    }
  }
  addWindow(key,window,shard) {
    super.set(key,window);
    if(!this.shards.has(shard))this.shards.set(shard,new Set());
    this.shards.get(shard).add(key);
  }
  set(key,bars) {
    const shard=shardFor(key),window=validWindow(bars,this.clock());
    if(!window)throw new Error("Invalid or incomplete hybrid candle window");
    const previous=this.get(key);
    if(previous&&previous.at(-1).open_ms>window.at(-1).open_ms)return this;
    if(previous&&JSON.stringify(previous)===JSON.stringify(window))return this;
    this.addWindow(key,window,shard);this.dirty.add(shard);
    return this;
  }
  delete(key) {
    if(!super.has(key))return false;
    const shard=shardFor(key);
    this.shards.get(shard)?.delete(key);this.dirty.add(shard);
    return super.delete(key);
  }
  prune(now=this.clock()) {
    for(const [key,bars] of this)if(bars.at(-1).open_ms<now-RETENTION_MS)this.delete(key);
  }
  get persistedSize() {return [...this.persistedBytes.values()].reduce((a,b)=>a+b,0);}
  flush(maxBytes) {
    this.prune();
    const pending=[];
    let total=this.persistedSize;
    for(const shard of this.dirty) {
      const entries=[...(this.shards.get(shard)||[])].sort().map(key=>[key,this.get(key)]);
      const payload=JSON.stringify(entries);
      const size=entries.length?bytes(payload):0;
      total+=size-(this.persistedBytes.get(shard)||0);
      pending.push({shard,payload,size});
    }
    if(total>maxBytes)throw new Error("Hybrid cache exceeds Free resource ceiling");
    for(const {shard,payload,size} of pending) {
      if(size)this.sql.exec("INSERT INTO hybrid_candle_cache(shard,version,payload,updated_ms) VALUES(?,?,?,?) ON CONFLICT(shard) DO UPDATE SET version=excluded.version,payload=excluded.payload,updated_ms=excluded.updated_ms",shard,VERSION,payload,this.clock());
      else this.sql.exec("DELETE FROM hybrid_candle_cache WHERE shard=?",shard);
      if(size)this.persistedBytes.set(shard,size);else this.persistedBytes.delete(shard);
      this.dirty.delete(shard);this.rowsWritten++;
    }
    return {bytes:this.persistedSize,rows_written:pending.length};
  }
}
