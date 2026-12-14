import { DatabaseSync } from "node:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import assert from "node:assert/strict";
import { HybridCandleCache } from "../src/hybrid-cache.mjs";
import { createHybridVenueClient } from "../src/venues.mjs";
import { STEP_MS } from "../src/core.mjs";

class Sql {
  rows=new Map();
  writes=0;
  exec(query,...args) {
    if(query.startsWith("SELECT shard"))return {toArray:()=>[...this.rows.values()]};
    if(query.startsWith("INSERT INTO hybrid_candle_cache")){
      const [shard,version,payload,updated_ms]=args;
      this.rows.set(shard,{shard,version,payload,updated_ms});this.writes++;
    }
    if(query.startsWith("DELETE FROM hybrid_candle_cache")){this.rows.delete(args[0]);this.writes++;}
    return {toArray:()=>[]};
  }
}
const now=1000*STEP_MS+1000;
const last=Math.floor(now/STEP_MS)*STEP_MS-STEP_MS;
const window=(open=last)=>Array.from({length:24},(_,i)=>({open_ms:open-(23-i)*STEP_MS,open:10,high:11,low:9,close:10,volume:5}));
const make=(sql,clock=()=>now)=>{const c=new HybridCandleCache(sql,clock);c.initialize(1e6);return c;};
test("hybrid cache restores exact complete windows independently of trade cache",async()=>{
  const sql=new Sql(),c=make(sql);
  const bars=window(); c.set("OKX:BTC-USDT-SWAP",bars);
  assert.equal(c.flush(1e6).rows_written,1);
  const restored=make(sql);
  assert.deepEqual(restored.get("OKX:BTC-USDT-SWAP"),bars);
  let requests=0;
  const client=createHybridVenueClient({candleCache:restored,fetcher:async()=>{requests++;throw Error("unexpected network");}});
  assert.deepEqual(await client.readCandles({exchange:"OKX",native:"BTC-USDT-SWAP"},now),bars);
  assert.equal(requests,0);
  assert.equal(client.metrics.OKX.cache_hits,1);
});
test("dirty shards are persisted only on actual changes and recover incrementally",()=>{
  const sql=new Sql(),c=make(sql);
  c.set("BINANCE:BTCUSDT",window());c.flush(1e6);
  c.set("BINANCE:BTCUSDT",window());assert.equal(c.flush(1e6).rows_written,0);
  const newer=make(sql,()=>now+STEP_MS);
  newer.set("BINANCE:BTCUSDT",window(last+STEP_MS));assert.equal(newer.flush(1e6).rows_written,1);
  const restored=make(sql,()=>now+STEP_MS);
  assert.equal(restored.get("BINANCE:BTCUSDT").at(-1).open_ms,last+STEP_MS);
});
test("invalid or oversized windows cannot replace durable checkpoint",()=>{
  const sql=new Sql(),c=make(sql);
  assert.throws(()=>c.set("GATE:BTC_USDT",window().slice(1)),/Invalid or incomplete/);
  c.set("GATE:BTC_USDT",window());
  assert.throws(()=>c.flush(1),/Free resource ceiling/);
  assert.equal(sql.writes,0);
  c.flush(1e6);assert.equal(sql.writes,1);
});
test("stale persisted windows are rejected and cleaned without inventing data",()=>{
  const sql=new Sql(),c=make(sql);c.set("MEXC:BTC_USDT",window());c.flush(1e6);
  const stale=make(sql,()=>now+49*60*60*1000);
  assert.equal(stale.size,0);assert.equal(stale.rejected,1);
  stale.flush(1e6);assert.equal(sql.rows.size,0);
});

test("real SQLite file survives close and reopen across all six exchange caches",async()=>{
  const dir=mkdtempSync(join(tmpdir(),"rupaiyya-cache-"));
  const file=join(dir,"cache.sqlite");
  const keys=["BINANCE:BTCUSDT","BITGET:BTCUSDT","GATE:BTC_USDT","KUCOIN:XBTUSDTM","MEXC:BTC_USDT","OKX:BTC-USDT-SWAP"];
  let db;
  const adapter=()=>({exec(query,...args){
    if(query.startsWith("SELECT "))return {toArray:()=>db.prepare(query).all(...args)};
    db.prepare(query).run(...args);return {toArray:()=>[]};
  }});
  try{
    db=new DatabaseSync(file);
    const first=make(adapter());
    const bars=window().map(b=>({...b,buy_volume:3,sell_volume:2}));
    for(const key of keys)first.set(key,bars);
    const persisted=first.flush(1e6);
    assert.equal(persisted.rows_written,6);assert.ok(persisted.bytes>0);
    db.close();db=null;
    db=new DatabaseSync(file);
    const recovered=make(adapter());
    assert.equal(recovered.size,6);assert.equal(recovered.persistedSize,persisted.bytes);
    let requests=0;
    const client=createHybridVenueClient({candleCache:recovered,fetcher:async()=>{requests++;throw Error("unexpected network");}});
    for(const key of keys){
      const [exchange,native]=key.split(":");
      assert.deepEqual(await client.readCandles({exchange,native},now),bars);
    }
    assert.equal(requests,0);assert.equal(recovered.flush(1e6).rows_written,0);
    db.close();db=null;
    db=new DatabaseSync(file);
    const stale=make(adapter(),()=>now+49*60*60*1000);
    assert.equal(stale.size,0);assert.equal(stale.rejected,6);
    stale.flush(1e6);
    assert.equal(db.prepare("SELECT COUNT(*) AS count FROM hybrid_candle_cache").get().count,0);
  }finally{if(db)db.close();rmSync(dir,{recursive:true,force:true});}
});
