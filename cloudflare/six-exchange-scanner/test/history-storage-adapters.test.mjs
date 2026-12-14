import test from "node:test";
import assert from "node:assert/strict";
import {privateBlobAdapter,postgresHistoryManifest} from "../scripts/history-storage-adapters.mjs";
import {packHour,HOUR} from "../scripts/hourly-history-archive.mjs";
const hour=HOUR*500000;
const archive=packHour({hour,now:hour+HOUR,rows:[{market:{exchange:"OKX",native:"BTC-USDT-SWAP"},asset_class:"crypto",bars:[{open_ms:hour,open:1,high:2,low:1,close:2,volume:3}]}]});
const d=archive.descriptor,writer="scanner_checkpoint_journal_writer_v1",reader="scanner_checkpoint_live_runner_v1";
const env=role=>({PGUSER:role,PGHOST:"db.abcdefghijklmnopqrst.supabase.co",PGDATABASE:"postgres",PGSSLMODE:"verify-full",PGSSLROOTCERT:"/fixture/ca",PGPASSWORD:"fixture",PATH:"/usr/bin"});
test("private Blob transport enforces private immutable upload and exact bytes",async()=>{
 let calls=0;
 const sdk={async put(path,bytes,options){calls++;assert.equal(path,d.path);assert.equal(options.access,"private");assert.equal(options.allowOverwrite,false);assert.equal(options.addRandomSuffix,false);assert.deepEqual(bytes,archive.packed);return {pathname:path}},async get(path,options){calls++;assert.equal(options.access,"private");return {statusCode:200,stream:new Response(archive.packed).body}}};
 assert.throws(()=>privateBlobAdapter({sdk,token:"fixture",budget:{admitted:false}}),/prerequisites/);
 const b=privateBlobAdapter({sdk,token:"fixture",budget:{admitted:true}});
 await assert.rejects(b.putIfAbsent(d.path,Buffer.from("bad")),/invalid/);assert.equal(calls,0);
 await b.putIfAbsent(d.path,archive.packed);assert.deepEqual(await b.read(d.path),archive.packed);assert.equal(calls,2);
 sdk.get=async()=>({statusCode:200,stream:new Response("bad").body});
 await assert.rejects(b.read(d.path),/digest/);
 await assert.rejects(b.read("https://example.com"),/path/);
});
test("manifest transport preserves scoped TLS and verifies exact committed receipt",async()=>{
 let calls=0;
 const execute=(cmd,args,options)=>{calls++;assert.equal(cmd,"psql");assert.equal(options.env.PGSSLMODE,"verify-full");assert.equal(options.env.PGUSER,writer);assert.match(options.input,/scanner_history_v1.hour_manifest/);assert.match(options.input,/current_user=/);return JSON.stringify({current_user:writer,session_user:writer,data:{revision:1,descriptor:d}})};
 const m=postgresHistoryManifest({access:"write",grantId:1,env:env(writer),execute});
 assert.deepEqual(await m.commitHour({expectedRevision:0,descriptor:d}),{revision:1,descriptor:d});
 await assert.rejects(m.commitHour({expectedRevision:0,descriptor:{...d,path:"' unsafe"}}),/descriptor/);assert.equal(calls,1);
 const ro=postgresHistoryManifest({access:"read",env:env(reader),execute:()=>{throw Error("unexpected SQL")}});
 await assert.rejects(ro.commitHour({expectedRevision:0,descriptor:d}),/scope/);
 assert.throws(()=>postgresHistoryManifest({access:"write",grantId:1,env:{...env(writer),PGSSLMODE:"require"}}),/TLS/);
});
