// One real scanner checkpoint compression measurement, not a DB writer.
import {readFileSync,statSync} from "node:fs";
import {createHash} from "node:crypto";
import {makeFrame,applyFrame,RAW_MAX,SNAPSHOT_MAX,DELTA_MAX} from "./incremental-checkpoint.mjs";
import assert from "node:assert/strict";
const path=process.argv[2];assert(path&&statSync(path).size<=RAW_MAX,"invalid checkpoint file");
const raw=readFileSync(path),env=JSON.parse(raw),p=env.payload;
assert(p.fixture===false&&p.rows.length>0&&Number.isSafeInteger(p.bar),"live checkpoint required");
assert.equal(createHash("sha256").update(JSON.stringify(p)).digest("hex"),env.digest);
try{
 const f=makeFrame({mode:"live",revision:1,next:raw});
 assert.deepEqual(applyFrame(f),raw);
 assert(f.packed.length<=SNAPSHOT_MAX);
 console.log("LIVE_COMPRESSED_CHECKPOINT "+JSON.stringify({bar:p.bar,windows:p.rows.length,raw_bytes:raw.length,compressed_bytes:f.packed.length,saved_pct:100*(1-f.packed.length/raw.length),snapshot_cap:SNAPSHOT_MAX,delta_cap:DELTA_MAX,exact_roundtrip:true,database_written:false,publish_enabled:false}));
}catch(e){console.log("LIVE_COMPRESSED_CHECKPOINT "+JSON.stringify({bar:p.bar,windows:p.rows.length,raw_bytes:raw.length,status:"compression_refused",packed_bytes:Number.isSafeInteger(e.packedBytes)?e.packedBytes:null,snapshot_cap:SNAPSHOT_MAX,exact_roundtrip:false,database_written:false,publish_enabled:false}));process.exitCode=1;}
