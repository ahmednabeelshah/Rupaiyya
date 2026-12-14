import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

test("publication migration is additive, atomic, least-privilege and signal-only",async()=>{
  const sql=await readFile(new URL("../../../supabase/migrations/20261213100000_rupaiyya_do_scanner_atomic_publish.sql",import.meta.url),"utf8");
  assert.match(sql,/pg_advisory_xact_lock/);
  assert.match(sql,/create or replace function public\.rupaiyya_write_documents/);
  assert.match(sql,/Scanner cooldown reservation already held/);
  assert.match(sql,/global_status' in \('OPEN','ACTIVE'\)/);
  assert.match(sql,/last_reserved_bucket/);
  assert.match(sql,/directional-confirmation-all-active-v2/);
  assert.match(sql,/execution_mode.*SIGNAL_ONLY/);
  assert.match(sql,/revoke all on function public\.rupaiyya_publish_scanner_signal.*from public, anon, authenticated/s);
  assert.match(sql,/grant execute on function public\.rupaiyya_publish_scanner_signal.*to service_role/s);
});
