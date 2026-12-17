-- One-time, insert-only private live checkpoint seed. No production data or login grants.
begin;
create role scanner_checkpoint_live_seed_v1 nologin noinherit nosuperuser nocreatedb nocreaterole noreplication nobypassrls;
grant usage on schema scanner_checkpoint_v1 to scanner_checkpoint_live_seed_v1;
grant select(mode,revision) on scanner_checkpoint_v1.state to scanner_checkpoint_live_seed_v1;
grant insert(mode,revision,bar,payload,digest) on scanner_checkpoint_v1.state to scanner_checkpoint_live_seed_v1;
create policy checkpoint_live_seed_read_v1 on scanner_checkpoint_v1.state for select to scanner_checkpoint_live_seed_v1 using (mode = 'live');
create policy checkpoint_live_seed_insert_v1 on scanner_checkpoint_v1.state for insert to scanner_checkpoint_live_seed_v1 with check (mode = 'live' and revision = 1);
revoke all on function scanner_checkpoint_v1.save_checkpoint(text,bigint,bigint,bytea,text) from scanner_checkpoint_live_seed_v1;
commit;
