-- Additive private history manifest. No changes to existing checkpoint or signal tables.
-- No active grant created here. Authorization must bind one specific closed hour,
-- exact prior revision and immutable digest, and expire within two hours.
create schema scanner_history_v1;
revoke all on schema scanner_history_v1 from public,anon,authenticated,service_role;
grant usage on schema scanner_history_v1 to scanner_checkpoint_journal_writer_v1,scanner_checkpoint_live_runner_v1;
create table scanner_history_v1.write_grant (
 grant_id bigint primary key check(grant_id>0),
 hour_ms bigint not null check(hour_ms>0 and hour_ms%3600000=0),
 expected_revision bigint not null check(expected_revision>=0),
 packed_sha256 text not null check(packed_sha256 ~ '^[a-f0-9]{64}$'),
 opened_at timestamptz not null,
 expires_at timestamptz not null check(expires_at>opened_at and expires_at<=opened_at+interval '2 hours'),
 check(hour_ms+3600000<=extract(epoch from opened_at)*1000)
);
create table scanner_history_v1.hour_manifest (
 revision bigint primary key check(revision>0),
 grant_id bigint not null unique references scanner_history_v1.write_grant(grant_id),
 hour_ms bigint not null unique check(hour_ms>0 and hour_ms%3600000=0),
 bytes integer not null check(bytes between 1 and 1200000),
 sha256 text not null check(sha256 ~ '^[a-f0-9]{64}$'),
 raw_sha256 text not null check(raw_sha256 ~ '^[a-f0-9]{64}$'),
 path text not null unique check(path='rupaiyya-history-v1/'||hour_ms::text||'/'||sha256||'.json.gz')
);
alter table scanner_history_v1.write_grant enable row level security;
alter table scanner_history_v1.hour_manifest enable row level security;
revoke all on all tables in schema scanner_history_v1 from public,anon,authenticated,service_role;
grant select on scanner_history_v1.write_grant to scanner_checkpoint_journal_writer_v1;
grant select,insert on scanner_history_v1.hour_manifest to scanner_checkpoint_journal_writer_v1;
grant select on scanner_history_v1.hour_manifest to scanner_checkpoint_live_runner_v1;
create policy grant_metadata on scanner_history_v1.write_grant for select to scanner_checkpoint_journal_writer_v1 using(true);
create policy manifest_metadata on scanner_history_v1.hour_manifest for select to scanner_checkpoint_journal_writer_v1,scanner_checkpoint_live_runner_v1 using(true);
create policy manifest_insert on scanner_history_v1.hour_manifest for insert to scanner_checkpoint_journal_writer_v1 with check(
 exists(select 1 from scanner_history_v1.write_grant g where g.grant_id=hour_manifest.grant_id
 and g.hour_ms=hour_manifest.hour_ms and g.expected_revision=hour_manifest.revision-1 and g.packed_sha256=hour_manifest.sha256
 and clock_timestamp()>=g.opened_at and clock_timestamp()<g.expires_at)
);
create function scanner_history_v1.validate_manifest_insert() returns trigger language plpgsql security invoker set search_path=pg_catalog as $$
declare last_revision bigint;
begin
 perform pg_advisory_xact_lock(812603,1);
 select coalesce(max(revision),0) into last_revision from scanner_history_v1.hour_manifest;
 if new.revision<>last_revision+1 or not exists(
 select 1 from scanner_history_v1.write_grant g where g.grant_id=new.grant_id
 and g.hour_ms=new.hour_ms and g.expected_revision=last_revision and g.packed_sha256=new.sha256
 and clock_timestamp()>=g.opened_at and clock_timestamp()<g.expires_at
 ) then raise exception 'history manifest authorization or revision mismatch'; end if;
 return new;
end $$;
revoke all on function scanner_history_v1.validate_manifest_insert() from public,anon,authenticated,service_role;
grant execute on function scanner_history_v1.validate_manifest_insert() to scanner_checkpoint_journal_writer_v1;
create trigger manifest_guard before insert on scanner_history_v1.hour_manifest for each row execute function scanner_history_v1.validate_manifest_insert();
