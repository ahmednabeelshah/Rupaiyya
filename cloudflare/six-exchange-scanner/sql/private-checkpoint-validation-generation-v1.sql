-- Bounded, append-only private validation generations; legacy verified journal sealed.
begin;
revoke insert,delete on scanner_checkpoint_v1.journal from scanner_checkpoint_journal_writer_v1;
revoke execute on function scanner_checkpoint_v1.append_journal(text,bigint,bigint,text,text,text,text,bytea) from scanner_checkpoint_journal_writer_v1;
create table scanner_checkpoint_v1.validation_generation (
 generation integer primary key check(generation between 1 and 4),
 opened_at timestamptz not null,
 expires_at timestamptz not null check(expires_at>opened_at and expires_at<=opened_at+interval '2 hours')
);
create table scanner_checkpoint_v1.validation_journal (
 generation integer not null references scanner_checkpoint_v1.validation_generation(generation),
 revision bigint not null check(revision in (1,2)),
 bar bigint not null check(bar>0 and bar%300000=0),
 kind text not null check(kind=case when revision=1 then 'snapshot' else 'delta' end),
 base_digest text check(base_digest ~ '^[0-9a-f]{64}$'),
 result_digest text not null check(result_digest ~ '^[0-9a-f]{64}$'),
 packed_digest text not null check(packed_digest=encode(sha256(packed),'hex')),
 packed bytea not null check(octet_length(packed) between 1 and case when revision=1 then 2097152 else 131072 end),
 primary key(generation,revision),
 check((revision=1 and base_digest is null) or (revision=2 and base_digest is not null))
);
alter table scanner_checkpoint_v1.validation_generation enable row level security;
alter table scanner_checkpoint_v1.validation_journal enable row level security;
revoke all on scanner_checkpoint_v1.validation_generation,scanner_checkpoint_v1.validation_journal from public,anon,authenticated,service_role;
grant select on scanner_checkpoint_v1.validation_generation to scanner_checkpoint_journal_writer_v1,scanner_checkpoint_live_runner_v1;
grant select(generation,revision,bar,kind,result_digest) on scanner_checkpoint_v1.validation_journal to scanner_checkpoint_journal_writer_v1;
grant insert on scanner_checkpoint_v1.validation_journal to scanner_checkpoint_journal_writer_v1;
grant select on scanner_checkpoint_v1.validation_journal to scanner_checkpoint_live_runner_v1;
create policy generation_metadata on scanner_checkpoint_v1.validation_generation for select to scanner_checkpoint_journal_writer_v1,scanner_checkpoint_live_runner_v1 using(true);
create policy validation_metadata on scanner_checkpoint_v1.validation_journal for select to scanner_checkpoint_journal_writer_v1 using(true);
create policy validation_read on scanner_checkpoint_v1.validation_journal for select to scanner_checkpoint_live_runner_v1 using(true);
create policy validation_insert on scanner_checkpoint_v1.validation_journal for insert to scanner_checkpoint_journal_writer_v1 with check(
 exists(select 1 from scanner_checkpoint_v1.validation_generation g where g.generation=validation_journal.generation and clock_timestamp()>=g.opened_at and clock_timestamp()<g.expires_at)
);
-- Mandatory even for direct INSERT; no privileged function or payload SELECT for writer.
create function scanner_checkpoint_v1.validate_generation_insert() returns trigger language plpgsql security invoker set search_path=pg_catalog as $$
declare prev_bar bigint; prev_digest text;
begin
 perform pg_advisory_xact_lock(812602,new.generation);
 if not exists(select 1 from scanner_checkpoint_v1.validation_generation g where g.generation=new.generation and clock_timestamp()>=g.opened_at and clock_timestamp()<g.expires_at)
 or new.bar<>(floor(extract(epoch from clock_timestamp())/300)::bigint-1)*300000 then raise exception 'validation generation or bucket expired'; end if;
 if new.revision=1 then
   if exists(select 1 from scanner_checkpoint_v1.validation_journal where generation=new.generation) then raise exception 'validation generation already seeded'; end if;
 elsif new.revision=2 then
   select bar,result_digest into prev_bar,prev_digest from scanner_checkpoint_v1.validation_journal where generation=new.generation and revision=1;
   if prev_bar is null or new.bar is distinct from prev_bar+300000 or new.base_digest is distinct from prev_digest then raise exception 'validation predecessor mismatch'; end if;
 else raise exception 'invalid revision'; end if;
 return new;
end $$;
revoke all on function scanner_checkpoint_v1.validate_generation_insert() from public,anon,authenticated,service_role;
grant execute on function scanner_checkpoint_v1.validate_generation_insert() to scanner_checkpoint_journal_writer_v1;
create trigger validation_generation_guard before insert on scanner_checkpoint_v1.validation_journal for each row execute function scanner_checkpoint_v1.validate_generation_insert();
commit;
