-- Private bounded journal. Separate identity; no production grants, no scheduling.
begin;
create role scanner_checkpoint_journal_writer_v1 nologin noinherit nosuperuser nocreatedb nocreaterole noreplication nobypassrls;
create table scanner_checkpoint_v1.journal (
 mode text not null check(mode in ('fixture','live')),
 revision bigint not null check(revision>0),
 bar bigint not null check(bar>0 and bar%300000=0),
 kind text not null check(kind=case when (revision-1)%48=0 then 'snapshot' else 'delta' end),
 base_digest text check(base_digest ~ '^[0-9a-f]{64}$'),
 result_digest text not null check(result_digest ~ '^[0-9a-f]{64}$'),
 packed_digest text not null check(packed_digest=encode(sha256(packed),'hex')),
 packed bytea not null check(octet_length(packed) between 1 and case when kind='snapshot' then 2097152 else 131072 end),
 primary key(mode,revision),
 check((revision=1 and base_digest is null) or (revision>1 and base_digest is not null))
);
alter table scanner_checkpoint_v1.journal enable row level security;
revoke all on scanner_checkpoint_v1.journal from public,anon,authenticated,service_role;
grant usage on schema scanner_checkpoint_v1 to scanner_checkpoint_journal_writer_v1;
grant select(mode,revision,bar,kind,result_digest) on scanner_checkpoint_v1.journal to scanner_checkpoint_journal_writer_v1;
grant insert,delete on scanner_checkpoint_v1.journal to scanner_checkpoint_journal_writer_v1;
grant select on scanner_checkpoint_v1.journal to scanner_checkpoint_live_runner_v1,scanner_checkpoint_fixture_runner_v1;
create policy journal_writer_select on scanner_checkpoint_v1.journal for select to scanner_checkpoint_journal_writer_v1 using(mode='live');
create policy journal_writer_insert on scanner_checkpoint_v1.journal for insert to scanner_checkpoint_journal_writer_v1 with check(mode='live');
create policy journal_writer_delete on scanner_checkpoint_v1.journal for delete to scanner_checkpoint_journal_writer_v1 using(mode='live');
create policy journal_live_read on scanner_checkpoint_v1.journal for select to scanner_checkpoint_live_runner_v1 using(mode='live');
create policy journal_fixture_read on scanner_checkpoint_v1.journal for select to scanner_checkpoint_fixture_runner_v1 using(mode='fixture');
create function scanner_checkpoint_v1.append_journal(p_mode text,p_revision bigint,p_bar bigint,p_kind text,p_base text,p_result text,p_digest text,p_packed bytea)
returns bigint language plpgsql security invoker set search_path=pg_catalog as $$
declare prev_rev bigint; prev_bar bigint; prev_digest text;
begin
 if p_mode is null or p_mode not in ('fixture','live') then raise exception 'invalid mode'; end if;
 perform pg_advisory_xact_lock(812601,case when p_mode='live' then 1 else 2 end);
 select revision,bar,result_digest into prev_rev,prev_bar,prev_digest from scanner_checkpoint_v1.journal where mode=p_mode order by revision desc limit 1;
 if p_revision is distinct from coalesce(prev_rev,0)+1 or p_base is distinct from prev_digest
    or (prev_rev is not null and p_bar is distinct from prev_bar+300000) then return null; end if;
 insert into scanner_checkpoint_v1.journal(mode,revision,bar,kind,base_digest,result_digest,packed_digest,packed)
 values(p_mode,p_revision,p_bar,p_kind,p_base,p_result,p_digest,p_packed);
 if p_kind='snapshot' then delete from scanner_checkpoint_v1.journal where mode=p_mode and revision<p_revision; end if;
 return p_revision;
end $$;
revoke all on function scanner_checkpoint_v1.append_journal(text,bigint,bigint,text,text,text,text,bytea) from public,anon,authenticated,service_role;
grant execute on function scanner_checkpoint_v1.append_journal(text,bigint,bigint,text,text,text,text,bytea) to scanner_checkpoint_journal_writer_v1;
commit;
