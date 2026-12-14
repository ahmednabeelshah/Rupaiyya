-- Isolated checkpoint store. No public Data API, production credentials, jobs or publication.
-- Deployment is explicit; only the project owner can provision a scoped runner identity.
create schema scanner_checkpoint_v1;
revoke all on schema scanner_checkpoint_v1 from public, anon, authenticated, service_role;
create table scanner_checkpoint_v1.state (
  mode text primary key check (mode in ('fixture','live')),
  revision bigint not null check (revision > 0),
  bar bigint not null check (bar > 0 and bar % 300000 = 0),
  payload bytea not null check (octet_length(payload) between 1 and 8388608),
  digest text not null check (digest = encode(sha256(payload), 'hex')),
  written_at timestamptz not null default now()
);
alter table scanner_checkpoint_v1.state enable row level security;
revoke all on table scanner_checkpoint_v1.state from public, anon, authenticated, service_role;

-- Atomic compare-and-swap: stale/duplicate writers cannot replace the last valid checkpoint.
-- No security definer; callers must have explicitly scoped DB grants.
create function scanner_checkpoint_v1.save_checkpoint(
  p_mode text, p_expected bigint, p_bar bigint, p_payload bytea, p_digest text
) returns bigint language plpgsql security invoker set search_path = pg_catalog as $$
declare next_revision bigint;
begin
  if p_mode is null or p_mode not in ('fixture','live') or p_expected is null or p_expected < 0
     or p_bar is null or p_bar <= 0 or p_bar % 300000 <> 0
     or p_payload is null or octet_length(p_payload) not between 1 and 8388608
     or p_digest is distinct from encode(sha256(p_payload),'hex') then
    raise exception 'invalid checkpoint';
  end if;
  if p_expected = 0 then
    insert into scanner_checkpoint_v1.state(mode,revision,bar,payload,digest)
      values(p_mode,1,p_bar,p_payload,p_digest)
      on conflict (mode) do nothing returning revision into next_revision;
  else
    update scanner_checkpoint_v1.state set revision = revision + 1, bar = p_bar,
      payload = p_payload, digest = p_digest, written_at = now()
      where mode = p_mode and revision = p_expected and bar < p_bar
      returning revision into next_revision;
  end if;
  return next_revision;
end;
$$;
revoke all on function scanner_checkpoint_v1.save_checkpoint(text,bigint,bigint,bytea,text) from public, anon, authenticated, service_role;
