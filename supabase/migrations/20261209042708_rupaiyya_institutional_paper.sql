begin;
-- Separate automated virtual book; no migration or modification of user positions.
create table public.rupaiyya_institutional_paper_book (
  id text primary key check (id='institutional-v1'),
  revision bigint not null default 0 check (revision>=0),
  state jsonb not null check (state->>'mode'='PAPER_ONLY'),
  snapshot jsonb not null check (snapshot->>'mode'='PAPER_ONLY'),
  committed_at timestamptz not null default clock_timestamp()
);
create table public.rupaiyya_institutional_paper_ticks (
  revision bigint primary key,
  observed_ms bigint not null unique,
  snapshot jsonb not null,
  events jsonb not null check (jsonb_typeof(events)='array'),
  committed_at timestamptz not null default clock_timestamp()
);
alter table public.rupaiyya_institutional_paper_book enable row level security;
alter table public.rupaiyya_institutional_paper_ticks enable row level security;
revoke all on public.rupaiyya_institutional_paper_book, public.rupaiyya_institutional_paper_ticks from public, anon, authenticated, service_role;
grant select on public.rupaiyya_institutional_paper_book, public.rupaiyya_institutional_paper_ticks to service_role;
-- Trusted worker owns the calculation; row lock and revision CAS make one tick atomic.
create function public.rupaiyya_commit_institutional_paper(p_revision bigint,p_state jsonb,p_snapshot jsonb,p_events jsonb)
returns jsonb language plpgsql security definer set search_path='' as $$
declare current_revision bigint; prior_ms bigint; tick_ms bigint; next_revision bigint;
begin
  if p_revision is null or p_revision < -1 or p_state->>'mode' is distinct from 'PAPER_ONLY'
    or p_snapshot->>'mode' is distinct from 'PAPER_ONLY'
    or jsonb_typeof(p_events) is distinct from 'array'
    or octet_length(p_state::text)>250000 or octet_length(p_events::text)>250000 then
    raise exception 'invalid paper tick' using errcode='22023';
  end if;
  tick_ms := (p_state->>'last')::bigint;
  if tick_ms is null or tick_ms<>(p_snapshot->>'as_of')::bigint
    or tick_ms>floor(extract(epoch from clock_timestamp())*1000)
    or tick_ms<floor(extract(epoch from clock_timestamp())*1000)-120000 then
    raise exception 'invalid paper timestamp' using errcode='22023';
  end if;
  perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('rupaiyya-institutional-v1',0));
  select revision,(state->>'last')::bigint into current_revision,prior_ms
    from public.rupaiyya_institutional_paper_book where id='institutional-v1' for update;
  if not found then
    if p_revision<>-1 then raise exception 'paper revision conflict' using errcode='40001'; end if;
    next_revision:=0;
    insert into public.rupaiyya_institutional_paper_book(id,revision,state,snapshot)
      values('institutional-v1',next_revision,p_state,p_snapshot);
  else
    if current_revision<>p_revision or tick_ms<=prior_ms then
      raise exception 'paper revision conflict' using errcode='40001';
    end if;
    next_revision:=current_revision+1;
    update public.rupaiyya_institutional_paper_book set revision=next_revision,state=p_state,snapshot=p_snapshot,committed_at=clock_timestamp()
      where id='institutional-v1';
  end if;
  insert into public.rupaiyya_institutional_paper_ticks(revision,observed_ms,snapshot,events)
    values(next_revision,tick_ms,p_snapshot,p_events);
  return jsonb_build_object('revision',next_revision,'mode','PAPER_ONLY');
end;
$$;
revoke all on function public.rupaiyya_commit_institutional_paper(bigint,jsonb,jsonb,jsonb) from public,anon,authenticated,service_role;
grant execute on function public.rupaiyya_commit_institutional_paper(bigint,jsonb,jsonb,jsonb) to service_role;
commit;
