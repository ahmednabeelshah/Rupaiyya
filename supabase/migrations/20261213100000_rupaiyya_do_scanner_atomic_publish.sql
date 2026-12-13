-- Atomic, global publication gate for the canary Durable Object scanner.
-- This migration is additive. The existing Binance scanner remains the live publisher
-- until the canary has been independently validated and an explicit cutover is approved.
create or replace function public.rupaiyya_publish_scanner_signal(p_signal jsonb)
returns boolean
language plpgsql
security invoker
set search_path = ''
as $$
declare
  v_id text;
  v_bucket bigint;
  v_last_bucket bigint;
  v_state jsonb;
begin
  if jsonb_typeof(p_signal) <> 'object'
     or p_signal->>'signal_id' is null
     or coalesce(p_signal->>'signal_id','') !~ '^[A-Z0-9]{2,20}USDT_[0-9]{6,}$'
     or p_signal->>'global_status' is distinct from 'OPEN'
     or p_signal->>'timeframe' is distinct from '5m'
     or p_signal->>'quote' is distinct from 'USDT'
     or p_signal->>'market_type' is distinct from 'FUTURES'
     or p_signal->>'execution_mode' is distinct from 'SIGNAL_ONLY'
     or (p_signal->>'side' is distinct from 'LONG' and p_signal->>'side' is distinct from 'SHORT')
     or (p_signal->>'exchange' is distinct from 'BINANCE' and p_signal->>'exchange' is distinct from 'BITGET' and p_signal->>'exchange' is distinct from 'GATE' and p_signal->>'exchange' is distinct from 'KUCOIN' and p_signal->>'exchange' is distinct from 'MEXC' and p_signal->>'exchange' is distinct from 'OKX')
     or p_signal->>'symbol' is null
     or p_signal->>'symbol' !~ '^[A-Z0-9]{2,20}USDT$'
     or p_signal->>'base' is distinct from left(p_signal->>'symbol',length(p_signal->>'symbol')-4)
     or coalesce((p_signal->>'entry')::numeric,0) <= 0
     or coalesce((p_signal->>'sl')::numeric,0) <= 0
     or coalesce((p_signal->>'tp1')::numeric,0) <= 0
     or coalesce((p_signal->>'tp2')::numeric,0) <= 0
     or coalesce((p_signal->>'ttl_seconds')::integer,0) not between 1 and 86400
     or (p_signal->>'side'='LONG' and not (
       (p_signal->>'sl')::numeric < (p_signal->>'entry')::numeric
       and (p_signal->>'entry')::numeric < (p_signal->>'tp1')::numeric
       and (p_signal->>'tp1')::numeric <= (p_signal->>'tp2')::numeric))
     or (p_signal->>'side'='SHORT' and not (
       (p_signal->>'tp2')::numeric <= (p_signal->>'tp1')::numeric
       and (p_signal->>'tp1')::numeric < (p_signal->>'entry')::numeric
       and (p_signal->>'entry')::numeric < (p_signal->>'sl')::numeric))
  then
    raise exception 'invalid scanner signal payload' using errcode = '22023';
  end if;

  v_id := p_signal->>'signal_id';
  v_bucket := pg_catalog.split_part(v_id,'_',2)::bigint;
  if v_bucket <= 0
     or p_signal->>'symbol' || '_' || v_bucket::text <> v_id
     or coalesce((p_signal->>'signal_bar_open_ms')::bigint / 300000,0) <> v_bucket-1 then
    raise exception 'invalid scanner bar bucket' using errcode = '22023';
  end if;

  -- Serialize competing scanner publishers. Existing Binance runs also write the same
  -- quality-state row; locking that row below makes the cooldown reservation visible.
  perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('rupaiyya:scanner:5m:global',0));

  if exists (
    select 1 from public.rupaiyya_documents d
    where d.collection='signals'
      and d.document_id ~ '^[A-Z0-9]{2,20}USDT_[0-9]{6,}$'
      and d.payload->>'timeframe'='5m'
      and d.payload->>'global_status' in ('OPEN','ACTIVE')
  ) then
    return false;
  end if;

  if exists (
    select 1 from public.rupaiyya_documents d
    where d.collection='signals' and d.document_id=v_id
  ) then
    return false;
  end if;

  select d.payload into v_state
  from public.rupaiyya_documents d
  where d.collection='app_state' and d.document_id='scanner_5m_quality_state'
  for update;

  if v_state is not null then
    if jsonb_typeof(v_state->'last_reserved_bucket') is distinct from 'number' then
      raise exception 'invalid existing scanner cooldown state' using errcode = '22023';
    end if;
    v_last_bucket := (v_state->>'last_reserved_bucket')::bigint;
    if v_bucket - v_last_bucket < 6 then
      return false;
    end if;
  end if;

  -- The row lock and advisory lock cover concurrent calls to this RPC. The prior
  -- Binance workflow remains in place and is not removed or disabled by this migration.
  insert into public.rupaiyya_documents(collection,document_id,payload)
  values ('app_state','scanner_5m_quality_state',
    jsonb_build_object('last_reserved_bucket',v_bucket,'signal_id',v_id,
                       'policy','directional-confirmation-all-active-v2'))
  on conflict(collection,document_id) do update
    set payload=excluded.payload,updated_at=pg_catalog.now();

  insert into public.rupaiyya_documents(collection,document_id,payload)
  values ('signals',v_id,p_signal)
  on conflict(collection,document_id) do nothing;
  if not found then
    return false;
  end if;
  return true;
end;
$$;

revoke all on function public.rupaiyya_publish_scanner_signal(jsonb) from public, anon, authenticated;
grant execute on function public.rupaiyya_publish_scanner_signal(jsonb) to service_role;

-- Make the existing Binance writer participate in the same global reservation lock.
-- This preserves rupaiyya_write_documents behavior for other collections while making
-- scanner_5m_quality_state an atomic compare-and-reserve for both scanner generations.
create or replace function public.rupaiyya_write_documents(documents jsonb)
returns integer
language plpgsql
security invoker
set search_path = ''
as $$
declare
  d jsonb;
  n integer := 0;
  v_prior jsonb;
  v_new_bucket bigint;
  v_old_bucket bigint;
begin
  if jsonb_typeof(documents) <> 'array' or jsonb_array_length(documents)>350 then
    raise exception 'Invalid batch';
  end if;
  for d in select value from jsonb_array_elements(documents) loop
    if d->>'collection'='app_state' and d->>'document_id'='scanner_5m_quality_state' then
      perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('rupaiyya:scanner:5m:global',0));
      if jsonb_typeof(d->'payload'->'last_reserved_bucket') is distinct from 'number' then
        raise exception 'Invalid scanner cooldown reservation' using errcode = '22023';
      end if;
      v_new_bucket := (d->'payload'->>'last_reserved_bucket')::bigint;
      select target.payload into v_prior
      from public.rupaiyya_documents target
      where target.collection='app_state' and target.document_id='scanner_5m_quality_state'
      for update;
      if v_prior is not null then
        if jsonb_typeof(v_prior->'last_reserved_bucket') is distinct from 'number' then
          raise exception 'Invalid existing scanner cooldown state' using errcode = '22023';
        end if;
        v_old_bucket := (v_prior->>'last_reserved_bucket')::bigint;
        if v_new_bucket-v_old_bucket<6 then
          raise exception 'Scanner cooldown reservation already held' using errcode = '55P03';
        end if;
      end if;
    end if;

    if coalesce((d->>'merge')::boolean,false) then
      insert into public.rupaiyya_documents as target(collection,document_id,payload)
      values(d->>'collection',d->>'document_id',d->'payload')
      on conflict(collection,document_id) do update
        set payload=target.payload || excluded.payload,updated_at=pg_catalog.now();
    else
      insert into public.rupaiyya_documents(collection,document_id,payload)
      values(d->>'collection',d->>'document_id',d->'payload')
      on conflict(collection,document_id) do update
        set payload=excluded.payload,updated_at=pg_catalog.now();
    end if;
    n := n+1;
  end loop;
  return n;
end;
$$;
revoke all on function public.rupaiyya_write_documents(jsonb) from public, anon, authenticated;
grant execute on function public.rupaiyya_write_documents(jsonb) to service_role;
