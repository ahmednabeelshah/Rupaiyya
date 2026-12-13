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
     or coalesce(p_signal->>'signal_id','') !~ '^[A-Z0-9]{2,20}USDT_[0-9]{6,}$'
     or p_signal->>'global_status' <> 'OPEN'
     or p_signal->>'timeframe' <> '5m'
     or p_signal->>'quote' <> 'USDT'
     or p_signal->>'market_type' <> 'FUTURES'
     or p_signal->>'execution_mode' <> 'SIGNAL_ONLY'
     or p_signal->>'side' not in ('LONG','SHORT')
     or p_signal->>'exchange' not in ('BINANCE','BITGET','GATE','KUCOIN','MEXC','OKX')
     or coalesce((p_signal->>'entry')::numeric,0) <= 0
     or coalesce((p_signal->>'sl')::numeric,0) <= 0
     or coalesce((p_signal->>'tp1')::numeric,0) <= 0
     or coalesce((p_signal->>'tp2')::numeric,0) <= 0
     or coalesce((p_signal->>'ttl_seconds')::integer,0) not between 1 and 86400
  then
    raise exception 'invalid scanner signal payload' using errcode = '22023';
  end if;

  v_id := p_signal->>'signal_id';
  v_bucket := pg_catalog.split_part(v_id,'_',2)::bigint;
  if v_bucket <= 0 then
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
