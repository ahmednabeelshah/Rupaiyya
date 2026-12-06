-- Applied by .github/workflows/deploy-rupaiyya-api.yml (manual) via `supabase db push`.
-- Purpose: give the Supabase-hosted /v1 API (supabase/functions/rupaiyya-api) the tables and the
-- RPC it needs to replace Modal. Additive only: nothing here alters or drops an existing object.
-- Every table is service_role-only (RLS on, no policies); the Edge Function verifies the Firebase
-- ID token and passes the verified uid, exactly like rupaiyya-paper-decisions does today.

-- ---------- helpers ----------
-- Firestore-exported timestamps arrive as {"value": ISO, "__firestore_type": "timestamp"}, a plain ISO
-- string, or epoch seconds/millis. Returns epoch millis, or null. Verified on all 206 current signals docs.
create or replace function public.rupaiyya_fs_ms(v jsonb) returns bigint
language sql stable set search_path = public, pg_temp as $$
  select case jsonb_typeof(v)
    when 'object' then (extract(epoch from (v->>'value')::timestamptz) * 1000)::bigint
    when 'string' then (extract(epoch from (v #>> '{}')::timestamptz) * 1000)::bigint
    when 'number' then case when (v #>> '{}')::numeric > 1e12 then (v #>> '{}')::bigint
                            else ((v #>> '{}')::numeric * 1000)::bigint end
  end
$$;

-- ---------- per-user state (replaces Firestore users/{uid}, users/{uid}/user_trades, manual_trades, alerts) ----------
create table if not exists public.rupaiyya_user_settings (
    firebase_uid text primary key check (length(firebase_uid) between 1 and 128),
    max_concurrent_trades integer check (max_concurrent_trades between 1 and 50),  -- TODO confirm Modal's real bounds/default
    risk_pct numeric check (risk_pct > 0 and risk_pct <= 100),                      -- TODO confirm
    updated_at timestamptz not null default now()
);

create table if not exists public.rupaiyya_user_trades (
    firebase_uid text not null check (length(firebase_uid) between 1 and 128),
    signal_id text not null check (length(signal_id) between 1 and 256),
    status text not null,                 -- e.g. CONFIRMED / OPEN / REJECTED / CLOSED_* (exact set: TODO from Modal)
    slot_id text,
    risk_pct numeric,
    confirmed_at timestamptz,
    closed_at timestamptz,
    close_reason text,
    exit_price numeric,
    realized_r numeric,
    primary key (firebase_uid, signal_id)
);
create index if not exists rupaiyya_user_trades_active on public.rupaiyya_user_trades (firebase_uid) where closed_at is null;

create table if not exists public.rupaiyya_manual_trades (
    id uuid primary key default gen_random_uuid(),
    firebase_uid text not null check (length(firebase_uid) between 1 and 128),
    status text not null default 'OPEN',
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    created_at timestamptz not null default now(),
    closed_at timestamptz
);
create index if not exists rupaiyya_manual_trades_uid on public.rupaiyya_manual_trades (firebase_uid, created_at desc);

create table if not exists public.rupaiyya_price_alerts (
    id uuid primary key default gen_random_uuid(),
    firebase_uid text not null check (length(firebase_uid) between 1 and 128),
    status text not null default 'ACTIVE',
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);
create index if not exists rupaiyya_price_alerts_uid on public.rupaiyya_price_alerts (firebase_uid, created_at desc);

alter table public.rupaiyya_user_settings enable row level security;
alter table public.rupaiyya_user_trades   enable row level security;
alter table public.rupaiyya_manual_trades enable row level security;
alter table public.rupaiyya_price_alerts  enable row level security;
revoke all on public.rupaiyya_user_settings, public.rupaiyya_user_trades,
              public.rupaiyya_manual_trades, public.rupaiyya_price_alerts from public, anon, authenticated;
grant select, insert, update, delete on public.rupaiyya_user_settings, public.rupaiyya_user_trades,
              public.rupaiyya_manual_trades, public.rupaiyya_price_alerts to service_role;

-- ---------- GET /v1/signals/live ----------
-- Response shape follows LiveSignals.parse / LiveSignal.parse in the Android client (ApiModels.kt):
--   { server_epoch_ms, signals: [ { signal_id, symbol, side, market_type, entry_price, stop_loss,
--     tp1_price, tp2_price, global_status, user_status, eligible, created_at, expires_at, closed_at, remaining_ms } ] }
-- ASSUMPTIONS to be verified with cutover/tools/shadow_compare.py against the live Modal response:
--   (a) the window is OPEN signals plus anything closed in the last 24h;
--   (b) eligible = OPEN, not past expiry, plan levels valid, and this user has no trade row yet.
--       (Slot-cap checks stay in the confirm path, as with rupaiyya_decide_paper_plan.)
create or replace function public.rupaiyya_signals_live(p_uid text)
returns jsonb language sql stable set search_path = public, pg_temp as $$
  with now_ms as (select (extract(epoch from clock_timestamp()) * 1000)::bigint n),
  s as (
    select d.payload p,
           public.rupaiyya_fs_ms(d.payload->'created_at') created_ms,
           coalesce(public.rupaiyya_fs_ms(d.payload->'expires_at'),
                    public.rupaiyya_fs_ms(d.payload->'created_at') + ((d.payload->>'ttl_seconds')::numeric * 1000)::bigint) expires_ms,
           public.rupaiyya_fs_ms(d.payload->'closed_at') closed_ms
    from public.rupaiyya_documents d
    where d.collection = 'signals'
      -- scanner_1h.py stores live signals as ACTIVE (Firestore gets OPEN); the client treats both as open.
      and (d.payload->>'global_status' in ('OPEN','ACTIVE')
           or public.rupaiyya_fs_ms(d.payload->'closed_at') > (select n from now_ms) - 86400000)
  )
  select jsonb_build_object(
    'server_epoch_ms', (select n from now_ms),
    'signals', coalesce(jsonb_agg(jsonb_build_object(
        'signal_id', s.p->>'signal_id',
        'symbol', s.p->>'symbol',
        'side', s.p->>'side',
        'market_type', 'FUTURES',
        'entry_price', s.p->'entry', 'stop_loss', s.p->'sl', 'tp1_price', s.p->'tp1', 'tp2_price', s.p->'tp2',
        'global_status', case when s.p->>'global_status' = 'ACTIVE' then 'OPEN' else s.p->>'global_status' end,
        'user_status', upper(t.status),
        'eligible', (s.p->>'global_status' in ('OPEN','ACTIVE')
                     and (s.expires_ms is null or s.expires_ms > (select n from now_ms))
                     and (s.p->>'entry')::numeric > 0 and (s.p->>'sl')::numeric > 0 and (s.p->>'tp1')::numeric > 0
                     and t.signal_id is null),
        'created_at', s.created_ms, 'expires_at', s.expires_ms, 'closed_at', s.closed_ms,
        'remaining_ms', greatest(coalesce(s.expires_ms - (select n from now_ms), 0), 0)
      ) order by s.created_ms desc), '[]'::jsonb))
  from s left join public.rupaiyya_user_trades t
    on t.firebase_uid = p_uid and t.signal_id = s.p->>'signal_id'
$$;
revoke execute on function public.rupaiyya_signals_live(text) from public, anon, authenticated;
grant execute on function public.rupaiyya_signals_live(text) to service_role;
