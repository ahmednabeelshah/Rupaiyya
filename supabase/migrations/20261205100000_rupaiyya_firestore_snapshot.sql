begin;

create table public.rupaiyya_firestore_snapshot (
    path text primary key,
    payload jsonb not null check (jsonb_typeof(payload) = 'object'),
    source_updated_at timestamptz,
    copied_at timestamptz not null default now()
);
alter table public.rupaiyya_firestore_snapshot enable row level security;
revoke all on public.rupaiyya_firestore_snapshot from public, anon, authenticated, service_role;
grant select, insert on public.rupaiyya_firestore_snapshot to service_role;

commit;
