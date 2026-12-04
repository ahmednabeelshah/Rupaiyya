begin;

create table public.rupaiyya_paper_plans (
    signal_id text primary key check (length(signal_id) between 1 and 256),
    symbol text not null,
    side text not null check (side in ('LONG', 'SHORT')),
    entry numeric not null check (entry > 0 and entry < 'Infinity'::numeric),
    sl numeric not null check (sl > 0 and sl < 'Infinity'::numeric),
    tp1 numeric not null check (tp1 > 0 and tp1 < 'Infinity'::numeric),
    tp2 numeric not null check (tp2 > 0 and tp2 < 'Infinity'::numeric),
    source_mode text not null,
    source_status text not null,
    created_at timestamptz not null default now(),
    expires_at timestamptz not null,
    check (expires_at > created_at),
    check ((side = 'LONG' and sl < entry and entry < tp1 and tp1 < tp2)
        or (side = 'SHORT' and tp2 < tp1 and tp1 < entry and entry < sl))
);

create table public.rupaiyya_paper_decisions (
    signal_id text not null references public.rupaiyya_paper_plans,
    firebase_uid text not null check (length(firebase_uid) between 1 and 128),
    decision text not null check (decision in ('approve', 'reject')),
    decided_at timestamptz not null default now(),
    primary key (signal_id, firebase_uid)
);

create table public.rupaiyya_paper_positions (
    signal_id text not null,
    firebase_uid text not null,
    state text not null default 'armed' check (state in ('armed', 'open', 'closed', 'expired')),
    primary key (signal_id, firebase_uid),
    foreign key (signal_id, firebase_uid) references public.rupaiyya_paper_decisions
);

create table public.rupaiyya_paper_events (
    signal_id text not null,
    firebase_uid text not null,
    event_key text not null check (event_key in ('armed', 'entry', 'sl', 'tp1', 'tp2', 'close', 'expired')),
    event_at timestamptz not null default now(),
    details jsonb not null default '{}'::jsonb,
    primary key (signal_id, firebase_uid, event_key),
    foreign key (signal_id, firebase_uid) references public.rupaiyya_paper_positions
);

alter table public.rupaiyya_paper_plans enable row level security;
alter table public.rupaiyya_paper_decisions enable row level security;
alter table public.rupaiyya_paper_positions enable row level security;
alter table public.rupaiyya_paper_events enable row level security;

revoke all on public.rupaiyya_paper_plans, public.rupaiyya_paper_decisions,
    public.rupaiyya_paper_positions, public.rupaiyya_paper_events from public, anon, authenticated, service_role;
grant select, insert on public.rupaiyya_paper_plans to service_role;
grant select on public.rupaiyya_paper_decisions, public.rupaiyya_paper_positions,
    public.rupaiyya_paper_events to service_role;

-- The gateway must derive the UID from a verified Firebase token.
create function public.rupaiyya_decide_paper_plan(p_signal_id text, p_firebase_uid text, p_decision text)
returns jsonb language plpgsql security definer set search_path = '' as $$
declare
    plan_expiry timestamptz;
    recorded text;
begin
    if p_decision is null or p_decision not in ('approve', 'reject')
        or p_firebase_uid is null or length(p_firebase_uid) not between 1 and 128 then
        raise exception 'Invalid decision' using errcode = '22023';
    end if;

    select expires_at into plan_expiry from public.rupaiyya_paper_plans
        where signal_id = p_signal_id for update;
    if not found then
        raise exception 'Signal plan missing' using errcode = 'P0002';
    end if;

    select decision into recorded from public.rupaiyya_paper_decisions
        where signal_id = p_signal_id and firebase_uid = p_firebase_uid;
    if found then
        if recorded <> p_decision then
            raise exception 'Decision already recorded' using errcode = '23505';
        end if;
        return jsonb_build_object('decision', recorded, 'replayed', true);
    end if;
    if plan_expiry <= clock_timestamp() then
        raise exception 'Signal plan expired' using errcode = '22023';
    end if;

    insert into public.rupaiyya_paper_decisions (signal_id, firebase_uid, decision) values (p_signal_id, p_firebase_uid, p_decision);
    if p_decision = 'approve' then
        insert into public.rupaiyya_paper_positions (signal_id, firebase_uid)
            values (p_signal_id, p_firebase_uid);
        insert into public.rupaiyya_paper_events (signal_id, firebase_uid, event_key)
            values (p_signal_id, p_firebase_uid, 'armed');
    end if;
    return jsonb_build_object('decision', p_decision, 'replayed', false);
end;
$$;
revoke all on function public.rupaiyya_decide_paper_plan(text, text, text) from public, anon, authenticated;
grant execute on function public.rupaiyya_decide_paper_plan(text, text, text) to service_role;
commit;
