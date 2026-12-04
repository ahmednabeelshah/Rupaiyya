begin;
create table public.rupaiyya_paper_outcomes (
    signal_id text not null,
    firebase_uid text not null,
    closed_at timestamptz not null,
    close_reason text not null check (close_reason in ('sl', 'tp2', 'close')),
    realized_r numeric not null,
    net_return_pct numeric not null,
    primary key (signal_id, firebase_uid),
    foreign key (signal_id, firebase_uid) references public.rupaiyya_paper_positions,
    check (abs(realized_r) < 'Infinity'::numeric and abs(net_return_pct) < 'Infinity'::numeric)
);
alter table public.rupaiyya_paper_outcomes enable row level security;
revoke all on public.rupaiyya_paper_outcomes from public, anon, authenticated, service_role;
grant select on public.rupaiyya_paper_outcomes to service_role;

-- Only the trusted simulator can call this. Its realized return includes its costs and partial fills.
create function public.rupaiyya_record_paper_event(
    p_signal_id text, p_firebase_uid text, p_event text, p_at timestamptz,
    p_details jsonb, p_realized_r numeric default null, p_net_return_pct numeric default null
) returns jsonb language plpgsql security definer set search_path = '' as $$
declare
    status text;
    prior_at timestamptz;
    terminal boolean := p_event in ('sl', 'tp2', 'close');
begin
    if p_event is null or p_event not in ('entry', 'tp1', 'sl', 'tp2', 'close', 'expired')
        or p_at is null or p_at > clock_timestamp()
        or jsonb_typeof(p_details) is distinct from 'object' then
        raise exception 'Invalid paper event' using errcode = '22023';
    end if;

    select state into status from public.rupaiyya_paper_positions
      where signal_id=p_signal_id and firebase_uid=p_firebase_uid for update;
    if not found then raise exception 'Paper position missing' using errcode = 'P0002'; end if;
    if exists (select 1 from public.rupaiyya_paper_events
        where signal_id=p_signal_id and firebase_uid=p_firebase_uid and event_key=p_event) then
        if not exists (select 1 from public.rupaiyya_paper_events
            where signal_id=p_signal_id and firebase_uid=p_firebase_uid and event_key=p_event
              and event_at=p_at and details=p_details)
           or (terminal and not exists (select 1 from public.rupaiyya_paper_outcomes
                where signal_id=p_signal_id and firebase_uid=p_firebase_uid
                  and realized_r=p_realized_r and net_return_pct=p_net_return_pct)) then
            raise exception 'Conflicting paper event' using errcode = '23505';
        end if;
        return jsonb_build_object('state', status, 'replayed', true);
    end if;
    select max(event_at) into prior_at from public.rupaiyya_paper_events
      where signal_id=p_signal_id and firebase_uid=p_firebase_uid;
    if p_at < prior_at
       or (p_event in ('entry', 'expired') and status <> 'armed')
       or (p_event not in ('entry', 'expired') and status <> 'open')
       or (terminal and (p_realized_r is null or p_net_return_pct is null))
       or (not terminal and (p_realized_r is not null or p_net_return_pct is not null)) then
        raise exception 'Invalid paper position transition' using errcode = '22023';
    end if;
    status := case when terminal then 'closed' when p_event='expired' then 'expired' else 'open' end;
    insert into public.rupaiyya_paper_events values (p_signal_id,p_firebase_uid,p_event,p_at,p_details);
    update public.rupaiyya_paper_positions set state=status
      where signal_id=p_signal_id and firebase_uid=p_firebase_uid;
    if terminal then
        insert into public.rupaiyya_paper_outcomes
          values (p_signal_id,p_firebase_uid,p_at,p_event,p_realized_r,p_net_return_pct);
    end if;
    return jsonb_build_object('state', status, 'replayed', false);
end;
$$;
revoke all on function public.rupaiyya_record_paper_event(text,text,text,timestamptz,jsonb,numeric,numeric)
from public, anon, authenticated;
grant execute on function public.rupaiyya_record_paper_event(text,text,text,timestamptz,jsonb,numeric,numeric)
to service_role;
commit;
