begin;

-- Server-side ceiling of 30 concurrent paper positions (armed or open) per user.
-- Additive: no table or row is altered. Replays of an earlier decision and rejects are never blocked.
create index if not exists rupaiyya_paper_positions_active_uid
    on public.rupaiyya_paper_positions (firebase_uid) where state in ('armed', 'open');

create or replace function public.rupaiyya_decide_paper_plan(p_signal_id text, p_firebase_uid text, p_decision text)
returns jsonb language plpgsql security definer set search_path = '' as $$
declare
    plan_expiry timestamptz;
    recorded text;
begin
    if p_decision is null or p_decision not in ('approve', 'reject')
        or p_firebase_uid is null or length(p_firebase_uid) not between 1 and 128 then
        raise exception 'Invalid decision' using errcode = '22023';
    end if;

    -- Serialises one user's decisions, so parallel approvals of different plans cannot pass the cap.
    perform pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(p_firebase_uid, 0));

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
    if p_decision = 'approve' and (select count(*) from public.rupaiyya_paper_positions
            where firebase_uid = p_firebase_uid and state in ('armed', 'open')) >= 30 then
        raise exception 'Concurrent slot limit reached' using errcode = '54000';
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
