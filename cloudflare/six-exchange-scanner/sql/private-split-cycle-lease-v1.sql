-- Isolated, default-deny shadow lease and quota reservation. No runtime identity,
-- admission row, checkpoint mutation, cron, or production privileges provisioned.
begin;
create schema scanner_split_control_v1;
revoke all on schema scanner_split_control_v1 from public,anon,authenticated,service_role;
create table scanner_split_control_v1.admission (
 singleton boolean primary key default true check(singleton),
 epoch bigint not null check(epoch>0),
 opens_at timestamptz not null,
 expires_at timestamptz not null check(expires_at>opens_at and expires_at<=opens_at+interval '2 hours'),
 acquisition_per_attempt integer not null check(acquisition_per_attempt between 1 and 4800),
 verification_per_attempt integer not null check(verification_per_attempt between 1 and 600),
 acquisition_budget bigint not null check(acquisition_budget>=acquisition_per_attempt),
 verification_budget bigint not null check(verification_budget>=verification_per_attempt),
 acquisition_reserved bigint not null default 0 check(acquisition_reserved between 0 and acquisition_budget),
 verification_reserved bigint not null default 0 check(verification_reserved between 0 and verification_budget)
);
create table scanner_split_control_v1.cycle (
 bar bigint primary key check(bar>0 and bar%300000=0),
 epoch bigint not null check(epoch>0),
 fence bigint not null check(fence>0),
 token_digest text not null check(token_digest ~ '^[0-9a-f]{64}$'),
 expires_at timestamptz not null,
 finished_at timestamptz,
 receipt_digest text check(receipt_digest ~ '^[0-9a-f]{64}$'),
 check((finished_at is null)=(receipt_digest is null))
);
alter table scanner_split_control_v1.admission enable row level security;
alter table scanner_split_control_v1.cycle enable row level security;
revoke all on all tables in schema scanner_split_control_v1 from public,anon,authenticated,service_role;
-- A full per-attempt budget is reserved, not refunded on timeout or takeover.
-- Native provider usage and scope must be established before an operator adds admission.
create function scanner_split_control_v1.reserve_cycle(p_epoch bigint,p_bar bigint,p_token_digest text,p_ttl_seconds integer)
returns bigint language plpgsql security definer set search_path='' as $$
declare a scanner_split_control_v1.admission%rowtype;
 c scanner_split_control_v1.cycle%rowtype;
 t timestamptz; until_at timestamptz; new_fence bigint;
begin
 if p_epoch is null or p_bar is null or p_token_digest is null or p_token_digest !~ '^[0-9a-f]{64}$'
 or p_ttl_seconds is null or p_ttl_seconds not between 1 and 120 then return null; end if;
 -- Lock order is always admission then cycle. Sample time after acquiring locks.
 select * into a from scanner_split_control_v1.admission where singleton for update;
 if not found or a.epoch<>p_epoch then return null; end if;
 select * into c from scanner_split_control_v1.cycle where bar=p_bar for update;
 t:=clock_timestamp();
 if t<a.opens_at or t>=a.expires_at or p_bar<>(floor(extract(epoch from t)/300)::bigint-1)*300000 then return null; end if;
 if c.bar is not null then
  if c.finished_at is not null or c.epoch<>p_epoch then return null; end if;
  if c.expires_at>t then
   -- An ambiguous repeat of the identical reservation is idempotent.
   if c.token_digest=p_token_digest then return c.fence; end if;
   return null;
  end if;
  -- An expired credential cannot revive its own lease.
  if c.token_digest=p_token_digest then return null; end if;
 end if;
 if a.acquisition_budget-a.acquisition_reserved<a.acquisition_per_attempt
 or a.verification_budget-a.verification_reserved<a.verification_per_attempt then return null; end if;
 until_at:=least(t+make_interval(secs=>p_ttl_seconds),a.expires_at,to_timestamp((p_bar+600000)/1000.0));
 if until_at<=t then return null; end if;
 new_fence:=coalesce(c.fence,0)+1;
 update scanner_split_control_v1.admission set acquisition_reserved=acquisition_reserved+a.acquisition_per_attempt,
 verification_reserved=verification_reserved+a.verification_per_attempt where singleton;
 insert into scanner_split_control_v1.cycle(bar,epoch,fence,token_digest,expires_at)
 values(p_bar,p_epoch,new_fence,p_token_digest,until_at)
 on conflict(bar) do update set fence=excluded.fence,token_digest=excluded.token_digest,expires_at=excluded.expires_at;
 return new_fence;
end $$;
-- This records only a terminal shadow receipt, NOT a checkpoint payload or permission to publish.
-- A future checkpoint writer must perform its fenced write and terminal transition atomically.
create function scanner_split_control_v1.finish_cycle(p_epoch bigint,p_bar bigint,p_fence bigint,p_token_digest text,p_receipt_digest text)
returns boolean language plpgsql security definer set search_path='' as $$
declare a scanner_split_control_v1.admission%rowtype;
 c scanner_split_control_v1.cycle%rowtype;
 t timestamptz;
begin
 if p_epoch is null or p_bar is null or p_fence is null or p_token_digest is null or p_receipt_digest is null
 or p_token_digest !~ '^[0-9a-f]{64}$' or p_receipt_digest !~ '^[0-9a-f]{64}$' then return false; end if;
 select * into a from scanner_split_control_v1.admission where singleton for update;
 if not found or a.epoch<>p_epoch then return false; end if;
 select * into c from scanner_split_control_v1.cycle where bar=p_bar for update;
 if not found or c.epoch<>p_epoch or c.fence<>p_fence or c.token_digest<>p_token_digest then return false; end if;
 if c.finished_at is not null then return c.receipt_digest=p_receipt_digest; end if;
 t:=clock_timestamp();
 if t<a.opens_at or t>=a.expires_at or t>=c.expires_at or p_bar<>(floor(extract(epoch from t)/300)::bigint-1)*300000 then return false; end if;
 update scanner_split_control_v1.cycle set finished_at=t,receipt_digest=p_receipt_digest where bar=p_bar;
 return true;
end $$;
revoke all on function scanner_split_control_v1.reserve_cycle(bigint,bigint,text,integer) from public,anon,authenticated,service_role;
revoke all on function scanner_split_control_v1.finish_cycle(bigint,bigint,bigint,text,text) from public,anon,authenticated,service_role;
commit;
