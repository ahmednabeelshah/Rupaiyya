create table public.rupaiyya_documents (
 collection text not null check (collection in ('app_state','paper_market_snapshots','paper_composite_decisions','paper_composite_outcomes','paper_composite_outcome_batches','okx_5m_shadow_features','okx_5m_shadow_decisions','okx_5m_shadow_outcomes','signals')),
 document_id text not null check (length(document_id) between 1 and 512),
 payload jsonb not null check (jsonb_typeof(payload) = 'object'),
 updated_at timestamptz not null default now(),
 primary key (collection,document_id)
);
alter table public.rupaiyya_documents enable row level security;
revoke all on public.rupaiyya_documents from public, anon, authenticated;
grant select, insert, update on public.rupaiyya_documents to service_role;
create index rupaiyya_okx_entry on public.rupaiyya_documents (((payload->>'entry_bar_ms')::bigint))
 where collection='okx_5m_shadow_decisions' and jsonb_typeof(payload->'entry_bar_ms')='number';
create index rupaiyya_composite_bar on public.rupaiyya_documents (((payload->>'signal_bar_open')::bigint))
 where collection='paper_composite_decisions' and jsonb_typeof(payload->'signal_bar_open')='number';
create function public.rupaiyya_write_documents(documents jsonb)
returns integer language plpgsql security invoker set search_path = ''
as $$
declare d jsonb; n integer := 0;
begin
 if jsonb_typeof(documents) <> 'array' or jsonb_array_length(documents)>350 then raise exception 'Invalid batch'; end if;
 for d in select value from jsonb_array_elements(documents) loop
  if coalesce((d->>'merge')::boolean,false) then
   insert into public.rupaiyya_documents as target(collection,document_id,payload)
   values(d->>'collection',d->>'document_id',d->'payload')
   on conflict(collection,document_id) do update set payload=target.payload || excluded.payload,updated_at=now();
  else
   insert into public.rupaiyya_documents(collection,document_id,payload)
   values(d->>'collection',d->>'document_id',d->'payload')
   on conflict(collection,document_id) do update set payload=excluded.payload,updated_at=now();
  end if;
  n := n+1;
 end loop;
 return n;
end $$;
revoke execute on function public.rupaiyya_write_documents(jsonb) from public,anon,authenticated;
grant execute on function public.rupaiyya_write_documents(jsonb) to service_role;
