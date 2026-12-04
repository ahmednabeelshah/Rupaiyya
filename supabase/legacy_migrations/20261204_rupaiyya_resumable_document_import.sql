create table public.rupaiyya_migration_progress (
 collection text primary key,
 cursor_id text,
 scanned bigint not null default 0,
 inserted bigint not null default 0,
 completed boolean not null default false,
 updated_at timestamptz not null default now()
);
alter table public.rupaiyya_migration_progress enable row level security;
revoke all on public.rupaiyya_migration_progress from public,anon,authenticated;
grant select,insert,update on public.rupaiyya_migration_progress to service_role;
create function public.rupaiyya_import_page(p_collection text,p_previous text,p_next text,p_documents jsonb,p_complete boolean)
returns jsonb language plpgsql security invoker set search_path = ''
as $$
declare current_cursor text; finished boolean; copied integer; n integer;
begin
 if p_collection not in ('app_state','signals','paper_market_snapshots','paper_composite_decisions','paper_composite_outcomes','paper_composite_outcome_batches','okx_5m_shadow_features','okx_5m_shadow_decisions','okx_5m_shadow_outcomes') then raise exception 'Unsupported collection'; end if;
 if jsonb_typeof(p_documents)<>'array' or jsonb_array_length(p_documents)>100 then raise exception 'Invalid page'; end if;
 n:=jsonb_array_length(p_documents);
 if n=0 and not p_complete then raise exception 'Empty nonfinal page'; end if;
 if pg_database_size(current_database())>450000000 then raise exception 'Migration stopped before free database size limit'; end if;
 insert into public.rupaiyya_migration_progress(collection) values(p_collection) on conflict do nothing;
 select cursor_id,completed into current_cursor,finished from public.rupaiyya_migration_progress where collection=p_collection for update;
 if finished then return jsonb_build_object('status','already_complete'); end if;
 if current_cursor is distinct from p_previous then raise exception 'Checkpoint mismatch'; end if;
 if n>0 and (p_next is null or not exists(select 1 from jsonb_array_elements(p_documents) t where t->>'document_id'=p_next)) then raise exception 'Invalid next cursor'; end if;
 insert into public.rupaiyya_documents(collection,document_id,payload)
 select p_collection,d->>'document_id',d->'payload' from jsonb_array_elements(p_documents) d
 on conflict(collection,document_id) do nothing;
 get diagnostics copied=row_count;
 update public.rupaiyya_migration_progress set cursor_id=coalesce(p_next,cursor_id),scanned=scanned+n,inserted=inserted+copied,completed=p_complete,updated_at=now() where collection=p_collection;
 return jsonb_build_object('status','page_committed','scanned',n,'inserted',copied,'complete',p_complete);
end $$;
revoke execute on function public.rupaiyya_import_page(text,text,text,jsonb,boolean) from public,anon,authenticated;
grant execute on function public.rupaiyya_import_page(text,text,text,jsonb,boolean) to service_role;
