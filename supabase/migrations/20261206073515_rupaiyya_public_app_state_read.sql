-- Version matches the remote history: this policy was applied directly on Supabase as 20261206073515.
-- Let the app read the shared (non-user) app_state documents with the public key.
-- User data, shadow research and every other collection stay private.
drop policy if exists rupaiyya_public_app_state_read on public.rupaiyya_documents;
create policy rupaiyya_public_app_state_read on public.rupaiyya_documents
  for select to anon, authenticated
  using (
    collection = 'app_state'
    and (document_id in ('catalogue','pulse','news','scanner_common_prices','scanner_health',
                         'composite_paper_signals','composite','market_health')
         or document_id ~ '^composite_paper_signals_[0-9]+_[0-9]+$')
  );
grant select on public.rupaiyya_documents to anon, authenticated;
