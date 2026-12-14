-- Dedicated recovery roles, intentionally NOLOGIN until secure administrator provisioning.
-- No production grants, checkpoint writes, Data API exposure, schedules or publication.
begin;
create role scanner_checkpoint_fixture_runner_v1 nologin noinherit nosuperuser nocreatedb nocreaterole noreplication nobypassrls;
create role scanner_checkpoint_live_runner_v1 nologin noinherit nosuperuser nocreatedb nocreaterole noreplication nobypassrls;
grant usage on schema scanner_checkpoint_v1 to scanner_checkpoint_fixture_runner_v1, scanner_checkpoint_live_runner_v1;
grant select on scanner_checkpoint_v1.state to scanner_checkpoint_fixture_runner_v1, scanner_checkpoint_live_runner_v1;
create policy checkpoint_fixture_recovery_v1 on scanner_checkpoint_v1.state for select to scanner_checkpoint_fixture_runner_v1 using (mode = 'fixture');
create policy checkpoint_live_recovery_v1 on scanner_checkpoint_v1.state for select to scanner_checkpoint_live_runner_v1 using (mode = 'live');
revoke all on function scanner_checkpoint_v1.save_checkpoint(text,bigint,bigint,bytea,text) from scanner_checkpoint_fixture_runner_v1, scanner_checkpoint_live_runner_v1;
commit;
