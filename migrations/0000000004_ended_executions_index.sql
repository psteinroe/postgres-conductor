-- conductor.listExecutions() reads a page of a task's ended executions in order, no longer all of
-- them. open executions have such an index already.

-- Building the index blocks writes to the executions, not reads. Statements queue behind the wait
-- for the lock too, so give up on it after a while: the migration is tried again.
set local lock_timeout = '2s';

-- An index built beforehand with create index concurrently (docs/content/scaling/live-migrations)
-- is taken over below. One whose build failed is not usable, and dropped.
do $$
declare
  v_index text;
begin
  for v_index in
    select c.relname
    from pg_catalog.pg_inherits p
    join pg_catalog.pg_index i on i.indrelid = p.inhrelid
    join pg_catalog.pg_class t on t.oid = p.inhrelid
    join pg_catalog.pg_class c on c.oid = i.indexrelid
    where p.inhparent = 'pgconductor._private_executions'::regclass
      and c.relname = 'idx_' || t.relname || '_task_ended'
      and not i.indisvalid
  loop
    execute format('drop index pgconductor.%I', v_index);
  end loop;
end;
$$;

-- On the parent, so that new queues get it as well
create index if not exists _private_executions_task_ended_idx
    on pgconductor._private_executions (task_key, created_at)
    where completed_at is not null or failed_at is not null;
