-- An index on the live occurrences of schedules replaces the one on every occurrence, so schedule
-- statements stay fast when the scheduled task also has a large backlog of open executions.
--
-- The exchange locks the executions table. It waits for the lock at most 2 seconds: then the
-- migration fails with lock_not_available, and applyMigration() tries again later, so statements
-- queued behind it run. An index built beforehand with `create index concurrently` under the same
-- name is kept, and the exchange only takes the lock for a moment (docs: scaling/live-migrations).

set local lock_timeout = '2s';

-- No queue is created meanwhile, so none gets only the old index. Everything reaches a partition
-- through the parent table: with the parent locked, no transaction in flight uses a partition, and
-- running transactions cannot deadlock with this
lock table pgconductor._private_queues in share mode;
lock table pgconductor._private_executions in access exclusive mode;

create or replace function pgconductor._private_manage_queue_partition()
 returns trigger
 language plpgsql
 volatile
 set search_path to ''
as $function$
declare
  v_partition_name text;
  v_give_up_at timestamptz;
begin
  -- readable prefix plus a hash of the exact queue name, e.g. executions_default_c21f969b.
  -- sized so that the longest index name below stays within 63 bytes.
  v_partition_name := 'executions_'
    || left(regexp_replace(lower(coalesce(new.name, old.name)), '[^a-z0-9]+', '_', 'g'), 15)
    || '_' || left(md5(coalesce(new.name, old.name)), 8);

  if tg_op = 'INSERT' then
    -- creating the table as a partition takes an access exclusive lock on the executions of every
    -- queue: it waits for each open transaction that touched one, and all claims and invokes wait
    -- behind it. so the table is created on its own, with its indexes, and attached last
    execute format(
      'create table pgconductor.%I (like pgconductor._private_executions including constraints including defaults including generated including storage including compression) with (fillfactor=70)%s',
      v_partition_name,
      -- a partition is created in its parent's tablespace
      (
        select format(' tablespace %I', space.spcname)
        from pg_class parent
        join pg_tablespace space on space.oid = parent.reltablespace
        where parent.oid = 'pgconductor._private_executions'::regclass
      )
    );

    -- create indices

    -- main index for fetching available executions
    execute format(
      'create index %I on pgconductor.%I (priority, run_at, created_at, id) include (task_key) where is_available = true and run_at < ''infinity''',
      'idx_' || v_partition_name || '_get_executions',
      v_partition_name
    );

    -- index for claiming available executions of one task under concurrency limits
    execute format(
      'create index %I on pgconductor.%I (task_key, priority, run_at, created_at, id) where is_available = true and run_at < ''infinity''',
      'idx_' || v_partition_name || '_get_task_executions',
      v_partition_name
    );

    -- index for waiting executions lookup
    execute format(
      'create index %I on pgconductor.%I (waiting_on_execution_id) where waiting_on_execution_id is not null',
      'idx_' || v_partition_name || '_waiting_on_execution_id',
      v_partition_name
    );

    -- index for parent execution lookup (child -> parent)
    execute format(
      'create index %I on pgconductor.%I (parent_execution_id) where parent_execution_id is not null',
      'idx_' || v_partition_name || '_parent_execution_id',
      v_partition_name
    );

    -- index for unlocking locked executions
    execute format(
      'create index %I on pgconductor.%I (locked_by) where locked_by is not null',
      'idx_' || v_partition_name || '_locked_by',
      v_partition_name
    );

    -- index for cleanup of completed
    execute format(
      'create index %I on pgconductor.%I (completed_at) where completed_at is not null',
      'idx_' || v_partition_name || '_completed_cleanup',
      v_partition_name
    );

    -- index for cleanup of failed
    execute format(
      'create index %I on pgconductor.%I (failed_at) where failed_at is not null',
      'idx_' || v_partition_name || '_failed_cleanup',
      v_partition_name
    );

    -- index for the live occurrences of schedules
    execute format(
      'create index %I on pgconductor.%I (task_key, split_part(dedupe_key, ''::'', 2)) where cron_expression is not null and completed_at is null and failed_at is null',
      'idx_' || v_partition_name || '_open_schedule',
      v_partition_name
    );

    -- index for task_key joins (used in return_executions)
    execute format(
      'create index %I on pgconductor.%I (task_key)',
      'idx_' || v_partition_name || '_task_key',
      v_partition_name
    );

    -- covering index used to count active executions for soft task and group limits
    execute format(
      'create index %I on pgconductor.%I (task_key, "group") where locked_at is not null and failed_at is null and completed_at is null',
      'idx_' || v_partition_name || '_active_concurrency',
      v_partition_name
    );

    -- attaching takes a share update exclusive lock on the executions table, which reads and writes
    -- do not conflict with, and a share row exclusive lock on each table that references it. the
    -- latter waits for open transactions that wrote to the table, and later writes wait behind it,
    -- so an attempt waits 200 ms at most. a failed one releases its locks, for writes to go on
    -- before the next. deadlock_timeout is longer, so when a transaction that holds one of these
    -- tables needs another, the registration gives way
    v_give_up_at := clock_timestamp() + interval '10 seconds';
    loop
      begin
        -- only other new queues wait for this lock, so waiting for it needs no limit
        lock table only pgconductor._private_executions in share update exclusive mode;

        -- applies until the transaction ends, as these locks do: whatever else the registration
        -- waits for, writes of every queue wait with it
        perform set_config('lock_timeout', '200ms', true);

        -- in the order transactions write to them (a signal is stored before the step it resolves).
        -- attaching alone would lock steps first, and hold them while it waits for signals
        lock table
          pgconductor._private_execution_signals,
          pgconductor._private_custom_event_subscriptions,
          pgconductor._private_steps
          in share row exclusive mode;
        exit;
      exception when lock_not_available then
        -- the client tries again, unless it was stopped meanwhile
        if clock_timestamp() > v_give_up_at then
          raise;
        end if;
      end;
      perform pg_sleep(0.8);
    end loop;

    -- the table is empty, so attaching scans nothing. it adds the parent's indexes, constraints
    -- and foreign keys
    execute format(
      'alter table pgconductor._private_executions attach partition pgconductor.%I for values in (%L)',
      v_partition_name,
      new.name
    );

    return new;

  elsif tg_op = 'UPDATE' then
    -- protect queues required by the runtime
    if old.name = 'pgconductor.internal' or new.name = 'pgconductor.internal' then
      raise exception 'Modifying the internal queue is not allowed';
    end if;

    if old.name = 'default' or new.name = 'default' then
      raise exception 'Modifying the default queue is not allowed';
    end if;

    -- disallow renaming queues
    if new.name != old.name then
      raise exception 'Renaming queues is not allowed. Queue name cannot be changed from % to %', old.name, new.name;
    end if;

    return new;

  elsif tg_op = 'DELETE' then
    -- protect queues required by the runtime
    if old.name = 'pgconductor.internal' then
      raise exception 'Deleting the internal queue is not allowed';
    end if;

    if old.name = 'default' then
      raise exception 'Deleting the default queue is not allowed';
    end if;

    -- foreign keys into the partition block dropping it, so clear its rows (cascading to
    -- steps and subscriptions) and detach it first
    delete from pgconductor._private_executions where queue = old.name;

    execute format(
      'alter table pgconductor._private_executions detach partition pgconductor.%I',
      v_partition_name
    );

    execute format(
      'drop table pgconductor.%I',
      v_partition_name
    );

    return old;
  end if;
end;
$function$;

do $$
declare
  v_partition text;
begin
  for v_partition in
    select c.relname
    from pg_catalog.pg_inherits i
    join pg_catalog.pg_class c on c.oid = i.inhrelid
    where i.inhparent = 'pgconductor._private_executions'::regclass
    order by c.relname
  loop
    -- a concurrent build that failed leaves an invalid index
    if exists (
      select 1
      from pg_catalog.pg_index i
      where i.indexrelid = to_regclass(format('pgconductor.%I', 'idx_' || v_partition || '_open_schedule'))
        and not i.indisvalid
    ) then
      execute format('drop index pgconductor.%I', 'idx_' || v_partition || '_open_schedule');
    end if;

    execute format(
      'create index if not exists %I on pgconductor.%I (task_key, split_part(dedupe_key, ''::'', 2)) where cron_expression is not null and completed_at is null and failed_at is null',
      'idx_' || v_partition || '_open_schedule',
      v_partition
    );
    execute format('drop index if exists pgconductor.%I', 'idx_' || v_partition || '_schedule');
  end loop;
end;
$$;

create or replace function pgconductor._private_unschedule(
    p_task_key text,
    p_queue text,
    p_schedule_name text
)
returns void
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_resolved integer;
  v_settled jsonb;
begin
  perform 1 from pgconductor._private_queues queue where queue.name = p_queue for update;

  -- pending occurrences that never ran; one that ran stored its successor as a step before its
  -- handler started
  with removed as (
    delete from pgconductor._private_executions e
    where e.task_key = p_task_key
      and e.queue = p_queue
      and e.dedupe_key like 'dynamic::%'
      and split_part(e.dedupe_key, '::', 2) = p_schedule_name
      and e.cron_expression is not null
      and e.is_available
      and e.completed_at is null
      and e.failed_at is null
      and not exists (
        select 1 from pgconductor._private_steps s where s.execution_id = e.id and s.queue = e.queue
      )
    returning e.id, e.task_key, e.result_waiters, e.on_settled, e.trace_context
  )
  select
    (
      select pgconductor._private_resolve_result_waits(jsonb_agg(w.value || jsonb_build_object(
        'outcome', jsonb_build_object('status', 'cancelled', 'reason', 'Schedule removed')
      )))
      from removed r
      cross join lateral jsonb_array_elements(r.result_waiters) w
      having count(*) > 0
    ),
    (
      select jsonb_agg(jsonb_build_object(
        'execution_id', r.id, 'task_key', r.task_key, 'on_settled', r.on_settled,
        'status', 'cancelled', 'error', 'Schedule removed', 'trace_context', r.trace_context
      ))
      from removed r
      where r.on_settled is not null
    )
  into v_resolved, v_settled;

  if v_settled is not null then
    perform pgconductor._private_signal_settled(v_settled);
  end if;

  -- Occurrences that ran, and ones claimed while the delete ran: cancel_execution() fails a
  -- suspended one, so its waits, waiters and linked children end with it, and flags a running one.
  -- It locks each row and reads it again, so one released after this statement's snapshot is
  -- failed, and none is missed between two statements
  perform pgconductor.cancel_execution(e.id, 'Schedule removed')
  from pgconductor._private_executions e
  where e.task_key = p_task_key
    and e.queue = p_queue
    and e.dedupe_key like 'dynamic::%'
    and split_part(e.dedupe_key, '::', 2) = p_schedule_name
    and e.cron_expression is not null
    and e.completed_at is null
    and e.failed_at is null;
end;
$function$;

set local lock_timeout to default;
