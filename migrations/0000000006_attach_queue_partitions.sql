-- Registering a queue that does not exist yet no longer locks the executions of every queue: its
-- partition is created on its own and attached, instead of created as a partition.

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

    -- index for schedule lookups
    execute format(
      'create index %I on pgconductor.%I ((split_part(dedupe_key, ''::'', 2))) where cron_expression is not null',
      'idx_' || v_partition_name || '_schedule',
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
