-- ctx.schedule() and worker registration read the live occurrences of schedules and the slots from
-- the new one on, no longer every occurrence that ended (or the whole queue).

-- New queues get the index on live occurrences instead of the one on every occurrence.

create or replace function pgconductor._private_manage_queue_partition()
 returns trigger
 language plpgsql
 volatile
 set search_path to ''
as $function$
declare
  v_partition_name text;
begin
  -- readable prefix plus a hash of the exact queue name, e.g. executions_default_c21f969b.
  -- sized so that the longest index name below stays within 63 bytes.
  v_partition_name := 'executions_'
    || left(regexp_replace(lower(coalesce(new.name, old.name)), '[^a-z0-9]+', '_', 'g'), 15)
    || '_' || left(md5(coalesce(new.name, old.name)), 8);

  if tg_op = 'INSERT' then
    execute format(
      'create table pgconductor.%I partition of pgconductor._private_executions for values in (%L) with (fillfactor=70)',
      v_partition_name,
      new.name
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

    RETURN NEW;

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

-- Existing queues: the same exchange. Everything reaches a partition through the parent table, so
-- locking the parent first (which locks the partitions too) cannot deadlock with running
-- transactions.
do $$
declare
  v_partition text;
begin
  lock table pgconductor._private_executions in access exclusive mode;

  for v_partition in
    select c.relname
    from pg_catalog.pg_inherits i
    join pg_catalog.pg_class c on c.oid = i.inhrelid
    where i.inhparent = 'pgconductor._private_executions'::regclass
    order by c.relname
  loop
    execute format('drop index if exists pgconductor.%I', 'idx_' || v_partition || '_schedule');
    execute format(
      'create index if not exists %I on pgconductor.%I (task_key, split_part(dedupe_key, ''::'', 2)) where cron_expression is not null and completed_at is null and failed_at is null',
      'idx_' || v_partition || '_open_schedule',
      v_partition
    );
  end loop;
end;
$$;

create or replace function pgconductor._private_register_worker(
    p_queue_name text,
    p_task_specs pgconductor.task_spec[],
    p_cron_schedules pgconductor.execution_spec[],
    p_event_subscriptions pgconductor.event_subscription_spec[] default array[]::pgconductor.event_subscription_spec[]
)
returns text[]
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_resolved integer;
  v_settled jsonb;
  v_taken text[];
begin
  -- Upsert every required queue in a stable order (triggers partition
  -- creation).  Registrations may reference one another as dead-letter queues,
  -- so queue creation and locking share a global order.
  insert into pgconductor._private_queues (name)
  select required.name
  from (
    select p_queue_name as name
    union
    select spec.dead_letter_queue
    from unnest(p_task_specs) as spec
    where spec.dead_letter_queue is not null
  ) required
  order by required.name
  on conflict (name) do nothing;

  -- Queue row locks are the only registration locks; acquire them in order.
  perform 1
  from pgconductor._private_queues queue
  where queue.name in (
    select p_queue_name
    union
    select spec.dead_letter_queue
    from unnest(p_task_specs) as spec
    where spec.dead_letter_queue is not null
  )
  order by queue.name
  for update;

  -- The caller computed each schedule's first slot before this ran, so the occurrence of that slot
  -- may have been claimed, run or ended since; the upsert below would move it to the new
  -- definition and the cleanup delete its successor. Then nothing changes and the dedupe keys of
  -- the taken slots are returned, for the caller to retry with the next ones. Locked, the others
  -- cannot be claimed until this commits. A worker schedules on its own queue only; comparing with
  -- the parameter instead of spec.queue prunes the other queues' partitions when planning.
  select coalesce(array_agg(slot.dedupe_key), array[]::text[]) into v_taken
  from (
    select e.id, e.queue, e.dedupe_key, e.is_available
    from pgconductor._private_executions e
    join unnest(p_cron_schedules) as spec
      on e.task_key = spec.task_key
      and e.queue = p_queue_name
      and e.dedupe_key = spec.dedupe_key
    where e.singleton_on is null
    for update of e
  ) slot
  where not slot.is_available
    or exists (
      select 1 from pgconductor._private_steps s
      where s.execution_id = slot.id and s.queue = slot.queue
    );

  if cardinality(v_taken) > 0 then
    return v_taken;
  end if;

  -- Register/update tasks.
  insert into pgconductor._private_tasks (key, queue, max_attempts, remove_on_complete_days, remove_on_fail_days, window_start, window_end, concurrency_limit, group_concurrency_limit, dead_letter_queue, dead_letter_task_key)
  select
    spec.key,
    coalesce(spec.queue, 'default'),
    coalesce(spec.max_attempts, 3),
    spec.remove_on_complete_days,
    spec.remove_on_fail_days,
    spec.window_start,
    spec.window_end,
    spec.concurrency_limit,
    spec.group_concurrency_limit,
    spec.dead_letter_queue,
    spec.dead_letter_task_key
  from unnest(p_task_specs) as spec
  on conflict (queue, key)
  do update set
    max_attempts = coalesce(excluded.max_attempts, pgconductor._private_tasks.max_attempts),
    remove_on_complete_days = excluded.remove_on_complete_days,
    remove_on_fail_days = excluded.remove_on_fail_days,
    window_start = excluded.window_start,
    window_end = excluded.window_end,
    concurrency_limit = excluded.concurrency_limit,
    group_concurrency_limit = excluded.group_concurrency_limit,
    dead_letter_queue = excluded.dead_letter_queue,
    dead_letter_task_key = excluded.dead_letter_task_key,
    unregistered_at = null;

  -- A registration owns the queue's task set, so a task it leaves out was removed.
  update pgconductor._private_tasks
  set unregistered_at = pgconductor._private_current_time()
  where queue = p_queue_name
    and unregistered_at is null
    and key not in (select spec.key from unnest(p_task_specs) as spec);

  -- Insert scheduled cron executions.
  insert into pgconductor._private_executions (task_key, queue, payload, run_at, dedupe_key, cron_expression, priority, "group")
  select
    spec.task_key,
    coalesce(spec.queue, 'default'),
    coalesce(spec.payload, '{}'::jsonb),
    coalesce(spec.run_at, pgconductor._private_current_time()),
    spec.dedupe_key,
    spec.cron_expression,
    coalesce(spec.priority, 0),
    spec."group"
  from unnest(p_cron_schedules) as spec
  where spec.dedupe_key is not null
  on conflict (task_key, dedupe_key, queue) where singleton_on is null do update set
    payload = excluded.payload,
    run_at = case
      -- waking an execution that waits on a child or an event would run its timeout path
      when _private_executions.waiting_on_execution_id is not null or _private_executions.waiting_step_key <> 'pgconductor.idle'
        then _private_executions.run_at
      else excluded.run_at
    end,
    cron_expression = excluded.cron_expression,
    priority = excluded.priority,
    "group" = excluded."group";

  -- Clean up stale schedules for this queue. Pending occurrences that never ran are deleted; one
  -- that ran stored its successor as a step before its handler started
  with removed as (
    delete from pgconductor._private_executions e
    where e.queue = p_queue_name
      and e.cron_expression is not null
      and e.is_available
      and e.completed_at is null
      and e.failed_at is null
      and e.dedupe_key like 'scheduled::%'
      and (e.task_key, split_part(e.dedupe_key, '::', 2), e.cron_expression) not in (
        select spec.task_key, split_part(spec.dedupe_key, '::', 2), spec.cron_expression
        from unnest(p_cron_schedules) as spec
        where spec.dedupe_key is not null and spec.dedupe_key like 'scheduled::%'
      )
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
  where e.queue = p_queue_name
    and e.cron_expression is not null
    and e.completed_at is null
    and e.failed_at is null
    and e.dedupe_key like 'scheduled::%'
    and (e.task_key, split_part(e.dedupe_key, '::', 2), e.cron_expression) not in (
      select spec.task_key, split_part(spec.dedupe_key, '::', 2), spec.cron_expression
      from unnest(p_cron_schedules) as spec
      where spec.dedupe_key is not null and spec.dedupe_key like 'scheduled::%'
    );

  perform pgconductor._private_replace_custom_event_subscriptions(
    p_queue_name,
    p_event_subscriptions
  );

  return array[]::text[];
end;
$function$;

create or replace function pgconductor._private_schedule(
    p_task_key text,
    p_queue text,
    p_schedule_name text,
    p_dedupe_key text,
    p_run_at timestamptz,
    p_cron_expression text,
    p_payload jsonb,
    p_metadata jsonb,
    p_priority integer,
    p_group text
)
returns boolean
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_resolved integer;
  v_settled jsonb;
begin
  perform 1 from pgconductor._private_queues queue where queue.name = p_queue for update;

  -- Locked, the schedule's live occurrences cannot be claimed until this commits, so each is
  -- deleted or kept as it is checked here
  perform 1
  from pgconductor._private_executions e
  where e.task_key = p_task_key
    and e.queue = p_queue
    and e.dedupe_key like 'dynamic::%'
    and split_part(e.dedupe_key, '::', 2) = p_schedule_name
    and e.cron_expression is not null
    and e.completed_at is null
    and e.failed_at is null
  for update;

  -- The caller computed the slot before this ran. An occurrence at that slot or later that was
  -- claimed, ran or ended means the old chain got there first: its successor would not see the new
  -- occurrence as later, so nothing changes and the caller retries with the next slot.
  -- The range on dedupe_key reads only those slots from the unique index on (task_key, dedupe_key,
  -- queue), not the schedule's history: the keys share their prefix, and slots are epoch seconds of
  -- ten digits (2001 to 2286), whose text order is their numeric order in every collation
  if exists (
    select 1
    from pgconductor._private_executions e
    where e.task_key = p_task_key
      and e.queue = p_queue
      and e.dedupe_key like 'dynamic::%'
      and split_part(e.dedupe_key, '::', 2) = p_schedule_name
      and e.singleton_on is null
      and e.dedupe_key >= p_dedupe_key
      and e.dedupe_key <= 'dynamic::' || p_schedule_name || '::9999999999'
      and split_part(e.dedupe_key, '::', 3)::bigint >= split_part(p_dedupe_key, '::', 3)::bigint
      and (
        not e.is_available
        or exists (
          select 1 from pgconductor._private_steps s where s.execution_id = e.id and s.queue = e.queue
        )
      )
  ) then
    return false;
  end if;

  -- an occurrence that ran (it stored its successor as a step before its handler started) is
  -- kept like a running one, also while it is suspended
  with removed as (
    delete from pgconductor._private_executions e
    where e.task_key = p_task_key
      and e.queue = p_queue
      and e.dedupe_key like 'dynamic::%'
      and split_part(e.dedupe_key, '::', 2) = p_schedule_name
      and e.dedupe_key <> p_dedupe_key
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

  -- the existing occurrence of the slot is available and locked
  insert into pgconductor._private_executions as e (
    task_key, queue, payload, metadata, run_at, dedupe_key, cron_expression, priority, "group"
  ) values (
    p_task_key, p_queue, p_payload, p_metadata, p_run_at, p_dedupe_key, p_cron_expression,
    p_priority, p_group
  )
  on conflict (task_key, dedupe_key, queue) where singleton_on is null do update set
    payload = excluded.payload,
    metadata = excluded.metadata,
    cron_expression = excluded.cron_expression,
    priority = excluded.priority,
    "group" = excluded."group"
  where e.is_available;

  return true;
end;
$function$;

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
