--!breaking
-- Changes of the setup since it was first released, which earlier versions made to
-- 0000000001_setup.sql in place: a database installed before them never got them.
-- - claim fencing: a claim keeps its worker's statement number (claim_generation), so a claim
--   statement that commits late cannot release a newer claim
-- - ending an execution locks the executions it notifies with it (_private_notified_executions,
--   _private_lock_notifying, cancel_execution)
-- - cron: registering a schedule whose next slot was taken meanwhile returns the taken slots
--   (_private_register_worker returns text[], _private_schedule boolean), and removing a schedule
--   cancels its running and claimed occurrences too (_private_unschedule)
-- - an event whose listeners all ended since dispatch goes to the unlistened triggers dispatch
--   skipped (_private_deliver_listens takes p_unlistened)
-- Breaking: an orchestrator of an earlier version ignores the slots _private_register_worker
-- returns, so the older ones exit before this applies.
--
-- Idempotent, so a database installed with an in-place edited setup that has some of this
-- already ends up the same.

alter table pgconductor._private_executions add column if not exists claim_generation bigint;

-- the executions p_ids notify when they end: their result waiters and the open execution holding
-- their onSettled key, in id order

create or replace function pgconductor._private_notified_executions(p_ids uuid[])
returns uuid[]
language sql
stable
set search_path to ''
as $function$
  select coalesce(array_agg(distinct n.id order by n.id), '{}')
  from (
    select (w.value->>'execution_id')::uuid as id
    from pgconductor._private_executions e
    cross join lateral jsonb_array_elements(coalesce(e.result_waiters, '[]'::jsonb)) w
    where e.id = any(p_ids)
    union all
    select target.id
    from pgconductor._private_executions e
    join pgconductor._private_executions target
      on target.task_key = e.on_settled->'signal'->>'task_key'
      and target.queue = e.on_settled->'signal'->>'queue'
      and target.key = e.on_settled->'signal'->>'key'
    where e.id = any(p_ids)
      and e.on_settled ? 'signal'
      and target.completed_at is null
      and target.failed_at is null
      and target.cancelled = false
  ) n
$function$;

-- locks the executions in p_ids together with the ones they notify when they end, all at once,
-- and, for those in p_failing or flagged, the waiting ancestors their failure fails
-- (_private_fail_waiting_parents) and the ones those notify. ending an execution locks it before
-- the executions it notifies, and a parent's cascade locks the parent before its linked children,
-- so a child notifying its parent must not hold the child while it waits for the parent. once
-- locked, the set is read again (the open execution holding an onSettled key may change), and a
-- changed set is released and locked anew

create or replace function pgconductor._private_lock_notifying(p_ids uuid[], p_failing uuid[])
returns void
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_locked_ids uuid[];
  v_ancestor_ids uuid[];
  v_ids uuid[];
begin
  loop
    begin
      perform pgconductor._private_lock_executions(v_locked_ids);
      with recursive ancestors as (
        select parent.id
        from pgconductor._private_executions parent
        where parent.waiting_on_execution_id = any(array(
            select e.id from pgconductor._private_executions e
            where e.id = any(p_ids) and (e.id = any(p_failing) or e.cancelled)
          ))
          and parent.completed_at is null and parent.failed_at is null and parent.locked_by is null
        union
        select parent.id
        from ancestors a
        join pgconductor._private_executions parent on parent.waiting_on_execution_id = a.id
        where parent.completed_at is null and parent.failed_at is null and parent.locked_by is null
      )
      select coalesce(array_agg(id order by id), '{}') into v_ancestor_ids from ancestors;
      v_ids := p_ids || v_ancestor_ids
        || pgconductor._private_notified_executions(p_ids || v_ancestor_ids);
      exit when v_locked_ids = v_ids;
      v_locked_ids := v_ids;
      raise exception using errcode = 'PGC01';
    exception when sqlstate 'PGC01' then
      null;
    end;
  end loop;
end;
$function$;

-- cancel an execution

create or replace function pgconductor.cancel_execution(
  p_execution_id uuid,
  p_reason text default 'Cancelled by user'
)
returns boolean
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_orchestrator_id uuid;
  v_queue text;
  v_descendant_ids uuid[];
  v_ancestor_ids uuid[];
  v_linked_ids uuid[];
  v_locked_ids uuid[];
  v_graph_ids uuid[];
  v_rows_affected integer;
  v_resolved integer;
  v_settled jsonb;
begin
  -- a waiting execution is cancelled with the executions it waits on and its
  -- linked children, and fails the executions waiting on it. the graph may
  -- change while we wait for locks, so it is read again after locking. a
  -- changed graph releases the stale locks by rolling back, then locks the new
  -- graph. the whole graph is locked at once, so a settlement that locks a
  -- child before the parent waiting on it cannot deadlock with this, and the
  -- calls for linked children find their locks held.
  loop
    begin
      perform pgconductor._private_lock_executions(v_locked_ids);

      with recursive descendants as (
        select e.waiting_on_execution_id as id, 1 as depth
        from pgconductor._private_executions e
        where e.id = p_execution_id and e.waiting_on_execution_id is not null
        union all
        select e.waiting_on_execution_id, d.depth + 1
        from descendants d
        join pgconductor._private_executions e on e.id = d.id
        where e.waiting_on_execution_id is not null
      )
      select array_agg(id order by depth desc) into v_descendant_ids from descendants;

      with recursive ancestors as (
        select e.id, 1 as depth
        from pgconductor._private_executions e
        where e.waiting_on_execution_id = p_execution_id and e.locked_by is null
        union all
        select e.id, a.depth + 1
        from ancestors a
        join pgconductor._private_executions e on e.waiting_on_execution_id = a.id
        where e.locked_by is null
      )
      select array_agg(id order by depth) into v_ancestor_ids from ancestors;

      -- a running execution is only flagged; its settlement cancels its linked children
      with recursive linked as (
        select child.id, child.waiting_on_execution_id
        from pgconductor._private_executions e
        join pgconductor._private_executions child
          on child.parent_execution_id = e.id and child.cancel_with_parent
        where e.id = any(v_descendant_ids || p_execution_id || v_ancestor_ids)
          and (e.id <> p_execution_id or e.locked_by is null)
          and child.completed_at is null
          and child.failed_at is null
        union all
        select child.id, child.waiting_on_execution_id
        from linked l
        join pgconductor._private_executions child
          on child.parent_execution_id = l.id
          and (child.cancel_with_parent or child.id = l.waiting_on_execution_id)
        where child.completed_at is null and child.failed_at is null
      )
      select array_agg(id order by id) into v_linked_ids from linked;

      -- the executions the failed rows notify are locked with them: they may be a linked parent
      -- whose cascade holds it while it waits for these rows
      v_graph_ids := v_linked_ids || v_descendant_ids || p_execution_id || v_ancestor_ids;
      v_graph_ids := v_graph_ids || pgconductor._private_notified_executions(v_graph_ids);
      exit when v_locked_ids = v_graph_ids;
      v_locked_ids := v_graph_ids;
      raise exception using errcode = 'PGC01';
    exception when sqlstate 'PGC01' then
      null;
    end;
  end loop;

  select locked_by, queue
  into v_orchestrator_id, v_queue
  from pgconductor._private_executions
  where id = p_execution_id
    and completed_at is null
    and failed_at is null;

  if not found then
    return false;
  end if;

  if v_orchestrator_id is not null then
    -- running: set cancelled flag, the worker running it aborts it on its next poll
    update pgconductor._private_executions
    set
      cancelled = true,
      last_error = p_reason
    where id = p_execution_id
      and queue = v_queue
      and cancelled = false;

    get diagnostics v_rows_affected = row_count;

    -- it no longer waits nor listens, nor holds an exclusive listen name
    if v_rows_affected > 0 then
      delete from pgconductor._private_custom_event_subscriptions
      where execution_id = p_execution_id;
    end if;

    return v_rows_affected > 0;
  end if;

  -- running descendants are aborted by the workers running them on their next poll
  update pgconductor._private_executions e
  set cancelled = true, last_error = p_reason
  where e.id = any(v_descendant_ids)
    and e.locked_by is not null
    and e.completed_at is null
    and e.failed_at is null
    and e.cancelled = false;

  -- pending: fail immediately
  with pending as (
    select e.id, e.queue,
      case when e.id = any(v_ancestor_ids) then 'Child execution failed: ' || p_reason
        else p_reason end as error,
      e.id = any(v_ancestor_ids) is not true as cancelled,
      t.remove_on_fail_days = 0 as should_remove,
      e.task_key, e.result_waiters, e.on_settled, e.trace_context
    from pgconductor._private_executions e
    left join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
    where e.id = any(v_descendant_ids || p_execution_id || v_ancestor_ids)
      and e.locked_by is null
      and e.completed_at is null
      and e.failed_at is null
  ),
  removed as (
    delete from pgconductor._private_executions e
    using pending p
    where e.id = p.id and e.queue = p.queue and p.should_remove
  ),
  failed as (
    update pgconductor._private_executions e
    set
      failed_at = pgconductor._private_current_time(),
      last_error = p.error,
      cancelled = p.cancelled,
      waiting_on_execution_id = null,
      waiting_step_key = null
    from pending p
    where e.id = p.id and e.queue = p.queue and p.should_remove is not true
  ),
  -- waits and listens end with the execution
  deleted_subscriptions as (
    delete from pgconductor._private_custom_event_subscriptions s
    using pending p
    where s.execution_id = p.id
  )
  select
    (
      select pgconductor._private_resolve_result_waits(jsonb_agg(
        w.value || jsonb_build_object('outcome', case when p.cancelled
          then jsonb_build_object('status', 'cancelled', 'reason', p.error)
          else jsonb_build_object('status', 'failed', 'error', p.error) end)
      ))
      from pending p
      cross join lateral jsonb_array_elements(p.result_waiters) w
      having count(*) > 0
    ),
    (
      select jsonb_agg(jsonb_build_object(
        'execution_id', p.id, 'task_key', p.task_key, 'on_settled', p.on_settled,
        'status', case when p.cancelled then 'cancelled' else 'failed' end,
        'error', p.error, 'trace_context', p.trace_context
      ))
      from pending p
      where p.on_settled is not null
    )
  into v_resolved, v_settled;

  -- in a later statement, so it sees the rows failed above
  if v_settled is not null then
    perform pgconductor._private_signal_settled(v_settled);
  end if;

  perform pgconductor._private_cancel_linked_children(jsonb_agg(jsonb_build_object(
    'execution_id', id,
    'reason', case when id = any(v_ancestor_ids) then 'Child execution failed: ' || p_reason
      else p_reason end
  )))
  from unnest(v_descendant_ids || p_execution_id || v_ancestor_ids) id;

  return true;
end;
$function$;

drop function if exists pgconductor._private_register_worker(p_queue_name text, p_task_specs pgconductor.task_spec[], p_cron_schedules pgconductor.execution_spec[], p_event_subscriptions pgconductor.event_subscription_spec[]);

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
  -- cannot be claimed until this commits.
  select coalesce(array_agg(slot.dedupe_key), array[]::text[]) into v_taken
  from (
    select e.id, e.queue, e.dedupe_key, e.is_available
    from pgconductor._private_executions e
    join unnest(p_cron_schedules) as spec
      on e.task_key = spec.task_key
      and e.queue = coalesce(spec.queue, 'default')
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

drop function if exists pgconductor._private_schedule(p_task_key text, p_queue text, p_schedule_name text, p_dedupe_key text, p_run_at timestamptz, p_cron_expression text, p_payload jsonb, p_metadata jsonb, p_priority integer, p_group text);

-- Replaces the pending occurrence of the dynamic cron schedule p_schedule_name
-- with p_dedupe_key; a running occurrence is kept. Holding the queue row lock,
-- like _private_unschedule, orders it with a running occurrence inserting its
-- successor: one that commits first is removed by the delete, one that commits
-- later sees the new occurrence and inserts none. Returns false and changes
-- nothing when the occurrence of p_dedupe_key was claimed or ended since the
-- caller computed it; the caller retries with the next slot.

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
    and e.completed_at is null
    and e.failed_at is null
  for update;

  -- The caller computed the slot before this ran. An occurrence at that slot or later that was
  -- claimed, ran or ended means the old chain got there first: its successor would not see the new
  -- occurrence as later, so nothing changes and the caller retries with the next slot
  if exists (
    select 1
    from pgconductor._private_executions e
    where e.task_key = p_task_key
      and e.queue = p_queue
      and e.dedupe_key like 'dynamic::%'
      and split_part(e.dedupe_key, '::', 2) = p_schedule_name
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

-- Removes the dynamic cron schedule p_schedule_name: deletes its pending
-- occurrences that never ran and cancels suspended and running ones. Holding the queue row lock, like
-- registration, keeps running occurrences from inserting a successor until
-- this commits; each statement then sees the successors inserted before.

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

drop function if exists pgconductor._private_deliver_listens(p_deliveries jsonb);

-- stores the events that dispatch matched to listens ([{execution_id, queue, event_id,
-- event_key, payload, listens, trace_context}]) as signals named after the event, with the event
-- id as signal id, the names of the matched listens and the event's trace, so an execution that
-- listens for an event twice gets it once. executions that ended get nothing.
-- an event delivered to an open execution gets the pgconductor.listened step, so a retried
-- dispatch skips its unlistened triggers. an event whose listeners all ended since dispatch
-- matched them, and that no attempt delivered, goes to the unlistened triggers dispatch skipped
-- (p_unlistened: [{event_id, subscription_id, task_key, queue, payload, trace_context, metadata}]).

create or replace function pgconductor._private_deliver_listens(
    p_deliveries jsonb,
    p_unlistened jsonb default '[]'::jsonb
)
returns void
language plpgsql
volatile
set search_path to ''
as $function$
declare
    v_delivery record;
begin
    perform pgconductor._private_lock_executions(array(
        select distinct d.execution_id
        from jsonb_to_recordset(p_deliveries) as d(execution_id uuid)
    ));

    for v_delivery in
        select d.execution_id, d.queue, d.event_id, d.event_key, d.payload, d.listens,
            d.trace_context
        from jsonb_to_recordset(p_deliveries)
            as d(execution_id uuid, queue text, event_id uuid, event_key text, payload jsonb,
                listens text[], trace_context jsonb)
        join pgconductor._private_executions execution
            on execution.id = d.execution_id and execution.queue = d.queue
        where execution.completed_at is null
          and execution.failed_at is null
          and not execution.cancelled
        order by d.execution_id, d.event_id
    loop
        perform pgconductor._private_store_signal(
            v_delivery.execution_id, v_delivery.queue, v_delivery.event_key,
            v_delivery.event_id::text, v_delivery.payload, null, v_delivery.listens,
            v_delivery.trace_context
        );
    end loop;

    insert into pgconductor._private_steps (execution_id, queue, key, result)
    select distinct d.event_id, 'pgconductor.internal', 'pgconductor.listened', null::jsonb
    from jsonb_to_recordset(p_deliveries) as d(execution_id uuid, queue text, event_id uuid)
    join pgconductor._private_executions execution
        on execution.id = d.execution_id and execution.queue = d.queue
    where execution.completed_at is null
      and execution.failed_at is null
      and not execution.cancelled
    on conflict (execution_id, key) do nothing;

    insert into pgconductor._private_executions (
        id, task_key, queue, payload, parent_execution_id, subscription_id, trace_context, metadata
    )
    select pgconductor._private_portable_uuidv7(), u.task_key, u.queue, u.payload, u.event_id,
        u.subscription_id, u.trace_context, u.metadata
    from jsonb_to_recordset(p_unlistened)
        as u(event_id uuid, subscription_id uuid, task_key text, queue text, payload jsonb,
            trace_context jsonb, metadata jsonb)
    where not exists (
        select 1 from pgconductor._private_steps step
        where step.execution_id = u.event_id and step.key = 'pgconductor.listened'
    )
    order by u.event_id, u.subscription_id
    on conflict (parent_execution_id, subscription_id, queue)
    where subscription_id is not null
    do nothing;
end;
$function$;

