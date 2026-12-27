-- Cancelling an execution, or the linked children of an ended one, reads, locks and ends the whole
-- graph at once. Before, cancel_execution() called itself for every linked child, and each call
-- locked and walked its graph again: 1,000 children took seconds in the parent's settlement, and a
-- chain of 1,000 exceeded the stack depth limit.

-- cancels the open executions in p_ids, each with the reason at its position in p_reasons, and
-- returns how many of them it cancelled:
-- - a running one only gets the cancelled flag, and its settlement cancels its linked children
-- - a pending one fails with the executions it waits on, fails the ones waiting on it, and the
--   linked children of all of these are cancelled the same way
-- executions may be in any queue, so its plans are generic and made once per connection. the
-- planner overestimates the graph, so jit would compile every small one, which takes longer than
-- running it.
create or replace function pgconductor._private_cancel_executions(p_ids uuid[], p_reasons text[])
returns integer
language plpgsql
volatile
set search_path to ''
set plan_cache_mode to force_generic_plan
set jit to off
as $function$
declare
  v_locked_ids uuid[];
  v_lock_ids uuid[];
  -- the graph: one entry per execution
  v_ids uuid[];
  v_queues text[];
  v_kinds text[];
  v_roots integer[];
  v_failed_waiting boolean[];
  v_flagged integer;
  v_failed integer;
  v_waits jsonb;
  v_settled jsonb;
begin
  -- the graph may change while we wait for locks, so it is read again after locking. a changed
  -- graph releases the stale locks by rolling back, then locks the new graph. the whole graph is
  -- locked at once, so a settlement that locks a child before the parent waiting on it cannot
  -- deadlock with this.
  loop
    begin
      perform pgconductor._private_lock_executions(v_locked_ids);

      -- each step is a lateral join on one row, which stays on the indexes whatever the estimates.
      -- only a root can have executions waiting on it: invokeAndWait starts the child it waits on
      with recursive graph as (
        select e.id, e.queue, 'root' as kind, r.root::integer as root, false as failed_waiting,
          e.waiting_on_execution_id,
          -- a running execution is only flagged, unless an execution waiting on it is cancelled
          e.locked_by is null and e.completed_at is null and e.failed_at is null as expands
        from unnest(p_ids) with ordinality as r(id, root)
        join pgconductor._private_executions e on e.id = r.id
        union all
        select n.id, n.queue, n.kind, g.root, g.failed_waiting or n.kind = 'waiting',
          n.waiting_on_execution_id, n.kind <> 'linked' or n.locked_by is null
        from graph g
        cross join lateral (
          select e.id, e.queue, 'awaited' as kind, e.waiting_on_execution_id, e.locked_by
          from pgconductor._private_executions e
          where e.id = g.waiting_on_execution_id and g.kind <> 'waiting'
          union all
          select e.id, e.queue, 'waiting', e.waiting_on_execution_id, e.locked_by
          from pgconductor._private_executions e
          where e.waiting_on_execution_id = g.id and g.kind in ('root', 'waiting')
            and e.locked_by is null
          union all
          select e.id, e.queue, 'linked', e.waiting_on_execution_id, e.locked_by
          from pgconductor._private_executions e
          where e.parent_execution_id = g.id and e.cancel_with_parent
            and e.completed_at is null and e.failed_at is null
        ) n
        where g.expands
      ),
      nodes as (
        select distinct on (g.id) g.id, g.queue, g.kind, g.root, g.failed_waiting
        from graph g
        order by g.id, g.root
      )
      select array_agg(n.id order by n.id), array_agg(n.queue order by n.id),
        array_agg(n.kind order by n.id), array_agg(n.root order by n.id),
        array_agg(n.failed_waiting order by n.id)
      into v_ids, v_queues, v_kinds, v_roots, v_failed_waiting
      from nodes n;

      -- the executions the failed rows notify are locked with them: they may be a linked parent
      -- whose cascade holds it while it waits for these rows
      v_lock_ids := coalesce(v_ids, '{}') || pgconductor._private_notified_executions(v_ids);
      exit when v_locked_ids = v_lock_ids;
      v_locked_ids := v_lock_ids;
      raise exception using errcode = 'PGC01';
    exception when sqlstate 'PGC01' then
      null;
    end;
  end loop;

  -- running: set the cancelled flag, the workers running them abort them on their next poll
  with flagged as (
    update pgconductor._private_executions e
    set cancelled = true,
      last_error = case when n.failed_waiting then 'Child execution failed: ' else '' end
        || p_reasons[n.root]
    from unnest(v_ids, v_queues, v_kinds, v_roots, v_failed_waiting)
      as n(id, queue, kind, root, failed_waiting)
    where e.id = n.id and e.queue = n.queue
      and e.locked_by is not null
      and e.completed_at is null
      and e.failed_at is null
      and e.cancelled = false
    returning e.id, n.kind
  ),
  -- it no longer waits nor listens, nor holds an exclusive listen name
  deleted_subscriptions as (
    delete from pgconductor._private_custom_event_subscriptions s
    using flagged f
    where s.execution_id = f.id and f.kind <> 'awaited'
  )
  select count(*) filter (where f.kind = 'root') into v_flagged from flagged f;

  -- pending: fail immediately
  with pending as materialized (
    select e.id, e.queue, n.kind,
      case when n.failed_waiting then 'Child execution failed: ' else '' end
        || p_reasons[n.root] as error,
      n.kind <> 'waiting' as cancelled,
      t.remove_on_fail_days = 0 as should_remove,
      e.task_key, e.result_waiters, e.on_settled, e.trace_context
    from unnest(v_ids, v_queues, v_kinds, v_roots, v_failed_waiting)
      as n(id, queue, kind, root, failed_waiting)
    join pgconductor._private_executions e on e.id = n.id and e.queue = n.queue
    left join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
    where e.locked_by is null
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
    (select count(*) from pending p where p.kind = 'root'),
    (
      select jsonb_agg(
        w.value || jsonb_build_object('outcome', case when p.cancelled
          then jsonb_build_object('status', 'cancelled', 'reason', p.error)
          else jsonb_build_object('status', 'failed', 'error', p.error) end)
      )
      from pending p
      cross join lateral jsonb_array_elements(p.result_waiters) w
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
  into v_failed, v_waits, v_settled;

  -- in later statements, so they see the rows ended above: a parent waiting for the result of its
  -- linked child ends with it, and is neither woken nor signalled
  if v_waits is not null then
    perform pgconductor._private_resolve_result_waits(v_waits);
  end if;
  if v_settled is not null then
    perform pgconductor._private_signal_settled(v_settled);
  end if;

  return v_flagged + v_failed;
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
begin
  return pgconductor._private_cancel_executions(array[p_execution_id], array[p_reason]) > 0;
end;
$function$;

-- cancels the linked children of ended executions ([{execution_id, reason}]) with the reason
-- their parent ended with. callers run it after their own writes, and it reads the children
-- with a fresh snapshot, so it also finds the ones started while the caller waited for a lock.
-- 100 children at a time: a set is locked all at once or not at all, and workers claiming and
-- settling children of a large set would keep one of them busy at any time.
create or replace function pgconductor._private_cancel_linked_children(p_parents jsonb)
returns void
language plpgsql
volatile
set search_path to ''
as $function$
begin
  perform pgconductor._private_cancel_executions(c.ids, c.reasons)
  from (
    select array_agg(n.id order by n.n) as ids, array_agg(n.reason order by n.n) as reasons
    from (
      select child.id, parent.reason, row_number() over (order by child.id) as n
      from jsonb_to_recordset(p_parents) as parent(execution_id uuid, reason text)
      join pgconductor._private_executions child on child.parent_execution_id = parent.execution_id
      where child.cancel_with_parent
        and child.completed_at is null
        and child.failed_at is null
    ) n
    group by (n.n - 1) / 100
    order by (n.n - 1) / 100
  ) c;
end;
$function$;
