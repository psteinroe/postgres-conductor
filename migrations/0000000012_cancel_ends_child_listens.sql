-- cancel_execution() ends the waits and listens of the running executions its target waits on, as it
-- does for a running target. Before, they held their exclusive listen names until their workers
-- aborted them.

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

  -- running descendants are aborted by the workers running them on their next poll. like a running
  -- execution cancelled directly, they no longer wait nor listen from now on
  with flagged as (
    update pgconductor._private_executions e
    set cancelled = true, last_error = p_reason
    where e.id = any(v_descendant_ids)
      and e.locked_by is not null
      and e.completed_at is null
      and e.failed_at is null
      and e.cancelled = false
    returning e.id
  )
  delete from pgconductor._private_custom_event_subscriptions s
  using flagged f
  where s.execution_id = f.id;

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
