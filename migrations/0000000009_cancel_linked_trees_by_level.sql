-- The cancel cascade goes down a tree of linked children level by level. Before, a child with linked
-- children of its own was left to cancel_execution(), which calls the cascade for them: each one
-- locked and walked its whole subtree again, and a chain of a few hundred exceeded the stack depth
-- limit.

-- cancels the executions in p_ids that are simple, each with the reason at its position in
-- p_reasons, and returns them. an open execution is simple when ending it involves no other one
-- than its linked children, which the caller cancels: it waits on no execution, none waits on it
-- or for its result, and it has no onSettled. a sleep or a wait for an event, a signal or a result
-- does not matter. it never waits for a lock: a busy execution is left to the caller, like one
-- that is not simple. plans are generic, as executions may be in any queue.
create or replace function pgconductor._private_cancel_simple_executions(p_ids uuid[], p_reasons text[])
returns uuid[]
language plpgsql
volatile
set search_path to ''
set plan_cache_mode to force_generic_plan
as $function$
declare
  v_ids uuid[] := p_ids;
  v_locked_ids uuid[];
begin
  -- whether an execution is simple is read once it is locked: waiting and registering a waiter
  -- lock its row. the locks of the others are released by rolling back,
  -- since cancel_execution() must not hold them while it waits for the executions they wait on.
  loop
    begin
      v_locked_ids := array(
        select e.id
        from pgconductor._private_executions e
        where e.id = any(v_ids)
        for update of e skip locked
      );
      v_ids := array(
        select e.id
        from pgconductor._private_executions e
        where e.id = any(v_locked_ids)
          and e.completed_at is null
          and e.failed_at is null
          and e.waiting_on_execution_id is null
          and coalesce(jsonb_array_length(e.result_waiters), 0) = 0
          and e.on_settled is null
          and e.id <> all(array(
            select waiting.waiting_on_execution_id
            from pgconductor._private_executions waiting
            where waiting.waiting_on_execution_id = any(v_locked_ids)
          ))
      );
      exit when cardinality(v_ids) = cardinality(v_locked_ids);
      raise exception using errcode = 'PGC01';
    exception when sqlstate 'PGC01' then
      null;
    end;
  end loop;

  if cardinality(v_ids) = 0 then
    return v_ids;
  end if;

  -- as cancel_execution() does: a running execution is flagged, a pending one fails
  with simple as materialized (
    select e.id, e.queue, r.reason, e.locked_by is not null as running,
      t.remove_on_fail_days = 0 as should_remove
    from unnest(p_ids, p_reasons) as r(id, reason)
    join pgconductor._private_executions e on e.id = r.id
    left join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
    where e.id = any(v_ids)
      and (e.locked_by is null or e.cancelled = false)
  ),
  flagged as (
    update pgconductor._private_executions e
    set cancelled = true, last_error = s.reason
    from simple s
    where e.id = s.id and e.queue = s.queue and s.running
  ),
  removed as (
    delete from pgconductor._private_executions e
    using simple s
    where e.id = s.id and e.queue = s.queue and not s.running and s.should_remove
  ),
  failed as (
    update pgconductor._private_executions e
    set
      failed_at = pgconductor._private_current_time(),
      last_error = s.reason,
      cancelled = true,
      waiting_step_key = null
    from simple s
    where e.id = s.id and e.queue = s.queue and not s.running and s.should_remove is not true
  )
  -- waits and listens end with the execution
  delete from pgconductor._private_custom_event_subscriptions subscription
  using simple s
  where subscription.execution_id = s.id;

  return v_ids;
end;
$function$;

-- cancels the linked children of ended executions ([{execution_id, reason}]), and the ones of the
-- children it ends, with the reason their parent ended with. callers run it after their own
-- writes, and it reads the children of a level with a fresh snapshot once their parents are locked,
-- so it also finds the ones started while it waited for a lock.
create or replace function pgconductor._private_cancel_linked_children(p_parents jsonb)
returns void
language plpgsql
volatile
set search_path to ''
as $function$
declare
  v_parent_ids uuid[];
  v_parent_reasons text[];
  v_ids uuid[];
  v_reasons text[];
  v_done uuid[];
begin
  select array_agg(parent.execution_id), array_agg(parent.reason)
  into v_parent_ids, v_parent_reasons
  from jsonb_to_recordset(p_parents) as parent(execution_id uuid, reason text);

  while v_parent_ids is not null loop
    select array_agg(child.id), array_agg(parent.reason)
    into v_ids, v_reasons
    from unnest(v_parent_ids, v_parent_reasons) as parent(execution_id, reason)
    join pgconductor._private_executions child on child.parent_execution_id = parent.execution_id
    where child.cancel_with_parent
      and child.completed_at is null
      and child.failed_at is null;

    exit when v_ids is null;

    v_done := pgconductor._private_cancel_simple_executions(v_ids, v_reasons);

    perform pgconductor.cancel_execution(child.id, child.reason)
    from unnest(v_ids, v_reasons) as child(id, reason)
    where child.id <> all(v_done);

    -- a running child is only flagged, and its settlement cancels its linked children
    select array_agg(child.id), array_agg(child.reason)
    into v_parent_ids, v_parent_reasons
    from unnest(v_ids, v_reasons) as child(id, reason)
    where child.id = any(v_done)
      and not exists (
        select 1 from pgconductor._private_executions e
        where e.id = child.id and e.locked_by is not null
      );
  end loop;
end;
$function$;
