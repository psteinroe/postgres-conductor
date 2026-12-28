-- Settling a child, or an execution with result waiters or onSettled, locks it together with the
-- executions it notifies (_private_lock_notifying). Those may be in any queue, so the lookups
-- cannot be narrowed to a partition, and they were planned for every partition again on each
-- settlement: Postgres before 18 plans a sql function on every call, and the planner preferred
-- custom plans for the others. Their plans are now generic and made once per connection, like those
-- of _private_complete_children. A generic plan made while the tables were small would keep reading
-- them in full after they grew, until the next analyze, so sequential scans are off: every lookup
-- has an index on each partition. Results, snapshots and locks on executions stay the same.

-- the executions p_ids notify when they end: their result waiters and the open execution holding
-- their onSettled key, in id order. stable, so it reads with its caller's snapshot

create or replace function pgconductor._private_notified_executions(p_ids uuid[])
returns uuid[]
language plpgsql
stable
set search_path to ''
set plan_cache_mode to force_generic_plan
set enable_seqscan to off
as $function$
begin
  return (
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
  );
end;
$function$;

alter function pgconductor._private_lock_notifying(uuid[], uuid[])
set plan_cache_mode to force_generic_plan;

alter function pgconductor._private_lock_notifying(uuid[], uuid[])
set enable_seqscan to off;
