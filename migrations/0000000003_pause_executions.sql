-- Pausing executions: a paused execution is not claimed until it is resumed. A running one is
-- flagged, and its worker releases it at its next poll, so it stops at its next step boundary.
-- Not breaking: an orchestrator of an earlier version runs against it, but claims paused
-- executions until it is replaced.

alter table pgconductor._private_executions add column if not exists paused_at timestamptz;

-- pauses an open execution, returning false when it is completed, failed or unknown. pausing a
-- paused execution keeps the time it was first paused.
create or replace function pgconductor.pause_execution(p_execution_id uuid)
returns boolean
language sql
volatile
set search_path to ''
as $function$
  with paused as (
    update pgconductor._private_executions
    set paused_at = coalesce(paused_at, pgconductor._private_current_time())
    where id = p_execution_id
      and completed_at is null
      and failed_at is null
    returning id
  )
  select exists (select 1 from paused);
$function$;

-- resumes a paused execution, returning false when it is not paused. it runs when it is due: a
-- signal, event or settlement that woke it while paused made it due already.
create or replace function pgconductor.resume_execution(p_execution_id uuid)
returns boolean
language sql
volatile
set search_path to ''
as $function$
  with resumed as (
    update pgconductor._private_executions
    set paused_at = null
    where id = p_execution_id
      and paused_at is not null
    returning id
  )
  select exists (select 1 from resumed);
$function$;

-- paused executions that have not ended count as paused, not as ready, suspended or idle
create or replace view pgconductor.queue_stats as
with clock as materialized (
    select pgconductor._private_current_time() as ts
),
available as (
    select e.queue,
        count(*) filter (where e.run_at <= clock.ts and e.paused_at is null) as ready,
        min(e.run_at) filter (where e.run_at <= clock.ts and e.paused_at is null) as oldest_ready_at,
        count(*) filter (
            where e.run_at > clock.ts and e.paused_at is null
                and e.waiting_step_key is distinct from 'pgconductor.idle'
        ) as suspended,
        count(*) filter (
            where e.run_at > clock.ts and e.paused_at is null
                and e.waiting_step_key = 'pgconductor.idle'
        ) as idle,
        count(*) filter (where e.paused_at is not null) as paused
    from pgconductor._private_executions e, clock
    where e.is_available
    group by e.queue
),
running as (
    select e.queue, count(*)
    from pgconductor._private_executions e
    where e.locked_at is not null and e.failed_at is null and e.completed_at is null
    group by e.queue
),
failed as (
    select e.queue, count(*)
    from pgconductor._private_executions e
    where e.failed_at between (select ts from clock) - interval '1 hour' and (select ts from clock)
      and not e.cancelled
    group by e.queue
)
select
    q.name as queue,
    coalesce(available.ready, 0) as ready,
    clock.ts - available.oldest_ready_at as oldest_ready_age,
    coalesce(running.count, 0) as running,
    coalesce(available.suspended, 0) as suspended,
    coalesce(available.idle, 0) as idle,
    coalesce(failed.count, 0) as failed_last_hour,
    coalesce(available.paused, 0) as paused
from pgconductor._private_queues q
cross join clock
left join available on available.queue = q.name
left join running on running.queue = q.name
left join failed on failed.queue = q.name;
