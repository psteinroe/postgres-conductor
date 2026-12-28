-- queue_stats finds available executions through the index of open executions. The indexes on
-- is_available also require run_at < 'infinity', which idle actors and waits without a deadline do
-- not meet, so filtering on is_available read every row of a queue, its history included.

create or replace view pgconductor.queue_stats as
with clock as materialized (
    select pgconductor._private_current_time() as ts
),
available as (
    select e.queue,
        count(*) filter (where e.run_at <= clock.ts) as ready,
        min(e.run_at) filter (where e.run_at <= clock.ts) as oldest_ready_at,
        count(*) filter (
            where e.run_at > clock.ts and e.waiting_step_key is distinct from 'pgconductor.idle'
        ) as suspended,
        count(*) filter (
            where e.run_at > clock.ts and e.waiting_step_key = 'pgconductor.idle'
        ) as idle
    from pgconductor._private_executions e, clock
    -- is_available spelled out, because the planner does not match the generated column to the index
    where e.locked_at is null and e.completed_at is null and e.failed_at is null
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
    coalesce(failed.count, 0) as failed_last_hour
from pgconductor._private_queues q
cross join clock
left join available on available.queue = q.name
left join running on running.queue = q.name
left join failed on failed.queue = q.name;
