-- A debounced invoke() no longer writes its payload to a running execution, which never saw it. It
-- happened when the slot began, and a worker claimed its execution, after invoke() read the time.

create or replace function pgconductor.invoke(
    p_task_key text,
    p_queue text default 'default',
    p_payload jsonb default null,
    p_run_at timestamptz default null,
    p_dedupe_key text default null,
    p_dedupe_seconds integer default null,
    p_dedupe_next_slot boolean default false,
    p_cron_expression text default null,
    p_priority integer default null,
    p_group text default null,
    p_trace_context jsonb default null,
    p_metadata jsonb default null,
    p_on_settled jsonb default null
)
 returns table(id uuid)
 language plpgsql
 volatile
 set search_path to ''
as $function$
declare
    v_now timestamptz;
    v_singleton_on timestamptz;
    v_next_singleton_on timestamptz;
    v_run_at timestamptz;
begin
  perform pgconductor._private_check_metadata(p_metadata);
  v_now := pgconductor._private_current_time();
  v_run_at := coalesce(p_run_at, v_now);

  -- singleton throttle/debounce logic
  if p_dedupe_seconds is not null then
      -- calculate current time slot (pg-boss formula)
      v_singleton_on := 'epoch'::timestamptz + '1 second'::interval * (
          p_dedupe_seconds * floor(
              extract(epoch from v_now) / p_dedupe_seconds
          )
      );

      if p_dedupe_next_slot = false then
          -- throttle: try current slot, return empty if blocked
          return query
          insert into pgconductor._private_executions (
              id,
              task_key,
              queue,
              payload,
              trace_context,
              metadata,
              run_at,
              dedupe_key,
              singleton_on,
              cron_expression,
              priority,
              "group",
              on_settled
          ) values (
              pgconductor._private_portable_uuidv7(),
              p_task_key,
              p_queue,
              p_payload,
              p_trace_context,
              p_metadata,
              v_run_at,
              p_dedupe_key,
              v_singleton_on,
              p_cron_expression,
              coalesce(p_priority, 0),
              p_group,
              p_on_settled
          )
          on conflict (task_key, singleton_on, coalesce(dedupe_key, ''), queue)
          where singleton_on is not null and completed_at is null and failed_at is null and cancelled = false
          do nothing
          returning _private_executions.id;
          return;
      else
          -- debounce: upsert into next slot
          v_next_singleton_on := v_singleton_on + (p_dedupe_seconds || ' seconds')::interval;

          loop
              return query
              insert into pgconductor._private_executions (
                  id,
                  task_key,
                  queue,
                  payload,
                  trace_context,
                  metadata,
                  run_at,
                  dedupe_key,
                  singleton_on,
                  cron_expression,
                  priority,
                  "group",
                  on_settled
              ) values (
                  pgconductor._private_portable_uuidv7(),
                  p_task_key,
                  p_queue,
                  p_payload,
                  p_trace_context,
                  p_metadata,
                  v_next_singleton_on,
                  p_dedupe_key,
                  v_next_singleton_on,
                  p_cron_expression,
                  coalesce(p_priority, 0),
                  p_group,
                  p_on_settled
              )
              on conflict (task_key, singleton_on, coalesce(dedupe_key, ''), queue)
              where singleton_on is not null and completed_at is null and failed_at is null and cancelled = false
              do update set
                  payload = excluded.payload,
                  trace_context = excluded.trace_context,
                  metadata = excluded.metadata,
                  run_at = case
                    -- waking an execution that waits on a child or an event would run its timeout path
                    when _private_executions.waiting_on_execution_id is not null or _private_executions.waiting_step_key <> 'pgconductor.idle'
                      then _private_executions.run_at
                    else excluded.run_at
                  end,
                  priority = excluded.priority,
                  cron_expression = excluded.cron_expression,
                  "group" = excluded."group"
              where _private_executions.locked_at is null
              returning _private_executions.id;
              exit when found;

              -- the slot began while this waited, and its execution already runs with the payload it was
              -- claimed with: the new payload runs in the slot after it
              v_next_singleton_on := v_next_singleton_on + (p_dedupe_seconds || ' seconds')::interval;
          end loop;
          return;
      end if;
  end if;

  -- regular invoke (no singleton)
  return query insert into pgconductor._private_executions as e (
    id,
    task_key,
    queue,
    payload,
    trace_context,
    metadata,
    run_at,
    dedupe_key,
    cron_expression,
    priority,
    "group",
    on_settled
  ) values (
    pgconductor._private_portable_uuidv7(),
    p_task_key,
    p_queue,
    p_payload,
    p_trace_context,
    p_metadata,
    v_run_at,
    p_dedupe_key,
    p_cron_expression,
    coalesce(p_priority, 0),
    p_group,
    p_on_settled
  )
  on conflict (task_key, dedupe_key, queue) where singleton_on is null do update set
    payload = excluded.payload,
    trace_context = excluded.trace_context,
    metadata = excluded.metadata,
    run_at = case
      -- waking an execution that waits on a child or an event would run its timeout path
      when e.waiting_on_execution_id is not null or e.waiting_step_key <> 'pgconductor.idle'
        then e.run_at
      else excluded.run_at
    end,
    priority = excluded.priority,
    cron_expression = excluded.cron_expression,
    "group" = excluded."group"
  where e.locked_at is null
  returning e.id;

  -- a running execution is returned as it is. the upsert locked its row, so it cannot be gone
  if not found then
    return query select e.id
    from pgconductor._private_executions e
    where e.task_key = p_task_key
      and e.dedupe_key = p_dedupe_key
      and e.queue = p_queue
      and e.singleton_on is null;
  end if;
end;
$function$;
