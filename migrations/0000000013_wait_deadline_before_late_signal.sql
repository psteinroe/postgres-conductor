-- A delayed signal due after the deadline of a ctx.waitForAny() no longer wins it when the execution
-- resumes late: the wait timed out first.

create or replace function pgconductor._private_register_event_race(
    p_execution_id uuid,
    p_queue text,
    p_task_key text,
    p_orchestrator_id uuid,
    p_claim_token uuid,
    p_step_key text,
    p_branches jsonb,
    p_timeout_ms bigint,
    p_delivering_signal_id text default null
)
returns jsonb
language plpgsql
volatile
set search_path to ''
as $function$
declare
    v_step_keys text[] := array(select jsonb_array_elements(p_branches)->>'stepKey');
    v_awaited_ids uuid[] := array(
        select (branch->>'executionId')::uuid
        from jsonb_array_elements(p_branches) branch
        where branch ? 'executionId'
    );
    v_new_branches jsonb;
    v_unknown_id uuid;
    v_result jsonb;
    v_expires_at timestamptz;
    v_subscriptions bigint;
    v_now timestamptz := pgconductor._private_current_time();
begin
    -- Settlement locks an execution before its waiters, so awaited executions are locked first,
    -- all at once: one of them may be waiting on another
    if cardinality(v_awaited_ids) > 0 then
        perform pgconductor._private_lock_executions(v_awaited_ids);
    end if;

    perform 1
    from pgconductor._private_executions execution
    where execution.id = p_execution_id
      and execution.queue = p_queue
      and execution.task_key = p_task_key
      and execution.locked_by = p_orchestrator_id
      and execution.claim_token = p_claim_token
      and execution.completed_at is null
      and execution.failed_at is null
      and not execution.cancelled
    for update;

    if not found then
        raise exception 'execution % is not claimed by orchestrator %', p_execution_id, p_orchestrator_id;
    end if;

    select step.result
    into v_result
    from pgconductor._private_steps step
    where step.execution_id = p_execution_id
      and step.key = p_step_key;

    if found then
        return v_result;
    end if;

    if cardinality(v_awaited_ids) > 0 then
        -- A branch with a stored step already received its outcome, and one with a subscription
        -- receives it from the path that ends the execution, which checks the deadline
        select coalesce(jsonb_agg(branch), '[]'::jsonb)
        into v_new_branches
        from jsonb_array_elements(p_branches) branch
        where branch ? 'executionId'
          and not exists (
              select 1 from pgconductor._private_steps step
              where step.execution_id = p_execution_id and step.key = branch->>'stepKey'
          )
          and not exists (
              select 1 from pgconductor._private_custom_event_subscriptions subscription
              where subscription.kind = 'execution_wait'
                and subscription.execution_id = p_execution_id
                and subscription.step_key = branch->>'stepKey'
          );

        select (branch->>'executionId')::uuid
        into v_unknown_id
        from jsonb_array_elements(v_new_branches) branch
        where not exists (
            select 1 from pgconductor._private_executions awaited
            where awaited.id = (branch->>'executionId')::uuid
              and (branch->>'taskKey' is null
                  or (awaited.task_key = branch->>'taskKey' and awaited.queue = branch->>'queue'))
        )
        limit 1;

        if found then
            raise exception 'Execution % not found', v_unknown_id;
        end if;

        with branches as materialized (
            select branch->>'stepKey' as step_key, awaited.id,
                case
                    when awaited.completed_at is not null
                        then jsonb_build_object('status', 'completed', 'result', awaited.result)
                    when awaited.failed_at is null then null
                    when awaited.cancelled
                        then jsonb_build_object('status', 'cancelled', 'reason', awaited.last_error)
                    else jsonb_build_object('status', 'failed', 'error', awaited.last_error)
                end as outcome
            from jsonb_array_elements(v_new_branches) branch
            join pgconductor._private_executions awaited
                on awaited.id = (branch->>'executionId')::uuid
                and (branch->>'taskKey' is null
                    or (awaited.task_key = branch->>'taskKey' and awaited.queue = branch->>'queue'))
        ), settled as (
            insert into pgconductor._private_steps (execution_id, queue, key, result)
            select p_execution_id, p_queue, b.step_key,
                jsonb_build_object('status', 'resolved', 'outcome', b.outcome)
            from branches b
            where b.outcome is not null
        ), registered as (
            insert into pgconductor._private_custom_event_subscriptions (
                task_key, queue, required_field_count, kind, execution_id, step_key,
                awaited_execution_id
            )
            select p_task_key, p_queue, 0, 'execution_wait', p_execution_id, b.step_key, b.id
            from branches b
            where b.outcome is null
            on conflict (execution_id, step_key) do nothing
            returning step_key, awaited_execution_id
        )
        update pgconductor._private_executions awaited
        set result_waiters = coalesce(awaited.result_waiters, '[]'::jsonb) || r.waiters
        from (
            select awaited_execution_id, jsonb_agg(jsonb_build_object(
                'execution_id', p_execution_id, 'queue', p_queue, 'step_key', step_key
            )) as waiters
            from registered
            group by awaited_execution_id
        ) r
        where awaited.id = r.awaited_execution_id;
    end if;

    -- A { signal } branch wins with a due signal whose handler has not returned. Senders lock this
    -- row, so a signal stored after this check resolves the branch through its subscription. A
    -- delayed signal resolves nothing when stored; it wakes the execution when due, and wins here
    with branches as materialized (
        select branch->>'stepKey' as step_key, branch->>'signal' as name
        from jsonb_array_elements(p_branches) branch
        where branch ? 'signal'
          and not exists (
              select 1 from pgconductor._private_steps step
              where step.execution_id = p_execution_id and step.key = branch->>'stepKey'
          )
    ), received as (
        select distinct on (b.step_key) b.step_key, s.id, s.name, s.payload
        from branches b
        join pgconductor._private_execution_signals s
            on s.execution_id = p_execution_id
            and s.name = b.name
            and (s.delivered_at is null or s.id = p_delivering_signal_id)
            and (s.deliver_at is null or s.deliver_at <= v_now)
        where not exists (
            select 1 from pgconductor._private_custom_event_subscriptions subscription
            where subscription.kind = 'execution_wait'
              and subscription.execution_id = p_execution_id
              and subscription.step_key = b.step_key
              -- a wait that already started takes only a delayed signal that was due by its deadline
              and (s.deliver_at is null or subscription.expires_at < s.deliver_at)
        )
        order by b.step_key, s.seq
    ), settled as (
        insert into pgconductor._private_steps (execution_id, queue, key, result)
        select p_execution_id, p_queue, r.step_key, jsonb_build_object(
            'status', 'resolved',
            'signal', jsonb_build_object('id', r.id, 'name', r.name, 'payload', r.payload)
        )
        from received r
    )
    insert into pgconductor._private_custom_event_subscriptions (
        task_key, queue, required_field_count, kind, execution_id, step_key, signal_name
    )
    select p_task_key, p_queue, 0, 'execution_wait', p_execution_id, b.step_key, b.name
    from branches b
    where not exists (select 1 from received r where r.step_key = b.step_key)
    on conflict (execution_id, step_key) do nothing;

    select jsonb_build_object('key', branch.value->>'key') || (step.result - 'status')
    into v_result
    from jsonb_array_elements(p_branches) with ordinality branch
    join pgconductor._private_steps step
        on step.execution_id = p_execution_id
        and step.key = branch.value->>'stepKey'
    where step.result->>'status' = 'resolved'
    order by step.created_at, branch.ordinality
    limit 1;

    if v_result is null then
        -- The first call sets the timeout, so later calls find it set.
        select max(subscription.expires_at), count(*)
        into v_expires_at, v_subscriptions
        from pgconductor._private_custom_event_subscriptions subscription
        where subscription.kind = 'execution_wait'
          and subscription.execution_id = p_execution_id
          and subscription.step_key = any(v_step_keys);

        if v_subscriptions = 0 then
            raise exception 'waitForAny "%" has no open branch', p_step_key;
        elsif v_expires_at is null then
            v_expires_at := v_now + p_timeout_ms * interval '1 millisecond';

            update pgconductor._private_custom_event_subscriptions subscription
            set expires_at = v_expires_at
            where subscription.kind = 'execution_wait'
              and subscription.execution_id = p_execution_id
              and subscription.step_key = any(v_step_keys);
        elsif v_expires_at <= v_now then
            v_result := jsonb_build_object('key', 'timeout');
        end if;
    end if;

    if v_result is null then
        -- a delayed signal for a { signal } branch wakes it when due
        update pgconductor._private_executions
        set attempts = greatest(attempts - 1, 0),
            run_at = least(coalesce(v_expires_at, 'infinity'), (
                select min(s.deliver_at)
                from pgconductor._private_execution_signals s
                where s.execution_id = p_execution_id
                  and s.delivered_at is null
                  and s.deliver_at > v_now
                  and s.name in (
                      select branch->>'signal'
                      from jsonb_array_elements(p_branches) branch
                      where branch ? 'signal'
                  )
            )),
            waiting_step_key = p_step_key,
            locked_by = null,
            locked_at = null
        where id = p_execution_id and queue = p_queue;

        return null;
    end if;

    insert into pgconductor._private_steps (execution_id, queue, key, result)
    select p_execution_id, p_queue, p_step_key, v_result
    union all
    select p_execution_id, p_queue, step_key, jsonb_build_object('status', 'closed')
    from unnest(v_step_keys) step_key
    on conflict (execution_id, key) do nothing;

    delete from pgconductor._private_custom_event_subscriptions subscription
    where subscription.kind = 'execution_wait'
      and subscription.execution_id = p_execution_id
      and subscription.step_key = any(v_step_keys);

    -- Executions still running no longer need to resolve this race
    if cardinality(v_awaited_ids) > 0 then
        update pgconductor._private_executions awaited
        set result_waiters = (
            select jsonb_agg(w)
            from jsonb_array_elements(awaited.result_waiters) w
            where not (w->>'execution_id' = p_execution_id::text and w->>'step_key' = any(v_step_keys))
        )
        where awaited.id = any(v_awaited_ids)
          and awaited.completed_at is null
          and awaited.failed_at is null
          and awaited.result_waiters is not null;
    end if;

    return v_result;
end;
$function$;
