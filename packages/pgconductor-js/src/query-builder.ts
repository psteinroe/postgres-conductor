import type { PendingQuery, Row, RowList, Sql, TransactionSql } from "postgres";
import type { ReturnExecutionsArgs } from "./database-client.js";
import * as assert from "./lib/assert.js";
import type { TraceContextCarrier } from "./telemetry.js";
import type {
	EventInfo,
	ExecutionInfo,
	ListenerInfo,
	ExecutionSpec,
	EventFilterTerm,
	EventSubscriptionSpec,
	EventWaitResult,
	JsonValue,
	EventRaceBranch,
	EventRaceResult,
	Payload,
	ClaimResult,
	Contained,
	TaskSpec,
} from "./database-client.js";

export type RegisterOrchestratorArgs = {
	orchestratorId: string;
	version: string;
	migrationNumber: number;
};

export type OrchestratorHeartbeatArgs = {
	orchestratorId: string;
};

export type RecoverStaleOrchestratorsArgs = {
	maxAge: string;
};

export type SweepOrchestratorsArgs = {
	migrationNumber: number;
};

export type OrchestratorShutdownArgs = {
	orchestratorId: string;
};

export type CountActiveOrchestratorsBelowArgs = {
	version: number;
};

export type GetExecutionsArgs = {
	orchestratorId: string;
	queueName: string;
	batchSize: number;
	taskKeys: string[];
	/** Running executions, to read their cancellation and signals stored after `after_seq` */
	running?: { execution_id: string; claim_token: string; after_seq: number | null }[];
	/**
	 * Executions the worker holds, and the number of this claim statement, larger than any the
	 * worker sent before. Its other claims in the queue made by an earlier statement are released:
	 * a statement that commits after the worker gave up on it cannot release a newer claim.
	 */
	held?: { ids: string[]; generation: number };
	/** Also return `due_in_ms`, looking this far ahead */
	dueWithinMs?: number;
};

export type RemoveExecutionsArgs = {
	queueName: string;
	batchSize: number;
	/** `upTo` of the previous batch of the same run: nothing removable is older, except rows it skipped as locked */
	from?: string | null;
};

export type ClaimUnregisteredExecutionsArgs = {
	claimant: string;
	queueName: string;
	/** Tasks the calling worker runs: never claimed, whatever the registrations say */
	taskKeys: string[];
	graceDays: number;
	batchSize: number;
};

export type DispatchCustomEventsArgs = {
	eventIds: string[];
	orchestratorId: string;
};

/**
 * An event dispatch matched to listens of an execution, delivered as a signal. It only names the
 * event: `buildDeliverListens` reads its key, payload and trace from the stored event.
 */
export type ListenDelivery = {
	execution_id: string;
	queue: string;
	event_id: string;
	/** Names of the listens the event matched */
	listens: string[];
};

/**
 * The delivery of an `unlistened` trigger that dispatch skipped because the event matched listens.
 * `_private_deliver_listens()` inserts it when none of those listeners is open any more.
 */
export type UnlistenedDelivery = {
	event_id: string;
	subscription_id: string;
	task_key: string;
	queue: string;
	payload: Payload;
	trace_context: TraceContextCarrier | null;
	metadata: Payload | null;
};

/** An event that dispatch matched, with the deliveries left to the second statement. */
export type DispatchedEvent = {
	event_id: string;
	listens: ListenDelivery[];
	unlistened: UnlistenedDelivery[];
};

/** A listen as `ctx.listen()` and `signalWithStart()` register it. */
export type ListenSpec = {
	name: string;
	event_key: string;
	required_field_count: number;
	terms: EventFilterTerm[];
	/** No other open execution of the task may hold the name exclusively */
	exclusive: boolean;
};

export type ListListenersArgs = {
	event: string;
	payload: Payload;
	task?: { key: string; queue: string };
	limit: number;
};

export type SetListensArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	listens: ListenSpec[];
	unlisten: string[];
};

/** An execution a call started, or found holding its key */
export type StartedExecution = { id: string; started: boolean };

export type RegisterWorkerArgs = {
	queueName: string;
	taskSpecs: TaskSpec[];
	cronSchedules: ExecutionSpec[];
	eventSubscriptions: EventSubscriptionSpec[];
};

export type ScheduleCronExecutionArgs = {
	spec: ExecutionSpec;
	scheduleName: string;
};

export type UnscheduleCronExecutionArgs = {
	taskKey: string;
	queue: string;
	scheduleName: string;
};

export type ScheduleNextCronExecutionArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	runAt: Date;
	dedupeKey: string;
};

/** What a poll for an execution's result reads; `error` only once the execution failed */
export type ExecutionResultInfo = Pick<
	ExecutionInfo,
	"taskKey" | "queue" | "status" | "result" | "error"
>;

/** An execution by id (of `task` when given), the open one holding `key`, or the one with `dedupeKey` */
export type GetExecutionArgs =
	| { executionId: string; task?: { key: string; queue: string } }
	| { task: { key: string; queue: string }; key: string }
	| { task: { key: string; queue: string }; dedupeKey: string };

export type LoadStepArgs = {
	executionId: string;
	queue: string;
	key: string;
};

export type ListStepsArgs = {
	executionId: string;
	queue: string;
	/** Lists the steps saved after this one */
	after: string;
	limit: number;
	/** Lists nothing when the execution has more steps than this */
	maxScanned: number;
};

export type SavedStep = {
	key: string;
	/** Stored size of the result */
	bytes: number;
	compressed: boolean;
};

export type LoadStepsArgs = {
	executionId: string;
	queue: string;
	/** The first one is always returned, the others while they fit */
	keys: string[];
	/** Limit of the json text of the others */
	maxBytes: number;
	maxResultBytes: number;
};

export type LoadedStep = {
	key: string;
	/** Null when it is not included */
	result: Payload | null;
	/** Stored size, or the size of the json text of a compressed result */
	bytes: number;
	/** False when the result did not fit */
	included: boolean;
};

export type CountStepsArgs = {
	executionIds: string[];
	key: string;
};

export type SaveStepArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	key: string;
	result: Payload | null;
};

export type SetStateArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	state: Payload | null;
};

export type GetStepsArgs = {
	executionId: string;
	limit: number;
};

/** The steps an execution saved: how many, and the keys of the last ones, newest last */
export type StepsInfo = {
	count: number;
	recent: string[];
};

export type StartExecutionArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	key: string;
	spec: ExecutionSpec & { dedupe_key: string };
	cancelWithParent: boolean;
};

export type ClearWaitingStateArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
};

export type EmitEventArgs = {
	eventKey: string;
	payload?: Payload;
	traceContext?: TraceContextCarrier | null;
	metadata?: Payload | null;
	dedupeKey?: string;
};

export type EventFilterArgs = {
	eventKey: string;
	/** Payload fields the event's payload contains, as in `@>` */
	where?: Contained<Payload>;
	/** Events stored after this one, which must still be kept */
	after?: string;
	/** Events stored before this one, which must still be kept */
	before?: string;
	/** Events stored after this time */
	since?: Date;
};

export type ListExecutionsArgs = {
	task: { key: string; queue: string };
	/** Payload fields the execution's payload contains, as in `@>` */
	where?: Contained<Payload>;
	/** Metadata fields the execution's metadata contains, as in `@>` */
	metadata?: Contained<Payload>;
	/** Only executions that have not completed, failed or been cancelled */
	open?: boolean;
	order?: "asc" | "desc";
	limit: number;
	offset: number;
};

export type ListEventsArgs = EventFilterArgs & {
	order: "asc" | "desc";
	limit: number;
	offset: number;
};

export type AckSignalsArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	id: string;
};

export type SignalArgs = {
	name: string;
	id: string;
	payload?: JsonValue;
};

/**
 * A signal sent by `conductor.signal()` or `ctx.sendSignal()`, delivered at `at` when given, with
 * the sender's trace
 */
export type SentSignalArgs = SignalArgs & {
	at?: Date | null;
	traceContext?: TraceContextCarrier | null;
};

/** Signals an execution by id, or the open execution of `task` holding `key` */
export type SignalExecutionArgs =
	/** With `task`, the execution must belong to it */
	(
		| { executionId: string; task?: { key: string; queue: string } }
		| { task: { key: string; queue: string }; key: string }
	) & {
		signal: SentSignalArgs;
	};

export type SignalWithStartArgs = {
	taskKey: string;
	queue: string;
	key: string;
	signal: SignalArgs;
	input?: Payload | null;
	priority?: number | null;
	traceContext?: TraceContextCarrier | null;
	metadata?: Payload | null;
	/** State of the execution, used only when it starts one */
	state?: Payload | null;
	/** Listens of the execution, registered only when it starts one */
	listens?: ListenSpec[] | null;
};

export type SignalWithStartStepArgs = {
	executionId: string;
	queue: string;
	orchestratorId: string;
	claimToken: string;
	key: string;
	target: SignalWithStartArgs;
};

export type RegisterEventWaitArgs = {
	executionId: string;
	queue: string;
	taskKey: string;
	eventKey: string;
	stepKey: string;
	requiredFieldCount: number;
	terms: EventFilterTerm[];
	timeoutMs: number | null;
	orchestratorId: string;
	suspend: boolean;
	claimToken: string;
};

export type RegisterEventRaceArgs = {
	executionId: string;
	queue: string;
	taskKey: string;
	stepKey: string;
	branches: EventRaceBranch[];
	timeoutMs: number | null;
	orchestratorId: string;
	claimToken: string;
	deliveringSignalId: string | null;
};

/** Why the database tells an orchestrator to stop */
export type ShutdownReason = "breaking_migration" | "newer_migration_detected";

export class QueryBuilder {
	// A transaction's sql builds the same queries, e.g. to claim and settle in one transaction
	constructor(private readonly sql: Sql | TransactionSql) {}

	buildRegisterOrchestrator({
		orchestratorId,
		version,
		migrationNumber,
	}: RegisterOrchestratorArgs): PendingQuery<[{ shutdown_reason: ShutdownReason | null }]> {
		return this.sql<[{ shutdown_reason: ShutdownReason | null }]>`
			insert into pgconductor._private_orchestrators as o (
				id,
				version,
				migration_number,
				last_heartbeat_at
			)
			values (
				${orchestratorId}::uuid,
				${version}::text,
				${migrationNumber}::integer,
				-- liveness runs in real time, see _private_remove_orchestrators()
				clock_timestamp()
			)
			on conflict (id) do update
			set last_heartbeat_at = excluded.last_heartbeat_at
			returning coalesce(
				o.shutdown_reason,
				case when (select max(version) from pgconductor.schema_migrations) > o.migration_number
					then 'newer_migration_detected' end
			) as shutdown_reason
		`;
	}

	/** Update only: no row is returned once the orchestrator was recovered as stale */
	buildOrchestratorHeartbeat({
		orchestratorId,
	}: OrchestratorHeartbeatArgs): PendingQuery<{ shutdown_reason: ShutdownReason | null }[]> {
		return this.sql<{ shutdown_reason: ShutdownReason | null }[]>`
			update pgconductor._private_orchestrators o
			set last_heartbeat_at = clock_timestamp()
			where o.id = ${orchestratorId}::uuid
			returning coalesce(
				o.shutdown_reason,
				case when (select max(version) from pgconductor.schema_migrations) > o.migration_number
					then 'newer_migration_detected' end
			) as shutdown_reason
		`;
	}

	buildAckSignals({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		id,
	}: AckSignalsArgs): PendingQuery<RowList<Row[]>> {
		return this.sql`
			with claimed_execution as materialized (
				select e.id
				from pgconductor._private_executions e
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
				for update
			)
			update pgconductor._private_execution_signals s
			set delivered_at = pgconductor._private_current_time()
			from claimed_execution c
			where s.execution_id = c.id
				and s.id = ${id}::text
				and s.delivered_at is null
		`;
	}

	buildSignalExecution(args: SignalExecutionArgs): PendingQuery<[{ stored: boolean }]> {
		const { signal } = args;
		const payload = signal.payload === undefined ? null : this.sql.json(signal.payload);
		const at = signal.at ? signal.at.toISOString() : null;
		const trace = signal.traceContext ? this.sql.json(signal.traceContext) : null;
		if ("executionId" in args) {
			return this.sql<[{ stored: boolean }]>`
				select pgconductor.signal_execution(
					${args.executionId}::uuid,
					${signal.name}::text,
					${signal.id}::text,
					${payload}::jsonb,
					${at}::timestamptz,
					${trace}::jsonb,
					${args.task ? args.task.key : null}::text,
					${args.task ? args.task.queue : null}::text
				) as stored
			`;
		}
		return this.sql<[{ stored: boolean }]>`
			select pgconductor.signal_execution_by_key(
				${args.task.key}::text,
				${args.task.queue}::text,
				${args.key}::text,
				${signal.name}::text,
				${signal.id}::text,
				${payload}::jsonb,
				${at}::timestamptz,
				${trace}::jsonb
			) as stored
		`;
	}

	buildSignalWithStart({
		taskKey,
		queue,
		key,
		signal,
		input,
		priority,
		traceContext,
		metadata,
		state,
		listens,
	}: SignalWithStartArgs): PendingQuery<[StartedExecution]> {
		return this.sql<[StartedExecution]>`
			select id, started from pgconductor.signal_with_start(
				p_task_key := ${taskKey}::text,
				p_queue := ${queue}::text,
				p_key := ${key}::text,
				p_name := ${signal.name}::text,
				p_id := ${signal.id}::text,
				p_payload := ${signal.payload === undefined ? null : this.sql.json(signal.payload)}::jsonb,
				p_input := ${input ? this.sql.json(input) : null}::jsonb,
				p_trace_context := ${traceContext ? this.sql.json(traceContext) : null}::jsonb,
				p_metadata := ${metadata ? this.sql.json(metadata) : null}::jsonb,
				p_priority := ${priority || null}::integer,
				p_state := ${state ? this.sql.json(state) : null}::jsonb,
				p_listens := ${listens?.length ? this.sql.json(listens) : null}::jsonb
			)
		`;
	}

	// Memoizes the id, and whether the call started it, as a step of the claimed execution in the
	// same statement, so a replay returns what the first call stored
	buildSignalWithStartStep({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		key,
		target,
	}: SignalWithStartStepArgs): PendingQuery<StartedExecution[]> {
		const { signal, input, priority, traceContext, metadata, state, listens } = target;
		return this.sql<StartedExecution[]>`
			with claimed_execution as materialized (
				select e.id, e.queue
				from pgconductor._private_executions e
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
				for update
			), stored_step as (
				select (s.result->>'id')::uuid as id, (s.result->>'started')::boolean as started
				from pgconductor._private_steps s, claimed_execution c
				where s.execution_id = c.id and s.key = ${key}::text
			), sent as materialized (
				-- in the target list, so it runs only when no step is stored
				select pgconductor.signal_with_start(
					p_task_key := ${target.taskKey}::text,
					p_queue := ${target.queue}::text,
					p_key := ${target.key}::text,
					p_name := ${signal.name}::text,
					p_id := ${signal.id}::text,
					p_payload := ${signal.payload === undefined ? null : this.sql.json(signal.payload)}::jsonb,
					p_input := ${input ? this.sql.json(input) : null}::jsonb,
					p_trace_context := ${traceContext ? this.sql.json(traceContext) : null}::jsonb,
					p_metadata := ${metadata ? this.sql.json(metadata) : null}::jsonb,
					p_priority := ${priority || null}::integer,
					p_state := ${state ? this.sql.json(state) : null}::jsonb,
					p_listens := ${listens?.length ? this.sql.json(listens) : null}::jsonb
				) as started
				from claimed_execution
				where not exists (select from stored_step)
			), signalled as (
				select (started).id, (started).started from sent
			), saved_step as (
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				select c.id, c.queue, ${key}::text, jsonb_build_object('id', s.id, 'started', s.started)
				from claimed_execution c, signalled s
			)
			select id, started from stored_step
			union all
			select id, started from signalled
		`;
	}

	buildRecoverStaleOrchestrators({
		maxAge,
	}: RecoverStaleOrchestratorsArgs): PendingQuery<RowList<Row[]>> {
		return this.sql`
			select pgconductor._private_remove_orchestrators(p_max_age := ${maxAge}::interval)
		`;
	}

	buildSweepOrchestrators({
		migrationNumber,
	}: SweepOrchestratorsArgs): PendingQuery<RowList<Row[]>> {
		return this.sql`
			update pgconductor._private_orchestrators
			set shutdown_reason = 'breaking_migration'
			where migration_number < ${migrationNumber}::integer
		`;
	}

	buildGetInstalledMigrationNumber(): PendingQuery<[{ version: number }]> {
		return this.sql<[{ version: number }]>`
			select coalesce(max(version), -1) as version
			from pgconductor.schema_migrations
		`;
	}

	buildOrchestratorShutdown({
		orchestratorId,
	}: OrchestratorShutdownArgs): PendingQuery<RowList<Row[]>> {
		return this.sql`
			select pgconductor._private_remove_orchestrators(p_id := ${orchestratorId}::uuid)
		`;
	}

	/**
	 * The queue name as an escaped SQL literal. A cached generic plan prunes partitions only by
	 * constants; with a parameter it covers every queue's partition.
	 */
	private queueLiteral(queueName: string) {
		return this.sql.unsafe(`E'${queueName.replaceAll("\\", "\\\\").replaceAll("'", "''")}'::text`);
	}

	buildGetExecutions({
		orchestratorId,
		queueName,
		batchSize,
		taskKeys,
		running = [],
		held,
		dueWithinMs,
	}: GetExecutionsArgs): PendingQuery<[ClaimResult]> {
		// A literal, as in settlement, so a cached plan covers only this partition
		const queue = this.queueLiteral(queueName);
		// Claims the worker does not hold, such as one whose response was lost. Only claims of earlier
		// statements: this one may commit after the worker gave up on it (a connection error while it
		// waited on a lock) and claimed again with a newer statement.
		const orphaned = () =>
			held
				? this.sql`e.queue = ${queue}
					and e.locked_by = ${orchestratorId}::uuid
					and not (e.id = any(${this.sql.array(held.ids, 2951)}::uuid[]))
					and coalesce(e.claim_generation, 0) < ${held.generation}::bigint`
				: this.sql`false`;
		return this.sql<[ClaimResult]>`
			-- Read limit mode from the database so rolling workers cannot bypass new limits.
			with task_limits as materialized (
				select exists (
					select 1
					from pgconductor._private_tasks t
					where t.queue = ${queue}
						and (t.concurrency_limit is not null or t.group_concurrency_limit is not null)
				) as enabled
			),
			-- The time for what a poll reads without claiming anything. claim_clock is empty then.
			clock as materialized (
				select pgconductor._private_current_time() as now_ts
			),
			-- Locking the owner row keeps recovery from deleting it while the claim is in flight. An
			-- owner that was already deleted claims nothing. A row lock makes the transaction a write,
			-- so a poll whose snapshot has nothing to claim or release takes none and writes nothing:
			-- every write below needs this row. The lock comes before any lock on an execution, as in
			-- _private_remove_orchestrators(), so waiting for a recovery here cannot deadlock with it.
			claim_clock as materialized (
				select c.now_ts
				from pgconductor._private_orchestrators o
				cross join clock c
				where o.id = ${orchestratorId}::uuid
					and (
						-- ordered like the candidates, so it reads the same index and stops at the first
						(
							select true
							from pgconductor._private_executions e
							where e.queue = ${queue}
								and e.run_at <= (select now_ts from clock)
								and e.run_at < 'infinity'::timestamptz
								and e.is_available = true
								and e.task_key = any(${this.sql.array(taskKeys, 1009)}::text[])
							order by e.priority asc, e.run_at asc, e.created_at asc, e.id asc
							limit 1
						)
						or exists (select 1 from pgconductor._private_executions e where ${orphaned()})
					)
				for key share of o
			), unconstrained_candidates as (
				select e.id
				from pgconductor._private_executions e
				where not (select enabled from task_limits)
					and e.queue = ${queue}
					and e.run_at <= (select now_ts from claim_clock)
					-- Matches the partial index, which leaves out idle actors and waits without a timeout
					and e.run_at < 'infinity'::timestamptz
					and e.is_available = true
					and e.task_key = any(${this.sql.array(taskKeys, 1009)}::text[])
				order by e.priority asc, e.run_at asc, e.created_at asc, e.id asc
				limit ${batchSize}::integer
				for update of e skip locked
			), active_executions as materialized (
				select e.task_key, e."group"
				from pgconductor._private_executions e
				where (select enabled from task_limits)
					and e.queue = ${queue}
					and e.locked_at is not null
					and e.failed_at is null
					and e.completed_at is null
			), active_tasks as (
				select e.task_key, count(*)::integer as active_count
				from active_executions e
				group by e.task_key
			), active_groups as (
				select e.task_key, e."group", count(*)::integer as active_count
				from active_executions e
				where e."group" is not null
				group by e.task_key, e."group"
			),
			-- Full tasks are excluded here so their backlog is never scanned.
			available_tasks as materialized (
				select
					t.key,
					t.concurrency_limit,
					t.group_concurrency_limit,
					coalesce(at.active_count, 0) as active_task_count
				from pgconductor._private_tasks t
				left join active_tasks at on at.task_key = t.key
				where (select enabled from task_limits)
					and t.queue = ${queue}
					and (t.concurrency_limit is null
						or coalesce(at.active_count, 0) < t.concurrency_limit)
					and t.key = any(${this.sql.array(taskKeys, 1009)}::text[])
			), candidates as (
				select c.*
				from available_tasks t
				cross join lateral (
					select
						e.id,
						e.task_key,
						e.priority,
						e.run_at,
						e.created_at,
						e."group",
						t.concurrency_limit,
						t.group_concurrency_limit,
						t.active_task_count,
						coalesce(ag.active_count, 0) as active_group_count
					from pgconductor._private_executions e
					left join active_groups ag on ag.task_key = e.task_key and ag."group" = e."group"
					where e.queue = ${queue}
						and e.task_key = t.key
						and e.run_at <= (select now_ts from claim_clock)
						and e.run_at < 'infinity'::timestamptz
						and e.is_available = true
						and (t.group_concurrency_limit is null
							or e."group" is null
							or coalesce(ag.active_count, 0) < t.group_concurrency_limit)
					order by e.priority asc, e.run_at asc, e.created_at asc, e.id asc
					limit least(${batchSize}::integer, t.concurrency_limit - t.active_task_count)
					for update of e skip locked
				) c
				-- Bound both window functions to one locked candidate batch.
				order by c.priority asc, c.run_at asc, c.created_at asc, c.id asc
				limit ${batchSize}::integer
			), group_ranked as (
				select c.*,
					row_number() over (
						partition by c.task_key, c."group"
						order by c.priority asc, c.run_at asc, c.created_at asc, c.id asc
					) as group_rank
				from candidates c
			), group_eligible as (
				select r.*,
					row_number() over (
						partition by r.task_key
						order by r.priority asc, r.run_at asc, r.created_at asc, r.id asc
					) as task_rank
				from group_ranked r
				where r.group_concurrency_limit is null
					or r."group" is null
					or r.active_group_count + r.group_rank <= r.group_concurrency_limit
			), eligible as (
				select r.id
				from group_eligible r
				where r.concurrency_limit is null
					or r.active_task_count + r.task_rank <= r.concurrency_limit
			), claimable as (
				select id from unconstrained_candidates
				union all
				select id from eligible
			), claimed as (
				update pgconductor._private_executions e
				set
					attempts = e.attempts + 1,
					-- A running execution is no longer suspended at an event wait
					waiting_step_key = case when e.waiting_on_execution_id is null then null
						else e.waiting_step_key end,
					locked_by = ${orchestratorId}::uuid,
					locked_at = (select now_ts from claim_clock),
					claim_token = gen_random_uuid(),
					claim_generation = ${held ? held.generation : null}::bigint
				from claimable c
				where e.id = c.id and e.queue = ${queue} and e.is_available = true
				returning e.id, e.task_key, e.queue, e.payload, e.waiting_on_execution_id,
					e.waiting_step_key, e.cancelled, e.last_error, e.dedupe_key, e.cron_expression,
					e.locked_by, e.claim_token, e."group", e.priority, e.run_at, e.created_at,
					e.subscription_id, e.parent_execution_id, e.trace_context, e.metadata, e.dead_letter,
					e.signal_count, e.state, e.attempts_exhausted
			),
			-- A delayed signal that came due resolves the signal branches of the wait it wakes, as
			-- _private_store_signal() resolves them for a signal stored while the execution waits, so
			-- a handler delivering it first does not take it from the wait
			due_signal_branches as (
				select distinct on (subscription.id) c.id as execution_id, c.queue, subscription.step_key,
					s.id, s.name, s.payload
				from claimed c
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.execution_id = c.id
					and subscription.kind = 'execution_wait'
					and subscription.signal_name is not null
				join pgconductor._private_execution_signals s
					on s.execution_id = c.id
					and s.name = subscription.signal_name
					and s.delivered_at is null
					and s.deliver_at <= (select now_ts from claim_clock)
				where c.signal_count > 0
					and (subscription.expires_at is null or subscription.expires_at >= s.deliver_at)
				order by subscription.id, s.seq
			), due_signal_steps as (
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				select b.execution_id, b.queue, b.step_key, jsonb_build_object(
					'status', 'resolved',
					'signal', jsonb_build_object('id', b.id, 'name', b.name, 'payload', b.payload)
				)
				from due_signal_branches b
				on conflict (execution_id, key) do nothing
				returning execution_id, key
			), resolved_signal_waits as (
				delete from pgconductor._private_custom_event_subscriptions subscription
				using due_signal_steps step
				where subscription.kind = 'execution_wait'
					and subscription.execution_id = step.execution_id
					and subscription.step_key = step.key
			),${
				held
					? this.sql`
			released_orphans as (
				update pgconductor._private_executions e
				set
					locked_by = null,
					locked_at = null
				from claim_clock
				where ${orphaned()}
			),`
					: this.sql``
			} running as materialized (
				select e.id, e.cancelled, r.after_seq
				from jsonb_to_recordset(${this.sql.json(running)}::jsonb)
					as r(execution_id uuid, claim_token uuid, after_seq bigint)
				join pgconductor._private_executions e
					on e.id = r.execution_id
					and e.queue = ${queue}
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = r.claim_token
			), running_signals as (
				-- an execution that listens for no signal has a null after_seq. A delayed signal is
				-- read once due, whatever its seq, until it is delivered; the inbox skips ids it has
				select s.execution_id, s.seq, s.id, s.name, s.payload, s.listens, s.trace_context
				from running r
				join pgconductor._private_execution_signals s
					on s.execution_id = r.id
					and s.delivered_at is null
					and r.after_seq is not null
					and (
						(s.deliver_at is null and s.seq > r.after_seq)
						or s.deliver_at <= (select now_ts from clock)
					)
				where not r.cancelled
			)
			select
				coalesce((
					select jsonb_agg(
						(to_jsonb(c) - 'priority' - 'run_at' - 'signal_count')
						-- Signals stored before the attempt starts are delivered before the next poll.
						-- The claim holds the row lock senders take, so later ones have a higher seq.
						-- Delayed signals not yet due are read by a later poll.
						|| jsonb_build_object('signals', case when c.signal_count > 0 then coalesce((
							select jsonb_agg(
								jsonb_build_object(
									'seq', s.seq, 'id', s.id, 'name', s.name, 'payload', s.payload,
									'listens', s.listens, 'trace_context', s.trace_context
								)
								order by s.seq
							)
							from pgconductor._private_execution_signals s
							where s.execution_id = c.id and s.delivered_at is null
								and (s.deliver_at is null or s.deliver_at <= (select now_ts from claim_clock))
						), '[]'::jsonb) else '[]'::jsonb end)
						|| jsonb_build_object('listens', to_jsonb(${this.listensOf(this.sql`c.id`)}))
						-- Without saved steps, ctx.step() runs its function without reading its key first
						|| jsonb_build_object('has_steps', exists(
							select 1 from pgconductor._private_steps st where st.execution_id = c.id
						))
						order by c.priority asc, c.run_at asc, c.created_at asc, c.id asc
					)
					from claimed c
				), '[]'::jsonb) as executions,
				coalesce((
					select jsonb_agg(to_jsonb(s) order by s.seq) from running_signals s
				), '[]'::jsonb) as signals,
				coalesce((
					select jsonb_agg(r.id) from running r where r.cancelled
				), '[]'::jsonb) as cancelled${
					dueWithinMs === undefined
						? this.sql``
						: this.sql`,
				-- Zero for a row that is due but was not claimable, such as one of a full task
				(
					select greatest(coalesce(
						ceil(extract(epoch from min(e.run_at) - (select now_ts from clock)) * 1000),
						${dueWithinMs}::float8
					), 0)::float8
					from pgconductor._private_executions e
					where e.queue = ${queue}
						and e.run_at <= (select now_ts from clock)
							+ ${dueWithinMs}::float8 * interval '1 millisecond'
						and e.run_at < 'infinity'::timestamptz
						and e.is_available = true
						and e.task_key = any(${this.sql.array(taskKeys, 1009)}::text[])
				) as due_in_ms`
				}
		`;
	}

	buildReturnExecutions({
		orchestratorId,
		queueName,
		results,
	}: ReturnExecutionsArgs): PendingQuery<any> | null {
		if (results.length === 0) return null;

		const toMs = (ms: number | "infinity" | undefined) => (ms === "infinity" ? -1 : ms);
		const rows = results.map((r) => {
			if (r.status === "released" || r.status === "idle") {
				return { ...r, reschedule_in_ms: toMs(r.reschedule_in_ms) };
			}
			if (r.status === "invoke_child") return { ...r, timeout_ms: toMs(r.timeout_ms) };
			return r;
		});

		// Every reference to the executions table is narrowed to the worker's queue, so it is planned
		// for one partition; parents may be in any queue, so functions look them up only when needed.
		// Each queue gets its own prepared statement, planned once per connection.
		const queue = this.queueLiteral(queueName);
		// An update or delete that joins a CTE carries a copy of the CTE's whole row for its recheck, and
		// building it reads every TOASTed column (payload, metadata, last error). Writes therefore join
		// a subquery of the columns they use; "offset 0" keeps the planner from flattening it.
		const ctes: PendingQuery<any>[] = [];
		ctes.push(this.sql`now_ts as (select pgconductor._private_current_time() as ts)`);
		ctes.push(this.sql`result_data as (
			select * from jsonb_to_recordset(${this.sql.json(rows)}::jsonb)
			as r(
				execution_id uuid, task_key text, claim_token uuid, status text,
				result jsonb, error text,
				reschedule_in_ms bigint, step_key text, timeout_ms bigint,
				child_task_name text, child_task_queue text, child_payload jsonb,
				"group" text, priority integer, trace_context jsonb, metadata jsonb, signal_names jsonb,
				final boolean
			)
		)`);
		// Claimed rows that notify other executions when they end (result waiters, onSettled) are
		// locked with those executions at once, before valid_results, and so are the waiting
		// ancestors a failure fails and the executions those notify: holding them while waiting for
		// a linked parent would deadlock with the parent's cascade, which holds the parent. Children
		// (linked or awaited) always are, since a waiter may append itself or a cancellation flag
		// the row after this snapshot.
		ctes.push(this.sql`notifying as materialized (
			select pgconductor._private_lock_notifying(
				array_agg(e.id order by e.id),
				array_agg(e.id order by e.id) filter (
					where r.status in ('failed', 'permanently_failed')
				)
			)
			from result_data r
			join pgconductor._private_executions e
				on e.id = r.execution_id
				and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and e.claim_token = r.claim_token
			where (e.parent_execution_id is not null and e.subscription_id is null)
				or e.on_settled is not null
				or jsonb_array_length(e.result_waiters) > 0
			having count(*) > 0
		)`);
		// Lock the claimed rows for the whole statement. This prevents recovery or a
		// new claim from racing the side effects below.
		ctes.push(this.sql`valid_results as materialized (
			select r.*,
				e.cancelled as execution_cancelled, e.last_error as execution_last_error,
				e.subscription_id, e.parent_execution_id, e.cancel_with_parent,
				e.signal_count as execution_signal_count, e.result_waiters,
				e."group" as execution_group, e.payload as execution_payload,
				e.attempts as execution_attempts, e.trace_context as execution_trace_context,
				e.metadata as execution_metadata, e.on_settled, e.priority as execution_priority
			from result_data r
			join pgconductor._private_executions e
				on e.id = r.execution_id
				and e.queue = ${queue}
				and e.task_key = r.task_key
				and e.locked_by = ${orchestratorId}::uuid
				and e.claim_token = r.claim_token
			where (select count(*) from notifying) >= 0
			for update of e
		)`);
		ctes.push(this.sql`task_configs as materialized (
			-- one row per task key of the results; maintenance settles executions of tasks with no row
			select r.task_key as key, t.max_attempts, t.remove_on_complete_days, t.remove_on_fail_days,
				t.dead_letter_queue, t.dead_letter_task_key
			from (select distinct task_key from valid_results) r
			left join pgconductor._private_tasks t on t.queue = ${queue} and t.key = r.task_key
		)`);
		ctes.push(this.sql`completed_candidates as (
			select * from valid_results where status = 'completed' and not execution_cancelled
		)`);
		ctes.push(this.sql`idle_candidates as (
			select * from valid_results where status = 'idle' and not execution_cancelled
		)`);
		// A completion, or an actor going idle, must not drop signals the handler did not get.
		// signal_count comes from the locked row, so it counts signals committed after this
		// statement's snapshot. The unlocked read of the same row below is its snapshot value: a
		// sender stores the signal and increments the count in one transaction, so that value is
		// the number of signals the snapshot sees, without counting an actor's whole history. A
		// signal committed after the snapshot re-queues, even a delayed one, which the idle alarm
		// below cannot see. Of the signals the snapshot sees, those named by no listener of the
		// attempt, and delayed ones not yet due, do not re-queue it, nor does anything re-queue an
		// execution that ended itself (ctx.complete(), a final result).
		ctes.push(this.sql`signal_requeued as materialized (
			select c.execution_id
			from (
				select * from completed_candidates
				union all
				select * from idle_candidates
			) c
			where c.execution_signal_count > 0
				and c.final is not true
				and (
					c.execution_signal_count > coalesce((
						select e.signal_count from pgconductor._private_executions e
						where e.id = c.execution_id and e.queue = ${queue}
					), 0)
					or exists (
						select 1 from pgconductor._private_execution_signals s
						where s.execution_id = c.execution_id
							and s.delivered_at is null
							and (s.deliver_at is null or s.deliver_at <= (select ts from now_ts))
							and s.name in (
								select jsonb_array_elements_text(coalesce(c.signal_names, '[]'::jsonb))
							)
					)
				)
		)`);
		ctes.push(this.sql`completed_results as (
			select c.* from completed_candidates c
			where not exists (
				select 1 from signal_requeued q where q.execution_id = c.execution_id
			)
		)`);
		// A new attempt runs right away and receives the signals; the result is discarded
		ctes.push(this.sql`updated_signal_requeued as (
			update pgconductor._private_executions e
			set attempts = greatest(e.attempts - 1, 0), run_at = nt.ts,
				locked_by = null, locked_at = null
			from now_ts nt, signal_requeued q
			where e.id = q.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
			returning e.id
		)`);
		// An idle actor sleeps until its alarm or its next delayed signal, and a signal wakes it
		// earlier (_private_store_signal). Each activation gets its own attempts.
		ctes.push(this.sql`updated_idle as (
			update pgconductor._private_executions e
			set attempts = 0, waiting_step_key = 'pgconductor.idle',
				run_at = least(
					case when r.reschedule_in_ms = -1 then 'infinity'::timestamptz
						else nt.ts + r.reschedule_in_ms * interval '1 millisecond' end,
					(
						select min(s.deliver_at) from pgconductor._private_execution_signals s
						where s.execution_id = e.id and s.delivered_at is null and s.deliver_at > nt.ts
					)
				),
				locked_by = null, locked_at = null
			from now_ts nt, (select execution_id, reschedule_in_ms from idle_candidates offset 0) r
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and not exists (
					select 1 from signal_requeued q where q.execution_id = r.execution_id
				)
			returning e.id
		)`);
		ctes.push(this.sql`failed_results as (
			select * from valid_results
			where status in ('failed', 'permanently_failed') or execution_cancelled
		)`);
		ctes.push(this.sql`released_results as (
			select * from valid_results where status = 'released' and not execution_cancelled
		)`);
		ctes.push(this.sql`invoke_child_data as (
			select * from valid_results where status = 'invoke_child' and not execution_cancelled
		)`);

		// Wakes the parents waiting on completed children; a child no parent waits on any more fails.
		// The parent functions read with fresh snapshots, so they run first in writes, before this
		// statement changes any row they could read.
		ctes.push(this.sql`orphan_ids as materialized (
			select o.id
			from (
				select jsonb_agg(jsonb_build_object('execution_id', execution_id, 'result', result)) as children
				from completed_results
				where parent_execution_id is not null
					and subscription_id is null
					and not cancel_with_parent
				having count(*) > 0
			) c
			cross join lateral pgconductor._private_complete_children(c.children) as o(id)
		)`);
		ctes.push(this.sql`orphaned_children as (
			update pgconductor._private_executions e
			set failed_at = nt.ts, completed_at = null,
				last_error = 'Parent timed out before child completed',
				locked_by = null, locked_at = null
			from now_ts nt, orphan_ids o
			where e.id = o.id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
			returning e.id
		)`);
		ctes.push(this.sql`deleted_completed as (
			delete from pgconductor._private_executions e
			using (select execution_id, task_key from completed_results offset 0) r, task_configs tc
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and tc.key = r.task_key and tc.remove_on_complete_days = 0
				and not exists (select 1 from orphaned_children oc where oc.id = e.id)
			returning e.id
		)`);
		ctes.push(this.sql`updated_completed as (
			update pgconductor._private_executions e
			set completed_at = nt.ts, result = r.result, locked_by = null, locked_at = null
			from now_ts nt,
				(select execution_id, task_key, result from completed_results offset 0) r,
				task_configs tc
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and tc.key = r.task_key
				and (tc.remove_on_complete_days is null or tc.remove_on_complete_days != 0)
				and not exists (select 1 from orphaned_children oc where oc.id = e.id)
			returning e.id
		)`);

		ctes.push(this.sql`permanently_failed_children as materialized (
			select r.execution_id, r.task_key, r.execution_cancelled,
				-- the cancellation reason on the locked row, not the attempt's view of it
				coalesce(case when r.execution_cancelled then r.execution_last_error end,
					r.error, r.execution_last_error, 'unknown error') as child_error,
				r.execution_group, r.execution_payload, r.execution_attempts,
				r.subscription_id, r.parent_execution_id,
				r.execution_trace_context, r.execution_metadata, r.result_waiters, r.on_settled,
				tc.remove_on_fail_days = 0 as should_remove,
				tc.dead_letter_queue, tc.dead_letter_task_key
			from failed_results r
			join task_configs tc on tc.key = r.task_key
			where r.execution_attempts >= tc.max_attempts
				or r.status = 'permanently_failed'
				or r.execution_cancelled
		)`);
		// A terminal failure fails every workflow still waiting on it
		ctes.push(this.sql`failed_parents as materialized (
			select p.*
			from (
				select jsonb_agg(jsonb_build_object(
					'execution_id', execution_id, 'error', child_error, 'cancelled', execution_cancelled
				)) as children
				from permanently_failed_children
				where parent_execution_id is not null and subscription_id is null
				having count(*) > 0
			) c
			cross join lateral pgconductor._private_fail_waiting_parents(c.children) p
		)`);
		ctes.push(this.sql`terminal_failures as materialized (
			select p.execution_id, ${queue} as queue, p.task_key, p.execution_group,
				p.execution_payload as payload, p.child_error as failure_error,
				p.execution_attempts as failure_attempts, p.execution_cancelled,
				p.dead_letter_queue, p.dead_letter_task_key,
				p.execution_trace_context as trace_context, p.execution_metadata as metadata
			from permanently_failed_children p
			union all
			select p.execution_id, p.queue, p.task_key, p.execution_group, p.payload,
				p.failure_error, p.failure_attempts, p.execution_cancelled,
				p.dead_letter_queue, p.dead_letter_task_key, p.trace_context, p.metadata
			from failed_parents p
		)`);
		ctes.push(this.sql`dead_lettered as (
			insert into pgconductor._private_executions (task_key, queue, payload, run_at, "group", trace_context, metadata, dead_letter)
			select
				coalesce(p.dead_letter_task_key, p.task_key),
				coalesce(p.dead_letter_queue, p.queue),
				p.payload, nt.ts, p.execution_group, p.trace_context, p.metadata,
				jsonb_build_object(
					'sourceExecutionId', p.execution_id,
					'sourceQueue', p.queue,
					'sourceTaskKey', p.task_key,
					'error', p.failure_error,
					'attempts', p.failure_attempts,
					'failedAt', nt.ts
				)
			from terminal_failures p
			cross join now_ts nt
			where p.dead_letter_queue is not null
				and not p.execution_cancelled
			on conflict ((dead_letter->>'sourceExecutionId'), queue, task_key) where dead_letter is not null
				do nothing
			returning id
		)`);
		ctes.push(this.sql`deleted_failed as (
			delete from pgconductor._private_executions e
			using (select execution_id, should_remove from permanently_failed_children offset 0) p
			where e.id = p.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and p.should_remove is true
			returning e.id
		)`);
		ctes.push(this.sql`updated_failed as (
			update pgconductor._private_executions e
			set failed_at = nt.ts, last_error = p.child_error,
				waiting_on_execution_id = null, waiting_step_key = null,
				locked_by = null, locked_at = null
			from now_ts nt,
				(
					select execution_id, should_remove, child_error
					from permanently_failed_children offset 0
				) p
			where e.id = p.execution_id and e.queue = ${queue}
				and p.should_remove is not true
			returning e.id
		)`);
		// Waits and listens end with their execution
		ctes.push(this.sql`cleaned_terminal_subscriptions as (
			delete from pgconductor._private_custom_event_subscriptions subscription
			using (
				select id from updated_completed
				union all
				select id from updated_failed
				union all
				select id from orphaned_children
			) terminal
			where subscription.execution_id = terminal.id
				and subscription.queue = ${queue}
			returning subscription.id
		)`);
		// Waits for a settled execution are read from its locked row, which also holds waits
		// registered after this statement's snapshot
		ctes.push(this.sql`resolved_result_waits as (
			select pgconductor._private_resolve_result_waits(jsonb_agg(w.value || jsonb_build_object('outcome', s.outcome)))
			from (
				select r.result_waiters,
					case when oc.id is null
						then jsonb_build_object('status', 'completed', 'result', r.result)
						else jsonb_build_object('status', 'failed',
							'error', 'Parent timed out before child completed')
					end as outcome
				from completed_results r
				left join orphaned_children oc on oc.id = r.execution_id
				union all
				select p.result_waiters,
					case when p.execution_cancelled
						then jsonb_build_object('status', 'cancelled', 'reason', p.child_error)
						else jsonb_build_object('status', 'failed', 'error', p.child_error)
					end
				from permanently_failed_children p
				union all
				select p.result_waiters, jsonb_build_object('status', 'failed', 'error', p.failure_error)
				from failed_parents p
			) s
			cross join lateral jsonb_array_elements(s.result_waiters) w
			having count(*) > 0
		)`);
		// The onSettled signals of the executions that settled for good, sent after every write
		ctes.push(this.sql`settled_signals as (
			select jsonb_agg(jsonb_build_object(
				'execution_id', s.execution_id, 'task_key', s.task_key, 'on_settled', s.on_settled,
				'status', s.status, 'result', s.result, 'error', s.error,
				'trace_context', s.trace_context
			)) as settled
			from (
				select r.execution_id, r.task_key, r.on_settled, r.execution_trace_context as trace_context,
					case when oc.id is null then 'completed' else 'failed' end as status,
					case when oc.id is null then r.result end as result,
					case when oc.id is not null then 'Parent timed out before child completed' end as error
				from completed_results r
				left join orphaned_children oc on oc.id = r.execution_id
				where r.on_settled is not null
				union all
				select p.execution_id, p.task_key, p.on_settled, p.execution_trace_context,
					case when p.execution_cancelled then 'cancelled' else 'failed' end, null, p.child_error
				from permanently_failed_children p
				where p.on_settled is not null
				union all
				select p.execution_id, p.task_key, p.on_settled, p.trace_context, 'failed', null,
					p.failure_error
				from failed_parents p
				where p.on_settled is not null
			) s
		)`);
		ctes.push(this.sql`retried as (
			update pgconductor._private_executions e
			set last_error = coalesce(r.error, 'unknown error'),
				run_at = greatest(nt.ts, coalesce(e.run_at, nt.ts)) +
					((array[15, 30, 60, 120, 300, 600, 1200, 2400, 3600, 7200])[least(greatest(e.attempts, 1), 10)] * interval '1 second'),
				locked_by = null, locked_at = null
			from now_ts nt,
				(
					select execution_id, task_key, status, execution_cancelled, error
					from failed_results offset 0
				) r,
				task_configs tc
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
				and tc.key = r.task_key
				and r.status <> 'permanently_failed'
				and not r.execution_cancelled
				and e.attempts < tc.max_attempts
			returning e.id
		)`);

		ctes.push(this.sql`released_steps as (
			insert into pgconductor._private_steps (execution_id, queue, key, result)
			select execution_id, ${queue}, step_key, null::jsonb from released_results
			where step_key is not null
			on conflict (execution_id, key) do nothing
			returning execution_id
		)`);
		ctes.push(this.sql`updated_released as (
			update pgconductor._private_executions e
			set attempts = greatest(e.attempts - 1, 0),
				run_at = case when r.reschedule_in_ms = -1 then 'infinity'::timestamptz
					else nt.ts + coalesce(r.reschedule_in_ms, 0) * interval '1 millisecond' end,
				locked_by = null, locked_at = null
			from now_ts nt, (select execution_id, reschedule_in_ms from released_results offset 0) r
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
			returning e.id
		)`);

		ctes.push(this.sql`inserted_children as (
			insert into pgconductor._private_executions (id, task_key, queue, payload, run_at, parent_execution_id, "group", trace_context, metadata, priority)
			select pgconductor._private_portable_uuidv7(), r.child_task_name, r.child_task_queue, r.child_payload, nt.ts, r.execution_id, r."group", r.trace_context, r.metadata, coalesce(r.priority, r.execution_priority)
			from invoke_child_data r, now_ts nt
			returning id, parent_execution_id
		)`);
		ctes.push(this.sql`updated_invoke_parents as (
			update pgconductor._private_executions e
			set waiting_on_execution_id = ic.id, waiting_step_key = r.step_key,
				run_at = case when r.timeout_ms = -1 then 'infinity'::timestamptz
					else nt.ts + r.timeout_ms * interval '1 millisecond' end,
				locked_by = null, locked_at = null
			from now_ts nt, inserted_children ic
			join (select execution_id, step_key, timeout_ms from invoke_child_data offset 0) r
				on r.execution_id = ic.parent_execution_id
			where e.id = r.execution_id and e.queue = ${queue}
				and e.locked_by = ${orchestratorId}::uuid
			returning e.id
		)`);

		ctes.push(this.sql`writes as (
			select 1 from orphaned_children
			union all select 1 from failed_parents
			union all select 1 from updated_signal_requeued
			union all select 1 from updated_idle
			union all select 1 from deleted_completed
			union all select 1 from updated_completed
			union all select 1 from dead_lettered
			union all select 1 from deleted_failed
			union all select 1 from updated_failed
			union all select 1 from cleaned_terminal_subscriptions
			union all select 1 from resolved_result_waits
			union all select 1 from retried
			union all select 1 from released_steps
			union all select 1 from updated_released
			union all select 1 from inserted_children
			union all select 1 from updated_invoke_parents
		)`);

		const combined = ctes.reduce((acc, cte, i) => (i === 0 ? cte : this.sql`${acc}, ${cte}`));
		// The onSettled signals are sent, and linked children of a terminal failure are cancelled
		// with its error. Both read with fresh snapshots and write rows this statement may write
		// too: a signal target can be settled in the same batch (an actor going idle is woken), and
		// the cascade sees children and waits that changed while this statement waited for locks.
		// They run last: subqueries on the row count of every write run them to completion first
		// (the planner drops a count nothing reads).
		return this.sql`
			with recursive ${combined}
			select
				(
					select pgconductor._private_signal_settled(s.settled)
					from settled_signals s
					where w.writes >= 0 and s.settled is not null
				) as signalled,
				(
					select pgconductor._private_cancel_linked_children(jsonb_agg(jsonb_build_object(
						'execution_id', t.execution_id, 'reason', t.reason
					)))
					from (
						select execution_id, failure_error as reason from terminal_failures
						-- an orphan's result is discarded and it fails
						union all
						select id, 'Parent timed out before child completed' from orphaned_children
					) t
					where w.writes >= 0
					having count(*) > 0
				) as cascaded
			from (select count(*) as writes from writes) w
		`;
	}
	buildRemoveExecutions({
		queueName,
		batchSize,
		from = null,
	}: RemoveExecutionsArgs): PendingQuery<{ deleted_count: number; up_to: string | null }[]> {
		// 0 days counts too: settlement deletes those executions itself, except ones that ended
		// before the setting was turned on and orphaned children.
		// A batch takes the oldest removable rows, so the next one starts where it ended instead of
		// reading the kept history before it again
		return this.sql<{ deleted_count: number; up_to: string | null }[]>`
			with cleanup_clock as materialized (
				select pgconductor._private_current_time() as now_ts
			),
			completed_candidates as (
				select e.id, e.queue, e.completed_at as terminal_at
				from pgconductor._private_executions e
				join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
				cross join cleanup_clock c
				where e.queue = ${queueName}
					and e.completed_at is not null
					and t.remove_on_complete_days >= 0
					and e.completed_at >= coalesce(${from}::timestamptz, '-infinity')
					and e.completed_at < c.now_ts - t.remove_on_complete_days * interval '1 day'
				order by e.completed_at, e.id
				limit ${batchSize}
				for update of e skip locked
			),
			failed_candidates as (
				select e.id, e.queue, e.failed_at as terminal_at
				from pgconductor._private_executions e
				join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
				cross join cleanup_clock c
				where e.queue = ${queueName}
					and e.failed_at is not null
					and t.remove_on_fail_days >= 0
					and e.failed_at >= coalesce(${from}::timestamptz, '-infinity')
					and e.failed_at < c.now_ts - t.remove_on_fail_days * interval '1 day'
				order by e.failed_at, e.id
				limit ${batchSize}
				for update of e skip locked
			),
			batch as (
				select id, queue, terminal_at
				from (
					select id, queue, terminal_at from completed_candidates
					union all
					select id, queue, terminal_at from failed_candidates
				) candidates
				order by terminal_at, id, queue
				limit ${batchSize}
			),
			deleted as (
				delete from pgconductor._private_executions e
				using batch
				where e.id = batch.id and e.queue = batch.queue
				returning 1
			)
			select
				(select count(*)::int from deleted) as deleted_count,
				-- text, because a Date would drop the microseconds
				(select to_jsonb(max(terminal_at)) #>> '{}' from batch) as up_to
		`;
	}

	// Pending executions, including idle actors and suspended workflows, of tasks that the queue's
	// registrations left out, or never included, for graceDays. The worker's own tasks are never
	// claimed: a replica of an older version registering last marks them, but they still run. The
	// claim is settled in the same transaction, so nothing else sees its claimant.
	// The filter spells out is_available: only so does it match the index of open executions. The
	// indexes on is_available leave out run_at = 'infinity', where idle actors sleep.
	buildClaimUnregisteredExecutions({
		claimant,
		queueName,
		taskKeys,
		graceDays,
		batchSize,
	}: ClaimUnregisteredExecutionsArgs): PendingQuery<
		{ id: string; task_key: string; claim_token: string }[]
	> {
		return this.sql<{ id: string; task_key: string; claim_token: string }[]>`
			with claim_clock as materialized (
				select pgconductor._private_current_time() as now_ts
			),
			candidates as (
				select e.id, e.queue
				from pgconductor._private_executions e
				left join pgconductor._private_tasks t on t.key = e.task_key and t.queue = e.queue
				cross join claim_clock c
				where e.queue = ${queueName}
					and e.locked_at is null and e.completed_at is null and e.failed_at is null
					and e.task_key <> all(${taskKeys}::text[])
					and (t.unregistered_at < c.now_ts - ${graceDays} * interval '1 day'
						or t.key is null and e.created_at < c.now_ts - ${graceDays} * interval '1 day')
				limit ${batchSize}
				for update of e skip locked
			)
			update pgconductor._private_executions e
			set locked_by = ${claimant}::uuid, locked_at = c.now_ts, claim_token = gen_random_uuid()
			from candidates, claim_clock c
			where e.id = candidates.id and e.queue = candidates.queue
			returning e.id, e.task_key, e.claim_token
		`;
	}

	buildRegisterWorker({
		queueName,
		taskSpecs,
		cronSchedules,
		eventSubscriptions,
	}: RegisterWorkerArgs): PendingQuery<{ taken: string[] }[]> {
		const taskSpecRows = taskSpecs.map((spec) => ({
			key: spec.key,
			queue: spec.queue || null,
			max_attempts: spec.maxAttempts || null,
			remove_on_complete_days: spec.removeOnCompleteDays ?? null,
			remove_on_fail_days: spec.removeOnFailDays ?? null,
			window_start: spec.window?.[0] || null,
			window_end: spec.window?.[1] || null,
			concurrency_limit: spec.concurrency || null,
			group_concurrency_limit: spec.groupConcurrency || null,
			dead_letter_queue: spec.deadLetterQueue || null,
			dead_letter_task_key: spec.deadLetterTaskKey || null,
		}));

		const cronScheduleRows = cronSchedules.map((spec) => {
			assert.ok(spec.cron_expression, "cron_expression is required for cron schedules");

			return {
				task_key: spec.task_key,
				queue: spec.queue,
				payload: spec.payload || null,
				run_at: spec.run_at,
				dedupe_key: spec.dedupe_key,
				cron_expression: spec.cron_expression,
				priority: spec.priority || null,
				group: spec.group || null,
			};
		});

		const eventSubscriptionRows = eventSubscriptions.map((spec) => ({
			task_key: spec.task_key,
			event_key: spec.event_key,
			payload_fields: spec.payload_fields,
			required_field_count: spec.required_field_count,
			terms: spec.terms,
			unlistened: spec.unlistened,
		}));

		return this.sql<{ taken: string[] }[]>`
			select pgconductor._private_register_worker(
				p_queue_name := ${queueName}::text,
				p_task_specs := array(
					select json_populate_recordset(null::pgconductor.task_spec, ${this.sql.json(taskSpecRows)}::json)::pgconductor.task_spec
				),
				p_cron_schedules := array(
					select json_populate_recordset(null::pgconductor.execution_spec, ${this.sql.json(cronScheduleRows)}::json)::pgconductor.execution_spec
				),
				p_event_subscriptions := array(
					select json_populate_recordset(null::pgconductor.event_subscription_spec, ${this.sql.json(eventSubscriptionRows)}::json)::pgconductor.event_subscription_spec
				)
			) as taken
		`;
	}

	buildInvoke(spec: ExecutionSpec): PendingQuery<[{ id: string | null }]> {
		if (spec.throttle && spec.debounce) {
			throw new Error("Cannot use both throttle and debounce - choose one");
		}

		const dedupe = spec.throttle || spec.debounce;

		return this.sql<[{ id: string | null }]>`
			select id from pgconductor.invoke(
				p_task_key := ${spec.task_key}::text,
				p_queue := ${spec.queue}::text,
				p_payload := ${spec.payload ? this.sql.json(spec.payload) : null}::jsonb,
				p_run_at := ${spec.run_at ? spec.run_at.toISOString() : null}::timestamptz,
				p_dedupe_key := ${spec.dedupe_key || null}::text,
				p_dedupe_seconds := ${dedupe ? dedupe.seconds : null}::integer,
				p_dedupe_next_slot := ${Boolean(spec.debounce)}::boolean,
				p_cron_expression := ${spec.cron_expression || null}::text,
				p_priority := ${spec.priority || null}::integer,
				p_trace_context := ${spec.trace_context ? this.sql.json(spec.trace_context) : null}::jsonb,
				p_metadata := ${spec.metadata ? this.sql.json(spec.metadata) : null}::jsonb,
				p_group := ${spec.group || null}::text,
				p_on_settled := ${spec.on_settled ? this.sql.json(spec.on_settled) : null}::jsonb
			)
		`;
	}

	buildScheduleCronExecution({
		spec,
		scheduleName,
	}: ScheduleCronExecutionArgs): PendingQuery<{ placed: boolean }[]> {
		assert.ok(spec.run_at, "scheduleCronExecution requires run_at");
		assert.ok(spec.cron_expression, "scheduleCronExecution requires cron_expression");

		const runAt = spec.run_at as Date;
		const cronExpression = spec.cron_expression as string;
		const timestampSeconds = Math.floor(runAt.getTime() / 1000);

		return this.sql<{ placed: boolean }[]>`
			select pgconductor._private_schedule(
				p_task_key := ${spec.task_key}::text,
				p_queue := ${spec.queue}::text,
				p_schedule_name := ${scheduleName}::text,
				p_dedupe_key := ${`dynamic::${scheduleName}::${timestampSeconds}`}::text,
				p_run_at := ${runAt.toISOString()}::timestamptz,
				p_cron_expression := ${cronExpression}::text,
				p_payload := ${spec.payload ? this.sql.json(spec.payload) : null}::jsonb,
				p_metadata := ${spec.metadata ? this.sql.json(spec.metadata) : null}::jsonb,
				p_priority := ${spec.priority || 0}::integer,
				p_group := ${spec.group || null}::text
			) as placed
		`;
	}

	buildUnscheduleCronExecution({
		taskKey,
		queue,
		scheduleName,
	}: UnscheduleCronExecutionArgs): PendingQuery<Row[]> {
		return this.sql`
			select pgconductor._private_unschedule(
				p_task_key := ${taskKey}::text,
				p_queue := ${queue}::text,
				p_schedule_name := ${scheduleName}::text
			)
		`;
	}

	buildScheduleNextCronExecution({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		runAt,
		dedupeKey,
	}: ScheduleNextCronExecutionArgs): PendingQuery<Row[]> {
		return this.sql`
			select pgconductor._private_schedule_next_occurrence(
				p_execution_id := ${executionId}::uuid,
				p_queue := ${queue}::text,
				p_orchestrator_id := ${orchestratorId}::uuid,
				p_claim_token := ${claimToken}::uuid,
				p_run_at := ${runAt.toISOString()}::timestamptz,
				p_dedupe_key := ${dedupeKey}::text
			)
		`;
	}

	buildInvokeBatch(specs: ExecutionSpec[]): PendingQuery<{ id: string | null }[]> {
		const specsArray = specs.map((spec) => {
			if (spec.throttle && spec.debounce) {
				throw new Error("Cannot use both throttle and debounce - choose one");
			}

			if (spec.debounce) {
				throw new Error("Batch invoke only supports throttle, not debounce");
			}

			return {
				task_key: spec.task_key,
				queue: spec.queue,
				payload: spec.payload || null,
				run_at: spec.run_at,
				dedupe_key: spec.dedupe_key || null,
				dedupe_seconds: spec.throttle ? spec.throttle.seconds : null,
				dedupe_next_slot: false,
				cron_expression: spec.cron_expression || null,
				trace_context: spec.trace_context,
				metadata: spec.metadata,
				priority: spec.priority,
				group: spec.group || null,
				on_settled: spec.on_settled || null,
			};
		});

		return this.sql<{ id: string | null }[]>`
			select id from pgconductor.invoke_batch(
				array(
					select jsonb_populate_recordset(null::pgconductor.execution_spec, ${this.sql.json(JSON.parse(JSON.stringify(specsArray)))}::jsonb)
				)
			)
		`;
	}

	buildGetExecution(args: GetExecutionArgs): PendingQuery<ExecutionInfo[]> {
		return this.sql<ExecutionInfo[]>`
			select id, task_key as "taskKey", queue,
				${this.executionStatus()},
				${this.waitingStepKey()},
				key, payload, state, metadata, ${this.listensOf(this.sql`execution.id`)} as listens, result,
				last_error as error, attempts, created_at as "createdAt",
				completed_at as "completedAt", failed_at as "failedAt"
			from pgconductor._private_executions execution
			where ${this.executionLookup(args)}
		`;
	}

	/**
	 * What `conductor.waitForResult()` polls, without the payload, state and metadata, which can be
	 * large. A retrying execution keeps the error of its last attempt, which is not its result.
	 */
	buildGetExecutionResult(args: GetExecutionArgs): PendingQuery<ExecutionResultInfo[]> {
		return this.sql<ExecutionResultInfo[]>`
			select task_key as "taskKey", queue, ${this.executionStatus()}, result,
				case when failed_at is not null then last_error end as error
			from pgconductor._private_executions
			where ${this.executionLookup(args)}
		`;
	}

	private executionStatus() {
		return this.sql`case
			when completed_at is not null then 'completed'
			when failed_at is not null and cancelled then 'cancelled'
			when failed_at is not null then 'failed'
			when locked_by is not null then 'running'
			else 'pending'
		end as status`;
	}

	/**
	 * The step key of the wait an execution is suspended at (`waiting_step_key`), `pgconductor.idle`
	 * for an idle actor. A claimed or ended execution waits at nothing.
	 */
	private waitingStepKey() {
		return this.sql`case when locked_by is null and completed_at is null and failed_at is null
			then waiting_step_key end as "waitingStepKey"`;
	}

	/**
	 * The predicates repeat those of the partial unique indexes on (task_key, key, queue) and
	 * (task_key, dedupe_key, queue), so a lookup by either key reads one of them.
	 */
	private executionLookup(args: GetExecutionArgs) {
		if ("executionId" in args) {
			const { task } = args;
			return this.sql`id = ${args.executionId}::uuid
				${task ? this.sql`and task_key = ${task.key}::text and queue = ${task.queue}::text` : this.sql``}`;
		}
		const task = this.sql`task_key = ${args.task.key}::text and queue = ${args.task.queue}::text`;
		if ("key" in args) {
			return this.sql`${task} and key = ${args.key}::text
				and completed_at is null and failed_at is null and cancelled = false`;
		}
		return this.sql`${task} and dedupe_key = ${args.dedupeKey}::text and singleton_on is null`;
	}

	buildListExecutions({
		task,
		where,
		metadata,
		open,
		order,
		limit,
		offset,
	}: ListExecutionsArgs): PendingQuery<ExecutionInfo[]> {
		const direction = order === "desc" ? this.sql`desc` : this.sql`asc`;
		// Listens are read for the page only, not for the rows the offset skips. Materialized, so the
		// page is planned on its own, as a statement with a limit, and keeps its index scan.
		return this.sql<ExecutionInfo[]>`
			with page as materialized (
				select id, task_key as "taskKey", queue,
					${this.executionStatus()},
					${this.waitingStepKey()},
					key, payload, state, metadata, result, last_error as error, attempts,
					created_at as "createdAt", completed_at as "completedAt", failed_at as "failedAt"
				from pgconductor._private_executions
				where task_key = ${task.key}::text and queue = ${task.queue}::text
					${open ? this.sql`and completed_at is null and failed_at is null` : this.sql``}
					${where ? this.sql`and payload @> ${this.sql.json(where as JsonValue)}::jsonb` : this.sql``}
					${metadata ? this.sql`and metadata @> ${this.sql.json(metadata as JsonValue)}::jsonb` : this.sql``}
				order by created_at ${direction}, id ${direction}
				limit ${limit}::int offset ${offset}::int
			)
			select page.*, ${this.listensOf(this.sql`page.id`)} as listens
			from page
			order by page."createdAt" ${direction}, page.id ${direction}
		`;
	}

	buildGetEvent(eventId: string): PendingQuery<EventInfo[]> {
		// literals, not parameters: they select the partition and the partial event indexes
		return this.sql<EventInfo[]>`
			select id, payload->>'eventKey' as name, payload->'payload' as payload, created_at as "createdAt"
			from pgconductor._private_executions
			where queue = 'pgconductor.internal' and task_key = 'pgconductor.event-dispatch'
				and id = ${eventId}::uuid
		`;
	}

	buildListEvents(args: ListEventsArgs): PendingQuery<EventInfo[]> {
		const direction = args.order === "desc" ? this.sql`desc` : this.sql`asc`;
		return this.sql<EventInfo[]>`
			select id, payload->>'eventKey' as name, payload->'payload' as payload, created_at as "createdAt"
			from pgconductor._private_executions
			where ${this.eventFilter(args)}
			order by created_at ${direction}, id ${direction}
			limit ${args.limit}::int offset ${args.offset}::int
		`;
	}

	buildCountEvents(args: EventFilterArgs): PendingQuery<[{ count: number }]> {
		return this.sql<[{ count: number }]>`
			select count(*)::int as count from pgconductor._private_executions
			where ${this.eventFilter(args)}
		`;
	}

	/** Cursors compare (created_at, id), the order events are listed in. */
	private eventFilter({ eventKey, where, after, before, since }: EventFilterArgs) {
		const cursor = (id: string) => this.sql`(
			select created_at, id from pgconductor._private_executions
			where queue = 'pgconductor.internal' and task_key = 'pgconductor.event-dispatch'
				and id = ${id}::uuid
		)`;
		return this.sql`queue = 'pgconductor.internal' and task_key = 'pgconductor.event-dispatch'
			and payload->>'eventKey' = ${eventKey}::text
			${where ? this.sql`and payload->'payload' @> ${this.sql.json(where as JsonValue)}::jsonb` : this.sql``}
			${after ? this.sql`and (created_at, id) > ${cursor(after)}` : this.sql``}
			${before ? this.sql`and (created_at, id) < ${cursor(before)}` : this.sql``}
			${since ? this.sql`and created_at > ${since}::timestamptz` : this.sql``}`;
	}

	buildLoadStep({
		executionId,
		queue,
		key,
	}: LoadStepArgs): PendingQuery<[{ result: Payload | null }]> {
		return this.sql<[{ result: Payload | null }]>`
			select result from pgconductor._private_steps
			where execution_id = ${executionId}::uuid and queue = ${queue}::text and key = ${key}::text
		`;
	}

	/**
	 * Keys and stored sizes of the steps saved after `after`, in the order they were saved; null when
	 * the execution has more than `maxScanned` steps. It reads all of the execution's steps through
	 * their primary key, but no results.
	 */
	buildListSteps({
		executionId,
		queue,
		after,
		limit,
		maxScanned,
	}: ListStepsArgs): PendingQuery<[{ steps: SavedStep[] | null }]> {
		return this.sql<[{ steps: SavedStep[] | null }]>`
			with history as materialized (
				select count(*) as steps from (
					select 1 from pgconductor._private_steps
					where execution_id = ${executionId}::uuid
					limit ${maxScanned}::int + 1
				) s
			), listed as (
				select s.key, s.created_at,
					coalesce(pg_column_size(s.result), 0) as bytes,
					pg_column_compression(s.result) is not null as compressed
				from pgconductor._private_steps s
				where (select h.steps from history h) <= ${maxScanned}::int
					and s.execution_id = ${executionId}::uuid and s.queue = ${queue}::text
					and s.created_at > (
						select a.created_at from pgconductor._private_steps a
						where a.execution_id = ${executionId}::uuid and a.key = ${after}::text
					)
				order by s.created_at, s.key
				limit ${limit}::int
			)
			select case when (select h.steps from history h) <= ${maxScanned}::int then coalesce((
				select jsonb_agg(
					jsonb_build_object('key', l.key, 'bytes', l.bytes, 'compressed', l.compressed)
					order by l.created_at, l.key
				)
				from listed l
			), '[]'::jsonb) end as steps
		`;
	}

	/**
	 * Several steps in the order of `keys`, each looked up by its primary key. The first one is
	 * always returned; the others while the json text of them fits in `maxBytes`. The stored size
	 * stands for it unless the result is compressed: that can hide any size, so it is measured.
	 */
	buildLoadSteps({
		executionId,
		queue,
		keys,
		maxBytes,
		maxResultBytes,
	}: LoadStepsArgs): PendingQuery<LoadedStep[]> {
		return this.sql<LoadedStep[]>`
			with steps as materialized (
				select w.n, w.key, s.result,
					case
						when w.n = 1 then 0
						when pg_column_compression(s.result) is null
							then coalesce(pg_column_size(s.result), 0)
						else octet_length(s.result::text)
					end as bytes
				from unnest(${this.sql.array(keys, 1009)}::text[]) with ordinality w(key, n)
				-- The limit keeps the planner from joining all steps of the execution
				cross join lateral (
					select s.result from pgconductor._private_steps s
					where s.execution_id = ${executionId}::uuid and s.queue = ${queue}::text
						and s.key = w.key
					limit 1
				) s
			), sized as (
				select s.*, s.bytes <= ${maxResultBytes}::int and ${maxBytes}::int >= sum(
					case when s.bytes <= ${maxResultBytes}::int then s.bytes else 0 end
				) over (order by s.n) as included
				from steps s
			)
			select key, case when included then result end as result, bytes, included
			from sized
			order by n
		`;
	}

	buildCountSteps({ executionIds, key }: CountStepsArgs): PendingQuery<[{ count: number }]> {
		return this.sql<[{ count: number }]>`
			select count(*)::int as count from pgconductor._private_steps
			where execution_id = any(${this.sql.array(executionIds, 2951)}::uuid[]) and key = ${key}::text
		`;
	}

	/**
	 * How many steps an execution saved, and the keys of the last `limit` in the order they were
	 * saved. It reads all of the execution's steps through their primary key, so it costs what the
	 * execution saved, which is why execution reads leave steps out.
	 */
	buildGetSteps({ executionId, limit }: GetStepsArgs): PendingQuery<[StepsInfo]> {
		return this.sql<[StepsInfo]>`
			with steps as materialized (
				select s.key, s.created_at
				from pgconductor._private_steps s
				where s.execution_id = ${executionId}::uuid
			)
			select
				(select count(*)::int from steps) as count,
				coalesce((
					select array_agg(r.key order by r.created_at, r.key)
					from (
						select key, created_at from steps order by created_at desc, key desc
						limit ${limit}::int
					) r
				), '{}') as recent
		`;
	}

	buildSaveStep({
		executionId,
		queue,
		key,
		result,
		orchestratorId,
		claimToken,
	}: SaveStepArgs): PendingQuery<[{ claimed: boolean; existing: Payload | null }]> {
		return this.sql<[{ claimed: boolean; existing: Payload | null }]>`
			with claimed_execution as materialized (
				select e.id, e.queue
				from pgconductor._private_executions e
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
				for update
			),
			input as (select ${this.sql.json(result)}::jsonb as result),
			-- A step of the same name that saved first wins, so this call returns what replays return.
			-- The no-op update returns the stored row.
			saved as (
				insert into pgconductor._private_steps as s (execution_id, queue, key, result)
				select e.id, e.queue, ${key}::text, (select result from input)
				from claimed_execution e
				on conflict (execution_id, key) do update set result = s.result
				returning s.result
			)
			select
				exists (select 1 from claimed_execution) as claimed,
				(select s.result from saved s where s.result is distinct from (select result from input)) as existing
		`;
	}

	buildSetState({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		state,
	}: SetStateArgs): PendingQuery<[{ claimed: boolean }]> {
		return this.sql<[{ claimed: boolean }]>`
			with updated as (
				update pgconductor._private_executions e
				set state = ${state ? this.sql.json(state) : null}::jsonb
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
				returning e.id
			)
			select exists (select 1 from updated) as claimed
		`;
	}

	buildStartExecution({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		key,
		spec,
		cancelWithParent,
	}: StartExecutionArgs): PendingQuery<StartedExecution[]> {
		// The new id is drawn first: an existing execution holding the dedupe key returns its own
		return this.sql<StartedExecution[]>`
			with new_execution as materialized (
				select pgconductor._private_portable_uuidv7() as id
			), claimed_execution as materialized (
				select e.id, e.queue
				from pgconductor._private_executions e
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
				for update
			), stored_step as (
				select (s.result->>'id')::uuid as id, (s.result->>'started')::boolean as started
				from pgconductor._private_steps s, claimed_execution c
				where s.execution_id = c.id and s.key = ${key}::text
			), started_execution as (
				insert into pgconductor._private_executions as e (
					id, task_key, queue, payload, trace_context, metadata, run_at, dedupe_key, priority, "group",
					parent_execution_id, cancel_with_parent, on_settled
				)
				select
					(select id from new_execution),
					${spec.task_key}::text,
					${spec.queue}::text,
					${spec.payload ? this.sql.json(spec.payload) : null}::jsonb,
					${spec.trace_context ? this.sql.json(spec.trace_context) : null}::jsonb,
					${spec.metadata ? this.sql.json(spec.metadata) : null}::jsonb,
					coalesce(${spec.run_at ? spec.run_at.toISOString() : null}::timestamptz, pgconductor._private_current_time()),
					${spec.dedupe_key}::text,
					${spec.priority || 0}::integer,
					${spec.group || null}::text,
					case when ${cancelWithParent}::boolean then claimed_execution.id end,
					${cancelWithParent}::boolean,
					${spec.on_settled ? this.sql.json(spec.on_settled) : null}::jsonb
				from claimed_execution
				where not exists (select from stored_step)
				on conflict (task_key, dedupe_key, queue) where singleton_on is null
				do update set dedupe_key = excluded.dedupe_key
				returning e.id, e.id = (select id from new_execution) as started
			), saved_step as (
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				select c.id, c.queue, ${key}::text, jsonb_build_object('id', s.id, 'started', s.started)
				from claimed_execution c, started_execution s
				on conflict (execution_id, key) do nothing
			)
			select id, started from stored_step
			union all
			select id, started from started_execution
		`;
	}

	buildRegisterEventWait({
		executionId,
		queue,
		taskKey,
		eventKey,
		stepKey,
		requiredFieldCount,
		terms,
		timeoutMs,
		orchestratorId,
		suspend,
		claimToken,
	}: RegisterEventWaitArgs): PendingQuery<{ result: EventWaitResult | null }[]> {
		return this.sql<{ result: EventWaitResult | null }[]>`
			select pgconductor._private_register_event_wait(
				${executionId}::uuid,
				${queue}::text,
				${taskKey}::text,
				${orchestratorId}::uuid,
				${claimToken}::uuid,
				${eventKey}::text,
				${stepKey}::text,
				${requiredFieldCount}::smallint,
				${this.sql.json(terms)}::jsonb,
				${timeoutMs}::bigint,
				${suspend}::boolean
			) as result
		`;
	}

	buildRegisterEventRace({
		executionId,
		queue,
		taskKey,
		stepKey,
		branches,
		timeoutMs,
		orchestratorId,
		claimToken,
		deliveringSignalId,
	}: RegisterEventRaceArgs): PendingQuery<{ result: EventRaceResult | null }[]> {
		return this.sql<{ result: EventRaceResult | null }[]>`
			select pgconductor._private_register_event_race(
				${executionId}::uuid,
				${queue}::text,
				${taskKey}::text,
				${orchestratorId}::uuid,
				${claimToken}::uuid,
				${stepKey}::text,
				${this.sql.json(branches)}::jsonb,
				${timeoutMs}::bigint,
				${deliveringSignalId}::text
			) as result
		`;
	}

	buildClearWaitingState({
		executionId,
		queue,
		orchestratorId,
		claimToken,
	}: ClearWaitingStateArgs): PendingQuery<RowList<Row[]>> {
		return this.sql<RowList<Row[]>>`
			-- The child is cancelled like any other: cancel_execution locks it before this parent
			with timed_out as materialized (
				select e.waiting_on_execution_id as child_id, e.waiting_step_key
				from pgconductor._private_executions e
				where e.id = ${executionId}::uuid
					and e.queue = ${queue}::text
					and e.locked_by = ${orchestratorId}::uuid
					and e.claim_token = ${claimToken}::uuid
					and e.waiting_on_execution_id is not null
			), cancelled_child as materialized (
				select pgconductor.cancel_execution(child_id, 'Cancelled: parent timed out')
				from timed_out
			), stored_timeout as (
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				select ${executionId}::uuid, ${queue}::text, waiting_step_key,
					jsonb_build_object('status', 'timed_out')
				from timed_out
				on conflict (execution_id, key) do nothing
			)
			update pgconductor._private_executions e
			set waiting_on_execution_id = null, waiting_step_key = null
			from (select count(*) from cancelled_child) c
			where e.id = ${executionId}::uuid
				and e.queue = ${queue}::text
				and e.locked_by = ${orchestratorId}::uuid
				and e.claim_token = ${claimToken}::uuid
			returning e.id
		`;
	}

	buildCountActiveOrchestratorsBelow({
		version,
	}: CountActiveOrchestratorsBelowArgs): PendingQuery<{ count: number }[]> {
		return this.sql<{ count: number }[]>`
			select count(*) as count
			from pgconductor._private_orchestrators
			where migration_number < ${version}::integer
		`;
	}

	buildDispatchCustomEvents({
		eventIds,
		orchestratorId,
	}: DispatchCustomEventsArgs): PendingQuery<DispatchedEvent[]> {
		return this.sql<DispatchedEvent[]>`
			with sources as materialized (
				select
					source.id as event_id,
					source.payload ->> 'eventKey' as event_key,
					source.payload -> 'payload' as event_payload,
					source.created_at,
					source.trace_context,
					source.metadata
				from pgconductor._private_executions source
				where source.id = any(${this.sql.array(eventIds, 2951)}::uuid[])
					and source.queue = 'pgconductor.internal'
					and source.task_key = 'pgconductor.event-dispatch'
					and source.locked_by = ${orchestratorId}::uuid
					and source.completed_at is null
					and source.failed_at is null
					and not source.cancelled
				order by source.id
				for update of source
			), ${this.matchSubscriptions()}, listens as materialized (
				-- delivered by a second statement, which locks the listening executions, so this
				-- one locks no executions but the waits'. One delivery per execution, with the names
				-- of the listens the event matched
				select matched.event_id, subscription.execution_id, subscription.queue,
					array_agg(
						substr(subscription.step_key, length('pgconductor.listen:') + 1)
						order by subscription.created_at, subscription.id
					) as names
				from matched_subscriptions matched
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.id = matched.subscription_id
					and subscription.kind = 'execution_listen'
				join sources source on source.event_id = matched.event_id
				join pgconductor._private_executions execution
					on execution.id = subscription.execution_id
					and execution.queue = subscription.queue
				where source.created_at > subscription.created_at
					and execution.completed_at is null
					and execution.failed_at is null
					and not execution.cancelled
				group by matched.event_id, subscription.execution_id, subscription.queue
			), candidates as materialized (
				select matched.event_id, subscription.id as subscription_id,
					subscription.task_key, subscription.queue,
					jsonb_build_object(
						'event', source.event_key,
						'payload', case
							when subscription.payload_fields is null then source.event_payload
							else coalesce((
								select jsonb_object_agg(field_name, source.event_payload -> field_name)
								from unnest(subscription.payload_fields) field_name
								where source.event_payload ? field_name
							), '{}'::jsonb)
						end
					) as payload,
					-- an unlistened trigger fires only for events no execution listens for. When
					-- listens matched, the second statement fires it if all their executions ended
					subscription.unlistened
						and exists (select 1 from listens l where l.event_id = matched.event_id)
						as deferred
				from matched_subscriptions matched
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.id = matched.subscription_id
					and subscription.kind = 'task_trigger'
				join pgconductor._private_tasks task
					on task.key = subscription.task_key and task.queue = subscription.queue
				join sources source on source.event_id = matched.event_id
				-- nor for an event an earlier attempt delivered to a listener
				where not (
					subscription.unlistened
					and exists (
						select 1 from pgconductor._private_steps step
						where step.execution_id = matched.event_id
							and step.key = 'pgconductor.listened'
					)
				)
			), inserted_destinations as (
				insert into pgconductor._private_executions (
					id, task_key, queue, payload, parent_execution_id, subscription_id, trace_context,
					metadata
				)
				select
					pgconductor._private_portable_uuidv7(),
					candidate.task_key,
					candidate.queue,
					candidate.payload,
					candidate.event_id,
					candidate.subscription_id,
					source.trace_context,
					source.metadata
				from candidates candidate
				join sources source on source.event_id = candidate.event_id
				where not candidate.deferred
				order by candidate.event_id, candidate.subscription_id
				on conflict (parent_execution_id, subscription_id, queue)
				where subscription_id is not null
				do nothing
			), selected_waits as materialized (
				select distinct on (subscription.id)
					matched.event_id,
					subscription.id as subscription_id,
					subscription.execution_id,
					subscription.queue,
					subscription.step_key
				from matched_subscriptions matched
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.id = matched.subscription_id
					and subscription.kind = 'execution_wait'
				join sources source on source.event_id = matched.event_id
				where source.created_at > subscription.created_at
					and (
						subscription.expires_at is null
						or source.created_at <= subscription.expires_at
					)
				order by subscription.id, source.created_at, source.event_id
			), locked_wait_executions as materialized (
				-- A claimed or retrying subscriber keeps the result for its next wait.
				-- Only an execution suspended at an event wait is woken; it may be waiting
				-- on another of its subscriptions and suspend again. The flag is read
				-- from the locked row because the statement snapshot may be older.
				-- One row per wait: the planner expects one row here, so a later join back to
				-- this CTE would be a nested loop over the square of an event's waits
				select execution.id, execution.queue, wait.step_key, wait.event_id,
					execution.locked_by is null
						and execution.waiting_on_execution_id is null
						and execution.waiting_step_key is not null as suspended
				from pgconductor._private_executions execution
				join selected_waits wait
					on wait.execution_id = execution.id and wait.queue = execution.queue
				where execution.completed_at is null
					and execution.failed_at is null
					and not execution.cancelled
				order by execution.id
				for update of execution
			), inserted_wait_steps as (
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				select wait.id, wait.queue, wait.step_key,
					jsonb_build_object(
						'status', 'resolved',
						'event', jsonb_build_object(
							'name', source.event_key,
							'payload', source.event_payload
						)
					)
				from locked_wait_executions wait
				join sources source on source.event_id = wait.event_id
				on conflict (execution_id, key) do nothing
				returning execution_id, queue, key
			), deleted_waits as (
				delete from pgconductor._private_custom_event_subscriptions subscription
				using inserted_wait_steps step
				where subscription.kind = 'execution_wait'
					and subscription.execution_id = step.execution_id
					and subscription.queue = step.queue
					and subscription.step_key = step.key
				returning subscription.execution_id, subscription.queue
			), woken_waits as (
				update pgconductor._private_executions execution
				set run_at = pgconductor._private_current_time(),
					waiting_on_execution_id = null,
					waiting_step_key = null
				from deleted_waits wait
				where execution.id = wait.execution_id and execution.queue = wait.queue
					-- "is true" keeps this a hashed subplan instead of a join (see above)
					and ((wait.execution_id, wait.queue) in (
						select locked.id, locked.queue
						from locked_wait_executions locked
						where locked.suspended
					)) is true
				returning execution.id
			)
			select source.event_id, coalesce((
				select jsonb_agg(jsonb_build_object(
					'execution_id', l.execution_id,
					'queue', l.queue,
					'event_id', source.event_id,
					'listens', l.names
				) order by l.execution_id)
				from listens l
				where l.event_id = source.event_id
			), '[]'::jsonb) as listens, coalesce((
				select jsonb_agg(jsonb_build_object(
					'event_id', candidate.event_id,
					'subscription_id', candidate.subscription_id,
					'task_key', candidate.task_key,
					'queue', candidate.queue,
					'payload', candidate.payload,
					'trace_context', source.trace_context,
					'metadata', source.metadata
				) order by candidate.subscription_id)
				from candidates candidate
				where candidate.event_id = source.event_id and candidate.deferred
			), '[]'::jsonb) as unlistened
			from sources source
			order by source.event_id
		`;
	}

	/**
	 * The CTEs that match the events of a `sources` CTE (`event_id`, `event_key`, `event_payload`)
	 * to subscriptions through their typed filter terms, ending in `matched_subscriptions`
	 * (`event_id`, `subscription_id`) of every kind. Dispatch and `listListeners` share them, so
	 * a listener they find is one dispatch delivers to.
	 *
	 * The fields of an event are ordered by how many filters share their value (`position`, 1 for
	 * the most shared, such as a tenant). A filter whose n fields all match exactly has one at
	 * position n or later, so the field at position p looks up only filters with up to p fields, and
	 * the other fields of the filters found are checked by primary key. This holds for any order,
	 * and filters matching by another operator are found by that.
	 */
	private matchSubscriptions(): PendingQuery<Row[]> {
		return this.sql`event_values as materialized (
				select source.event_id, source.event_key, field.key as field_name,
					field.value, jsonb_typeof(field.value) as scalar_type,
					row_number() over (
						partition by source.event_id
						order by jsonb_typeof(field.value) in ('boolean', 'null') desc, shared.filters desc
					) as position
				from sources source
				cross join lateral jsonb_each(source.event_payload) field
				-- how many filters share the value, up to 100. Only the order depends on it
				cross join lateral (
					select count(*) as filters from (
						(select 1 from pgconductor._private_event_filter_terms term
						where jsonb_typeof(field.value) = 'string'
							and term.operator = 'exact'
							and term.scalar_type = 'string'
							and term.event_key collate "C" = source.event_key collate "C"
							and term.field_name collate "C" = field.key collate "C"
							and term.text_value collate "C" = (field.value #>> '{}') collate "C"
						order by term.field_count limit 100)
						union all
						(select 1 from pgconductor._private_event_filter_terms term
						where jsonb_typeof(field.value) = 'number'
							and term.operator = 'exact'
							and term.scalar_type = 'number'
							and term.event_key = source.event_key
							and term.field_name = field.key
							and term.number_value = case when jsonb_typeof(field.value) = 'number'
								then (field.value #>> '{}')::numeric end
						order by term.field_count limit 100)
					) term
				) shared
			), event_prefixes as materialized (
				select
					event_value.event_id,
					event_value.event_key,
					event_value.field_name,
					prefix_length,
					left(event_value.value #>> '{}', prefix_length) as prefix_value
				from event_values event_value
				-- every length from the field's shortest prefix term to its longest one or the value's
				-- length, from two index probes, rather than the distinct lengths of all its terms. Terms
				-- are at most 64 characters long, so that is at most 64 lengths
				cross join lateral (
					select min(candidate.prefix_length) as shortest, max(candidate.prefix_length) as longest
					from pgconductor._private_event_filter_terms candidate
					where candidate.operator = 'prefix'
						and candidate.event_key collate "C" = event_value.event_key collate "C"
						and candidate.field_name collate "C" = event_value.field_name collate "C"
				) term
				cross join generate_series(
					term.shortest, least(term.longest, length(event_value.value #>> '{}'))
				) prefix_length
				where event_value.scalar_type = 'string'
			), found_fields as (
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.operator = 'exact'
					and term.field_count <= event_value.position
					and term.scalar_type = 'string'
					and event_value.scalar_type = 'string'
					and term.event_key collate "C" = event_value.event_key collate "C"
					and term.field_name collate "C" = event_value.field_name collate "C"
					and term.text_value collate "C" = (event_value.value #>> '{}') collate "C"
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.operator = 'exact'
					and term.field_count <= event_value.position
					and term.scalar_type = 'number'
					and event_value.scalar_type = 'number'
					and term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
					and term.number_value = case when event_value.scalar_type = 'number'
						then (event_value.value #>> '{}')::numeric end
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.operator = 'exact'
					and term.field_count <= event_value.position
					and term.scalar_type = 'boolean'
					and event_value.scalar_type = 'boolean'
					and term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
					and term.boolean_value = case when event_value.scalar_type = 'boolean'
						then (event_value.value #>> '{}')::boolean end
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.operator = 'exact'
					and term.field_count <= event_value.position
					and term.scalar_type = 'null'
					and event_value.scalar_type = 'null'
					and term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
				union all
				select event_prefix.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_prefixes event_prefix
				join pgconductor._private_event_filter_terms term
					on term.operator = 'prefix'
					and term.event_key collate "C" = event_prefix.event_key collate "C"
					and term.field_name collate "C" = event_prefix.field_name collate "C"
					and term.prefix_length = event_prefix.prefix_length
					and term.text_value collate "C" = event_prefix.prefix_value collate "C"
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.operator = 'numeric_range'
					and event_value.scalar_type = 'number'
					and term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
					and term.number_range @> case when event_value.scalar_type = 'number'
						then (event_value.value #>> '{}')::numeric end
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
					and term.operator = 'exists'
					and term.boolean_value
				union all
				select source.event_id, term.subscription_id, term.field_name,
					term.field_count
				from sources source
				join pgconductor._private_event_filter_terms term
					on term.event_key = source.event_key
					and term.operator = 'exists'
					and not term.boolean_value
				where not source.event_payload ? term.field_name
				union all
				select event_value.event_id, term.subscription_id, term.field_name,
					term.field_count
				from event_values event_value
				join pgconductor._private_event_filter_terms term
					on term.event_key = event_value.event_key
					and term.field_name = event_value.field_name
					and term.operator = 'anything_but'
				where event_value.scalar_type in ('string', 'number', 'boolean', 'null')
					and case term.scalar_type
					when 'string' then event_value.scalar_type <> 'string'
						or term.text_value collate "C" <> (event_value.value #>> '{}') collate "C"
					when 'number' then event_value.scalar_type <> 'number'
						or term.number_value <> case when event_value.scalar_type = 'number'
							then (event_value.value #>> '{}')::numeric end
					when 'boolean' then event_value.scalar_type <> 'boolean'
						or term.boolean_value <> case when event_value.scalar_type = 'boolean'
							then (event_value.value #>> '{}')::boolean end
					when 'null' then event_value.scalar_type <> 'null'
					else false
				end
			), raw_matched_fields as (
				select found.event_id, found.subscription_id, found.field_name
				from found_fields found
				union all
				-- the exact fields the filters found were not looked up by
				select found.event_id, term.subscription_id, term.field_name
				from (
					select distinct event_id, subscription_id from found_fields where field_count > 1
				) found
				-- "offset 0" keeps this a lookup by primary key per filter
				cross join lateral (
					select terms.*
					from pgconductor._private_event_filter_terms terms
					where terms.subscription_id = found.subscription_id
						and terms.operator = 'exact'
					offset 0
				) term
				join event_values event_value
					on event_value.event_id = found.event_id
					and event_value.field_name = term.field_name
					and event_value.position < term.field_count
				where event_value.value = case term.scalar_type
					when 'string' then to_jsonb(term.text_value)
					when 'number' then to_jsonb(term.number_value)
					when 'boolean' then to_jsonb(term.boolean_value)
					else 'null'::jsonb
				end
			), matched_subscriptions as materialized (
				select matched.event_id, matched.subscription_id
				from raw_matched_fields matched
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.id = matched.subscription_id
				group by matched.event_id, matched.subscription_id,
					subscription.required_field_count
				having count(distinct matched.field_name) = subscription.required_field_count
				union all
				select source.event_id, subscription.id
				from sources source
				join pgconductor._private_custom_event_subscriptions subscription
					on subscription.event_key = source.event_key
					and subscription.required_field_count = 0
			)`;
	}

	buildListListeners({
		event,
		payload,
		task,
		limit,
	}: ListListenersArgs): PendingQuery<ListenerInfo[]> {
		return this.sql<ListenerInfo[]>`
			with sources as materialized (
				select '00000000-0000-0000-0000-000000000000'::uuid as event_id,
					${event}::text as event_key, ${this.sql.json(payload)}::jsonb as event_payload
			), ${this.matchSubscriptions()}
			select e.id, e.task_key as "taskKey", e.queue,
				case when e.locked_by is not null then 'running' else 'pending' end as status,
				e.key, e.payload, e.state, e.metadata, ${this.listensOf(this.sql`e.id`)} as listens,
				e.result, e.last_error as error, e.attempts,
				case when e.locked_by is null then e.waiting_step_key end as "waitingStepKey",
				e.created_at as "createdAt", e.completed_at as "completedAt", e.failed_at as "failedAt",
				array_agg(
					substr(subscription.step_key, length('pgconductor.listen:') + 1)
					order by subscription.created_at, subscription.id
				) as matched
			from matched_subscriptions matched
			join pgconductor._private_custom_event_subscriptions subscription
				on subscription.id = matched.subscription_id
				and subscription.kind = 'execution_listen'
			join pgconductor._private_executions e
				on e.id = subscription.execution_id and e.queue = subscription.queue
			where e.completed_at is null
				and e.failed_at is null
				and not e.cancelled
				${task ? this.sql`and e.task_key = ${task.key}::text and e.queue = ${task.queue}::text` : this.sql``}
			group by e.id, e.queue
			order by e.created_at, e.id
			limit ${limit}::int
		`;
	}

	/**
	 * The names of an execution's listens in the order they were created, as a `text[]`. Looks
	 * them up by the subscriptions' `(execution_id, step_key)` index.
	 */
	private listensOf(executionId: PendingQuery<Row[]>) {
		return this.sql`array(
			select substr(subscription.step_key, length('pgconductor.listen:') + 1)
			from pgconductor._private_custom_event_subscriptions subscription
			where subscription.execution_id = ${executionId}
				and subscription.kind = 'execution_listen'
			order by subscription.created_at, subscription.id
		)`;
	}

	/**
	 * Adds each event's key, payload and trace to its deliveries in SQL, so the payload does not
	 * travel to the worker and back once per listening execution.
	 */
	buildDeliverListens(
		deliveries: ListenDelivery[],
		unlistened: UnlistenedDelivery[],
	): PendingQuery<[]> {
		return this.sql<[]>`
			select pgconductor._private_deliver_listens((
				select coalesce(jsonb_agg(d.value || jsonb_build_object(
					'event_key', e.payload ->> 'eventKey',
					'payload', e.payload -> 'payload',
					'trace_context', e.trace_context
				)), '[]'::jsonb)
				from jsonb_array_elements(${this.sql.json(deliveries)}::jsonb) d
				-- a left join, so that a delivery whose event row is gone fails on the signal's
				-- not-null name. An inner join would drop it, which reads as "every listener
				-- ended": the unlistened triggers would fire, or the event would be lost silently
				left join pgconductor._private_executions e
					on e.id = (d.value ->> 'event_id')::uuid
					and e.queue = 'pgconductor.internal'
			), ${this.sql.json(unlistened)}::jsonb)
		`;
	}

	buildSetListens({
		executionId,
		queue,
		orchestratorId,
		claimToken,
		listens,
		unlisten,
	}: SetListensArgs): PendingQuery<[{ listens: string[] | null }]> {
		return this.sql<[{ listens: string[] | null }]>`
			select pgconductor._private_set_listens(
				${executionId}::uuid,
				${queue}::text,
				${orchestratorId}::uuid,
				${claimToken}::uuid,
				${this.sql.json(listens)}::jsonb,
				${this.sql.array(unlisten, 1009)}::text[]
			) as listens
		`;
	}

	buildEmitEvent({
		id,
		eventKey,
		payload,
		traceContext,
		metadata,
		dedupeKey,
	}: EmitEventArgs & { id: string }): PendingQuery<{ id: string }[]> {
		return this.sql<{ id: string }[]>`
			select pgconductor.emit_event(
				${eventKey}::text,
				${this.sql.json(payload || {})}::jsonb,
				${traceContext ? this.sql.json(traceContext) : null}::jsonb,
				${metadata ? this.sql.json(metadata) : null}::jsonb,
				${id}::uuid,
				${dedupeKey || null}::text
			) as id
		`;
	}

	buildCheckMetadata(metadata: Payload): PendingQuery<[]> {
		return this.sql<[]>`
			select pgconductor._private_check_metadata(${this.sql.json(metadata)}::jsonb)
		`;
	}
}
