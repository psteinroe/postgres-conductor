import type {
	DatabaseClient,
	EventSubscriptionSpec,
	Execution,
	ExecutionResult,
	ExecutionSpec,
	Payload,
} from "./database-client.js";
import type { StandardSchemaV1 } from "@standard-schema/spec";
import type { AnyTask, BatchConfig } from "./task.js";
import type { TaskDefinition } from "./task-definition.js";
import { waitFor } from "./lib/wait-for.js";
import { mapConcurrent } from "./lib/map-concurrent.js";
import { Deferred } from "./lib/deferred.js";
import { BatchingAsyncQueue } from "./lib/batching-async-queue.js";
import { MAX_SLOT_RETRIES, nextCronOccurrence } from "./lib/cron.js";
import { Clock } from "./lib/clock.js";
import { LimitWakes } from "./lib/limit-wakes.js";
import { WindowChecker } from "./lib/window-checker.js";
import {
	TaskContext,
	BatchTaskContext,
	checkContextKeys,
	type Callback,
	type TaskAbortReasons,
} from "./task-context.js";
import * as assert from "./lib/assert.js";
import { createMaintenanceTask, MAINTENANCE_TASK_NAME } from "./maintenance-task.js";
import { makeChildLogger, type Logger } from "./lib/logger.js";
import type { EventDefinition } from "./event-definition.js";
import { coerceError } from "./lib/coerce-error.js";
import { TypedAbortController } from "./lib/typed-abort-controller.js";
import { Telemetry } from "./telemetry.js";
import { noop } from "./lib/noop.js";
import { StatisticsRefresher } from "./lib/statistics-refresher.js";
import type { Middleware, MiddlewareResult } from "./middleware.js";
import { SignalInbox } from "./signal-inbox.js";
import { isPermanentError } from "./permanent-error.js";
import { parseSchema } from "./lib/validate-schema.js";

/**
 * The configuration options for the Worker.
 */
export type WorkerConfig = {
	/** Executions (or batches) run at once; defaults to 1 */
	concurrency: number;
	/** Results settled per statement while claims find a backlog; defaults to `concurrency`, at least 10 */
	flushBatchSize: number;
	/** Executions claimed per statement; defaults to `concurrency` */
	fetchBatchSize: number;
	pollIntervalMs: number;
	/** Poll interval of a worker that has been idle for 30s; defaults to `pollIntervalMs`, and is at least that */
	idlePollIntervalMs: number;
	flushIntervalMs: number;
};

/**
 * The default configuration for the Worker. `fetchBatchSize` defaults to the worker's
 * `concurrency` and `flushBatchSize` to `concurrency`, at least 10, so one statement claims or
 * settles what its slots run. `idlePollIntervalMs` defaults to `pollIntervalMs`.
 */
export const DEFAULT_WORKER_CONFIG: Omit<
	WorkerConfig,
	"fetchBatchSize" | "flushBatchSize" | "idlePollIntervalMs"
> = {
	concurrency: 1,
	pollIntervalMs: 1000,
	flushIntervalMs: 2000,
};

// How long the final flush retries settling results the worker still holds
// How long an attempt that ended waits for its callbacks before it says so; well within the 30s most
// platforms give a process to stop
const REPORT_WAIT_MS = 10_000;
const FINAL_FLUSH_TIMEOUT_MS = 10_000;

// Buffered results flush once none arrived for this long, or for a tenth of flushIntervalMs if that is
// longer: the next one is likely as far away, so waiting for it saves few statements. Above the gap
// between results of short handlers on one slot, claim included, so those still fill batches.
const MIN_FLUSH_QUIET_MS = 200;

// How long a worker finds and hears of no work before it polls every idlePollIntervalMs. Shorter, and
// work that alternates between two processes would wait for the long interval at every hop.
const IDLE_AFTER_MS = 30_000;

// Bounds the default size of a claim or settlement when every task is batched
const MAX_BATCHED_STATEMENT_SIZE = 100;

// program_limit_exceeded: the claimed payloads and signals do not fit in one jsonb value (256 MB)
const PROGRAM_LIMIT_EXCEEDED = "54000";

function taskEventFor(execution: Execution): { name: string; payload?: unknown; id?: string } {
	if (execution.cron_expression) {
		const [prefix, scheduleName] = execution.dedupe_key?.split("::") || [];
		// A dynamic schedule (ctx.schedule) runs its task like an invocation with its payload
		if (prefix === "dynamic") return { name: "pgconductor.invoke", payload: execution.payload };
		return { name: scheduleName || "unknown" };
	}
	if (
		execution.subscription_id != null &&
		execution.payload &&
		typeof execution.payload === "object" &&
		"event" in execution.payload
	) {
		return {
			name: execution.payload.event as string,
			payload: execution.payload.payload,
			// A delivery's parent is the event it delivers
			id: execution.parent_execution_id as string,
		};
	}
	return { name: "pgconductor.invoke", payload: execution.payload };
}

// A value the schema rejects fails the execution without retries; a validator that throws fails the attempt
async function parseOrFail(
	schema: StandardSchemaV1 | undefined,
	value: unknown,
	label: string,
): Promise<{ value: unknown } | { status: "failed" | "permanently_failed"; error: string }> {
	try {
		const parsed = await parseSchema(schema, value, label);
		return "error" in parsed ? { status: "permanently_failed", error: parsed.error } : parsed;
	} catch (err) {
		return { status: "failed", error: coerceError(err).message };
	}
}

// Invocations and dynamic schedules carry the payload of the task's schema, events and cron triggers do not
async function parsePayload(task: AnyTask, event: { name: string; payload?: unknown }) {
	if (event.name !== "pgconductor.invoke") return { value: event.payload };
	return parseOrFail(task.schemas.payload, event.payload, `payload for task "${task.name}"`);
}

function parseResult(task: AnyTask, result: unknown) {
	return parseOrFail(task.schemas.returns, result, `return value of task "${task.name}"`);
}

/**
 * Worker implemented as async pipeline: fetch → execute → flush.
 * Uses async iterators for clean composition and natural backpressure.
 *
 * Queue-aware: Processes multiple tasks from a single queue.
 */
export class Worker<
	Tasks extends readonly TaskDefinition<string, any, any, string>[] = readonly TaskDefinition<
		string,
		any,
		any,
		string
	>[],
	Events extends readonly EventDefinition<string, any, any>[] = readonly EventDefinition<
		string,
		any,
		any
	>[],
> {
	private orchestratorId: string | null = null;

	private readonly tasks: Map<string, AnyTask>;

	// Null without an explicit setting
	private readonly fetchBatchSize: number | null;
	private readonly concurrency: number;
	// Size of the smallest batch when every task is batched, otherwise 1
	private readonly smallestBatch: number;
	// Default size of a claim or settlement: what the slots run, bounded for batches
	private readonly statementSize: number;
	private readonly flushBatchSize: number;
	private readonly flushIntervalMs: number;
	private readonly pollIntervalMs: number;
	private readonly idlePollIntervalMs: number;
	private readonly clock: Clock;

	private _startDeferred: Deferred<void> | null = null;
	private _stopDeferred: Deferred<void> | null = null;
	private _abortController: AbortController | null = null;
	// Executions polled for cancellation; members of a batch share its controller and have no inbox
	private _running = new Map<
		string,
		{ controller: TypedAbortController<TaskAbortReasons>; claimToken: string; inbox?: SignalInbox }
	>();
	// Claim token of each execution claimed and not yet settled, including results buffered for flush
	private readonly held = new Map<string, string>();
	// Counts the settlements of held executions, and wakes a drain waiting for one
	private settlements = 0;
	private settlementWaiter: Deferred<void> | null = null;
	// Set while a worker that has a task with a concurrency limit runs, except for a drain
	private limitWakes: LimitWakes | null = null;
	// Flushes buffered results at once; set while the pipeline runs
	private flushNow: () => void = noop;
	// Set while the last claim came back short: no backlog, so results settle as they arrive
	private eagerFlush = false;
	// Number of the last claim statement sent; never reset, since an orchestrator keeps its workers
	private claimGeneration = 0;

	constructor(
		public readonly queueName: string,
		tasks: readonly AnyTask[],
		private readonly db: DatabaseClient,
		private readonly logger: Logger,
		config: Partial<WorkerConfig> = {},
		private readonly extraContext: object = {},
		private readonly telemetry = new Telemetry(),
		private readonly middleware: readonly Middleware<any, any>[] = [],
		clock?: { now(): Date },
	) {
		const maintenanceTask = createMaintenanceTask(this.queueName);
		this.tasks = tasks.reduce(
			(registered, task) => {
				if (task.queue !== this.queueName) {
					throw new Error(
						`Task "${task.name}" belongs to queue "${task.queue}", not "${this.queueName}"`,
					);
				}
				registered.set(task.name, task);
				return registered;
			},
			new Map<string, AnyTask>([[maintenanceTask.name, maintenanceTask]]),
		);

		const fullConfig = { ...DEFAULT_WORKER_CONFIG, ...config };

		this.concurrency = fullConfig.concurrency;
		this.pollIntervalMs = fullConfig.pollIntervalMs;
		this.idlePollIntervalMs = Math.max(config.idlePollIntervalMs || 0, this.pollIntervalMs);
		this.flushIntervalMs = fullConfig.flushIntervalMs;
		this.smallestBatch = Math.min(
			...(tasks.length ? tasks : [null]).map((t) => t?.batch?.size || 1),
		);
		this.statementSize = Math.max(
			this.concurrency,
			Math.min(this.concurrency * this.smallestBatch, MAX_BATCHED_STATEMENT_SIZE),
		);
		this.fetchBatchSize = config.fetchBatchSize || null;
		this.flushBatchSize = config.flushBatchSize || Math.max(this.statementSize, 10);
		this.clock = new Clock({
			sampleDatabaseTime: (signal) => this.db.getDatabaseTime({ signal }),
			logger: this.logger,
			localClock: clock && (() => clock.now()),
		});
	}

	/**
	 * Promise that resolves when worker has started.
	 * (Registration complete, pipeline initialized)
	 */
	get started(): Promise<void> {
		return this._startDeferred?.promise || Promise.resolve();
	}

	/**
	 * Promise that resolves when worker has stopped.
	 * (Pipeline complete, cleanup done)
	 */
	get stopped(): Promise<void> {
		return this._stopDeferred?.promise || Promise.resolve();
	}

	/**
	 * Start the worker.
	 * Returns when startup is complete (registration done).
	 * Worker continues running in background until stop() is called.
	 */
	async start(orchestratorId: string): Promise<void> {
		return this._internalStart(orchestratorId, { runOnce: false });
	}

	/**
	 * Start the worker and wait until it stops.
	 * Equivalent to: await start(id); return stopped;
	 * Returns when worker has fully stopped.
	 */
	async run(orchestratorId: string): Promise<void> {
		await this._internalStart(orchestratorId, { runOnce: false });
		return this.stopped;
	}

	/**
	 * Process all queued tasks once and stop automatically.
	 * Returns when all work is complete.
	 * Useful for testing and batch processing.
	 */
	async drain(orchestratorId: string): Promise<void> {
		await this._internalStart(orchestratorId, { runOnce: true });
		return this.stopped;
	}

	private async _internalStart(
		orchestratorId: string,
		{ runOnce = false }: { runOnce?: boolean },
	): Promise<void> {
		if (this._stopDeferred) {
			throw new Error("Worker is already running");
		}

		this.orchestratorId = orchestratorId;
		this._startDeferred = new Deferred<void>();
		const stopDeferred = new Deferred<void>();
		// A failed final flush rejects it; callers that never await it must not see an unhandled rejection
		stopDeferred.promise.catch(noop);
		this._stopDeferred = stopDeferred;
		const abortController = new AbortController();
		this._abortController = abortController;

		try {
			// Sample before calculating cron schedules
			await this.clock.start(this.signal);
			await this.register();
		} catch (error) {
			this._startDeferred.promise.catch(noop);
			this._startDeferred.reject(error);
			// stop() waits for this while registration retries
			stopDeferred.resolve();
			this.resetLifecycle();
			throw error;
		}

		// Worker is now started
		this._startDeferred.resolve();

		// Run pipeline in background
		// Build batch configs map
		const batchConfigs = new Map<string, BatchConfig>();
		for (const [taskKey, task] of this.tasks.entries()) {
			if (task.batch) {
				batchConfigs.set(taskKey, task.batch);
			}
		}

		const queue = new BatchingAsyncQueue<Execution>(
			(this.fetchBatchSize || this.statementSize) * 2,
			batchConfigs,
		);
		const pipelineEnded = new AbortController();
		const fetching = this.fetchExecutions(queue, { runOnce, pipelineEnded: pipelineEnded.signal });
		void (async () => {
			let failure: unknown = null;
			try {
				await this.flushResults(this.executeTasks(queue));
			} catch (error) {
				this.logger.error("Worker pipeline error:", error);
				failure = error;
			} finally {
				queue.close();
				// Ends the polling of running executions that a drain keeps up after its last claim, and
				// that a stop keeps up while handlers run
				pipelineEnded.abort();
				abortController.abort();
				await fetching;
				this.resetLifecycle();
				if (failure) stopDeferred.reject(failure);
				else stopDeferred.resolve();
			}
		})();

		return this._startDeferred.promise;
	}

	private resetLifecycle(): void {
		this.clock.stop();
		this._startDeferred = null;
		this._stopDeferred = null;
		this._abortController = null;
		this.orchestratorId = null;
	}

	/**
	 * Stop the worker gracefully.
	 * Returns when shutdown is complete.
	 */
	async stop(): Promise<void> {
		const currentStopDeferred = this._stopDeferred;
		const currentAbortController = this._abortController;

		if (!currentStopDeferred || !currentAbortController) {
			return;
		}

		currentAbortController.abort();

		try {
			await currentStopDeferred.promise;
		} catch {}
	}

	private async register(): Promise<void> {
		// Convert RetentionSettings to integer: null=keep, 0=delete now, N=delete after N days
		const retentionToDays = (setting: boolean | { days: number } | undefined): number | null => {
			if (setting === undefined || setting === false) return null;
			if (setting === true) return 0;
			return setting.days;
		};

		const taskSpecs = Array.from(this.tasks.values()).map((task) => ({
			key: task.name,
			queue: this.queueName,
			maxAttempts: task.maxAttempts,
			removeOnCompleteDays: retentionToDays(task.removeOnComplete),
			removeOnFailDays: retentionToDays(task.removeOnFail),
			window: task.window,
			concurrency: task.concurrency,
			groupConcurrency: task.groupConcurrency,
			deadLetterQueue: task.deadLetter?.queue,
			deadLetterTaskKey: task.deadLetter?.task?.name,
		}));

		const allTasks = Array.from(this.tasks.values());

		const cronTriggers = allTasks.flatMap((task) =>
			task.triggers
				.filter((t): t is { cron: string; name: string; group?: string } => "cron" in t)
				.map((trigger) => ({ task, trigger, after: this.clock.now() })),
		);
		const cronSchedules = (): ExecutionSpec[] =>
			cronTriggers.map(({ task, trigger, after }) => {
				const nextTimestamp = nextCronOccurrence(trigger.cron, after);
				const timestampSeconds = Math.floor(nextTimestamp.getTime() / 1000);
				return {
					task_key: task.name,
					queue: this.queueName,
					run_at: nextTimestamp,
					dedupe_key: `scheduled::${trigger.name}::${timestampSeconds}`,
					cron_expression: trigger.cron,
					group: trigger.group || null,
				};
			});

		const eventSubscriptions: EventSubscriptionSpec[] = allTasks.flatMap((task) =>
			(task.eventTriggers ?? []).map((spec) => ({
				task_key: task.name,
				event_key: spec.event_key,
				payload_fields: spec.payload_fields,
				required_field_count: spec.required_field_count,
				terms: spec.terms,
				unlistened: spec.unlistened,
			})),
		);

		// A schedule's first slot may be claimed or ended by the time registration runs (the slot
		// came due meanwhile): registration then changes nothing and returns the taken slots, which
		// move on to their next occurrence
		for (let attempt = 0; ; attempt++) {
			const specs = cronSchedules();
			const taken = await this.db.registerWorker(
				{
					queueName: this.queueName,
					taskSpecs,
					cronSchedules: specs,
					eventSubscriptions,
				},
				{ signal: this.signal },
			);
			if (taken.length === 0) return;
			if (attempt >= MAX_SLOT_RETRIES) {
				throw new Error(`cron slots ${taken.join(", ")} stay taken; registration gave up`);
			}
			specs.forEach((spec, index) => {
				const entry = cronTriggers[index];
				if (entry && spec.run_at && spec.dedupe_key && taken.includes(spec.dedupe_key)) {
					entry.after = spec.run_at;
				}
			});
		}
	}

	// --- Stage 1: Fetch executions from database ---
	private async fetchExecutions(
		queue: BatchingAsyncQueue<Execution>,
		{ runOnce, pipelineEnded }: { runOnce: boolean; pipelineEnded: AbortSignal },
	) {
		assert.ok(this.orchestratorId, "orchestratorId must be set when starting the pipeline");

		const orchestratorId = this.orchestratorId;
		const allTasks = Array.from(this.tasks.values());
		// A slot runs one execution, or one batch of a batched task. A claim cannot tell the tasks
		// apart, so a slot takes a whole batch only when every task of the queue is batched (the daily
		// maintenance task aside); otherwise a batch fills over several claims.
		const executionsPerSlot = allTasks.every(
			(task) => task.batch || task.name === MAINTENANCE_TASK_NAME,
		)
			? Math.max(...allTasks.map((task) => task.batch?.size || 1))
			: 1;
		const windows = allTasks.map((task) => ({
			name: task.name,
			window: task.window && new WindowChecker(task.window),
		}));

		// Claimed work, a write of this process that can make work claimable (a nudge) and a failed claim
		// end the quiet. A nudge also ends a long wait
		let quietSince = Date.now();
		let endLongWait = noop;
		const removeListener = this.db.onWork(() => {
			quietSince = Date.now();
			endLongWait();
		});
		const mayWaitLong = () =>
			this.idlePollIntervalMs > this.pollIntervalMs &&
			!runOnce &&
			this.held.size === 0 &&
			Date.now() - quietSince >= IDLE_AFTER_MS;

		const statistics = new StatisticsRefresher(this.db, this.signal);

		// When the last claim statement went out; every claim also polls the running executions
		let lastPollAt = 0;
		// Claim executions, abort cancelled running ones and hand new signals to their handlers
		const claim = async (
			batchSize: number,
			taskKeys: string[],
			dueWithinMs?: number,
			deadline?: AbortSignal,
		) => {
			lastPollAt = Date.now();
			const running = [...this._running].map(([id, { claimToken, inbox }]) => ({
				execution_id: id,
				claim_token: claimToken,
				after_seq: inbox ? inbox.afterSeq : null,
			}));
			if (batchSize === 0 && running.length === 0) return { executions: [] };
			const claimed = await this.db.getExecutions(
				{
					orchestratorId,
					queueName: this.queueName,
					batchSize,
					taskKeys,
					running,
					held: { ids: [...this.held.keys()], generation: ++this.claimGeneration },
					dueWithinMs,
				},
				{ deadline },
			);
			statistics.afterClaim(claimed, batchSize);
			const { executions, signals, cancelled, due_in_ms } = claimed;
			if (executions.length > 0) quietSince = Date.now();
			for (const id of cancelled) this._running.get(id)?.controller.abort({ reason: "cancelled" });
			// A stopping worker starts no more signal handlers: the signals stay undelivered
			if (!this.signal.aborted) {
				for (const stored of signals) this._running.get(stored.execution_id)?.inbox?.push(stored);
			}
			for (const exec of executions) this.held.set(exec.id, exec.claim_token);
			return { executions, wakeAt: due_in_ms === undefined ? null : Date.now() + due_in_ms };
		};

		// A drain waits for any settlement anyway
		const limits = runOnce ? null : LimitWakes.create(allTasks, this.pollIntervalMs);
		this.limitWakes = limits;

		// Lowered while claims are too large for Postgres to return
		let claimLimit = Number.POSITIVE_INFINITY;
		// A drain stops claiming once a claim finds nothing, but keeps polling running executions
		let intake = true;
		while (!this.signal.aborted) {
			let requested = 0;
			try {
				if (!intake) {
					await claim(0, []);
					await waitFor(this.pollIntervalMs, { signal: this.signal });
					continue;
				}

				// Claim only what free slots can run so other workers get the rest
				const freeSlots = this.concurrency - queue.pending;
				if (freeSlots <= 0) {
					// Read cancellations and signals of running executions once per poll interval. A claim
					// reads them too, so filling the last slot does not poll again right away.
					if (Date.now() - lastPollAt >= this.pollIntervalMs) await claim(0, []);
					await Promise.race([
						queue.waitForRelease(),
						waitFor(Math.max(lastPollAt + this.pollIntervalMs - Date.now(), 0), {
							signal: this.signal,
						}),
					]);
					continue;
				}

				// Claim only registered tasks that are within their time window
				const now = this.clock.now();
				const taskKeys = windows
					.filter(({ window }) => !window || window.isWithinWindow(now))
					.map(({ name }) => name);

				// With every task full (the daily maintenance task aside), a claim before the next poll
				// finds nothing until a result settles
				if (limits?.allFull(taskKeys.filter((key) => key !== MAINTENANCE_TASK_NAME))) {
					const untilPoll = lastPollAt + this.pollIntervalMs - Date.now();
					if (untilPoll > 0) {
						this.eagerFlush = true;
						this.flushNow();
						await limits.wait(untilPoll, this.signal);
						continue;
					}
				}

				limits?.claiming();
				const settlementsBefore = this.settlements;
				// By default a claim fills the batches the free slots run next, counting the members that
				// already wait for theirs, so the rest stays available to other workers
				const wanted = this.fetchBatchSize
					? Math.min(this.fetchBatchSize, freeSlots * executionsPerSlot)
					: Math.min(
							this.statementSize,
							Math.max(freeSlots * this.smallestBatch - queue.accumulating, freeSlots),
						);
				requested = Math.min(wanted, claimLimit);
				const { executions, wakeAt } = await claim(
					requested,
					taskKeys,
					mayWaitLong() ? this.idlePollIntervalMs : undefined,
				);
				limits?.claimed(executions);
				// Grows back slowly, so few claims fail while the payloads stay large
				if (requested === claimLimit) claimLimit += Math.ceil(claimLimit / 8);
				this.eagerFlush = executions.length < requested;
				if (this.eagerFlush) this.flushNow();

				if (executions.length === 0) {
					if (runOnce) {
						// Settling what the worker holds can make more executions claimable: a concurrency
						// limit frees up, or a child wakes its parent. So a drain ends only after a claim
						// found nothing with nothing held and nothing settled since it started.
						if (this.settlements !== settlementsBefore) continue;
						if (this.held.size > 0) {
							// With nothing running or settling, no execution can become claimable and fill
							// the batches still open, so they run as they are instead of timing out
							if (queue.accumulating === this.held.size) queue.flushBatches();
							await Promise.race([
								this.waitForSettlement(),
								waitFor(this.pollIntervalMs, { signal: this.signal }),
							]);
							continue;
						}
						queue.close();
						intake = false;
						continue;
					}
					if (limits) await limits.wait(this.pollIntervalMs, this.signal);
					else await waitFor(this.pollIntervalMs, { signal: this.signal });
					// Asked again, since a nudge may have come during the claim or the wait
					if (wakeAt && mayWaitLong()) {
						const openings = windows.flatMap(({ window }) =>
							window && !window.isWithinWindow(now)
								? [lastPollAt + window.getNextValidRunAt(now).getTime() - now.getTime()]
								: [],
						);
						const nudged = new AbortController();
						endLongWait = () => nudged.abort();
						await waitFor(Math.min(wakeAt, ...openings) - Date.now(), {
							signal: AbortSignal.any([this.signal, nudged.signal]),
						});
					}
					continue;
				}

				for (const exec of executions) {
					await queue.push(exec); // waits if full
					if (this.signal.aborted) break;
				}
			} catch (err) {
				quietSince = Date.now();
				// The claim rolled back, so a smaller one can follow at once. One execution cannot be
				// split and waits like after any error.
				if (requested > 1 && (err as { code?: string }).code === PROGRAM_LIMIT_EXCEEDED) {
					claimLimit = Math.floor(requested / 2);
					this.logger.warn(
						`Claiming ${requested} executions of queue ${this.queueName} exceeds a Postgres limit, claiming ${claimLimit}`,
					);
					continue;
				}
				await waitFor(2000, { signal: this.signal });
			}
		}

		removeListener();
		queue.close();

		// stop() waits for the running handlers, so a cancellation still has to reach them: it ends
		// the attempt of a handler that ignores ctx.signal. A poll never outlives the pipeline
		while (!pipelineEnded.aborted) {
			let delay = this.pollIntervalMs;
			try {
				await claim(0, [], undefined, pipelineEnded);
			} catch {
				delay = 2000;
			}
			await waitFor(delay, { signal: pipelineEnded });
		}
		await statistics.finished();
	}

	// --- Stage 2: Execute tasks concurrently ---
	private async *executeTasks(
		queue: BatchingAsyncQueue<Execution>,
	): AsyncGenerator<ExecutionResult> {
		for await (const result of mapConcurrent(
			queue,
			this.concurrency,
			async ({ taskKey, items: executions }): Promise<ExecutionResult | ExecutionResult[]> => {
				// Dispatch to correct task based on task_key
				const task = this.tasks.get(taskKey);
				assert.ok(task, `claimed an execution of unregistered task ${taskKey}`);

				// Don't execute cancelled executions, nor ones with no attempt left: an attempt that
				// never settled, e.g. because its process crashed, still counts
				const ended: ExecutionResult[] = executions
					.filter((e) => e.cancelled || e.attempts_exhausted)
					.map((exec) => ({
						execution_id: exec.id,
						claim_token: exec.claim_token,
						task_key: taskKey,
						status: "permanently_failed",
						error: exec.cancelled
							? exec.last_error || "Execution was cancelled"
							: "No attempt left: the last attempt ended without settling, e.g. because its process crashed",
					}));
				const activeExecs = executions.filter((e) => !e.cancelled && !e.attempts_exhausted);
				if (activeExecs.length === 0) {
					return ended;
				}

				// Don't start executions claimed before shutdown
				if (this.signal.aborted) {
					return [
						...ended,
						...activeExecs.map((exec) => ({
							execution_id: exec.id,
							claim_token: exec.claim_token,
							task_key: taskKey,
							status: "released" as const,
						})),
					];
				}

				// If task has batch config, always use batch execution (even for single items)
				if (task.batch) {
					return [...ended, ...(await this.executeBatchTask(task, taskKey, activeExecs))];
				}

				// Execute single (non-batched tasks)
				const singleExec = activeExecs[0];
				assert.ok(singleExec, "activeExecs must have at least one item");
				return this.executeSingleTask(task, singleExec);
			},
		)) {
			queue.release();

			// Yield results (may be single or array)
			if (Array.isArray(result)) {
				for (const r of result) yield r;
			} else {
				yield result;
			}
		}
	}

	/**
	 * Execute a single task execution.
	 *
	 * @param task - The task to execute
	 * @param exec - The execution details
	 */
	// A call on the outer ctx in a callback never returns once the attempt ended, and nothing tells
	// it from work that takes long. One that takes its own ctx most likely just works.
	private reportWait(exec: Execution, { name, usage, takesCtx }: Callback): void {
		const waiting = `Task "${exec.task_key}": the attempt ended, but the worker still waits for its ${name}.`;
		if (takesCtx) this.logger.warn(waiting, { execution_id: exec.id });
		else {
			this.logger.error(
				`${waiting} If it called a ctx of the code around it, that call never returns. Use the ctx the callback gets: ${usage}`,
				{ execution_id: exec.id },
			);
		}
	}

	// A suspended attempt gave up its claim before it ended, so a newer attempt may run by now
	private untrack({ id, claim_token }: Execution): void {
		if (this._running.get(id)?.claimToken === claim_token) this._running.delete(id);
	}

	private async executeSingleTask(
		task: AnyTask,
		exec: Execution,
	): Promise<ExecutionResult | ExecutionResult[]> {
		const taskAbortController = new TypedAbortController<TaskAbortReasons>();
		const signal = AbortSignal.any([taskAbortController.signal, this.signal]);
		const timedOut = new Deferred<void>();
		const timeout = task.timeoutMs
			? setTimeout(() => {
					timedOut.resolve();
					taskAbortController.abort({ reason: "timed-out" });
				}, task.timeoutMs)
			: undefined;
		const steps = new Set<Promise<unknown>>();
		const callbacks = new Set<Callback>();

		// Wrapped, so no handler output can be mistaken for an abort
		const aborted = new Promise<{ abort: TaskAbortReasons }>((resolve) => {
			taskAbortController.signal.addEventListener("abort", () => {
				resolve({ abort: taskAbortController.signal.reason });
			});
		});
		const taskEvent = taskEventFor(exec);
		const identity = {
			execution_id: exec.id,
			claim_token: exec.claim_token,
			task_key: exec.task_key,
		};
		const signals = new SignalInbox({
			ack: (id) =>
				this.db.ackSignals(
					{
						executionId: exec.id,
						queue: exec.queue,
						orchestratorId: exec.locked_by,
						claimToken: exec.claim_token,
						id,
					},
					{ signal: this.signal },
				),
			onError: (error) => {
				// Stopping ends the retries of an acknowledgement. The handler keeps its slot, and the
				// attempt is released with the signal undelivered.
				if (this.signal.aborted) return;
				taskAbortController.abort({
					reason: "signal-failed",
					error: error.message,
					permanent: isPermanentError(error),
				});
			},
			run: (signal, handle) =>
				this.telemetry.signal({
					queue: exec.queue,
					name: signal.name,
					id: signal.id,
					traceContext: signal.trace_context,
					run: handle,
				}),
		});
		// A completion validates the result first. One by ctx.complete() is final: undelivered
		// signals do not re-queue it
		const complete = async (output: unknown, final: boolean): Promise<ExecutionResult> => {
			const result = await parseResult(task, output);
			if ("error" in result) return { ...identity, ...result };
			return {
				...identity,
				status: "completed",
				result: result.value as Payload | undefined,
				signal_names: signals.names,
				...(final && { final }),
			};
		};
		// Signals stored before the claim are ready when the handler registers its listener
		for (const stored of exec.signals) signals.push(stored);
		this._running.set(exec.id, {
			controller: taskAbortController,
			claimToken: exec.claim_token,
			inbox: signals,
		});

		// Pass db and tasks as extra context to maintenance task, which skips middleware
		const isMaintenance = task.name === MAINTENANCE_TASK_NAME;
		const actor: { alarm: Date | null } | undefined = task.actor ? { alarm: null } : undefined;
		const extraContext = isMaintenance
			? { ...this.extraContext, db: this.db, tasks: this.tasks }
			: this.extraContext;
		const context = TaskContext.create<Tasks, Events, typeof extraContext>(
			{
				db: this.db,
				clock: this.clock,
				abortController: taskAbortController,
				signal,
				execution: exec,
				logger: makeChildLogger(this.logger, {
					execution_id: exec.id,
					orchestrator_id: exec.locked_by,
					task_key: exec.task_key,
					queue: exec.queue,
				}),
				eventDefinitions: task.eventDefinitions,
				metadataSchema: task.metadataSchema,
				stateSchema: task.schemas.state,
				signalSchemas: task.schemas.signals,
				taskDefinitions: task.taskDefinitions,
				window: task.window,
				telemetry: this.telemetry,
				signals,
				steps,
				callbacks,
				actor,
			},
			extraContext,
		);
		const execution = {
			id: exec.id,
			task_key: exec.task_key,
			queue: exec.queue,
			metadata: exec.metadata || undefined,
		};
		// next() also settles when the handler suspends, so middleware finally blocks run.
		// The outer race below sees the abort first, so middleware cannot turn it into a result.
		const run = (isMaintenance ? [] : this.middleware).reduceRight<
			() => ReturnType<AnyTask["execute"]>
		>(
			(next, middleware) => () =>
				middleware({ execution, ctx: context }, <TNext extends object>(added: TNext) => {
					checkContextKeys(added);
					Object.assign(context, added);
					return next() as Promise<MiddlewareResult<TNext>>;
				}),
			() => Promise.race([task.execute(taskEvent, context), aborted]),
		);

		try {
			// Before the payload is checked: an occurrence it fails must not end the schedule
			await this.scheduleNextExecution(exec);

			const payload = await parsePayload(task, taskEvent);
			if ("error" in payload) return { ...identity, ...payload };
			taskEvent.payload = payload.value;

			const outcome = await this.telemetry.process({
				taskKey: exec.task_key,
				queue: exec.queue,
				messageId: exec.id,
				traceContexts: [exec.trace_context],
				run: () =>
					Promise.race([
						run().then(async (output) => ({
							output,
							// Deliver the signals already read, still racing the abort. Ones stored later
							// re-queue the execution. An activation of an actor ended with what it holds, so
							// its next one gets them.
							signalFailure: taskAbortController.signal.aborted
								? null
								: await signals.close({ drain: !actor }),
						})),
						aborted,
					]),
			});

			if ("abort" in outcome) {
				const output = outcome.abort;
				switch (output.reason) {
					case "child-invocation":
						return {
							...identity,
							status: "invoke_child",
							timeout_ms: output.timeout_ms,
							step_key: output.step_key,
							child_task_name: output.task.name,
							child_task_queue: output.task.queue || "default",
							child_payload: output.payload,
							group: output.group,
							priority: output.priority,
							trace_context: output.trace_context,
							metadata: output.metadata,
						} as const;
					case "cancelled":
						return {
							...identity,
							status: "permanently_failed",
							error: exec.last_error || "Task was cancelled",
						} as const;
					case "timed-out":
						return {
							...identity,
							status: "failed",
							error: `Task timed out after ${task.timeoutMs}ms`,
						} as const;
					case "signal-failed":
						return {
							...identity,
							status: output.permanent ? "permanently_failed" : "failed",
							error: output.error,
						} as const;
					case "suspended":
						this.release(exec.id, exec.claim_token);
						return [];
					case "released":
						return {
							...identity,
							status: "released",
							reschedule_in_ms: output.reschedule_in_ms,
							step_key: output.step_key,
						} as const;
					case "completed":
						return complete(output.result, true);
					default:
						assert.never(output);
				}
			}

			if (outcome.signalFailure) {
				if (this.signal.aborted) return { ...identity, status: "released" } as const;
				return {
					...identity,
					status: isPermanentError(outcome.signalFailure) ? "permanently_failed" : "failed",
					error: outcome.signalFailure.message,
				} as const;
			}

			if (actor) {
				return {
					...identity,
					status: "idle",
					reschedule_in_ms: actor.alarm
						? Math.max(actor.alarm.getTime() - this.clock.now().getTime(), 0)
						: "infinity",
					signal_names: signals.names,
				} as const;
			}

			return complete(outcome.output, false);
		} catch (err) {
			// No attempt can fix it, so it fails the execution at once, even during shutdown
			if (isPermanentError(err)) {
				return { ...identity, status: "permanently_failed", error: err.message } as const;
			}
			// A handler that stops on ctx.signal during shutdown is released, not failed
			if (this.signal.aborted) {
				return {
					...identity,
					status: "released",
				} as const;
			}
			return {
				...identity,
				status: "failed",
				error: coerceError(err).message,
			} as const;
		} finally {
			// Steps and a signal handler still running when a sibling hung up or threw end with the
			// attempt, unless the worker aborted it. Steps save their results before the attempt
			// settles, but one that suspended gave up its claim: the next attempt may already run beside
			// them. A hung-up or failed attempt leaves undelivered signals for the next one. After
			// ctx.complete() there is no next attempt, so nothing waits for a signal handler, which may
			// have made the call on the outer ctx.
			const reason = taskAbortController.signal.reason?.reason;
			if (reason !== "timed-out" && reason !== "cancelled" && reason !== "signal-failed") {
				const report = setTimeout(
					() => {
						if (!taskAbortController.signal.reason) return;
						for (const callback of callbacks) this.reportWait(exec, callback);
					},
					Math.min(REPORT_WAIT_MS, (task.timeoutMs || Infinity) / 2),
				);
				await Promise.race([
					Promise.allSettled(steps).then(async () => {
						if (reason !== "completed") await signals.close({ drain: false });
					}),
					timedOut.promise,
				]);
				clearTimeout(report);
			}
			void signals.close({ drain: false });
			clearTimeout(timeout);
			this.untrack(exec);
		}
	}

	/**
	 * Execute a batch task with multiple executions.
	 *
	 * @param task - The task to execute
	 * @param taskKey - The task key
	 * @param executions - The list of executions in this batch
	 */
	// An occurrence whose payload is invalid fails, but must not end its schedule
	private async reject<T extends { status: "permanently_failed" | "failed"; error: string }>(
		exec: Execution,
		rejection: T,
	): Promise<T | { status: "failed"; error: string } | { status: "released" }> {
		try {
			await this.scheduleNextExecution(exec);
			return rejection;
		} catch (err) {
			if (this.signal.aborted) return { status: "released" };
			return { status: "failed", error: coerceError(err).message };
		}
	}

	private async executeBatchTask(
		task: AnyTask,
		taskKey: string,
		claimed: Execution[],
	): Promise<ExecutionResult[]> {
		const parsed = await Promise.all(
			claimed.map(async (exec) => {
				const event = taskEventFor(exec);
				const payload = await parsePayload(task, event);
				return {
					exec,
					event,
					payload: "error" in payload ? await this.reject(exec, payload) : payload,
				};
			}),
		);

		// Members with an invalid payload settle on their own, the others run as the batch
		const rejected: ExecutionResult[] = [];
		const executions: Execution[] = [];
		const events: object[] = [];
		for (const { exec, event, payload } of parsed) {
			if ("status" in payload) {
				rejected.push({
					execution_id: exec.id,
					claim_token: exec.claim_token,
					task_key: taskKey,
					...payload,
				});
				continue;
			}
			executions.push(exec);
			events.push({
				...event,
				payload: payload.value,
				execution: {
					id: exec.id,
					queue: exec.queue,
					task_key: exec.task_key,
					locked_by: exec.locked_by,
				},
			});
		}
		if (executions.length === 0) return rejected;
		return [...rejected, ...(await this.executeBatch(task, taskKey, executions, events))];
	}

	private async executeBatch(
		task: AnyTask,
		taskKey: string,
		executions: Execution[],
		events: object[],
	): Promise<ExecutionResult[]> {
		const taskAbortController = new TypedAbortController<TaskAbortReasons>();
		const timeout = task.timeoutMs
			? setTimeout(() => taskAbortController.abort({ reason: "timed-out" }), task.timeoutMs)
			: undefined;
		for (const exec of executions) {
			this._running.set(exec.id, { controller: taskAbortController, claimToken: exec.claim_token });
		}

		// Create batch context
		const batchContext = new BatchTaskContext(
			taskAbortController,
			AbortSignal.any([taskAbortController.signal, this.signal]),
			makeChildLogger(this.logger, {
				task_key: taskKey,
				queue: this.queueName,
				batch_size: executions.length,
			}),
			this.db,
			executions,
		);

		const aborted = new Promise<{ abort: TaskAbortReasons }>((resolve) => {
			taskAbortController.signal.addEventListener("abort", () => {
				resolve({ abort: taskAbortController.signal.reason });
			});
		});

		try {
			// Schedule next executions for cron tasks
			await Promise.all(executions.map((exec) => this.scheduleNextExecution(exec)));

			const outcome = await this.telemetry.process({
				taskKey,
				queue: this.queueName,
				batchMessageCount: executions.length,
				traceContexts: executions.map((exec) => exec.trace_context),
				run: () =>
					Promise.race([
						task.execute(events, batchContext).then((output) => {
							if (output !== undefined) {
								if (!Array.isArray(output)) {
									throw new Error("Batch handler must return array matching input length");
								}
								if (output.length !== executions.length) {
									throw new Error(
										`Batch handler returned ${output.length} results but received ${executions.length} executions`,
									);
								}
							}
							return { output };
						}),
						aborted,
					]),
			});

			// Handle abort reasons
			if ("abort" in outcome) {
				const result = outcome.abort;
				if (result.reason === "released") {
					// Batch sleep - reschedule all
					return executions.map((exec) => ({
						execution_id: exec.id,
						claim_token: exec.claim_token,
						task_key: taskKey,
						status: "released" as const,
						reschedule_in_ms: result.reschedule_in_ms,
						step_key: result.step_key,
					}));
				}

				// Settlement fails the cancelled members; the others run again without spending an attempt
				if (result.reason === "cancelled") {
					return executions.map((exec) => ({
						execution_id: exec.id,
						claim_token: exec.claim_token,
						task_key: taskKey,
						status: "released" as const,
					}));
				}

				// Other abort reasons
				return executions.map((exec) => ({
					execution_id: exec.id,
					claim_token: exec.claim_token,
					task_key: taskKey,
					status: "failed" as const,
					error:
						result.reason === "timed-out"
							? `Task timed out after ${task.timeoutMs}ms`
							: `Task aborted: ${result.reason}`,
				}));
			}

			return Promise.all(
				executions.map(async (exec, i) => {
					const identity = {
						execution_id: exec.id,
						claim_token: exec.claim_token,
						task_key: taskKey,
					};
					// A member the handler returned a PermanentError for fails on its own
					const output: unknown = outcome.output?.[i];
					if (isPermanentError(output)) {
						return { ...identity, status: "permanently_failed" as const, error: output.message };
					}
					const result = await parseResult(task, output);
					if ("error" in result) return { ...identity, ...result };
					return {
						...identity,
						status: "completed" as const,
						result: result.value as Payload | undefined,
					};
				}),
			);
		} catch (err) {
			// No attempt can fix a PermanentError, so it fails the batch even during shutdown
			if (this.signal.aborted && !isPermanentError(err)) {
				return executions.map((exec) => ({
					execution_id: exec.id,
					claim_token: exec.claim_token,
					task_key: taskKey,
					status: "released" as const,
				}));
			}

			// Handler threw: all fail together, permanently for a PermanentError
			const error = coerceError(err).message;
			const status = isPermanentError(err) ? ("permanently_failed" as const) : ("failed" as const);
			return executions.map((exec) => ({
				execution_id: exec.id,
				claim_token: exec.claim_token,
				task_key: taskKey,
				status,
				error,
			}));
		} finally {
			clearTimeout(timeout);
			for (const exec of executions) this.untrack(exec);
		}
	}

	private async scheduleNextExecution(execution: Execution): Promise<void> {
		if (!execution.cron_expression) {
			return;
		}

		// dedupe_key format: {scheduled|dynamic}::{name}::{timestamp}
		const [prefix, scheduleName] = execution.dedupe_key?.split("::") || [];
		if (prefix !== "scheduled" && prefix !== "dynamic") {
			return;
		}

		const nextTimestamp = nextCronOccurrence(execution.cron_expression, this.clock.now());
		const timestampSeconds = Math.floor(nextTimestamp.getTime() / 1000);
		const nextDedupeKey = `${prefix}::${scheduleName}::${timestampSeconds}`;

		await this.db.scheduleNextCronExecution(
			{
				executionId: execution.id,
				queue: execution.queue,
				orchestratorId: execution.locked_by,
				claimToken: execution.claim_token,
				runAt: nextTimestamp,
				dedupeKey: nextDedupeKey,
			},
			{ signal: this.signal },
		);
	}

	// --- Stage 3: Flush results to database ---
	private async flushResults(source: AsyncIterable<ExecutionResult>): Promise<void> {
		const orchestratorId = this.orchestratorId;
		assert.ok(orchestratorId, "orchestratorId must be set when starting the pipeline");

		let buffer: ExecutionResult[] = [];
		let flushTimer: ReturnType<typeof setTimeout> | null = null;
		// Flushes run one at a time, so the final flush follows every earlier one
		let flushing = Promise.resolve();
		let closed = false;
		// Starts when the pipeline ends and bounds the final flush, together with one still in flight:
		// it cancels their statements, so a settlement waiting on a lock cannot hold up the stop
		const finalDeadline = new AbortController();
		// Retries of a flush end when the worker stops or the final deadline passes
		const flushSignal = AbortSignal.any([this.signal, finalDeadline.signal]);

		const send = async (signal: AbortSignal) => {
			if (flushTimer) {
				clearTimeout(flushTimer);
				flushTimer = null;
			}

			if (buffer.length === 0) return;

			const results = buffer;
			buffer = [];

			try {
				await settle(results, signal);
			} catch (err) {
				// Retryable errors are retried until the signal aborts, so anything else is a rejection
				// of the batch, e.g. of a result Postgres cannot store. Each result is settled on its
				// own, so one cannot hold up every later flush.
				if (signal.aborted) {
					buffer = [...results, ...buffer];
					throw err;
				}
				await settleEach(results, signal);
			}
			for (const result of results) {
				this.release(result.execution_id, result.claim_token);
			}
		};

		const settle = (results: ExecutionResult[], signal: AbortSignal) =>
			this.telemetry.settle({
				queue: this.queueName,
				batchMessageCount: results.length,
				run: () =>
					this.db.returnExecutions(
						{ orchestratorId, queueName: this.queueName, results },
						{ signal, deadline: finalDeadline.signal },
					),
			});

		const settleEach = async (results: ExecutionResult[], signal: AbortSignal) => {
			for (const [index, result] of results.entries()) {
				try {
					await settle([result], signal);
					continue;
				} catch (err) {
					if (signal.aborted) {
						buffer = [...results.slice(index), ...buffer];
						throw err;
					}
					this.logger.error(`Could not settle execution ${result.execution_id}:`, err);
					// A failure counts as an attempt, so a result that never stores dead-letters
					const error =
						result.status === "failed"
							? result.error
							: `Could not store the result: ${coerceError(err).message}`;
					const failed: ExecutionResult = {
						execution_id: result.execution_id,
						task_key: result.task_key,
						claim_token: result.claim_token,
						status: "failed",
						// jsonb cannot store NUL characters
						error: error.replaceAll("\u0000", ""),
					};
					// Left locked, it is released with the orchestrator's other orphans
					await settle([failed], signal).catch((err: unknown) => {
						if (signal.aborted) throw err;
						this.logger.error(`Could not fail execution ${result.execution_id}:`, err);
					});
				}
			}
		};

		// Flushes queued or running
		let inFlight = 0;
		const flush = () => {
			if (closed) return flushing;
			inFlight++;
			flushing = flushing
				.then(() => send(flushSignal))
				.then(
					() => {
						inFlight--;
						// Eager results that arrived during the flush go next
						if (this.eagerFlush && inFlight === 0 && buffer.length > 0) void flush();
					},
					(err: unknown) => {
						inFlight--;
						this.logger.error("Error flushing results:", err);
						scheduleFlush();
					},
				);
			return flushing;
		};
		// The fetch loop calls it when a claim comes back short: nothing more is ready to run, so a
		// result waiting for a full batch only delays what its settlement unblocks (a concurrency
		// limit, a waiting parent, the end of a drain)
		this.flushNow = () => {
			if (inFlight === 0 && buffer.length > 0) void flush();
		};

		const scheduleFlush = (delayMs = this.flushIntervalMs) => {
			if (closed) return;
			if (flushTimer) clearTimeout(flushTimer);
			flushTimer = setTimeout(flush, delayMs);
		};
		const quietMs = Math.max(MIN_FLUSH_QUIET_MS, this.flushIntervalMs / 10);
		// When the interval after the first buffered result ends
		let flushBy = 0;

		try {
			for await (const result of source) {
				buffer.push(result);

				// Every result restarts the quiet time, but only the first one the interval
				if (!flushTimer) flushBy = Date.now() + this.flushIntervalMs;
				scheduleFlush(Math.min(quietMs, Math.max(flushBy - Date.now(), 0)));

				// With a backlog (the last claim came back full), results wait for a full batch, a pause
				// between results or the interval, so each statement settles many. Without one, a result
				// settles at once unless a flush is running; those that arrive meanwhile go into the next.
				if (buffer.length >= this.flushBatchSize) await flush();
				else if (this.eagerFlush && inFlight === 0) void flush();
			}
		} finally {
			closed = true;
			this.flushNow = noop;
			if (flushTimer) clearTimeout(flushTimer);
			// The worker signal is aborted on stop, so retries get their own deadline. Results that
			// still cannot be settled fail the worker's stop.
			const timer = setTimeout(
				() => finalDeadline.abort(new Error("The final flush did not settle in time")),
				FINAL_FLUSH_TIMEOUT_MS,
			);
			try {
				await flushing;
				await send(finalDeadline.signal);
			} finally {
				clearTimeout(timer);
			}
		}
	}

	// A newer claim of the same execution stays held
	private release(executionId: string, claimToken: string): void {
		if (this.held.get(executionId) !== claimToken) return;
		this.held.delete(executionId);
		this.settlements++;
		this.limitWakes?.settled(executionId);
		this.settlementWaiter?.resolve();
		this.settlementWaiter = null;
	}

	private waitForSettlement(): Promise<void> {
		this.settlementWaiter ||= new Deferred<void>();
		return this.settlementWaiter.promise;
	}

	private get abortController(): AbortController {
		if (!this._abortController) {
			throw new Error("Worker is not running");
		}
		return this._abortController;
	}

	private get signal(): AbortSignal {
		return this.abortController.signal;
	}
}
