/**
 * Workflows in the shape of Cloudflare Workflows, on top of Postgres Conductor tasks.
 *
 * A workflow is an ordinary task: define it with `defineTask()` (its payload is the workflow's
 * params, its returns the output), implement it as a `WorkflowEntrypoint` class, and register it
 * with `conductor.createTask(definition, { invocable: true }, workflow(MyWorkflow))`. A
 * `workflowBinding()` creates, finds and controls its instances like a Cloudflare binding.
 */
import { randomUUID } from "node:crypto";
import type { Conductor } from "./conductor.js";
import type { ExecutionInfo, JsonValue } from "./database-client.js";
import { parseDuration, type DurationInput } from "./lib/duration.js";
import { coerceError } from "./lib/coerce-error.js";
import { isPermanentError, PermanentError } from "./permanent-error.js";
import type {
	FindTaskByIdentifier,
	InferPayloadInput,
	InferReturns,
	TaskDefinition,
	TaskName,
	TaskRef,
} from "./task-definition.js";
import { WaitForEventTimeoutError, type TaskContext } from "./task-context.js";

/**
 * A duration: milliseconds, a Postgres Conductor duration (`"10s"`, `"5m"`), or a Cloudflare
 * style one (`"10 seconds"`, `"1 day"`)
 */
export type WorkflowDuration = number | string;

export type WorkflowBackoff = "constant" | "linear" | "exponential";

export type WorkflowStepConfig = {
	retries?: { limit: number; delay: WorkflowDuration; backoff?: WorkflowBackoff };
	timeout?: WorkflowDuration;
};

/** Defaults of `step.do()`, as in Cloudflare Workflows */
export const DEFAULT_STEP_CONFIG = {
	retries: { limit: 5, delay: 10_000, backoff: "exponential" },
	timeout: "10 minutes",
} as const satisfies WorkflowStepConfig;

/** Timeout of `step.waitForEvent()` without one, as in Cloudflare Workflows */
export const DEFAULT_EVENT_TIMEOUT = "24 hours";

export type WorkflowEvent<Params> = {
	payload: Readonly<Params>;
	/** When the instance was created */
	timestamp: Date;
	instanceId: string;
};

export type WorkflowStepEvent<T> = {
	payload: Readonly<T>;
	/** When the event was sent */
	timestamp: Date;
	type: string;
};

export type WorkflowStep = {
	/**
	 * Run `callback` once and save its result under `name`. A callback that throws is retried
	 * with the config's backoff (5 times, from 10 seconds, by default); once the tries are used up,
	 * the error is thrown, now and on every replay. A `NonRetryableError` is thrown at once.
	 */
	do<T extends JsonValue | void>(name: string, callback: () => Promise<T> | T): Promise<T>;
	do<T extends JsonValue | void>(
		name: string,
		config: WorkflowStepConfig,
		callback: () => Promise<T> | T,
	): Promise<T>;
	sleep(name: string, duration: WorkflowDuration): Promise<void>;
	sleepUntil(name: string, timestamp: Date | number): Promise<void>;
	/**
	 * Wait for the next event of `type` sent to this instance (`instance.sendEvent()`), including
	 * one sent before the wait. Each wait takes one event. Throws a `WaitForEventTimeoutError`
	 * after `timeout` (24 hours by default).
	 */
	waitForEvent<T = JsonValue>(
		name: string,
		options: { type: string; timeout?: WorkflowDuration },
	): Promise<WorkflowStepEvent<T>>;
};

/** What a workflow uses of its task context; `this.ctx` of a `WorkflowEntrypoint` */
export type WorkflowTaskContext = Pick<
	TaskContext,
	"step" | "sleep" | "waitForAny" | "executionId" | "createdAt" | "dedupeKey" | "signal" | "logger"
>;

declare const workflowTypes: unique symbol;

/** A workflow: `run()` is the handler of each of its instances */
export abstract class WorkflowEntrypoint<Env = unknown, Params = unknown, Output = unknown> {
	/** Type only: the class's type arguments, read by `workflow()` */
	declare readonly [workflowTypes]?: { env: Env; params: Params; output: Output };

	constructor(
		/** The task context of the attempt, for what the workflow API does not cover */
		protected readonly ctx: WorkflowTaskContext,
		protected readonly env: Env,
	) {}

	abstract run(event: Readonly<WorkflowEvent<Params>>, step: WorkflowStep): Promise<Output>;
}

/** Fails a step without retries, or the instance when `run()` throws it */
export class NonRetryableError extends PermanentError {
	constructor(message: string, options?: ErrorOptions) {
		super(message, options);
		this.name = "NonRetryableError";
	}
}

const UNITS: Record<string, number> = {
	millisecond: 1,
	second: 1_000,
	minute: 60_000,
	hour: 3_600_000,
	day: 86_400_000,
	week: 7 * 86_400_000,
	month: 30 * 86_400_000,
	year: 365 * 86_400_000,
};

/** Parse a workflow duration into milliseconds */
export function parseWorkflowDuration(value: WorkflowDuration): number {
	if (typeof value === "number") return parseDuration(value);
	const match =
		/^\s*(\d+(?:\.\d+)?)\s*(millisecond|second|minute|hour|day|week|month|year)s?\s*$/.exec(value);
	if (!match) return parseDuration(value as DurationInput);
	return parseDuration(Number(match[1]) * (UNITS[match[2] as string] as number));
}

// What a step whose callback threw a NonRetryableError saves, so a replay throws it again
const NON_RETRYABLE = "pgconductor.non-retryable";
type NonRetryable = { [NON_RETRYABLE]: { message: string } };

function isNonRetryable(value: unknown): value is NonRetryable {
	return typeof value === "object" && value !== null && NON_RETRYABLE in value;
}

// Event ids carry the time they were sent: a winner is memoized with its id
const EVENT_ID = /^workflow-event:(\d+):/;

function createStep(ctx: WorkflowTaskContext): WorkflowStep {
	async function run<T extends JsonValue | void>(
		name: string,
		config: WorkflowStepConfig,
		callback: () => Promise<T> | T,
	): Promise<T> {
		const retries = { ...DEFAULT_STEP_CONFIG.retries, ...config.retries };
		const result = await ctx.step<T | NonRetryable>(
			name,
			{
				retries: {
					limit: retries.limit,
					delay: parseWorkflowDuration(retries.delay),
					backoff: retries.backoff,
				},
				timeout: parseWorkflowDuration(config.timeout || DEFAULT_STEP_CONFIG.timeout),
			},
			async () => {
				try {
					return await callback();
				} catch (err) {
					if (err instanceof NonRetryableError || isPermanentError(err)) {
						return { [NON_RETRYABLE]: { message: coerceError(err).message } };
					}
					throw err;
				}
			},
		);
		if (isNonRetryable(result)) throw new NonRetryableError(result[NON_RETRYABLE].message);
		return result as T;
	}

	return {
		do<T extends JsonValue | void>(
			name: string,
			configOrCallback: WorkflowStepConfig | (() => Promise<T> | T),
			maybeCallback?: () => Promise<T> | T,
		): Promise<T> {
			return typeof configOrCallback === "function"
				? run(name, {}, configOrCallback)
				: run(name, configOrCallback, maybeCallback as () => Promise<T> | T);
		},
		sleep: (name, duration) => ctx.sleep(name, parseWorkflowDuration(duration)),
		sleepUntil: (name, timestamp) =>
			ctx.sleep(name, Math.max(0, new Date(timestamp).getTime() - Date.now())),
		async waitForEvent<T>(name: string, options: { type: string; timeout?: WorkflowDuration }) {
			const winner = await ctx.waitForAny(
				name,
				{ event: { signal: options.type, consume: true } },
				{ timeout: parseWorkflowDuration(options.timeout || DEFAULT_EVENT_TIMEOUT) },
			);
			if (winner.key === "timeout") throw new WaitForEventTimeoutError(name);
			const sentAt = EVENT_ID.exec(winner.signal.id)?.[1];
			return {
				payload: winner.signal.payload as T,
				timestamp: sentAt ? new Date(Number(sentAt)) : ctx.createdAt,
				type: winner.signal.name,
			};
		},
	} as WorkflowStep;
}

type WorkflowClass<W, Env> = new (ctx: WorkflowTaskContext, env: Env) => W;

// Read from the class rather than from where the handler is passed: a method parameter is checked
// bivariantly, so a context could otherwise give the class params it does not take
type TypesOf<W> = W extends { readonly [workflowTypes]?: infer T } ? T : never;
type ParamsOf<W> = TypesOf<W> extends { params: infer Params } ? Params : never;
type OutputOf<W> = TypesOf<W> extends { output: infer Output } ? Output : never;
type EnvOf<W> = TypesOf<W> extends { env: infer Env } ? Env : never;

/**
 * The task handler that runs a workflow class: pass it to `conductor.createTask()`. Each attempt
 * constructs the class with the task context and `env`. An error `run()` throws fails the
 * instance without retries, as in Cloudflare Workflows; only steps retry.
 */
export function workflow<W extends WorkflowEntrypoint<any, any, any>>(
	Workflow: WorkflowClass<W, EnvOf<W>>,
	...[env]: undefined extends EnvOf<W> ? [env?: EnvOf<W>] : [env: EnvOf<W>]
): (event: { payload: ParamsOf<W> }, ctx: WorkflowTaskContext) => Promise<OutputOf<W>> {
	return async (event, ctx) => {
		const instance = new Workflow(ctx, env as EnvOf<W>);
		try {
			const workflowEvent: WorkflowEvent<ParamsOf<W>> = {
				payload: event.payload,
				timestamp: ctx.createdAt,
				instanceId: ctx.dedupeKey || ctx.executionId,
			};
			return (await instance.run(workflowEvent, createStep(ctx))) as OutputOf<W>;
		} catch (err) {
			// An attempt that is stopping fails as it would without the workflow
			if (ctx.signal.aborted || isPermanentError(err)) throw err;
			throw new PermanentError(coerceError(err).message, { cause: err });
		}
	};
}

export type InstanceStatus<Output = unknown> = {
	status:
		| "queued"
		| "running"
		| "paused"
		| "errored"
		| "terminated"
		| "complete"
		| "waiting"
		| "waitingForPause"
		| "unknown";
	error?: string;
	output?: Output;
};

export type WorkflowInstance<Output = unknown> = {
	/** The id the instance was created with */
	readonly id: string;
	/** The id of the execution that runs it */
	readonly executionId: string;
	status(): Promise<InstanceStatus<Output>>;
	/** Stop claiming it; a running instance stops at its next step */
	pause(): Promise<void>;
	resume(): Promise<void>;
	/** Cancel it; a running instance stops at its next step */
	terminate(): Promise<void>;
	/** Send an event that the next `step.waitForEvent()` of its type receives */
	sendEvent(event: { type: string; payload?: JsonValue }): Promise<void>;
};

export type Workflow<Params, Output> = {
	/**
	 * Start an instance. Its id is `id`, or a random one. Throws when an instance with the id
	 * exists, also one that ended and is still kept by retention.
	 */
	create(options?: { id?: string; params?: Params }): Promise<WorkflowInstance<Output>>;
	createBatch(batch: { id?: string; params?: Params }[]): Promise<WorkflowInstance<Output>[]>;
	/** Throws when no instance has the id */
	get(id: string): Promise<WorkflowInstance<Output>>;
};

// The conductor calls a binding makes, with the types they have for any task
type BindingConductor = {
	invoke(
		task: { name: string; queue?: string },
		payload: unknown,
		opts: { dedupe_key: string },
	): Promise<string | null>;
	getExecution(lookup: {
		task: { name: string; queue?: string };
		dedupeKey: string;
	}): Promise<ExecutionInfo<unknown, unknown, unknown, unknown> | null>;
	getSteps(executionId: string): Promise<{ count: number }>;
	signal(
		executionId: string,
		signal: { name: string; id: string; payload?: JsonValue },
	): Promise<boolean>;
	cancel(executionId: string, options?: { reason?: string }): Promise<boolean>;
	pause(executionId: string): Promise<boolean>;
	resume(executionId: string): Promise<boolean>;
};

async function statusOf<Output>(
	conductor: BindingConductor,
	execution: ExecutionInfo<unknown, unknown, unknown, unknown> | null,
): Promise<InstanceStatus<Output>> {
	if (!execution) return { status: "unknown" };
	switch (execution.status) {
		case "completed":
			return { status: "complete", output: execution.result as Output };
		case "cancelled":
			return { status: "terminated", error: execution.error || undefined };
		case "failed":
			return { status: "errored", error: execution.error || undefined };
		case "running":
			return { status: execution.pausedAt ? "waitingForPause" : "running" };
		case "pending": {
			if (execution.pausedAt) return { status: "paused" };
			if (execution.waitingStepKey) return { status: "waiting" };
			const { count } = await conductor.getSteps(execution.id);
			return { status: count > 0 ? "waiting" : "queued" };
		}
	}
}

/**
 * A Cloudflare-style binding to the instances of a workflow task. Instance ids are the dedupe
 * keys of its executions.
 */
export function workflowBinding<
	Tasks extends readonly TaskDefinition<string, any, any, string>[],
	TName extends TaskName<Tasks>,
	TQueue extends string = "default",
>(
	conductor: Conductor<any, any, any, Tasks, any, any, any>,
	task: TaskRef<Tasks, TName, TQueue>,
): Workflow<
	InferPayloadInput<FindTaskByIdentifier<Tasks, TName, TQueue>>,
	InferReturns<FindTaskByIdentifier<Tasks, TName, TQueue>>
> {
	type Output = InferReturns<FindTaskByIdentifier<Tasks, TName, TQueue>>;
	const api: BindingConductor = conductor as BindingConductor;
	const ref = { name: task.name, queue: (task as { queue?: string }).queue };
	const lookup = (id: string) => api.getExecution({ task: ref, dedupeKey: id });

	const handle = (id: string, executionId: string): WorkflowInstance<Output> => ({
		id,
		executionId,
		status: async () => statusOf<Output>(api, await lookup(id)),
		pause: async () => {
			await api.pause(executionId);
		},
		resume: async () => {
			await api.resume(executionId);
		},
		terminate: async () => {
			await api.cancel(executionId, { reason: "terminated" });
		},
		sendEvent: async ({ type, payload }) => {
			const sent = await api.signal(executionId, {
				name: type,
				id: `workflow-event:${Date.now()}:${randomUUID()}`,
				payload: payload === undefined ? null : payload,
			});
			if (!sent) throw new Error(`Workflow instance ${id} is not running`);
		},
	});

	const create = async ({ id = randomUUID(), params }: { id?: string; params?: unknown } = {}) => {
		// An invoke with the key of a running execution would supersede it
		if (await lookup(id)) throw new Error(`Workflow instance ${id} already exists`);
		const executionId = await api.invoke(ref, params === undefined ? {} : params, {
			dedupe_key: id,
		});
		if (!executionId) throw new Error(`Workflow instance ${id} was not created`);
		return handle(id, executionId);
	};

	return {
		create,
		createBatch: async (batch) => {
			const instances: WorkflowInstance<Output>[] = [];
			for (const options of batch) instances.push(await create(options));
			return instances;
		},
		get: async (id) => {
			const execution = await lookup(id);
			if (!execution) throw new Error(`Workflow instance ${id} not found`);
			return handle(id, execution.id);
		},
	};
}
