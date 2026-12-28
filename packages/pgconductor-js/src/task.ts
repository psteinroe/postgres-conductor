import type { StandardSchemaV1 } from "@standard-schema/spec";
import type {
	NonEmptyArray,
	Trigger,
	HasInvocable,
	HasCron,
	HasCustomEvent,
	CronTrigger,
	TaskDefinition,
} from "./task-definition.js";
import type {
	EventDefinition,
	FindEventByIdentifier,
	InferEventPayload,
} from "./event-definition.js";
import type { SelectedRow } from "./select-columns.js";
import type { PermanentError } from "./permanent-error.js";
import * as assert from "./lib/assert.js";
import { compileEventTriggers, type CompiledEventTrigger } from "./event-trigger-validation.js";

export type TaskIdentifier<TName extends string = string, TQueue extends string = "default"> = {
	readonly name: TName;
	readonly queue?: TQueue;
};

export type BatchConfig = {
	size: number;
	timeoutMs: number;
};

export type DeadLetterConfiguration<TPayload extends object = object> = {
	readonly queue: string;
	readonly task?: Task<string, string, TPayload, object | void, object, unknown>;
};

export type TaskConfiguration<
	TName extends string = string,
	TQueue extends string = "default",
	TPayload extends object = object,
> = TaskIdentifier<TName, TQueue> & {
	maxAttempts?: number;
	timeoutMs?: number;
	window?: [string, string];
	/** When to remove completed executions, with their result and steps (default: `false`, kept forever) */
	removeOnComplete?: RetentionSettings;
	/** When to remove permanently failed executions, with their steps (default: `false`, kept forever) */
	removeOnFail?: RetentionSettings;
	concurrency?: number;
	groupConcurrency?: number;
	batch?: BatchConfig;
	deadLetter?: DeadLetterConfiguration<TPayload>;
	/**
	 * Run the task as an actor: a returning handler ends an activation, and the execution sleeps
	 * until a signal or its alarm (`ctx.setAlarm()`) starts the next one. It completes only
	 * through `ctx.complete()`.
	 */
	actor?: boolean;
};

/** Type-level validation for a dead-letter destination. */
type ExactType<TLeft, TRight> = [TLeft] extends [TRight]
	? [TRight] extends [TLeft]
		? true
		: false
	: false;

type ValidateDeadLetterTarget<TTarget, TPayload extends object, TQueue> =
	TTarget extends Task<any, infer TTargetQueue, infer TTargetPayload, any, any, any>
		? TPayload extends TTargetPayload
			? ExactType<TQueue, TTargetQueue> extends true
				? unknown
				: "deadLetter.queue must match deadLetter.task.queue"
			: "deadLetter.task must accept the source task payload"
		: "deadLetter.task must be a Task";

export type ValidateDeadLetterConfiguration<T, TPayload extends object> = T extends {
	readonly deadLetter: infer TDeadLetter;
}
	? TDeadLetter extends { readonly queue: infer TQueue }
		? TQueue extends string
			? TDeadLetter extends { readonly task: infer TTarget }
				? ValidateDeadLetterTarget<TTarget, TPayload, TQueue>
				: unknown
			: "deadLetter.queue must be a string"
		: "deadLetter must include a queue string"
	: unknown;

export type RetentionSettings = boolean | { days: number };

/**
 * Standard Schemas the worker validates the payload and return value of every execution with,
 * `ctx.setState()` and `ctx.updateState()` the state, and `ctx.onSignal()` and `ctx.waitForAny()`
 * the signals received.
 */
export type TaskRuntimeSchemas = {
	readonly payload?: StandardSchemaV1;
	readonly returns?: StandardSchemaV1;
	readonly state?: StandardSchemaV1;
	/** Schemas of the signals the task declares, by name: handlers receive their output */
	readonly signals?: unknown;
};

export type TaskEvent<P extends object = object> =
	| { name: "pgconductor.cron" }
	| { name: "pgconductor.invoke"; payload: P };

// Extract cron triggers from array
type ExtractCronTriggers<TTriggers> = TTriggers extends readonly any[]
	? Extract<TTriggers[number], CronTrigger>
	: TTriggers extends CronTrigger
		? TTriggers
		: never;

// Extract custom event triggers from array.
type ExtractCustomEventTriggers<TTriggers> = TTriggers extends readonly any[]
	? Extract<TTriggers[number], { event: string }>
	: TTriggers extends { event: string }
		? TTriggers
		: never;

// Build cron event union from triggers (extracts schedule names)
type CronEventUnion<TTriggers> =
	ExtractCronTriggers<TTriggers> extends infer T
		? T extends { name: infer TName extends string }
			? { name: TName }
			: never
		: never;

// Build custom event union from triggers
type CustomEventUnion<TTriggers, Events extends readonly EventDefinition<string, any, any>[]> =
	ExtractCustomEventTriggers<TTriggers> extends infer T
		? T extends { event: infer TName extends string }
			? FindEventByIdentifier<Events, TName> extends infer TEvent
				? TEvent extends EventDefinition<string, any, any>
					? T extends { fields: infer TFields extends string }
						? {
								name: TName;
								payload: SelectedRow<InferEventPayload<TEvent>, TFields>;
								/** The event's id, as `emit()` returned it */
								id: string;
							}
						: { name: TName; payload: InferEventPayload<TEvent>; id: string }
					: { name: TName; payload: {}; id: string }
				: { name: TName; payload: {}; id: string }
			: never
		: never;

// Conditional event type based on triggers
export type TaskEventFromTriggers<
	TTriggers,
	TPayload extends object,
	Events extends readonly EventDefinition<string, any, any>[] = [],
> =
	| (HasInvocable<TTriggers> extends true
			? { name: "pgconductor.invoke"; payload: TPayload }
			: never)
	| (HasCron<TTriggers> extends true ? CronEventUnion<TTriggers> : never)
	| (HasCustomEvent<TTriggers> extends true ? CustomEventUnion<TTriggers, Events> : never);

// Conditional execute function type based on whether task has batch config
export type ExecuteFunction<
	EventType,
	Returns extends object | void,
	Context extends object,
	HasBatch extends boolean = false,
> = HasBatch extends true
	? Returns extends void
		? (events: EventType[], context: Context) => Promise<void | (PermanentError | undefined)[]>
		: (events: EventType[], context: Context) => Promise<(Returns | PermanentError)[]>
	: (event: EventType, context: Context) => Promise<Returns>;

// Represents a task definition that can be invoked or triggered by events
export class Task<
	Key extends string = string,
	Queue extends string = "default",
	Payload extends object = object,
	Returns extends object | void = void,
	Context extends object = object,
	EventType = TaskEvent<Payload>,
> {
	public readonly name: Key;
	public readonly queue: Queue;
	public readonly maxAttempts?: number;
	public readonly timeoutMs?: number;
	public readonly window?: [string, string];
	public readonly removeOnComplete: RetentionSettings;
	public readonly removeOnFail: RetentionSettings;
	public readonly concurrency?: number;
	public readonly groupConcurrency?: number;
	public readonly batch?: BatchConfig;
	public readonly deadLetter?: DeadLetterConfiguration<Payload>;
	public readonly actor: boolean;

	public readonly triggers: NonEmptyArray<Trigger>;
	public readonly eventTriggers: CompiledEventTrigger[];

	constructor(
		definition: TaskConfiguration<Key, Queue, Payload>,
		triggers: NonEmptyArray<Trigger> | Trigger,
		public readonly execute: ExecuteFunction<EventType, Returns, Context>,
		public readonly eventDefinitions: readonly EventDefinition<string, any, any>[] = [],
		public readonly metadataSchema?: StandardSchemaV1<unknown, object>,
		public readonly schemas: TaskRuntimeSchemas = {},
		/** The conductor's task catalog, for the state schemas of the tasks `ctx.signalWithStart()` targets */
		public readonly taskDefinitions: readonly TaskDefinition<
			string,
			unknown,
			unknown,
			string
		>[] = [],
	) {
		const { name, queue, ...config } = definition;
		this.name = name;
		this.queue = (queue || "default") as Queue;

		this.maxAttempts = config.maxAttempts;
		this.timeoutMs = assert.positiveInteger(config.timeoutMs, "timeoutMs");
		this.window = config.window;
		this.removeOnComplete = config.removeOnComplete ?? false;
		this.removeOnFail = config.removeOnFail ?? false;
		this.concurrency = assert.positiveInteger(config.concurrency, "concurrency");
		this.groupConcurrency = assert.positiveInteger(config.groupConcurrency, "groupConcurrency");
		this.batch = config.batch;
		this.deadLetter = config.deadLetter;
		this.actor = config.actor || false;
		if (this.actor && this.batch) {
			throw new Error("An actor cannot process batches");
		}
		if (
			this.deadLetter?.queue === this.queue &&
			(this.deadLetter.task?.name || this.name) === this.name
		) {
			throw new Error("A task cannot dead-letter directly to itself");
		}

		this.triggers = Array.isArray(triggers) ? triggers : [triggers];
		for (const trigger of this.triggers) {
			// It separates the parts of an occurrence's dedupe key
			if ("cron" in trigger && trigger.name?.includes("::")) {
				throw new Error("cron trigger name cannot contain '::'");
			}
		}
		this.eventTriggers = compileEventTriggers(this.triggers, eventDefinitions);
	}

	static create<
		Key extends string,
		Queue extends string,
		Payload extends object,
		Returns extends object | void,
		Context extends object,
		EventType,
	>(
		definition: TaskConfiguration<Key, Queue, Payload>,
		triggers: NonEmptyArray<Trigger> | Trigger,
		execute: ExecuteFunction<EventType, Returns, Context>,
		eventDefinitions: readonly EventDefinition<string, any, any>[] = [],
		metadataSchema?: StandardSchemaV1<unknown, object>,
		schemas: TaskRuntimeSchemas = {},
		taskDefinitions: readonly TaskDefinition<string, unknown, unknown, string>[] = [],
	): Task<Key, Queue, Payload, Returns, Context, EventType> {
		return new Task<Key, Queue, Payload, Returns, Context, EventType>(
			definition,
			triggers,
			execute,
			eventDefinitions,
			metadataSchema,
			schemas,
			taskDefinitions,
		);
	}
}

export type AnyTask = Task<string, string, any, any, any, any>; // Task<Key, Queue, ...>

// Type-level check that all tasks in array belong to a specific queue
export type ValidateTasksQueue<
	TQueue extends string,
	TTasks extends readonly Task<any, any, any, any, any, any>[],
> = TTasks extends readonly Task<any, infer Q, any, any, any, any>[]
	? Q extends TQueue
		? TTasks
		: `All tasks must belong to queue "${TQueue}". Found task with queue "${Q & string}".`
	: TTasks;
