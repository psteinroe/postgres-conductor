import type { StandardSchemaV1 } from "@standard-schema/spec";
import type {
	DatabaseClient,
	EventInfo,
	Execution,
	ExecutionInfo,
	ListenerInfo,
	Payload,
	DeadLetterMetadata,
	EventWaitResult,
	ExecutionOutcome,
	JsonValue,
	OnSettledSpec,
} from "./database-client.js";
import { MAX_SLOT_RETRIES, nextCronOccurrence } from "./lib/cron.js";
import type { Clock } from "./lib/clock.js";
import type {
	TaskDefinition,
	TaskName,
	FindTaskByIdentifier,
	QueueRef,
	TaskRef,
	InferPayloadInput,
	InferReturns,
	InferSignalInputs,
	InferStateInput,
	SettledSignal,
	SignalPayload,
} from "./task-definition.js";
import {
	checkPayload,
	parseSettledSignal,
	parseSignalPayload,
	SETTLED_SIGNAL,
	signalsOf,
	validateState,
} from "./task-definition.js";
import type { TaskIdentifier } from "./task.js";
import type { Logger } from "./lib/logger.js";
import { WindowChecker } from "./lib/window-checker.js";
import type { TypedAbortController } from "./lib/typed-abort-controller.js";
import { parseDuration, type DurationInput } from "./lib/duration.js";
import { SpanKind } from "@opentelemetry/api";
import type { Telemetry, TraceContextCarrier } from "./telemetry.js";
import {
	validateEventPayload,
	type EventDefinition,
	type EventName,
	type FindEventByIdentifier,
	type InferEventPayload,
	type FilterForEvent,
} from "./event-definition.js";
import { compileEventFilter, compileListens, type Listen } from "./event-trigger-validation.js";
import type { StartedExecution, StepsInfo } from "./query-builder.js";
import { validateSchema } from "./lib/validate-schema.js";
import { coerceError } from "./lib/coerce-error.js";
import { isPermanentError } from "./permanent-error.js";
import {
	hangUpSignalHandler,
	type ReceivedSignal,
	type SignalHandler,
	type SignalInbox,
} from "./signal-inbox.js";
import {
	eventFilter,
	readEvents,
	readExecution,
	readExecutions,
	readListeners,
	readSteps,
	type EventQuery,
	type ExecutionLookup,
	type ExecutionQuery,
	type StepsQuery,
	type TaskExecutionInfo,
	type TaskListenerInfo,
} from "./reads.js";

/** Why an attempt was aborted, read from its abort controller and never from handler output */
export type TaskAbortReasons =
	// if cancelled by a user
	| { reason: "cancelled" }
	// the database already released the task, or the attempt no longer holds its claim
	| { reason: "suspended" }
	// the task is released
	| {
			reason: "released";
			reschedule_in_ms: number | "infinity";
			step_key?: string;
	  }
	// the task ran longer than its timeoutMs
	| { reason: "timed-out" }
	// a signal handler threw; a PermanentError fails the execution without retries
	| { reason: "signal-failed"; error: string; permanent: boolean }
	// the handler completed the execution with ctx.complete()
	| { reason: "completed"; result: unknown }
	// the task invoked a child
	| {
			reason: "child-invocation";
			timeout_ms: number | "infinity";
			step_key: string;
			task: TaskIdentifier<string, string>;
			payload: Payload | null;
			group?: string | null;
			trace_context: TraceContextCarrier | null;
			metadata: Payload | null;
	  };

export class WaitForEventTimeoutError extends Error {
	readonly code = "PGCONDUCTOR_WAIT_FOR_EVENT_TIMEOUT";
	constructor(public readonly stepKey: string) {
		super(`Timed out waiting for event at step "${stepKey}"`);
		this.name = "WaitForEventTimeoutError";
	}
}

/** A durable event subscription created by `ctx.subscribe()`. */
export type EventSubscription<TEvent> = {
	/** The step key the subscription is memoized under. */
	readonly key: string;
	/**
	 * Resolve with the matching event kept since the subscription, suspending
	 * until one arrives. The timeout starts when `wait()` is first called.
	 */
	wait(options?: { timeout?: DurationInput }): Promise<TEvent>;
};

/**
 * A `ctx.waitForAny()` branch that waits for an execution to settle. Pass its task to type
 * the result; an execution of another task is not found.
 */
export type ExecutionBranch = { execution: string; task?: TaskIdentifier<string, string> };

declare const signalPayload: unique symbol;

/**
 * A `ctx.waitForAny()` branch that waits for a signal with this name. Unless it has `consume`,
 * it does not consume the signal: `ctx.onSignal()` handlers still receive it, and it stays
 * undelivered for later waits until one does. The winner carries the signal's payload,
 * typed by the task's declaration of the signal when it declares one. Annotate the branch as
 * `SignalBranch<T>` to type another; that is not checked, like the type of a `ctx.onSignal<T>()`
 * handler.
 */
export type SignalBranch<TPayload = JsonValue> = {
	signal: string;
	/**
	 * Take the signal that wins the branch: it is marked delivered, so no later wait wins with it
	 * and no `ctx.onSignal()` handler receives it afterwards
	 */
	consume?: boolean;
	/** Type only: the payload type of the signal that wins this branch */
	readonly [signalPayload]?: TPayload;
};

type SignalBranchPayload<TBranch, TSignals> = typeof signalPayload extends keyof TBranch
	? TBranch extends { readonly [signalPayload]?: infer TPayload }
		? unknown extends TPayload
			? JsonValue
			: TPayload
		: JsonValue
	: // Not annotated: the task's declaration of the signal, if it has one
		TBranch extends { signal: infer TName extends string }
		? SignalPayload<TSignals, TName>
		: JsonValue;

type ExecutionBranchResult<
	TBranch,
	Tasks extends readonly TaskDefinition<string, any, any, string>[],
> = TBranch extends { task: { name: infer TName extends string } }
	? InferReturns<
			FindTaskByIdentifier<
				Tasks,
				TName,
				TBranch extends { task: { queue: infer TQueue extends string } } ? TQueue : "default"
			>
		>
	: unknown;

/** The branch of a `ctx.waitForAny()` that won, with its event or outcome, or the timeout. */
export type WaitForAnyResult<
	TBranches,
	Tasks extends readonly TaskDefinition<string, any, any, string>[] = readonly TaskDefinition<
		string,
		any,
		any,
		string
	>[],
	TSignals = {},
> =
	| {
			[K in keyof TBranches & string]: TBranches[K] extends EventSubscription<infer TEvent>
				? { key: K; event: TEvent }
				: TBranches[K] extends ExecutionBranch
					? { key: K; outcome: ExecutionOutcome<ExecutionBranchResult<TBranches[K], Tasks>> }
					: TBranches[K] extends SignalBranch
						? { key: K; signal: ReceivedSignal<SignalBranchPayload<TBranches[K], TSignals>> }
						: never;
	  }[keyof TBranches & string]
	| { key: "timeout" };

/**
 * Retries of a `ctx.step()` callback. Each retry runs in a later attempt of the execution, which
 * replays the handler up to the step; these attempts do not count against `maxAttempts`.
 */
export type StepRetries = {
	/** Tries after the first one; 0 fails the step on its first error */
	limit: number;
	/** Wait before the first retry; numbers are milliseconds */
	delay: DurationInput;
	/**
	 * How the wait grows with the n-th retry: `constant` (delay), `linear` (delay × n) or
	 * `exponential` (delay × 2^(n-1), the default)
	 */
	backoff?: "constant" | "linear" | "exponential";
};

export type StepOptions = {
	retries?: StepRetries;
	/**
	 * Fail a try of the callback that runs longer than this, and abort the `signal` it gets. The
	 * try fails at once; a callback that ignores the signal keeps running without its result being
	 * saved.
	 */
	timeout?: DurationInput;
};

/** What a `ctx.step()` callback gets */
export type StepRun = {
	/** The try of this step, from 1; only steps with `retries` try more than once per attempt chain */
	attempt: number;
	/** Aborted when the attempt ends, or when the step's `timeout` elapses */
	signal: AbortSignal;
};

/**
 * A step with `retries` failed on its last try. Its error is saved as the step's outcome, so a
 * replay throws this again without running the callback.
 */
export class StepFailedError extends Error {
	readonly code = "PGCONDUCTOR_STEP_FAILED";
	constructor(
		public readonly stepKey: string,
		public readonly attempts: number,
		message: string,
		/** `name` of the error the callback threw */
		public readonly errorName: string,
		options?: { cause?: unknown },
	) {
		super(message, options);
		this.name = "StepFailedError";
	}
}

/** A try of a step ran longer than its `timeout` */
export class StepTimeoutError extends Error {
	readonly code = "PGCONDUCTOR_STEP_TIMEOUT";
	constructor(
		public readonly stepKey: string,
		public readonly timeoutMs: number,
	) {
		super(`Step "${stepKey}" timed out after ${timeoutMs}ms`);
		this.name = "StepTimeoutError";
	}
}

type StoredStepFailure = { error: { message: string; name: string }; attempts: number };

/** A step's saved outcome: its result, or the error of its last try */
function storedStepOutcome<T>(key: string, stored: Payload | null): T {
	if (stored && typeof stored === "object" && "error" in stored) {
		const { error, attempts } = stored as StoredStepFailure;
		throw new StepFailedError(key, attempts, error.message, error.name);
	}
	return (stored as { result: T }).result;
}

/** The wait before the `failed`-th retry */
function stepRetryDelay(retries: StepRetries, failed: number): number {
	const delay = parseDuration(retries.delay);
	switch (retries.backoff || "exponential") {
		case "constant":
			return delay;
		case "linear":
			return delay * failed;
		case "exponential":
			return delay * 2 ** (failed - 1);
	}
}

/** How a step's callback ended, decided inside the tracked promise */
type StepOutcome<T> =
	| { value: T }
	| { error: Error }
	| { hangup: Extract<TaskAbortReasons, { reason: "suspended" | "released" }> };

export type TaskContextOptions = {
	abortController: TypedAbortController<TaskAbortReasons>;
	signal: AbortSignal;
	db: DatabaseClient;
	clock: Clock;
	execution: Execution;
	logger: Logger;
	eventDefinitions: readonly EventDefinition<string, any, any>[];
	metadataSchema?: StandardSchemaV1<unknown, object>;
	/** Schema of this execution's state, validated by `ctx.setState()` and `ctx.updateState()` */
	stateSchema?: StandardSchemaV1;
	/** Schemas of the signals this execution's task declares, parsed on receipt */
	signalSchemas?: unknown;
	/** The conductor's task catalog, for the state schemas of the tasks `ctx.signalWithStart()` targets */
	taskDefinitions?: readonly TaskDefinition<string, unknown, unknown, string>[];
	window?: [string, string];
	telemetry: Telemetry;
	signals: SignalInbox;
	/** Step callbacks and their saves in flight */
	steps: Set<Promise<unknown>>;
	/** The activation of an actor, with the alarm it set */
	actor?: { alarm: Date | null };
};

/** A signal sent to an execution with `conductor.signal()` or `signalWithStart()`. */
export type SignalMessage = {
	name: string;
	/** Identifies the signal: a signal id is stored once per execution */
	id: string;
	payload?: JsonValue;
};

/** Options of `conductor.signal()` and `ctx.sendSignal()`. */
export type SignalOptions = {
	/**
	 * Deliver the signal at this time: it is stored now, but neither reaches a handler nor wakes the
	 * execution before. A time that passed delivers it at once.
	 */
	at?: Date;
};

/** The open execution of a task holding `key`: the key `signalWithStart()` addresses it by. */
export type KeyedExecution<TName extends string = string, TQueue extends string = string> = {
	task: TaskIdentifier<TName, TQueue>;
	key: string;
};

/**
 * What Postgres Conductor does when an invoked execution settles for good: completes, fails
 * permanently, is cancelled or superseded. Activations of an actor that go idle, retries, sleeps
 * and suspensions do not settle it. `signal` sends the open execution of `task` holding `key` a
 * `pgconductor.settled` signal (`SettledSignal`) with id `pgconductor.settled:<execution id>`; when
 * no open execution holds the key, nothing is sent and none is started.
 */
export type OnSettled<TName extends string = string, TQueue extends string = string> = {
	signal: KeyedExecution<TName, TQueue>;
};

/** @internal The row's `on_settled` for `onSettled` */
export function onSettledSpec(onSettled: OnSettled | undefined): OnSettledSpec | null {
	if (!onSettled) return null;
	const { task, key } = onSettled.signal;
	return { signal: { task_key: task.name, queue: task.queue || "default", key } };
}

/** An execution of a task by its id: sending a signal to it checks that it belongs to the task. */
export type TaskExecution<TName extends string = string, TQueue extends string = string> = {
	task: TaskIdentifier<TName, TQueue>;
	id: string;
};

/**
 * Where `conductor.signal()` and `ctx.sendSignal()` send a signal: an execution by id, or one of
 * a task by id or by key, which types and validates the payload by the task's signals.
 */
export type SignalTarget<TName extends string = string, TQueue extends string = string> =
	| string
	| TaskExecution<TName, TQueue>
	| KeyedExecution<TName, TQueue>;

/**
 * A signal named `TName` sent to a task with the signal inputs `TSignals` (see
 * `InferSignalInputs`): its payload is typed by the task's declaration of the signal, and is
 * required unless that type takes `undefined`; any JSON value for a signal it does not declare.
 */
export type TaskSignalMessage<TSignals, TName extends string> = {
	name: TName;
	/** Identifies the signal: a signal id is stored once per execution */
	id: string;
} & (string extends TName
	? { payload?: JsonValue }
	: TName extends keyof TSignals
		? undefined extends TSignals[TName]
			? { payload?: TSignals[TName] }
			: { payload: TSignals[TName] }
		: { payload?: JsonValue });

/** The signal inputs of the task `TName` of queue `TQueue` in the catalog `Tasks`. */
export type TargetSignalInputs<
	Tasks extends readonly TaskDefinition<string, any, any, string>[],
	TName extends string,
	TQueue extends string,
> = InferSignalInputs<FindTaskByIdentifier<Tasks, TName, TQueue>>;

/** @internal Addresses a signal by execution id, by a task's execution id, or by key. */
export function signalTarget(
	target: SignalTarget,
):
	| { executionId: string; task?: { key: string; queue: string } }
	| { task: { key: string; queue: string }; key: string } {
	if (typeof target === "string") return { executionId: target };
	const task = { key: target.task.name, queue: target.task.queue || "default" };
	return "id" in target ? { executionId: target.id, task } : { task, key: target.key };
}

/**
 * @internal Throw if the payload of `signal` does not match the schema `task` declares for it in
 * the catalog `definitions`. The payload is sent as given: receivers parse it with the schema.
 */
export async function checkSignal(
	definitions: readonly TaskDefinition<string, unknown, unknown, string>[],
	task: TaskIdentifier<string, string> | undefined,
	signal: SignalMessage,
): Promise<void> {
	if (!task) return;
	const queue = task.queue || "default";
	const parsed = await parseSignalPayload(
		signalsOf(definitions, { name: task.name, queue }),
		task.name,
		signal.name,
		signal.payload,
	);
	if ("error" in parsed) throw new Error(parsed.error);
}

/** A signal as senders that name the task pass it: its payload typed by the task's declaration. */
export type SentSignal = { name: string; id: string; payload?: unknown };

/** @internal The signal to store: a payload a task's declaration typed is stored as JSON. */
export function sentSignal(signal: SentSignal): SignalMessage {
	// Typed by a signal schema's input or a `DefineTask` type rather than as JSON; stored as JSON
	return signal as SignalMessage;
}

type ScheduleOptions<Metadata> = {
	cron: string;
	priority?: number;
	group?: string;
	/** Metadata of every occurrence. Defaults to the metadata of this execution. */
	metadata?: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata);
};

function taskOf(task: { name: string; queue?: string }): { name: string; queue: string } {
	return { name: task.name, queue: task.queue || "default" };
}

/** @internal Throws when a context or middleware key would replace a member of the task context. */
export function checkContextKeys(added: object): void {
	for (const key of Object.keys(added))
		if (key in TaskContext.prototype)
			throw new Error(`Context key "${key}" is reserved: it is a member of the task context`);
}

// second argument for tasks
export class TaskContext<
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
	Metadata extends object = Payload,
	State extends object = Payload,
	Returns = unknown,
	/** Payload types of the signals the task declares, by name (see `InferSignals`) */
	Signals extends object = {},
	/** The state `setState()` takes: the input of the task's state schema (see `InferStateInput`) */
	StateInput extends object = State,
> {
	// ES private fields are no properties, so context and middleware keys cannot collide with them
	readonly #opts: TaskContextOptions;
	readonly #windowChecker?: WindowChecker;
	/** The last state write of this attempt: writes run one after another */
	#stateWrites: Promise<unknown> = Promise.resolve();
	#listensWrite: Promise<unknown> = Promise.resolve();

	constructor(opts: TaskContextOptions) {
		this.#opts = opts;
		if (opts.window) {
			this.#windowChecker = new WindowChecker(opts.window);
		}
	}

	static create<
		Tasks extends readonly TaskDefinition<string, any, any, string>[],
		Events extends readonly EventDefinition<string, any, any>[],
		Extra extends object,
	>(opts: TaskContextOptions, extra?: Extra): TaskContext<Tasks, Events> & Extra {
		const base = new TaskContext<Tasks, Events>(opts);
		if (extra) checkContextKeys(extra);
		return Object.assign(base, extra) as TaskContext<Tasks, Events> & Extra;
	}

	get logger(): Logger {
		return this.#opts.logger;
	}

	/** ID of this execution. */
	get executionId(): string {
		return this.#opts.execution.id;
	}

	/** The `dedupe_key` the execution was invoked with, or null */
	get dedupeKey(): string | null {
		return this.#opts.execution.dedupe_key || null;
	}

	/** Queue of this execution. */
	get queue(): string {
		return this.#opts.execution.queue;
	}

	/** When this execution was created. */
	get createdAt(): Date {
		return new Date(this.#opts.execution.created_at);
	}

	get signal(): AbortSignal {
		return this.#opts.signal;
	}

	/** Metadata of this execution, inherited from the event, parent or schedule that created it. */
	get metadata(): Readonly<Metadata> | undefined {
		return (this.#opts.execution.metadata || undefined) as Readonly<Metadata> | undefined;
	}

	/**
	 * What this execution tells others about itself: the last `ctx.setState()` or
	 * `ctx.updateState()`, or its initial state. Read as stored, not validated.
	 */
	get state(): Readonly<State> | null {
		return (this.#opts.execution.state || null) as Readonly<State> | null;
	}

	/**
	 * Names of this execution's listens in the order they were created: the ones it had when the
	 * attempt started, then as this attempt's `ctx.listen()` and `ctx.unlisten()` left them.
	 */
	get listens(): readonly string[] {
		return this.#opts.execution.listens;
	}

	/** Metadata describing the source execution when this is a DLQ delivery. */
	get deadLetter(): DeadLetterMetadata | null {
		const deadLetter = this.#opts.execution.dead_letter;
		return deadLetter ? { ...deadLetter, failedAt: new Date(deadLetter.failedAt) } : null;
	}

	/**
	 * Run `fn` and save its result under `name`. Retries and resumes return the saved result.
	 * `fn` runs again if the attempt ends before the result is saved, so external side effects
	 * need an idempotency key.
	 *
	 * Without `retries`, an error thrown by `fn` fails the attempt and nothing is saved. With
	 * `retries`, a failed try releases the execution for the next one after the backoff, without
	 * counting an attempt, and once the tries are used up the step's error is saved and thrown as
	 * a `StepFailedError`, now and on every replay. A `PermanentError` is never retried.
	 */
	async step<T extends JsonValue | void>(
		name: string,
		fn: (run: StepRun) => Promise<T> | T,
	): Promise<T>;
	async step<T extends JsonValue | void>(
		name: string,
		options: StepOptions,
		fn: (run: StepRun) => Promise<T> | T,
	): Promise<T>;
	async step<T extends JsonValue | void>(
		name: string,
		optionsOrFn: StepOptions | ((run: StepRun) => Promise<T> | T),
		maybeFn?: (run: StepRun) => Promise<T> | T,
	): Promise<T> {
		const [options, fn] =
			typeof optionsOrFn === "function"
				? [{} as StepOptions, optionsOrFn]
				: [optionsOrFn, maybeFn as (run: StepRun) => Promise<T> | T];
		const target = { executionId: this.#opts.execution.id, queue: this.#opts.execution.queue };
		const attemptsKey = `pgconductor.step-attempts:${name}`;

		// Check if step already completed, and how many of its tries failed
		const { cached, attempts } = options.retries
			? await this.#opts.db.loadRetriedStep(
					{ ...target, key: name, attemptsKey },
					{ signal: this.signal },
				)
			: {
					cached: await this.#opts.db.loadStep({ ...target, key: name }, { signal: this.signal }),
					attempts: null,
				};

		if (cached !== undefined) return storedStepOutcome<T>(name, cached);

		// After the read, so fn never starts once the attempt aborted
		await this.checkpoint();
		const failed = (attempts as { failures?: number } | null)?.failures || 0;

		// Execute and save. A cache hit intentionally has no span.
		return this.#opts.telemetry.trace({
			name: `step ${this.#opts.execution.task_key}`,
			kind: SpanKind.INTERNAL,
			attributes: {
				"pgconductor.task.name": this.#opts.execution.task_key,
				"pgconductor.step.name": name,
				"pgconductor.queue": this.#opts.execution.queue,
			},
			run: async () => {
				const fence = {
					...target,
					orchestratorId: this.#opts.execution.locked_by,
					claimToken: this.#opts.execution.claim_token,
				};
				const running = (async (): Promise<StepOutcome<T>> => {
					let result: T;
					try {
						result = await this.runStepFn(name, fn, failed + 1, options.timeout);
					} catch (err) {
						if (!options.retries || isPermanentError(err)) throw err;
						return this.failStepTry(name, attemptsKey, options.retries, failed + 1, err);
					}
					const saved = await this.#opts.db.saveStep(
						{ ...fence, key: name, result: { result: result as JsonValue } },
						{ signal: this.signal },
					);
					if (!saved) return { hangup: { reason: "suspended" } };
					// A concurrent step of the same name saved first; return its outcome, as replays do
					return saved.existing ? this.outcomeOf<T>(name, saved.existing) : { value: result };
				})();
				this.#opts.steps.add(running);
				const outcome = await running.finally(() => this.#opts.steps.delete(running));
				if ("hangup" in outcome) return this.abortAndHangup(outcome.hangup);
				if ("error" in outcome) throw outcome.error;
				return outcome.value;
			},
		});
	}

	private outcomeOf<T>(name: string, stored: Payload | null): StepOutcome<T> {
		try {
			return { value: storedStepOutcome<T>(name, stored) };
		} catch (error) {
			return { error: error as Error };
		}
	}

	/** Run one try of a step's callback, failing it with a `StepTimeoutError` after `timeout` */
	private async runStepFn<T>(
		name: string,
		fn: (run: StepRun) => Promise<T> | T,
		attempt: number,
		timeout: DurationInput | undefined,
	): Promise<T> {
		if (timeout === undefined) return fn({ attempt, signal: this.signal });
		const timeoutMs = parseDuration(timeout);
		// Aborted by whichever comes first, with its reason
		const controller = new AbortController();
		const forward = () => controller.abort(this.signal.reason);
		this.signal.addEventListener("abort", forward, { once: true });
		let timer: ReturnType<typeof setTimeout> | undefined;
		const timedOut = new Promise<never>((_, reject) => {
			timer = setTimeout(() => {
				const error = new StepTimeoutError(name, timeoutMs);
				controller.abort(error);
				reject(error);
			}, timeoutMs);
		});
		const running = (async () => fn({ attempt, signal: controller.signal }))();
		// A callback that ignores the signal settles later, unobserved
		running.catch(() => {});
		try {
			return await Promise.race([running, timedOut]);
		} finally {
			clearTimeout(timer);
			this.signal.removeEventListener("abort", forward);
		}
	}

	/**
	 * Record the `failed`-th failed try of a step with retries: release the execution for the next
	 * try after the backoff, or save the error once the tries are used up.
	 */
	private async failStepTry<T>(
		name: string,
		attemptsKey: string,
		retries: StepRetries,
		failed: number,
		err: unknown,
	): Promise<StepOutcome<T>> {
		const error = coerceError(err);
		const fence = {
			executionId: this.#opts.execution.id,
			queue: this.#opts.execution.queue,
			orchestratorId: this.#opts.execution.locked_by,
			claimToken: this.#opts.execution.claim_token,
		};
		if (failed > retries.limit) {
			const failure: StoredStepFailure = {
				error: { message: error.message, name: error.name },
				attempts: failed,
			};
			const saved = await this.#opts.db.saveStep(
				{ ...fence, key: name, result: failure },
				{ signal: this.signal },
			);
			if (!saved) return { hangup: { reason: "suspended" } };
			if (saved.existing) return this.outcomeOf<T>(name, saved.existing);
			return {
				error: new StepFailedError(name, failed, error.message, error.name, { cause: err }),
			};
		}
		this.#opts.logger.warn(
			`Step "${name}" failed (try ${failed} of ${retries.limit + 1}), retrying: ${error.message}`,
		);
		const saved = await this.#opts.db.putStep(
			{ ...fence, key: attemptsKey, result: { failures: failed, error: error.message } },
			{ signal: this.signal },
		);
		if (!saved) return { hangup: { reason: "suspended" } };
		return {
			hangup: { reason: "released", reschedule_in_ms: stepRetryDelay(retries, failed) },
		};
	}

	/**
	 * Hang up if `ctx.signal` is aborted or the task is outside its time window. Saves nothing:
	 * a released execution runs its handler again from the start.
	 */
	async checkpoint(): Promise<void> {
		// Check abort signal
		if (this.signal.aborted) {
			return this.abortAndHangup({
				reason: "released",
				reschedule_in_ms: 0,
			});
		}

		// Check window boundaries
		if (this.#windowChecker) {
			const now = this.#opts.clock.now();
			if (!this.#windowChecker.isWithinWindow(now)) {
				const nextRunAt = this.#windowChecker.getNextValidRunAt(now);
				const delay = Math.max(nextRunAt.getTime() - now.getTime(), 0);
				return this.abortAndHangup({
					reason: "released",
					reschedule_in_ms: delay,
				});
			}
		}
	}

	/** Suspend for `duration`; numbers are milliseconds. Memoized by `id`. */
	async sleep(id: string, duration: DurationInput): Promise<void> {
		// Check if we already slept
		const cached = await this.#opts.db.loadStep(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				key: id,
			},
			{ signal: this.signal },
		);

		if (cached !== undefined) {
			return; // Already slept, continue
		}

		return this.abortAndHangup({
			reason: "released",
			reschedule_in_ms: parseDuration(duration),
			step_key: id,
		});
	}

	async waitForEvent<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		stepKey: string,
		options: {
			event: TDef;
			filter?: FilterForEvent<TDef>;
			timeout?: DurationInput;
		},
	): Promise<{ name: TDef["name"]; payload: InferEventPayload<TDef> }> {
		const cached = (await this.#opts.db.loadStep(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				key: stepKey,
			},
			{ signal: this.signal },
		)) as EventWaitResult | undefined;
		const result = cached || (await this.registerEventWait(stepKey, options, true));
		if (!result) return this.abortAndHangup({ reason: "suspended" });
		if (result.status === "timed_out") throw new WaitForEventTimeoutError(stepKey);
		if (result.status === "closed") {
			throw new Error(`Event subscription "${stepKey}" was closed by ctx.waitForAny()`);
		}
		return result.event as { name: TDef["name"]; payload: InferEventPayload<TDef> };
	}

	/**
	 * Subscribe to a custom event without suspending. A matching event emitted
	 * after this resolves is kept for `wait()`, including events caused by steps
	 * that run in between. The subscription is memoized by the step key.
	 */
	async subscribe<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		stepKey: string,
		options: {
			event: TDef;
			filter?: FilterForEvent<TDef>;
		},
	): Promise<EventSubscription<{ name: TDef["name"]; payload: InferEventPayload<TDef> }>> {
		await this.registerEventWait(stepKey, options, false);
		return {
			key: stepKey,
			wait: ({ timeout } = {}) => this.waitForEvent<TName, TDef>(stepKey, { ...options, timeout }),
		};
	}

	/**
	 * Wait for the first of several branches, or the timeout: a `ctx.subscribe()`
	 * subscription receives an event, an `{ execution: id }` branch settles, or this
	 * execution receives a signal named by a `{ signal: name }` branch. A branch that
	 * already holds its event or outcome, or a signal whose handler has not returned,
	 * wins at once; when several do, the one stored first wins. Execution and signal
	 * branches are stored under `<stepKey>:<branch>`. All subscriptions are removed when the wait settles, and
	 * the winner is memoized by the step key.
	 */
	async waitForAny<
		const TBranches extends Record<
			string,
			EventSubscription<unknown> | ExecutionBranch | SignalBranch
		>,
	>(
		stepKey: string,
		branches: TBranches & { timeout?: never },
		options: { timeout?: DurationInput } = {},
	): Promise<WaitForAnyResult<TBranches, Tasks, Signals>> {
		// From the call on, no signal handler starts, and the one running is passed along: a signal
		// handled before the wait registers would neither win nor wake it
		let taking: Promise<void> | undefined;
		const result = await this.#opts.signals.hold(async (delivering) => {
			const raced = await (async () => {
				const cached = await this.#opts.db.loadStep(
					{
						executionId: this.#opts.execution.id,
						queue: this.#opts.execution.queue,
						key: stepKey,
					},
					{ signal: this.signal },
				);
				if (cached !== undefined) return cached;
				return this.#opts.db.registerEventRace(
					{
						executionId: this.#opts.execution.id,
						queue: this.#opts.execution.queue,
						taskKey: this.#opts.execution.task_key,
						stepKey,
						branches: Object.entries(branches).map(([key, branch]) =>
							"execution" in branch
								? {
										key,
										stepKey: `${stepKey}:${key}`,
										executionId: branch.execution,
										taskKey: branch.task?.name,
										queue: branch.task?.queue || "default",
									}
								: "signal" in branch
									? { key, stepKey: `${stepKey}:${key}`, signal: branch.signal }
									: { key, stepKey: branch.key },
						),
						timeoutMs: options.timeout === undefined ? null : parseDuration(options.timeout),
						orchestratorId: this.#opts.execution.locked_by,
						claimToken: this.#opts.execution.claim_token,
						deliveringSignalId: delivering?.id || null,
					},
					{ signal: this.signal },
				);
			})();
			// Taken before a handler can start for it, and again on every replay
			const won = raced as { key?: string; signal?: ReceivedSignal } | null;
			const branch = won?.key === undefined ? undefined : branches[won.key];
			if (won?.signal && branch && "signal" in branch && branch.consume) {
				taking = this.#opts.signals.take(won.signal.id);
			}
			return raced;
		});
		await taking;
		if (!result) return this.abortAndHangup({ reason: "suspended" });
		if ("signal" in result) {
			// The branch already won, so a payload that does not match fails like a thrown error
			const { signal } = result as { signal: ReceivedSignal };
			const parsed = await this.parseSignal(signal.name, signal.payload);
			if ("error" in parsed) throw new Error(parsed.error);
			return { ...result, signal: { ...signal, payload: parsed.value } } as WaitForAnyResult<
				TBranches,
				Tasks,
				Signals
			>;
		}
		return result as WaitForAnyResult<TBranches, Tasks, Signals>;
	}

	/**
	 * Wait until an execution settles and resolve with its outcome. A failed or
	 * cancelled execution does not fail this one, and a timeout resolves to
	 * `{ status: "timeout" }` without cancelling it. A `ctx.waitForAny()` with one
	 * branch, so the outcome is memoized by the step key and `<stepKey>:result`.
	 * Throws if the execution does not exist, including one removed by retention
	 * before the wait started. Pass the task to type the result; an execution of
	 * another task is not found.
	 */
	async waitForResult<TResult = unknown>(
		stepKey: string,
		executionId: string,
		options?: { timeout?: DurationInput },
	): Promise<ExecutionOutcome<TResult> | { status: "timeout" }>;
	async waitForResult<TName extends TaskName<Tasks>, TQueue extends string = "default">(
		stepKey: string,
		task: TaskRef<Tasks, TName, TQueue>,
		executionId: string,
		options?: { timeout?: DurationInput },
	): Promise<
		| ExecutionOutcome<InferReturns<FindTaskByIdentifier<Tasks, TName, TQueue>>>
		| { status: "timeout" }
	>;
	async waitForResult(
		stepKey: string,
		taskOrId: TaskIdentifier<string, string> | string,
		idOrOptions?: string | { timeout?: DurationInput },
		options?: { timeout?: DurationInput },
	): Promise<ExecutionOutcome | { status: "timeout" }> {
		const [task, executionId, waitOptions] =
			typeof taskOrId === "string"
				? [undefined, taskOrId, idOrOptions as { timeout?: DurationInput } | undefined]
				: [taskOrId, idOrOptions as string, options];
		const winner = await this.waitForAny(
			stepKey,
			{ result: { execution: executionId, task } },
			waitOptions,
		);
		return winner.key === "timeout" ? { status: "timeout" } : winner.outcome;
	}

	async invokeAndWait<
		TName extends TaskName<Tasks>,
		TQueue extends string = "default",
		TDef extends FindTaskByIdentifier<Tasks, TName, TQueue> = FindTaskByIdentifier<
			Tasks,
			TName,
			TQueue
		>,
	>(
		key: string,
		task: TaskRef<Tasks, TName, TQueue>,
		payload: InferPayloadInput<TDef>,
		{
			timeout,
			group,
			metadata,
		}: {
			/** Throw and cancel the child when it has not completed after this long; numbers are milliseconds */
			timeout?: DurationInput;
			group?: string;
			/** Metadata for this child only. Defaults to the metadata of this execution. */
			metadata?: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata);
		} = {},
	): Promise<InferReturns<TDef>> {
		const timeoutMs = timeout === undefined ? undefined : parseDuration(timeout);
		const cached = (await this.#opts.db.loadStep(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				key,
			},
			{ signal: this.signal },
		)) as { status: "completed"; result: InferReturns<TDef> } | { status: "timed_out" } | undefined;

		if (cached?.status === "completed") {
			return cached.result;
		}

		// A claim keeps waiting_step_key only while the execution waits on a child
		if (cached === undefined && this.#opts.execution.waiting_step_key !== key) {
			await checkPayload(this.#opts.taskDefinitions || [], taskOf(task), payload);
			const childMetadata = await this.childMetadata(metadata);
			return this.abortAndHangup({
				reason: "child-invocation",
				timeout_ms: timeoutMs === undefined ? "infinity" : timeoutMs,
				task,
				step_key: key,
				payload,
				group,
				trace_context: this.#opts.telemetry.traceContext(),
				metadata: childMetadata,
			});
		}

		// Resumed at this key without the child's result: the timeout passed. Clearing the wait
		// memoizes the timeout, so a replay throws it again.
		if (cached === undefined) {
			const cleared = await this.#opts.db.clearWaitingState(
				{
					executionId: this.#opts.execution.id,
					queue: this.#opts.execution.queue,
					orchestratorId: this.#opts.execution.locked_by,
					claimToken: this.#opts.execution.claim_token,
				},
				{ signal: this.signal },
			);
			if (!cleared) return this.abortAndHangup({ reason: "suspended" });
		}

		throw new Error(
			timeoutMs === undefined
				? "Child execution timeout"
				: `Child execution timed out after ${timeoutMs}ms`,
		);
	}

	/**
	 * Start an execution without waiting for it, and return its id and whether this call started it
	 * (`started: false` when an execution held the dedupe key).
	 * Memoized by the step key: retries and resumes return the same execution and `started`.
	 * Its outcome does not affect this execution. It is not cancelled with this one unless
	 * `cancelWithParent` is set.
	 */
	async invoke<
		TName extends TaskName<Tasks>,
		TQueue extends string = "default",
		TDef extends FindTaskByIdentifier<Tasks, TName, TQueue> = FindTaskByIdentifier<
			Tasks,
			TName,
			TQueue
		>,
	>(
		key: string,
		task: TaskRef<Tasks, TName, TQueue>,
		payload: InferPayloadInput<TDef>,
		{
			dedupe_key,
			metadata,
			run_at,
			priority,
			group,
			cancelWithParent = false,
			onSettled,
		}: {
			/**
			 * Returns the execution that holds this key instead of starting a new one.
			 * Defaults to a key derived from this execution and the step key.
			 */
			dedupe_key?: string;
			/** Metadata for the started execution. Defaults to the metadata of this execution. */
			metadata?: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata);
			run_at?: Date;
			priority?: number;
			group?: string;
			/**
			 * Cancel the started execution with this one's reason when this execution is cancelled
			 * or fails permanently. Applies only when this call starts the execution.
			 */
			cancelWithParent?: boolean;
			/**
			 * When the started execution settles for good, send the open execution of a task holding
			 * a key a `pgconductor.settled` signal (see `OnSettled`). Applies only when this call
			 * starts the execution.
			 */
			onSettled?: OnSettled;
		} = {},
	): Promise<StartedExecution> {
		const cached = await this.#opts.db.loadStep(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				key,
			},
			{ signal: this.signal },
		);

		if (cached !== undefined) {
			const stored = cached as { id: string; started?: boolean };
			return { id: stored.id, started: stored.started === true };
		}

		await checkPayload(this.#opts.taskDefinitions || [], taskOf(task), payload);
		const started = await this.#opts.db.startExecution(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				orchestratorId: this.#opts.execution.locked_by,
				claimToken: this.#opts.execution.claim_token,
				key,
				spec: {
					task_key: task.name,
					queue: task.queue || "default",
					payload,
					run_at,
					dedupe_key: dedupe_key || `${this.#opts.execution.id}:${key}`,
					priority,
					group,
					trace_context: this.#opts.telemetry.traceContext(),
					metadata: await this.childMetadata(metadata),
					on_settled: onSettledSpec(onSettled),
				},
				cancelWithParent,
			},
			{ signal: this.signal },
		);
		return started || this.abortAndHangup({ reason: "suspended" });
	}

	async schedule<
		TName extends TaskName<Tasks>,
		TQueue extends string = "default",
		TDef extends FindTaskByIdentifier<Tasks, TName, TQueue> = FindTaskByIdentifier<
			Tasks,
			TName,
			TQueue
		>,
	>(
		task: TaskRef<Tasks, TName, TQueue>,
		scheduleName: string,
		options: ScheduleOptions<Metadata>,
		payload: InferPayloadInput<TDef>,
	): Promise<void> {
		if (!scheduleName) {
			throw new Error("scheduleName is required");
		}

		if (scheduleName.includes("::")) {
			throw new Error("scheduleName cannot contain '::'");
		}

		if (!options?.cron) {
			throw new Error("cron expression is required");
		}

		const queue = task.queue || "default";
		await checkPayload(this.#opts.taskDefinitions || [], { name: task.name, queue }, payload);
		const metadata = await this.childMetadata(options.metadata);

		// The old chain may have claimed the first slot or a later one by the time the replacement
		// runs (it came due meanwhile): nothing changes then, and the replacement moves on to the
		// next slot
		let after = this.#opts.clock.now();
		for (let attempt = 0; attempt <= MAX_SLOT_RETRIES; attempt++) {
			const nextTimestamp = nextCronOccurrence(options.cron, after);
			const placed = await this.#opts.db.scheduleCronExecution({
				spec: {
					task_key: task.name,
					queue,
					payload,
					run_at: nextTimestamp,
					cron_expression: options.cron,
					priority: options.priority || null,
					group: options.group || null,
					metadata,
				},
				scheduleName,
			});
			if (placed) return;
			after = nextTimestamp;
		}
		throw new Error(`schedule ${scheduleName}: every slot tried was taken`);
	}

	async unschedule<TName extends TaskName<Tasks>, TQueue extends string = "default">(
		task: TaskRef<Tasks, TName, TQueue>,
		scheduleName: string,
	): Promise<void> {
		if (!scheduleName) {
			throw new Error("scheduleName is required");
		}

		if (scheduleName.includes("::")) {
			throw new Error("scheduleName cannot contain '::'");
		}

		const queue = task.queue || "default";
		await this.#opts.db.unscheduleCronExecution(
			{
				taskKey: task.name,
				queue,
				scheduleName,
			},
			{ signal: this.signal },
		);
	}

	/**
	 * Cancel an execution by ID.
	 * @param executionId - The execution ID to cancel
	 * @param options - Optional cancellation options
	 * @param options.reason - Cancellation reason (defaults to "Cancelled by user")
	 * @returns true if the execution was cancelled, false if it was already completed/failed
	 */
	async cancel(executionId: string, options?: { reason?: string }): Promise<boolean> {
		return this.#opts.db.cancelExecution(executionId, {
			...options,
			signal: this.signal,
		});
	}

	/*
	 * Reads, as `conductor`'s: they read the current rows on every call and are not memoized like
	 * steps. A read that decides what a durable step does belongs inside that step.
	 */

	/** Like `conductor.getExecution()`: an execution by id, by task and id, or by key or dedupe key. */
	async getExecution(executionId: string): Promise<ExecutionInfo | null>;
	async getExecution<TName extends TaskName<Tasks>, TQueue extends string = "default">(
		task: TaskRef<Tasks, TName, TQueue>,
		executionId: string,
	): Promise<TaskExecutionInfo<FindTaskByIdentifier<Tasks, TName, TQueue>, Metadata> | null>;
	async getExecution<TName extends TaskName<Tasks>, TQueue extends string = "default">(
		lookup: ExecutionLookup<TName, TQueue> & { task: QueueRef<Tasks, TName, TQueue> },
	): Promise<TaskExecutionInfo<FindTaskByIdentifier<Tasks, TName, TQueue>, Metadata> | null>;
	async getExecution(
		target: TaskIdentifier<string, string> | ExecutionLookup<string, string> | string,
		executionId?: string,
	): Promise<ExecutionInfo<unknown, unknown, unknown, unknown> | null> {
		return readExecution(this.#opts.db, target, executionId, { signal: this.signal });
	}

	/** Like `conductor.getSteps()`: how many steps an execution saved, and its last step keys. */
	async getSteps(executionId: string, query?: StepsQuery): Promise<StepsInfo> {
		return readSteps(this.#opts.db, executionId, query, { signal: this.signal });
	}

	/** Like `conductor.listExecutions()`: a task's executions, typed by the task. */
	async listExecutions<TName extends TaskName<Tasks>, TQueue extends string = "default">(
		query: ExecutionQuery<
			TName,
			TQueue,
			InferPayloadInput<FindTaskByIdentifier<Tasks, TName, TQueue>>,
			Metadata
		> & { task: QueueRef<Tasks, TName, TQueue> },
	): Promise<TaskExecutionInfo<FindTaskByIdentifier<Tasks, TName, TQueue>, Metadata>[]>;
	async listExecutions(
		query: ExecutionQuery<string, string, Payload>,
	): Promise<ExecutionInfo<unknown, unknown, unknown, unknown>[]> {
		return readExecutions(this.#opts.db, query, { signal: this.signal });
	}

	/** Like `conductor.listListeners()`: the open executions an event would reach. */
	async listListeners<TName extends TaskName<Tasks>, TQueue extends string = "default">(query: {
		event: EventName<Events>;
		payload: Payload;
		task: TaskRef<Tasks, TName, TQueue>;
		limit?: number;
	}): Promise<TaskListenerInfo<FindTaskByIdentifier<Tasks, TName, TQueue>>[]>;
	async listListeners(query: {
		event: EventName<Events>;
		payload: Payload;
		task?: undefined;
		limit?: number;
	}): Promise<ListenerInfo[]>;
	async listListeners(query: {
		event: string;
		payload: Payload;
		task?: TaskIdentifier<string, string>;
		limit?: number;
	}): Promise<ListenerInfo[]> {
		return readListeners(this.#opts.db, query, { signal: this.signal });
	}

	/** Like `conductor.getEvent()`: an emitted event, or null once retention removed it. */
	async getEvent(eventId: string): Promise<EventInfo | null> {
		return this.#opts.db.getEvent(eventId, { signal: this.signal });
	}

	/** Like `conductor.listEvents()`: the kept events named `name`. */
	async listEvents<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		query: EventQuery<TName, InferEventPayload<TDef>>,
	): Promise<EventInfo<TName, InferEventPayload<TDef>>[]> {
		const events = await readEvents(this.#opts.db, query, { signal: this.signal });
		return events as EventInfo<TName, InferEventPayload<TDef>>[];
	}

	/** Like `conductor.countEvents()`: how many kept events `listEvents()` would read. */
	async countEvents<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		query: Omit<EventQuery<TName, InferEventPayload<TDef>>, "order" | "limit" | "offset">,
	): Promise<number> {
		return this.#opts.db.countEvents(eventFilter(query), { signal: this.signal });
	}

	/**
	 * Listen for signals by name. Signals stored before the handler started are delivered
	 * first, in order, and later ones while the handler runs. Handlers run one at a time.
	 * Register listeners before awaiting anything: a signal reached while its name has no listener
	 * is skipped, and re-queues the execution if a listener for it registers later.
	 *
	 * Delivery is at least once per signal id, so dedupe by `id`. A signal counts as delivered
	 * once its handler returns; a handler that throws fails the attempt like an uncaught error.
	 * When the handler returns, signals already read are delivered before the attempt settles.
	 * Ones stored later for a name this attempt listens for re-queue the execution, so a new
	 * attempt receives them when it starts.
	 *
	 * A signal the task declares a schema for is parsed with it, and the handler receives the
	 * schema's output. One that does not match is logged as an error and counts as delivered
	 * without reaching the handler: failing the attempt would fail every retry on it. Other names,
	 * such as the event names of `ctx.listen()`, take any JSON value. An explicit type argument
	 * (`onSignal<T>()`) types the payload without a check.
	 */
	onSignal<TName extends string, T = JsonValue>(
		name: TName,
		handler: SignalHandler<SignalPayload<Signals, TName, T>>,
	): void;
	onSignal<T>(name: string, handler: SignalHandler<NoInfer<T>>): void;
	onSignal(name: string, handler: SignalHandler<never>): void {
		const handle = handler as SignalHandler<unknown>;
		this.#opts.signals.listen(name, async (payload, info) => {
			const parsed = await this.parseSignal(name, payload);
			if ("error" in parsed) {
				this.#opts.logger.error(`Skipped signal "${name}": ${parsed.error}`, {
					signal_id: info.id,
				});
				return;
			}
			return handle(parsed.value, info);
		});
	}

	/**
	 * Receive the outcomes of the executions invoked with `onSettled: { signal }` naming this
	 * execution's task and key: a shorthand for `ctx.onSignal(SETTLED_SIGNAL, handler)` whose
	 * handler receives the `pgconductor.settled` payload checked as a `SettledSignal`. A payload that
	 * is not one is logged as an error and counts as delivered without reaching the handler.
	 * Both register the handler of the same signal name, so use one of them. A type argument
	 * (`onSettled<T>()`) types `result` without a check.
	 */
	onSettled<TResult = JsonValue>(handler: SignalHandler<SettledSignal<TResult>>): void {
		// The result is typed by the caller without a check, like onSignal<T>()
		const handle = handler as SignalHandler<SettledSignal>;
		this.#opts.signals.listen(SETTLED_SIGNAL, async (payload, info) => {
			const parsed = parseSettledSignal(payload);
			if ("error" in parsed) {
				this.#opts.logger.error(`Skipped signal "${SETTLED_SIGNAL}": ${parsed.error}`, {
					signal_id: info.id,
				});
				return;
			}
			return handle(parsed.value, info);
		});
	}

	/** A received signal's payload, parsed with the schema this task declares for its name. */
	private parseSignal(
		name: string,
		payload: JsonValue,
	): Promise<{ value: unknown } | { error: string }> {
		return parseSignalPayload(
			this.#opts.signalSchemas,
			this.#opts.execution.task_key,
			name,
			payload,
		);
	}

	/**
	 * Wait until `fn` resolves while no signal is delivered, then stop delivering signals to this
	 * attempt. Before each call of `fn` it waits until no handler runs and every signal read was
	 * handled, so `fn` never sees a handler half done; `fn` runs again whenever a handler started
	 * while it ran. A handler must therefore not wait for something only `fn` does. Signals stored
	 * later stay undelivered: they re-queue the execution when the attempt settles, or wake an
	 * actor's next activation.
	 *
	 * An actor uses it to know that it may release what its activation holds, since no handler
	 * can use it any more.
	 */
	async untilIdle(fn: () => Promise<unknown>): Promise<void> {
		const signals = this.#opts.signals;
		for (;;) {
			// A handler running now acts after fn would look: let it finish first
			await signals.whenQuiet();
			const since = signals.started;
			await fn();
			await this.checkpoint();
			if (signals.stopIfQuiet(since)) return;
		}
	}

	/**
	 * Receive the events that match `filter` as signals, from now on and across attempts and
	 * activations, until `ctx.unlisten(name)` or the execution ends. Each arrives as a signal named
	 * after the event, with the event's payload and its id as signal id, and the names of the
	 * listens it matched as `listens`, so handle it with `ctx.onSignal(event.name, ...)`; a signal
	 * also wakes an idle actor. Listening again under a name replaces its listen, unless event,
	 * filter and `exclusive` stay the same. Not memoized: a replay listens again. Hangs up when this
	 * attempt no longer holds the execution.
	 *
	 * An `exclusive` listen holds its name among the open executions of this task: while another
	 * one holds it, this throws a `ListenHeldError` naming that execution and listens for nothing.
	 */
	async listen<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		name: string,
		options: { event: TDef; filter?: FilterForEvent<TDef>; exclusive?: boolean },
	): Promise<void> {
		await this.setListens({ [name]: options }, []);
	}

	/** Stop receiving the events of the listen `name`, if there is one. */
	async unlisten(name: string): Promise<void> {
		await this.setListens({}, [name]);
	}

	/**
	 * One write at a time, so `ctx.listens` is the list the last write returned even when an
	 * attempt listens concurrently.
	 */
	private setListens(listens: Record<string, Listen>, unlisten: string[]): Promise<void> {
		const write = this.#listensWrite.then(() => this.writeListens(listens, unlisten));
		this.#listensWrite = write.catch(() => {});
		return write;
	}

	private async writeListens(listens: Record<string, Listen>, unlisten: string[]): Promise<void> {
		const current = await this.#opts.db.setListens(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				orchestratorId: this.#opts.execution.locked_by,
				claimToken: this.#opts.execution.claim_token,
				listens: compileListens(listens, this.#opts.eventDefinitions),
				unlisten,
			},
			{ signal: this.signal },
		);
		if (!current) return this.abortAndHangup({ reason: "suspended" });
		this.#opts.execution.listens = current;
	}

	/**
	 * Replace what this execution tells others about itself: `conductor.getExecution()` and
	 * `listExecutions()` return it. Validated against the task's state schema, which throws on
	 * issues and writes nothing; the schema's output is written. `null` clears the state.
	 * Written at once and not memoized, so a replay writes it again. Runs after the state writes
	 * this attempt started before. Hangs up when this attempt no longer holds the execution.
	 */
	async setState(state: StateInput | null): Promise<void> {
		await this.queueStateWrite(() => this.writeState(state));
	}

	/**
	 * Apply `fn` to the current state and write what it returns like `ctx.setState()`; returning
	 * `undefined` writes nothing. Runs after the state writes this attempt started before, so each
	 * `fn` sees the state the previous one left, and concurrent updates (from signal handlers, say)
	 * are not lost. `fn` must not write the state itself, or it waits for itself.
	 * @returns The state written, as the schema output it, or `undefined` if `fn` wrote nothing
	 */
	async updateState(
		fn: (
			state: Readonly<State> | null,
		) => StateInput | null | undefined | Promise<StateInput | null | undefined>,
	): Promise<State | null | undefined> {
		return this.queueStateWrite(async () => {
			const state = await fn(this.state);
			if (state === undefined) return undefined;
			await this.writeState(state);
			return this.state as State | null;
		});
	}

	private queueStateWrite<T>(write: () => Promise<T>): Promise<T> {
		const queued = this.#stateWrites.then(write);
		// A failed write leaves the state as it was, and the next one runs
		this.#stateWrites = queued.catch(() => {});
		return queued;
	}

	private async writeState(state: StateInput | null): Promise<void> {
		const validated =
			state === null
				? null
				: ((await validateSchema(
						this.#opts.stateSchema,
						state,
						`state for task "${this.#opts.execution.task_key}"`,
					)) as Payload);
		const saved = await this.#opts.db.setState(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				orchestratorId: this.#opts.execution.locked_by,
				claimToken: this.#opts.execution.claim_token,
				state: validated,
			},
			{ signal: this.signal },
		);
		if (!saved) return this.abortAndHangup({ reason: "suspended" });
		this.#opts.execution.state = validated;
	}

	/**
	 * Wake this actor at `at` once its activation returned, unless a signal wakes it earlier.
	 * Each activation sets its own alarm; `null`, the default, sleeps until a signal.
	 */
	setAlarm(at: Date | null): void {
		if (!this.#opts.actor) {
			throw new Error("Only an actor can set an alarm");
		}
		this.#opts.actor.alarm = at;
	}

	/**
	 * Complete this execution with `result`, validated like a returned one, and hang up. It is how
	 * an actor ends: the execution is completed for good, waiters get the result, its listens end
	 * and signals stored meanwhile or later are not delivered. Also ends an attempt from within an
	 * `ctx.onSignal()` handler or `ctx.untilIdle()`. Steps still running save before it settles.
	 */
	complete(
		...[result]: undefined extends Returns ? [result?: Returns] : [result: Returns]
	): Promise<never> {
		return this.abortAndHangup({ reason: "completed", result });
	}

	/**
	 * Signal an execution by id, an execution of a task by `{ task, id }`, or the open execution
	 * of `{ task, key }` that holds the key. Idempotent by signal id: resending an id stores the
	 * signal once. With `at`, the signal is delivered at that time (see `conductor.signal()`).
	 *
	 * With the task, the payload is typed by the task's declaration of the signal and checked
	 * against its schema, which throws and sends nothing on issues; `{ task, id }` also throws if
	 * the execution belongs to another task. A bare execution id takes any JSON value.
	 * @returns false if the execution is completed, failed, cancelled or unknown, or no open
	 * execution holds the key
	 */
	async sendSignal<
		TName extends TaskName<Tasks>,
		TQueue extends string = "default",
		TSignal extends string = string,
	>(
		target: (TaskExecution<TName, TQueue> | KeyedExecution<TName, TQueue>) & {
			task: QueueRef<Tasks, TName, TQueue>;
		},
		signal: TaskSignalMessage<TargetSignalInputs<Tasks, TName, TQueue>, TSignal>,
		options?: SignalOptions,
	): Promise<boolean>;
	async sendSignal(
		executionId: string,
		signal: SignalMessage,
		options?: SignalOptions,
	): Promise<boolean>;
	async sendSignal(
		target: SignalTarget,
		signal: SentSignal,
		options: SignalOptions = {},
	): Promise<boolean> {
		const sent = sentSignal(signal);
		await checkSignal(
			this.#opts.taskDefinitions || [],
			typeof target === "string" ? undefined : target.task,
			sent,
		);
		return this.#opts.db.signalExecution(
			{
				...signalTarget(target),
				signal: { ...sent, at: options.at, traceContext: this.#opts.telemetry.traceContext() },
			},
			{ signal: this.signal },
		);
	}

	/**
	 * Signal the non-terminal execution of a task for `key`, or start one that receives the
	 * signal first. Memoized by the step key. An exclusive listen in `listen` whose name another
	 * open execution of the task holds throws a `ListenHeldError` and starts nothing.
	 * @returns ID of the execution that received the signal, and whether this call started it
	 */
	async signalWithStart<
		TName extends TaskName<Tasks>,
		TQueue extends string = "default",
		TDef extends FindTaskByIdentifier<Tasks, TName, TQueue> = FindTaskByIdentifier<
			Tasks,
			TName,
			TQueue
		>,
		TSignal extends string = string,
	>(
		stepKey: string,
		options: {
			task: TName;
			key: string;
			/** Typed and checked by the task's declaration of the signal */
			signal: TaskSignalMessage<InferSignalInputs<TDef>, TSignal>;
			/** Payload of the execution, used only when it starts one. Checked against its schema. */
			input?: InferPayloadInput<TDef>;
			/**
			 * State of the execution (see `ctx.setState()`), used only when it starts one. Validated
			 * against the task's state schema.
			 */
			state?: InferStateInput<TDef>;
			/** Listens of the execution by name (see `ctx.listen()`), registered only when it starts one */
			listen?: Record<string, Listen>;
			priority?: number;
			/**
			 * Metadata of the execution, used only when it starts one. Defaults to the metadata of
			 * this execution.
			 */
			metadata?: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata);
		} & QueueRef<Tasks, TName, TQueue>,
	): Promise<StartedExecution> {
		await this.checkpoint();
		const metadata = await this.childMetadata(options.metadata);
		const queue = options.queue || "default";
		const state =
			options.state &&
			(await validateState(
				this.#opts.taskDefinitions || [],
				{ name: options.task, queue },
				options.state,
			));
		const signal = sentSignal(options.signal);
		await checkSignal(this.#opts.taskDefinitions || [], { name: options.task, queue }, signal);
		const input = options.input || {};
		await checkPayload(this.#opts.taskDefinitions || [], { name: options.task, queue }, input);

		const started = await this.#opts.db.signalWithStartStep(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				orchestratorId: this.#opts.execution.locked_by,
				claimToken: this.#opts.execution.claim_token,
				key: stepKey,
				target: {
					taskKey: options.task,
					queue,
					key: options.key,
					signal,
					input: input as Payload,
					state,
					listens: compileListens(options.listen || {}, this.#opts.eventDefinitions),
					priority: options.priority,
					traceContext: this.#opts.telemetry.traceContext(),
					metadata,
				},
			},
			{ signal: this.signal },
		);
		return started || this.abortAndHangup({ reason: "suspended" });
	}

	/**
	 * Emit a typed custom event.
	 * @param event - Event name to emit
	 * @param payload - Typed event payload
	 * @param opts.dedupe_key - Repeating a key for the same event name emits nothing and returns the original event ID
	 * @param opts.metadata - Metadata of the event, passed to the executions it triggers. Defaults to the metadata of this execution
	 * @returns Event ID
	 */
	async emit<
		TName extends EventName<Events>,
		TDef extends FindEventByIdentifier<Events, TName> = FindEventByIdentifier<Events, TName>,
	>(
		event: TName,
		payload: InferEventPayload<TDef>,
		opts?: {
			dedupe_key?: string;
			metadata?: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata);
		},
	): Promise<string> {
		payload = await validateEventPayload(this.#opts.eventDefinitions, event, payload);
		const metadata = await this.childMetadata(opts?.metadata);
		return this.#opts.db.emitEvent(
			{
				eventKey: event,
				payload: payload as any,
				traceContext: this.#opts.telemetry.traceContext(),
				metadata,
				dedupeKey: opts?.dedupe_key,
			},
			{ signal: this.signal },
		);
	}

	private async childMetadata(
		metadata: Metadata | ((metadata: Readonly<Metadata> | undefined) => Metadata) | undefined,
	): Promise<Payload | null> {
		if (!metadata) return this.#opts.execution.metadata || null;
		const childMetadata = (await validateSchema(
			this.#opts.metadataSchema,
			typeof metadata === "function" ? metadata(this.metadata) : metadata,
			"metadata",
		)) as Payload;
		await this.#opts.db.checkMetadata(childMetadata, { signal: this.signal });
		return childMetadata;
	}

	private registerEventWait(
		stepKey: string,
		options: {
			event: EventDefinition<string, any, any>;
			filter?: unknown;
			timeout?: DurationInput;
		},
		suspend: boolean,
	): Promise<EventWaitResult | null> {
		const compiled = compileEventFilter(
			options.event.name,
			options.filter,
			this.#opts.eventDefinitions,
		);
		return this.#opts.db.registerEventWait(
			{
				executionId: this.#opts.execution.id,
				queue: this.#opts.execution.queue,
				taskKey: this.#opts.execution.task_key,
				eventKey: options.event.name,
				stepKey,
				requiredFieldCount: compiled.required_field_count,
				terms: compiled.terms,
				timeoutMs: options.timeout === undefined ? null : parseDuration(options.timeout),
				orchestratorId: this.#opts.execution.locked_by,
				claimToken: this.#opts.execution.claim_token,
				suspend,
			},
			{ signal: this.signal },
		);
	}

	/**
	 * Abort the current execution and hang up indefinitely
	 * @return Promise that never resolves
	 **/
	private abortAndHangup(reason: TaskAbortReasons): Promise<never> {
		this.#opts.abortController.abort(reason);
		hangUpSignalHandler();
		return new Promise(() => {});
	}
}

/**
 * Context for batch task handlers.
 * Batch tasks cannot use step() or invoke() since batch composition
 * is non-deterministic across retries.
 */
export type BatchTaskEvent<Event extends object> = Event & {
	readonly execution: Readonly<Pick<Execution, "id" | "queue" | "task_key" | "locked_by">>;
};

export class BatchTaskContext {
	constructor(
		private readonly abortController: TypedAbortController<TaskAbortReasons>,
		public readonly signal: AbortSignal,
		public readonly logger: Logger,
		private readonly db: Pick<DatabaseClient, "countSteps">,
		private readonly executions: Execution[],
	) {}

	/**
	 * Sleep reschedules ALL executions in the batch.
	 * After sleep, executions may batch with different peers, so it only
	 * returns once every execution in the current batch has slept at `id`.
	 */
	async sleep(id: string, duration: DurationInput): Promise<void> {
		const slept = await this.db.countSteps(
			{
				executionIds: this.executions.map((exec) => exec.id),
				key: id,
			},
			{ signal: this.signal },
		);

		if (slept === this.executions.length) {
			return;
		}

		this.abortController.abort({
			reason: "released",
			reschedule_in_ms: parseDuration(duration),
			step_key: id,
		});
		return new Promise(() => {});
	}
}
