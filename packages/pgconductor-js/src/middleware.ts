import type { Payload } from "./database-client.js";
import type { TaskContext } from "./task-context.js";
import type { InferReturns, TaskDefinition } from "./task-definition.js";

type AnyTaskDefinition = TaskDefinition<string, any, any, string>;

declare const middlewareContext: unique symbol;

/**
 * How the attempt `next` wrapped ended. `completed` is true when the handler returned, and
 * `output` is what it returned (before the task's `returns` schema parses it). It is false
 * when the attempt suspended (sleep, event wait, child invocation), was cancelled or timed out.
 *
 * Typed per task of the conductor's catalog: checking `task_key` narrows `output` to that
 * task's `returns` type.
 */
export type MiddlewareOutcome<
	Tasks extends readonly AnyTaskDefinition[] = readonly AnyTaskDefinition[],
> = Tasks extends readonly []
	? MiddlewareOutcome // Without a catalog, any task
	:
			| {
					[I in keyof Tasks]: {
						readonly completed: true;
						readonly task_key: Tasks[I]["name"];
						readonly output: InferReturns<Tasks[I]>;
					};
			  }[number]
			| { readonly completed: false; readonly task_key: Tasks[number]["name"] };

/**
 * Result of `next`: the attempt's outcome. Returning it lets the added context flow into
 * handler types; the worker settles the attempt with the returned outcome.
 */
export type MiddlewareResult<
	TContext extends object,
	Tasks extends readonly AnyTaskDefinition[] = readonly AnyTaskDefinition[],
> = MiddlewareOutcome<Tasks> & {
	readonly [middlewareContext]: TContext;
};

export type MiddlewareExecution<Metadata extends object = Payload> = {
	readonly id: string;
	readonly task_key: string;
	readonly queue: string;
	/** Same as `ctx.metadata`: `undefined` when the execution has none. */
	readonly metadata: Readonly<Metadata> | undefined;
};

/**
 * Runs once per handler attempt, including every resume. `Tasks` is the conductor's catalog,
 * which types the outcome `next` resolves with. The object passed to `next` is merged
 * into the task context. `next` settles when the attempt ends: it resolves when the handler
 * returns, suspends, is cancelled or times out, with `completed` telling them apart, and
 * rejects when the handler throws.
 */
export type Middleware<
	TContext extends object = TaskContext,
	TAdded extends object = object,
	Metadata extends object = Payload,
	Tasks extends readonly AnyTaskDefinition[] = readonly AnyTaskDefinition[],
> = (
	args: { execution: MiddlewareExecution<Metadata>; ctx: TContext },
	next: <TNext extends object>(ctx: TNext) => Promise<MiddlewareResult<TNext, Tasks>>,
	// Untyped by task, so middleware written for any conductor fits a typed one
) => Promise<MiddlewareResult<TAdded>>;

type UnionToIntersection<T> = (T extends unknown ? (value: T) => void : never) extends (
	value: infer I,
) => void
	? I
	: never;

/** Intersection of the context each middleware adds. */
export type AddedContext<TAdded extends readonly object[]> = UnionToIntersection<TAdded[number]> &
	object;
