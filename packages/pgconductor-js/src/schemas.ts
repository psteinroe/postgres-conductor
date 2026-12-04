import type { TaskDefinition } from "./task-definition.js";
import type { EventDefinition } from "./event-definition.js";

/**
 * Stackable adapter for task definitions.
 * Supports chaining fromSchema() and fromUnion() to combine different definition styles.
 *
 * @example
 * TaskSchemas
 *   .fromSchema([emailTask, orderTask])
 *   .fromUnion<SendNotification | ProcessPayment>()
 */
export class TaskSchemas<
	TSchemaTypes extends readonly TaskDefinition<string, any, any, string>[] = readonly [],
	TUnionTypes extends TaskDefinition<string, any, any, string> = never,
> {
	private constructor(readonly definitions: TSchemaTypes) {}

	/**
	 * Create TaskSchemas from standard-schema based task definitions.
	 */
	static fromSchema<const T extends readonly TaskDefinition<string, any, any, string>[]>(
		tasks: T,
	): TaskSchemas<T, never> {
		return new TaskSchemas(tasks);
	}

	/**
	 * Add type-only task definitions via union type.
	 */
	static fromUnion<TUnion extends TaskDefinition<string, any, any, string>>(): TaskSchemas<
		readonly [],
		TUnion
	> {
		return new TaskSchemas([]);
	}

	/**
	 * Chain: Add more standard-schema based task definitions.
	 */
	fromSchema<const T extends readonly TaskDefinition<string, any, any, string>[]>(
		tasks: T,
	): TaskSchemas<readonly [...TSchemaTypes, ...T], TUnionTypes> {
		return new TaskSchemas([...this.definitions, ...tasks]);
	}

	/**
	 * Chain: Add type-only task definitions via union type.
	 */
	fromUnion<TUnion extends TaskDefinition<string, any, any, string>>(): TaskSchemas<
		TSchemaTypes,
		TUnionTypes | TUnion
	> {
		return new TaskSchemas(this.definitions);
	}
}

/**
 * Stackable adapter for standard-schema based event definitions.
 * Kept for compatibility: `Conductor.create` accepts the event definitions array directly.
 */
export class EventSchemas<
	TSchemaTypes extends readonly EventDefinition<string, any, any>[] = readonly [],
> {
	private constructor(readonly definitions: TSchemaTypes) {}

	/**
	 * Create EventSchemas from standard-schema based event definitions.
	 *
	 * @deprecated Pass the event definitions directly: `events: [orderPlaced]`.
	 */
	static fromSchema<const T extends readonly EventDefinition<string, any, any>[]>(
		events: T,
	): EventSchemas<T> {
		return new EventSchemas(events);
	}

	/**
	 * Chain: Add more standard-schema based event definitions.
	 *
	 * @deprecated Pass the event definitions directly: `events: [orderPlaced, userDeleted]`.
	 */
	fromSchema<const T extends readonly EventDefinition<string, any, any>[]>(
		events: T,
	): EventSchemas<readonly [...TSchemaTypes, ...T]> {
		return new EventSchemas([...this.definitions, ...events]);
	}
}

/**
 * A conductor's task definitions: the array itself, e.g. `tasks: [sendEmail]`, or `TaskSchemas`,
 * which also adds type-only definitions (`fromUnion`).
 */
export type TaskCatalog =
	| readonly TaskDefinition<string, any, any, string>[]
	| TaskSchemas<any, any>;

// Type helpers to extract inner types from schema adapters
export type InferTasksFromSchema<T> =
	T extends TaskSchemas<infer TSchema, infer TUnion>
		? [TUnion] extends [never]
			? TSchema
			: readonly [...TSchema, TUnion]
		: T extends readonly TaskDefinition<string, any, any, string>[]
			? T
			: readonly [];

export type EventCatalog = readonly EventDefinition<string, any, any>[] | EventSchemas<any>;

export type InferEventsFromSchema<T> =
	T extends EventSchemas<infer TSchema>
		? TSchema
		: T extends readonly EventDefinition<string, any, any>[]
			? T
			: readonly [];
