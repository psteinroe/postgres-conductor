import type { DatabaseClient, Payload } from "./database-client.js";
import type { BatchTaskContext, BatchTaskEvent } from "./task-context.js";
import { type RetentionSettings, Task } from "./task.js";
import * as assert from "./lib/assert.js";

export const EVENT_DISPATCH_QUEUE = "pgconductor.internal";
export const EVENT_DISPATCH_TASK = "pgconductor.event-dispatch";
const EVENT_DISPATCH_BATCH_SIZE = 10;

type EventDispatchPayload = {
	eventKey: string;
	payload: Payload;
};

type EventDispatchEvent = { name: "pgconductor.invoke"; payload: EventDispatchPayload };
type EventDispatchDatabase = Pick<DatabaseClient, "dispatchCustomEvents">;

/** `retention`: how long a dispatched event is kept, and its dedupe key remembered. */
export function createEventDispatchTask(
	db: EventDispatchDatabase,
	retention: RetentionSettings = { days: 1 },
) {
	return Task.create<
		typeof EVENT_DISPATCH_TASK,
		typeof EVENT_DISPATCH_QUEUE,
		EventDispatchPayload,
		void,
		BatchTaskContext,
		BatchTaskEvent<EventDispatchEvent>[]
	>(
		{
			name: EVENT_DISPATCH_TASK,
			queue: EVENT_DISPATCH_QUEUE,
			maxAttempts: 3,
			removeOnComplete: retention,
			batch: { size: EVENT_DISPATCH_BATCH_SIZE, timeoutMs: 10 },
		},
		{ invocable: true },
		async (events, context) => {
			assert.ok(events.length > 0, "Event dispatch batch must not be empty");
			const first = events[0]!;
			const orchestratorId = first.execution.locked_by;
			assert.ok(
				events.every((event) => event.execution.locked_by === orchestratorId),
				"Event dispatch batch must have one claim owner",
			);

			await db.dispatchCustomEvents(
				{
					eventIds: events.map((event) => event.execution.id),
					orchestratorId,
					eventKeys: [...new Set(events.map((event) => event.payload.eventKey))],
				},
				{ signal: context.signal },
			);
		},
	);
}
