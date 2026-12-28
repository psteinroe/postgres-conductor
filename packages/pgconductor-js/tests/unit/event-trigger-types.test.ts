import { mockPool } from "../mocks/pool.mock";
import { test, expect, describe } from "vitest";
import { expectTypeOf } from "expect-type";
import { Conductor } from "../../src/conductor";
import { defineTask } from "../../src/task-definition";
import { defineEvent } from "../../src/event-definition";
import { EventSchemas, TaskSchemas } from "../../src/schemas";
import { z } from "zod";

describe("event triggers", () => {
	test("plain event arrays and the deprecated EventSchemas give the same catalog", () => {
		const userCreated = defineEvent({
			name: "user.created",
			payload: z.object({ userId: z.string() }),
		});
		const userDeleted = defineEvent({
			name: "user.deleted",
			payload: z.object({ userId: z.string(), reason: z.string() }),
		});

		const plain = Conductor.create({
			pool: mockPool(),
			events: [userCreated, userDeleted],
			context: {},
		});
		const legacy = Conductor.create({
			pool: mockPool(),
			events: EventSchemas.fromSchema([userCreated]).fromSchema([userDeleted]),
			context: {},
		});

		expect(plain.events).toEqual([userCreated, userDeleted]);
		expect(legacy.events).toEqual([userCreated, userDeleted]);
		expectTypeOf(plain.emit<"user.deleted">)
			.parameter(1)
			.toEqualTypeOf<{ userId: string; reason: string }>();
		expectTypeOf(legacy.emit<"user.deleted">)
			.parameter(1)
			.toEqualTypeOf<{ userId: string; reason: string }>();
		if (false) {
			// @ts-expect-error - not in the catalog
			plain.emit("user.updated", { userId: "1" });
		}
	});

	test("event definitions created inline keep their names", () => {
		const conductor = Conductor.create({
			pool: mockPool(),
			events: [defineEvent({ name: "inline.created", payload: z.object({ id: z.string() }) })],
			context: {},
		});

		expectTypeOf(conductor.emit<"inline.created">)
			.parameter(1)
			.toEqualTypeOf<{ id: string }>();
		if (false) {
			// @ts-expect-error - not in the catalog
			conductor.emit("inline.deleted", { id: "1" });
		}
	});

	test("task with custom event trigger receives typed event", () => {
		const userCreated = defineEvent({
			name: "user.created",
			payload: z.object({ userId: z.string(), email: z.string() }),
		});

		const taskDef = defineTask({
			name: "on-user-created",
			payload: z.object({}),
		});

		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [userCreated],
			context: {},
		});

		// Task with custom event trigger - not invocable, triggered by event
		conductor.createTask({ name: "on-user-created" }, { event: "user.created" }, async (event) => {
			// Event should be typed as the custom event
			expectTypeOf(event).toEqualTypeOf<{
				name: "user.created";
				payload: { userId: string; email: string };
				id: string;
			}>();
		});
	});

	test("task with multiple triggers including event trigger", () => {
		const userCreated = defineEvent({
			name: "user.created",
			payload: z.object({ userId: z.string() }),
		});

		const taskDef = defineTask({
			name: "multi-trigger",
			payload: z.object({ data: z.string() }),
		});

		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [userCreated],
			context: {},
		});

		// Task with both invocable and custom event trigger
		conductor.createTask(
			{ name: "multi-trigger" },
			[{ invocable: true }, { event: "user.created" }],
			async (event) => {
				// Event should be union of invoke and custom event
				if (event.name === "pgconductor.invoke") {
					expectTypeOf(event.payload).toEqualTypeOf<{ data: string }>();
				} else if (event.name === "user.created") {
					expectTypeOf(event.payload).toEqualTypeOf<{ userId: string }>();
				}
			},
		);
	});

	test("custom event trigger with field selection", () => {
		const userCreated = defineEvent({
			name: "user.created",
			payload: z.object({
				userId: z.string(),
				email: z.string(),
				name: z.string(),
				plan: z.string(),
			}),
		});

		const taskDef = defineTask({
			name: "on-user-created-fields",
			payload: z.object({}),
		});

		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [userCreated],
			context: {},
		});

		// Task with field selection - should only receive selected fields
		conductor.createTask(
			{ name: "on-user-created-fields" },
			{ event: "user.created", fields: "userId,email" },
			async (event) => {
				// Event name should be correct
				expectTypeOf(event.name).toEqualTypeOf<"user.created">();

				// Payload should only have selected fields
				expectTypeOf(event.payload).toEqualTypeOf<{
					userId: string;
					email: string;
				}>();

				// Selected fields should be accessible
				expectTypeOf(event.payload.userId).toEqualTypeOf<string>();
				expectTypeOf(event.payload.email).toEqualTypeOf<string>();

				// Non-selected fields should cause type errors
				// @ts-expect-error - name was not selected
				event.payload.name;

				// @ts-expect-error - plan was not selected
				event.payload.plan;
			},
		);
	});

	test("custom event triggers validate event names and projected fields", () => {
		const userCreated = defineEvent({
			name: "user.created",
			payload: z.object({ userId: z.string(), email: z.string() }),
		});
		const taskDef = defineTask({ name: "on-user-created", payload: z.object({}) });
		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [userCreated],
			context: {},
		});

		if (false) {
			conductor.createTask(
				{ name: "on-user-created" },
				// @ts-expect-error The event is not in the conductor catalog.
				{ event: "user.typo" },
				async () => {},
			);
			conductor.createTask(
				{ name: "on-user-created" },
				// @ts-expect-error The selected field is not in the event payload.
				{ event: "user.created", fields: "userId,missing" },
				async () => {},
			);
			conductor.createTask(
				{ name: "on-user-created" },
				// @ts-expect-error Selected event fields must be unique.
				{ event: "user.created", fields: "userId,userId" },
				async () => {},
			);
			conductor.createTask(
				{ name: "on-user-created" },
				// @ts-expect-error Event field names use unquoted identifier syntax.
				{ event: "user.created", fields: '"userId"' },
				async () => {},
			);
		}

		expect(() =>
			conductor.createTask(
				{ name: "on-user-created" },
				{ event: "user.typo" } as any,
				async () => {},
			),
		).toThrow('Event "user.typo" is not defined in the conductor event catalog');
	});

	test("runtime event definitions can be combined", () => {
		const runtimeEvent = defineEvent({
			name: "user.created",
			payload: z.object({ userId: z.string() }),
		});
		const externalEvent = defineEvent({
			name: "external.received",
			payload: z.object({ externalId: z.string() }),
			filterable: ["externalId"],
		});
		const taskDef = defineTask({ name: "external-task", payload: z.object({}) });
		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [runtimeEvent, externalEvent],
			context: {},
		});

		expect(() =>
			conductor.createTask(
				{ name: "external-task" },
				{ event: "external.received", filter: { externalId: ["external-1"] } },
				async () => {},
			),
		).not.toThrow();
	});

	test("filter operators follow the filterable field type", () => {
		const changed = defineEvent({
			name: "order.changed",
			payload: z.object({
				status: z.string(),
				total: z.number(),
				active: z.boolean(),
				note: z.string().optional(),
			}),
			filterable: ["status", "total", "active", "note"],
		});
		const taskDef = defineTask({ name: "filtered-order", payload: z.object({}) });
		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [changed],
			context: {},
		});

		conductor.createTask(
			{ name: "filtered-order" },
			{
				event: "order.changed",
				filter: {
					status: [{ prefix: "paid-" }],
					total: [{ numeric: [">=", 10, "<", 20] }],
					active: [{ "anything-but": false }],
					note: [{ exists: true }],
				},
			},
			async () => {},
		);

		if (false) {
			conductor.createTask(
				{ name: "filtered-order" },
				// @ts-expect-error Prefix filters require a string-valued field.
				{ event: "order.changed", filter: { total: [{ prefix: "10" }] } },
				async () => {},
			);
			conductor.createTask(
				{ name: "filtered-order" },
				// @ts-expect-error Numeric filters require a number-valued field.
				{ event: "order.changed", filter: { status: [{ numeric: [">", 10] }] } },
				async () => {},
			);
			conductor.createTask(
				{ name: "filtered-order" },
				// @ts-expect-error Anything-but operands must match the field scalar type.
				{ event: "order.changed", filter: { active: [{ "anything-but": "true" }] } },
				async () => {},
			);
		}
	});

	test("filterable event fields must contain scalar values", () => {
		if (false) {
			defineEvent({
				name: "user.metadata",
				payload: z.object({ userId: z.string(), metadata: z.object({ source: z.string() }) }),
				// @ts-expect-error Object-valued payload fields cannot be filterable.
				filterable: ["metadata"],
			});
		}
	});

	test("custom event trigger rejects a when clause", () => {
		const orderPlaced = defineEvent({
			name: "order.placed",
			payload: z.object({ orderId: z.string(), total: z.number() }),
		});

		const taskDef = defineTask({
			name: "on-large-order",
			payload: z.object({}),
		});

		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [orderPlaced],
			context: {},
		});

		expect(() =>
			conductor.createTask(
				{ name: "on-large-order" },
				// @ts-expect-error Custom event triggers have no when clause.
				{ event: "order.placed", when: "new.payload->>'total'::numeric > 1000" },
				async (event) => {
					expectTypeOf(event.payload).toEqualTypeOf<{
						orderId: string;
						total: number;
					}>();
				},
			),
		).toThrow("does not support a when clause");
	});

	test("managed database trigger configuration is not exposed", () => {
		const taskDef = defineTask({ name: "database-change", payload: z.object({}) });
		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			context: {},
			// @ts-expect-error Database schemas are not a Conductor option.
			database: {},
		});

		conductor.createTask(
			{ name: "database-change" },
			// @ts-expect-error Applications own database triggers and emit custom events from them.
			{ schema: "public", table: "contact", operation: "insert", columns: "id" },
			async () => {},
		);
	});

	test("task options are rejected in triggers", () => {
		const taskDef = defineTask({ name: "cleanup", payload: z.object({}) });
		const conductor = Conductor.create({
			pool: mockPool(),
			tasks: TaskSchemas.fromSchema([taskDef]),
			context: {},
		});

		conductor.createTask(
			{ name: "cleanup" },
			// @ts-expect-error Retention belongs in the task definition.
			{ invocable: true, removeOnComplete: true },
			async () => {},
		);
		conductor.createTask(
			{ name: "cleanup" },
			// @ts-expect-error Retention belongs in the task definition.
			[{ invocable: true }, { cron: "0 * * * *", name: "hourly", maxAttempts: 1 }],
			async () => {},
		);
		conductor.createTask(
			{ name: "cleanup", removeOnComplete: true },
			[{ invocable: true }, { cron: "0 * * * *", name: "hourly", group: "hourly" }],
			async () => {},
		);
	});
});
