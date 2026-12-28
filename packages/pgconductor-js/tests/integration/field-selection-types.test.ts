import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { defineEvent } from "../../src/event-definition";
import { TaskSchemas } from "../../src/schemas";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { Deferred } from "../../src/lib/deferred";

describe("Field Selection - Type Safety & Runtime", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.all(databases.map((db) => db.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	test("field selection preserves JSON types (numbers, booleans, objects, arrays)", async () => {
		const db = await pool.child();
		databases.push(db);

		const dataEvent = defineEvent({
			name: "data.test",
			payload: z.object({
				stringField: z.string(),
				numberField: z.number(),
				booleanField: z.boolean(),
				objectField: z.object({ nested: z.string() }),
				arrayField: z.array(z.string()),
				// Extra fields that should be filtered out
				extraString: z.string(),
				extraNumber: z.number(),
			}),
		});

		const taskDef = defineTask({
			name: "on-data-test",
			payload: z.object({}),
		});

		const handled = new Deferred<void>();
		const taskFn = vi.fn(async (event) => {
			// Type-level: TypeScript should know these fields exist with correct types
			const str: string = event.payload.stringField;
			const num: number = event.payload.numberField;
			const bool: boolean = event.payload.booleanField;
			const obj: { nested: string } = event.payload.objectField;
			const arr: string[] = event.payload.arrayField;

			// Runtime: Verify correct values and types
			expect(event.payload.stringField).toBe("test-string");
			expect(event.payload.numberField).toBe(42);
			expect(typeof event.payload.numberField).toBe("number");
			expect(event.payload.booleanField).toBe(true);
			expect(typeof event.payload.booleanField).toBe("boolean");
			expect(event.payload.objectField).toEqual({ nested: "value" });
			expect(typeof event.payload.objectField).toBe("object");
			expect(event.payload.arrayField).toEqual(["a", "b", "c"]);
			expect(Array.isArray(event.payload.arrayField)).toBe(true);

			// Non-selected fields should not exist at runtime
			expect(event.payload.extraString).toBeUndefined();
			expect(event.payload.extraNumber).toBeUndefined();
			handled.resolve();
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDef]),
			events: [dataEvent],
			context: {},
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [
				conductor.createTask(
					{ name: "on-data-test" },
					{
						event: "data.test",
						fields: "stringField,numberField,booleanField,objectField,arrayField",
					},
					taskFn,
				),
			],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		// Emit event with all fields
		await conductor.emit("data.test", {
			stringField: "test-string",
			numberField: 42,
			booleanField: true,
			objectField: { nested: "value" },
			arrayField: ["a", "b", "c"],
			extraString: "should-be-filtered",
			extraNumber: 999,
		});

		await handled.promise;
		expect(taskFn).toHaveBeenCalledTimes(1);

		await orchestrator.stop();
	}, 30000);
});
