import { describe, test, expect, beforeAll, afterAll, afterEach } from "vitest";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { Deferred } from "../../src/lib/deferred";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { z } from "zod";

// Slots are aligned to the epoch, so a test that invokes at the wall clock time could straddle a
// 60-second slot boundary and land in two slots. Fake time ten seconds into a slot gives the
// invokes of a test 50 seconds before the next boundary
const MID_SLOT = new Date("2024-01-01T12:00:10Z");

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

describe("Throttle and Debounce Integration", () => {
	test("throttle: first job wins, others rejected", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		// First invoke with throttle - should succeed
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 1 },
			{ throttle: { seconds: 60 } },
		);

		expect(id1).toBeTruthy();

		// Second invoke within same time slot - should be throttled (return null)
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 2 },
			{ throttle: { seconds: 60 } },
		);

		expect(id2).toBeNull();

		// Third invoke - still throttled
		const id3 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 3 },
			{ throttle: { seconds: 60 } },
		);

		expect(id3).toBeNull();

		// Verify only one execution exists
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
		`;

		expect(executions.length).toBe(1);
		expect(executions[0]?.payload).toEqual({ value: 1 });
	});

	test("throttle with partition keys", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		// First invoke for user1 - should succeed
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user1" },
			{
				dedupe_key: "user1",
				throttle: { seconds: 60 },
			},
		);

		expect(id1).toBeTruthy();

		// Second invoke for user1 - should be throttled
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user1" },
			{
				dedupe_key: "user1",
				throttle: { seconds: 60 },
			},
		);

		expect(id2).toBeNull();

		// Invoke for user2 (different partition) - should succeed
		const id3 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user2" },
			{
				dedupe_key: "user2",
				throttle: { seconds: 60 },
			},
		);

		expect(id3).toBeTruthy();
		expect(id3).not.toBe(id1);

		// Verify two executions exist
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
			order by created_at
		`;

		expect(executions.length).toBe(2);
		expect(executions[0]?.dedupe_key).toBe("user1");
		expect(executions[1]?.dedupe_key).toBe("user2");
	});

	test("debounce: last job wins, scheduled for next slot", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		// First invoke with debounce - should create execution in next slot
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 1 },
			{ debounce: { seconds: 60 } },
		);

		expect(id1).toBeTruthy();

		// Second invoke - should replace first (both return IDs)
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 2 },
			{ debounce: { seconds: 60 } },
		);

		expect(id2).toBeTruthy();

		// Third invoke - should replace second
		const id3 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 3 },
			{ debounce: { seconds: 60 } },
		);

		expect(id3).toBeTruthy();

		// All executions for the same task+slot should result in only the last one
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
		`;

		// Should only have one execution (the last one)
		expect(executions.length).toBe(1);
		expect(executions[0]?.payload).toEqual({ value: 3 });
	});

	test("debounce with partition keys", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		// First invoke for user1 - should succeed
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user1" },
			{
				dedupe_key: "user1",
				debounce: { seconds: 60 },
			},
		);

		expect(id1).toBeTruthy();

		// Second invoke for user1 - should replace first
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user1", value: 2 },
			{
				dedupe_key: "user1",
				debounce: { seconds: 60 },
			},
		);

		expect(id2).toBeTruthy();

		// Invoke for user2 (different partition) - should succeed
		const id3 = await conductor.invoke(
			{ name: "test-task" },
			{ userId: "user2" },
			{
				dedupe_key: "user2",
				debounce: { seconds: 60 },
			},
		);

		expect(id3).toBeTruthy();

		// Verify two executions exist (one per partition)
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
			order by dedupe_key
		`;

		expect(executions.length).toBe(2);
		expect(executions[0]?.dedupe_key).toBe("user1");
		expect(executions[0]?.payload).toEqual({ userId: "user1", value: 2 });
		expect(executions[1]?.dedupe_key).toBe("user2");
	});

	test("cannot use both throttle and debounce", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();

		await expect(
			conductor.invoke(
				{ name: "test-task" },
				{},
				{
					throttle: { seconds: 60 },
					debounce: { seconds: 60 },
				},
			),
		).rejects.toThrow("Cannot use both throttle and debounce");
	});

	test("throttle with no dedupe_key uses global throttle", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		// First invoke without dedupe_key - should succeed
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 1 },
			{ throttle: { seconds: 60 } },
		);

		expect(id1).toBeTruthy();

		// Second invoke without dedupe_key - should be throttled globally
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 2 },
			{ throttle: { seconds: 60 } },
		);

		expect(id2).toBeNull();

		// Verify only one execution exists
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
		`;

		expect(executions.length).toBe(1);
	});

	test("batch invoke cannot use debounce", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();

		await expect(
			conductor.invoke({ name: "test-task" }, [
				{
					payload: {},
					debounce: { seconds: 60 },
				},
			]),
		).rejects.toThrow("Batch invoke only supports throttle, not debounce");
	});

	test("throttle respects time slots - jobs in different slots succeed", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();

		// First invoke - should succeed
		const id1 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 1 },
			{ throttle: { seconds: 2 } }, // 2 second slots
		);

		expect(id1).toBeTruthy();

		// Wait for slot to expire (2+ seconds)
		await new Promise((resolve) => setTimeout(resolve, 2100));

		// Second invoke in new slot - should succeed
		const id2 = await conductor.invoke(
			{ name: "test-task" },
			{ value: 2 },
			{ throttle: { seconds: 2 } },
		);

		expect(id2).toBeTruthy();
		expect(id2).not.toBe(id1);

		// Verify both executions exist
		const executions = await db.sql`
			select * from pgconductor._private_executions
			where task_key = 'test-task'
			order by created_at
		`;

		expect(executions.length).toBe(2);
	});

	test("batch throttle returns null for throttled items, in item order", async () => {
		const db = await pool.child();
		databases.push(db);
		const taskDefinition = defineTask({
			name: "test-task",
			payload: z.any(),
		});

		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		await conductor.ensureInstalled();
		await db.clock.set(MID_SLOT);

		const first = await conductor.invoke({ name: "test-task" }, [
			{ payload: { value: 1 }, throttle: { seconds: 60 } },
			{ payload: { value: 2 }, throttle: { seconds: 60 } },
		]);
		const second = await conductor.invoke({ name: "test-task" }, [
			{ payload: { value: 3 } },
			{ payload: { value: 4 }, throttle: { seconds: 60 } },
			{ payload: { value: 5 }, dedupe_key: "five" },
		]);

		expect(first).toEqual([expect.any(String), null]);
		expect(second).toEqual([expect.any(String), null, expect.any(String)]);

		const executions = await db.sql<{ id: string; payload: { value: number } }[]>`
			select id, payload from pgconductor._private_executions
			where task_key = 'test-task'
		`;
		const payloadOf = (id: string | null | undefined) =>
			executions.find((e) => e.id === id)?.payload;
		expect([first[0], second[0], second[2]].map(payloadOf)).toEqual([
			{ value: 1 },
			{ value: 3 },
			{ value: 5 },
		]);
		expect(executions).toHaveLength(3);
	});

	describe("with a dedupe key", () => {
		async function setup() {
			const db = await pool.child();
			databases.push(db);
			await db.clock.set(new Date("2024-01-01T12:00:10Z"));
			const conductor = Conductor.create({
				pool: db.pool,
				clock: db.clock,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "sync", payload: z.object({}) })]),
				context: {},
			});
			await conductor.ensureInstalled();
			return { db, conductor };
		}

		test("throttle starts a new execution in the next slot while the first is pending", async () => {
			const { db, conductor } = await setup();
			const opts = { dedupe_key: "customer-1", throttle: { seconds: 60 } };

			const first = await conductor.invoke({ name: "sync" }, {}, opts);
			await db.clock.advance("1m");
			const second = await conductor.invoke({ name: "sync" }, {}, opts);

			expect(first).toBeTruthy();
			expect(second).toBeTruthy();
			expect(second).not.toBe(first);
		});

		test("throttle starts a new execution in the next slot after the first completed", async () => {
			const { db, conductor } = await setup();
			const opts = { dedupe_key: "customer-1", throttle: { seconds: 60 } };
			const sync = conductor.createTask({ name: "sync" }, { invocable: true }, async () => {});
			const drain = () =>
				Orchestrator.create({
					conductor,
					tasks: [sync],
					defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
				}).drain();
			await drain();

			const first = await conductor.invoke({ name: "sync" }, {}, opts);
			await drain();
			await db.clock.advance("1m");
			const second = await conductor.invoke({ name: "sync" }, {}, opts);

			const rows = await db.sql<{ id: string; completed: boolean }[]>`
				select id, completed_at is not null as completed from pgconductor._private_executions
				where task_key = 'sync'
				order by id
			`;
			expect([...rows]).toEqual([
				{ id: first, completed: true },
				{ id: second, completed: false },
			]);
		});

		test("debounce starts a new execution after its target slot moved", async () => {
			const { db, conductor } = await setup();
			const opts = { dedupe_key: "customer-1", debounce: { seconds: 60 } };

			const first = await conductor.invoke({ name: "sync" }, {}, opts);
			await db.clock.advance("1m");
			const second = await conductor.invoke({ name: "sync" }, {}, opts);

			expect(second).toBeTruthy();
			expect(second).not.toBe(first);
		});

		test("keeps throttled and ordinary executions of the same key apart", async () => {
			const { db, conductor } = await setup();

			const throttled = await conductor.invoke(
				{ name: "sync" },
				{},
				{ dedupe_key: "customer-1", throttle: { seconds: 60 } },
			);
			const ordinary = await conductor.invoke({ name: "sync" }, {}, { dedupe_key: "customer-1" });
			const repeated = await conductor.invoke({ name: "sync" }, {}, { dedupe_key: "customer-1" });

			expect(ordinary).not.toBe(throttled);
			expect(repeated).toBe(ordinary);
			const rows = await db.sql`select id from pgconductor._private_executions`;
			expect(rows).toHaveLength(2);
		});

		test("throttles a re-invoke in the same slot while the execution runs", async () => {
			const { db, conductor } = await setup();
			const opts = { dedupe_key: "customer-1", throttle: { seconds: 60 } };
			const started = new Deferred<void>();
			const release = new Deferred<void>();
			const sync = conductor.createTask({ name: "sync" }, { invocable: true }, async () => {
				started.resolve();
				await release.promise;
			});
			const orchestrator = Orchestrator.create({
				conductor,
				tasks: [sync],
				defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
			});
			await orchestrator.start();

			try {
				const first = await conductor.invoke({ name: "sync" }, {}, opts);
				await started.promise;

				const throttled = await conductor.invoke({ name: "sync" }, {}, opts);
				const ordinary = await conductor.invoke({ name: "sync" }, {}, { dedupe_key: "customer-1" });

				expect(throttled).toBeNull();
				expect(ordinary).not.toBe(first);
				const [row] = await db.sql<{ locked: boolean; failed_at: Date | null }[]>`
					select locked_at is not null as locked, failed_at
					from pgconductor._private_executions where id = ${first}
				`;
				expect(row).toEqual({ locked: true, failed_at: null });
			} finally {
				release.resolve();
				await orchestrator.stop();
			}
		});
	});
});
