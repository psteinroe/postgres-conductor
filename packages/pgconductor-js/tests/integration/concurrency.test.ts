import { test, expect, describe, beforeAll, afterAll, afterEach } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { waitForCondition } from "../test-utils";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";

describe("Task-Level Concurrency", () => {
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

	test("concurrency=1 enforces serial execution", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDef = defineTask({ name: "serial-task" });

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDef]),
			context: {},
		});

		const executionOrder: number[] = [];
		const started = Array.from({ length: 5 }, () => new Deferred<void>());
		const blockers = Array.from({ length: 5 }, () => new Deferred<void>());
		const finished = Array.from({ length: 5 }, () => new Deferred<void>());
		let executionIndex = 0;
		let running = 0;
		let maxRunning = 0;

		const serialTask = conductor.createTask(
			{ name: "serial-task", concurrency: 1 },
			{ invocable: true },
			async () => {
				const myIndex = executionIndex++;
				executionOrder.push(myIndex);
				running++;
				maxRunning = Math.max(maxRunning, running);
				started[myIndex]?.resolve();
				try {
					await blockers[myIndex]?.promise;
				} finally {
					running--;
					finished[myIndex]?.resolve();
				}
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [serialTask],
			defaultWorker: {
				pollIntervalMs: 50,
				flushIntervalMs: 50,
				flushBatchSize: 1,
				concurrency: 10,
			},
		});

		await orchestrator.start();

		// queue 5 tasks
		for (let i = 0; i < 5; i++) {
			await conductor.invoke({ name: "serial-task" }, {});
		}

		await started[0]?.promise;
		// the worker has free slots and four ready executions, so a few polls would start a second
		// execution if the limit did not hold. This wait cannot fail the test, only miss a violation
		await new Promise((r) => setTimeout(r, 250));
		expect(executionOrder).toEqual([0]);

		// each release lets exactly the next one start
		for (let i = 0; i < 4; i++) {
			blockers[i]?.resolve();
			await started[i + 1]?.promise;
			expect(executionOrder).toEqual([...Array(i + 2).keys()]);
		}
		blockers[4]?.resolve();
		await Promise.all(finished.map((deferred) => deferred.promise));

		await orchestrator.stop();
		await orchestrator.stopped;

		expect(maxRunning).toBe(1);
		expect(executionOrder).toEqual([0, 1, 2, 3, 4]);
	}, 30000);

	test("concurrency=4 allows up to 4 parallel executions", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDef = defineTask({ name: "parallel-task" });

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDef]),
			context: {},
		});

		let runningCount = 0;
		let maxRunningCount = 0;
		const blocker = new Deferred<void>();

		const parallelTask = conductor.createTask(
			{ name: "parallel-task", concurrency: 4 },
			{ invocable: true },
			async () => {
				runningCount++;
				maxRunningCount = Math.max(maxRunningCount, runningCount);

				// wait for blocker
				await blocker.promise;

				runningCount--;
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [parallelTask],
			defaultWorker: {
				pollIntervalMs: 50,
				flushIntervalMs: 50,
				fetchBatchSize: 10,
				concurrency: 10,
			},
		});

		await orchestrator.start();

		// queue 10 tasks
		for (let i = 0; i < 10; i++) {
			await conductor.invoke({ name: "parallel-task" }, {});
		}

		await waitForCondition(() => runningCount === 4);
		// a few polls more would start a fifth if the limit did not hold
		await new Promise((r) => setTimeout(r, 150));
		expect(maxRunningCount).toBe(4);

		// release all tasks
		blocker.resolve();

		await orchestrator.stop();
		await orchestrator.stopped;
	}, 30000);

	test("task without concurrency limit runs unlimited", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDef = defineTask({ name: "unlimited-task" });

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDef]),
			context: {},
		});

		let runningCount = 0;
		let maxRunningCount = 0;
		const blocker = new Deferred<void>();

		const unlimitedTask = conductor.createTask(
			{ name: "unlimited-task" }, // no concurrency set
			{ invocable: true },
			async () => {
				runningCount++;
				maxRunningCount = Math.max(maxRunningCount, runningCount);

				await blocker.promise;

				runningCount--;
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [unlimitedTask],
			defaultWorker: {
				pollIntervalMs: 50,
				flushIntervalMs: 50,
				fetchBatchSize: 10,
				concurrency: 10,
			},
		});

		await orchestrator.start();

		// queue 10 tasks
		for (let i = 0; i < 10; i++) {
			await conductor.invoke({ name: "unlimited-task" }, {});
		}

		// limited only by the worker's concurrency
		await waitForCondition(() => runningCount === 10);

		blocker.resolve();

		await orchestrator.stop();
		await orchestrator.stopped;
	}, 30000);

	test("mixed queue with concurrency and without", async () => {
		const db = await pool.child();
		databases.push(db);

		const limitedDef = defineTask({ name: "limited-task" });
		const unlimitedDef = defineTask({ name: "unlimited-task" });

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([limitedDef, unlimitedDef]),
			context: {},
		});

		let limitedRunning = 0;
		let limitedMaxRunning = 0;
		let unlimitedRunning = 0;
		let unlimitedMaxRunning = 0;

		const limitedBlocker = new Deferred<void>();
		const unlimitedBlocker = new Deferred<void>();

		const limitedTask = conductor.createTask(
			{ name: "limited-task", concurrency: 2 },
			{ invocable: true },
			async () => {
				limitedRunning++;
				limitedMaxRunning = Math.max(limitedMaxRunning, limitedRunning);
				await limitedBlocker.promise;
				limitedRunning--;
			},
		);

		const unlimitedTask = conductor.createTask(
			{ name: "unlimited-task" },
			{ invocable: true },
			async () => {
				unlimitedRunning++;
				unlimitedMaxRunning = Math.max(unlimitedMaxRunning, unlimitedRunning);
				await unlimitedBlocker.promise;
				unlimitedRunning--;
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [limitedTask, unlimitedTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50, concurrency: 10 },
		});

		await orchestrator.start();

		// queue 5 of each
		for (let i = 0; i < 5; i++) {
			await conductor.invoke({ name: "limited-task" }, {});
			await conductor.invoke({ name: "unlimited-task" }, {});
		}

		await waitForCondition(() => limitedRunning === 2 && unlimitedRunning === 5);
		await new Promise((r) => setTimeout(r, 150));

		// limited should have max 2, unlimited can use remaining worker slots
		expect(limitedMaxRunning).toBe(2);
		expect(unlimitedMaxRunning).toBeGreaterThan(0);

		limitedBlocker.resolve();
		unlimitedBlocker.resolve();

		await orchestrator.stop();
		await orchestrator.stopped;
	}, 30000);

	test("worker claims no more executions than free slots", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDef = defineTask({ name: "long-task" });
		const blocker = new Deferred<void>();
		let started = 0;

		const create = () => {
			const conductor = Conductor.create({
				sql: db.sql,
				tasks: TaskSchemas.fromSchema([taskDef]),
				context: {},
			});
			const longTask = conductor.createTask(
				{ name: "long-task" },
				{ invocable: true },
				async () => {
					started++;
					await blocker.promise;
				},
			);
			return Orchestrator.create({
				conductor,
				tasks: [longTask],
				defaultWorker: {
					pollIntervalMs: 50,
					flushIntervalMs: 50,
					fetchBatchSize: 10,
					concurrency: 1,
				},
			});
		};

		const first = create();
		await first.start();
		await db.client.invokeBatch(
			Array.from({ length: 6 }, () => ({ task_key: "long-task", queue: "default" })),
		);

		// give the busy worker time to prefetch
		await waitForCondition(() => started === 1);
		await new Promise((r) => setTimeout(r, 150));

		const second = create();
		await second.start();
		await waitForCondition(() => started === 2);
		await new Promise((r) => setTimeout(r, 150));

		const locks = await db.sql<{ locked_by: string; count: number }[]>`
			select locked_by::text, count(*)::int as count
			from pgconductor._private_executions
			where task_key = 'long-task' and locked_by is not null
			group by locked_by
		`;

		expect(started).toBe(2);
		expect(locks).toHaveLength(2);
		expect(locks.every((lock) => lock.count === 1)).toBe(true);

		blocker.resolve();
		await first.stop();
		await second.stop();
	}, 30000);
});
