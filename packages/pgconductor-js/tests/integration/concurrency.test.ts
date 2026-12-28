import { test, expect, describe, beforeAll, afterAll, afterEach, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { waitForCondition } from "../test-utils";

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

		// wait for tasks to start (should be 4 max)
		await new Promise((r) => setTimeout(r, 500));
		expect(maxRunningCount).toBeGreaterThan(0);
		expect(maxRunningCount).toBeLessThanOrEqual(4);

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

		// wait for tasks to start (should be limited by worker concurrency=10)
		await new Promise((r) => setTimeout(r, 500));
		expect(maxRunningCount).toBeGreaterThan(0);
		expect(maxRunningCount).toBeLessThanOrEqual(10);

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

		// wait for tasks to start
		await new Promise((r) => setTimeout(r, 500));

		// limited should have max 2, unlimited can use remaining worker slots
		expect(limitedMaxRunning).toBeGreaterThan(0);
		expect(limitedMaxRunning).toBeLessThanOrEqual(2);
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
		await new Promise((r) => setTimeout(r, 500));

		const second = create();
		await second.start();
		await new Promise((r) => setTimeout(r, 500));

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

	// Polls are a minute apart, so only a settlement can start the next execution in time
	async function setupSlowPoll(
		limits: { limited: number; other?: boolean },
		handler: () => Promise<void>,
	) {
		const db = await pool.child();
		databases.push(db);
		const limitedDef = defineTask({ name: "limited-task" });
		const otherDef = defineTask({ name: "other-task" });
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([limitedDef, otherDef]),
			context: {},
		});
		await conductor.ensureInstalled();
		const limited = conductor.createTask(
			{ name: "limited-task", concurrency: limits.limited },
			{ invocable: true },
			handler,
		);
		const other = conductor.createTask({ name: "other-task" }, { invocable: true }, async () => {});
		const claims = vi.spyOn(conductor.db, "getExecutions");
		const settlements = vi.spyOn(conductor.db, "returnExecutions");
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: limits.other ? [limited, other] : [limited],
			defaultWorker: { pollIntervalMs: 60_000, concurrency: 10 },
		});
		const completed = async () => {
			const [row] = await db.sql<{ count: number }[]>`
				select count(*)::int as count from pgconductor._private_executions
				where task_key = 'limited-task' and completed_at is not null
			`;
			return row?.count;
		};
		return { conductor, orchestrator, claims, settlements, completed };
	}

	test.each([
		{ name: "alone in its queue", limited: 1, other: false },
		{ name: "beside an unlimited task", limited: 1, other: true },
		{ name: "with a limit of 3", limited: 3, other: false },
	])(
		"a settlement starts the next execution of a limited task $name",
		async (limits) => {
			let running = 0;
			let maxRunning = 0;
			const { conductor, orchestrator, claims, completed } = await setupSlowPoll(
				limits,
				async () => {
					maxRunning = Math.max(maxRunning, ++running);
					await new Promise((r) => setTimeout(r, 5));
					running--;
				},
			);
			await conductor.invoke(
				{ name: "limited-task" },
				Array.from({ length: 9 }, () => ({ payload: {} })),
			);
			await orchestrator.start();
			try {
				await waitForCondition(async () => (await completed()) === 9);
				expect(maxRunning).toBeLessThanOrEqual(limits.limited);
				// At most a claim before and one after each settlement
				expect(claims.mock.calls.length).toBeLessThanOrEqual(2 * 9 + 2);
			} finally {
				await orchestrator.stop();
			}
		},
		30000,
	);

	test("a limited task without a backlog causes one empty claim, not one per settlement", async () => {
		const blockers = Array.from({ length: 5 }, () => new Deferred<void>());
		let started = 0;
		const { conductor, orchestrator, claims, settlements, completed } = await setupSlowPoll(
			{ limited: 10 },
			async () => blockers[started++]?.promise,
		);
		await conductor.invoke(
			{ name: "limited-task" },
			Array.from({ length: 5 }, () => ({ payload: {} })),
		);
		await orchestrator.start();
		try {
			await waitForCondition(() => started === 5 && claims.mock.calls.length === 2);
			for (const [index, blocker] of blockers.entries()) {
				blocker.resolve();
				await waitForCondition(async () => (await completed()) === index + 1);
			}
			expect(settlements.mock.calls.length).toBe(5);
			await new Promise((r) => setTimeout(r, 250));
			expect(claims.mock.calls.length).toBe(3);
		} finally {
			await orchestrator.stop();
		}
	}, 30000);

	test("stop() ends the wait for a slot", async () => {
		const release = new Deferred<void>();
		const started = new Deferred<void>();
		const { conductor, orchestrator, claims, completed } = await setupSlowPoll(
			{ limited: 1 },
			() => {
				started.resolve();
				return release.promise;
			},
		);
		await conductor.invoke({ name: "limited-task" }, [{ payload: {} }, { payload: {} }]);
		await orchestrator.start();
		await started.promise;
		const stopped = orchestrator.stop();
		release.resolve();
		await stopped;
		// The slot it freed on the way out starts nothing
		expect(await completed()).toBe(1);
		// Polls of size 0 only read cancellations while handlers finish
		expect(claims.mock.calls.map(([{ batchSize }]) => batchSize).filter(Boolean)).toHaveLength(1);
	}, 30000);

	test.each<{ name: string; end: (ctx: { sleep: () => Promise<void> }) => Promise<void> }>([
		{ name: "fails and will be retried", end: () => Promise.reject(new Error("boom")) },
		{ name: "suspends", end: (ctx) => ctx.sleep() },
	])(
		"the next execution starts when the running one $name",
		async ({ end }) => {
			const db = await pool.child();
			databases.push(db);
			const conductor = Conductor.create({
				sql: db.sql,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "limited-task" })]),
				context: {},
			});
			await conductor.ensureInstalled();
			const started = new Set<string>();
			const task = conductor.createTask(
				{ name: "limited-task", concurrency: 1 },
				{ invocable: true },
				async (_event, ctx) => {
					started.add(ctx.executionId);
					await end({ sleep: () => ctx.sleep("pause", "1h") });
				},
			);
			const orchestrator = Orchestrator.create({
				conductor,
				tasks: [task],
				defaultWorker: { pollIntervalMs: 60_000, concurrency: 10 },
			});
			await conductor.invoke(
				{ name: "limited-task" },
				Array.from({ length: 4 }, () => ({ payload: {} })),
			);
			await orchestrator.start();
			try {
				await waitForCondition(() => started.size === 4);
			} finally {
				await orchestrator.stop();
			}
		},
		30000,
	);

	test("the next execution starts after a settlement that had to be repeated one by one", async () => {
		let started = 0;
		const { conductor, orchestrator, settlements, completed } = await setupSlowPoll(
			{ limited: 1 },
			async () => {
				started++;
			},
		);
		await conductor.invoke({ name: "limited-task" }, [{ payload: {} }, { payload: {} }]);
		settlements.mockRejectedValueOnce(new Error("rejected batch"));
		await orchestrator.start();
		try {
			await waitForCondition(async () => (await completed()) === 2);
			expect(started).toBe(2);
		} finally {
			await orchestrator.stop();
		}
	}, 30000);

	test("batches of a limited task follow each other", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "batched" })]),
			context: {},
		});
		await conductor.ensureInstalled();
		const sizes: number[] = [];
		const task = conductor.createTask(
			{ name: "batched", concurrency: 3, batch: { size: 3, timeoutMs: 50 } },
			{ invocable: true },
			async (events) => {
				sizes.push(events.length);
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 60_000, concurrency: 4, fetchBatchSize: 12 },
		});
		await conductor.invoke(
			{ name: "batched" },
			Array.from({ length: 9 }, () => ({ payload: {} })),
		);
		await orchestrator.start();
		try {
			await waitForCondition(() => sizes.reduce((sum, size) => sum + size, 0) === 9);
			expect(Math.max(...sizes)).toBeLessThanOrEqual(3);
		} finally {
			await orchestrator.stop();
		}
	}, 30000);
});
