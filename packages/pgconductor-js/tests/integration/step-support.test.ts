import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { waitForCondition } from "../test-utils";

describe("Step Support", () => {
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

	test("step() caches results across retries", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "step-task",
			payload: z.object({ value: z.number() }),
			returns: z.object({ result: z.number() }),
		});

		const expensiveFn = vi.fn((n: number) => n * 2);
		const taskCompleted = new Deferred<void>();

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
		});

		const stepTask = conductor.createTask(
			{ name: "step-task" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					const result = await ctx.step("expensive-step", () => {
						return expensiveFn(event.payload.value);
					});

					taskCompleted.resolve();
					return { result };
				}
				throw new Error("Unexpected event type");
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [stepTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		await conductor.invoke({ name: "step-task" }, { value: 5 });
		await taskCompleted.promise;
		await orchestrator.stop();

		// Expensive function should only be called once
		expect(expensiveFn).toHaveBeenCalledTimes(1);
		expect(expensiveFn).toHaveBeenCalledWith(5);
	}, 30000);

	test("concurrent steps of the same name return the result that was saved first", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "same-name-steps",
			returns: z.object({ results: z.array(z.number()) }),
		});
		const done = new Deferred<number[]>();
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
		});
		const task = conductor.createTask(
			{ name: "same-name-steps" },
			{ invocable: true },
			async (_event, ctx) => {
				const results = await Promise.all([1, 2, 3].map((n) => ctx.step("fetch", () => n)));
				done.resolve(results);
				return { results };
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});
		await orchestrator.start();
		await conductor.invoke({ name: "same-name-steps" }, {});
		const results = await done.promise;
		await orchestrator.stop();

		const [stored] = await db.sql<[{ result: { result: number } }]>`
			select result from pgconductor._private_steps where key = 'fetch'
		`;
		expect(results).toEqual([stored.result.result, stored.result.result, stored.result.result]);
	}, 30000);

	test("sleep() pauses execution and resumes", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "sleep-task",
			payload: z.object({ delay: z.number() }),
			returns: z.object({ completed: z.boolean() }),
		});

		const executionSteps = vi.fn((step: string) => step);
		const sleepStarted = new Deferred<void>();
		const sleepFinished = new Deferred<void>();

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
			clock: db.clock,
		});

		const sleepTask = conductor.createTask(
			{ name: "sleep-task" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					executionSteps("before-sleep");
					sleepStarted.resolve();
					await ctx.sleep("wait", event.payload.delay);
					executionSteps("after-sleep");
					sleepFinished.resolve();
					return { completed: true };
				}
				throw new Error("Unexpected event type");
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [sleepTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		await conductor.invoke({ name: "sleep-task" }, { delay: 60_000 });
		await sleepStarted.promise;

		expect(executionSteps).toHaveBeenCalledWith("before-sleep");
		expect(executionSteps).not.toHaveBeenCalledWith("after-sleep");

		await waitForCondition(async () => {
			const [execution] = await db.sql<{ sleeping: boolean }[]>`
				select locked_by is null and run_at > pgconductor._private_current_time() as sleeping
				from pgconductor._private_executions
				where task_key = 'sleep-task'
			`;
			return execution?.sleeping === true;
		});
		expect(executionSteps).not.toHaveBeenCalledWith("after-sleep");

		await db.clock.advance("60s");
		await sleepFinished.promise;
		expect(executionSteps).toHaveBeenCalledWith("after-sleep");

		await orchestrator.stop();
	}, 30000);

	test("checkpoint() works without crashing", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "checkpoint-task",
			payload: z.object({ items: z.number() }),
			returns: z.object({ processed: z.number() }),
		});

		const processedItems = vi.fn((item: number) => item);
		const checkpointCompleted = new Deferred<void>();

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
		});

		const checkpointTask = conductor.createTask(
			{ name: "checkpoint-task" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					for (let i = 0; i < event.payload.items; i++) {
						processedItems(i);
						await ctx.checkpoint();
						// Simulate some work
						await new Promise((r) => setTimeout(r, 50));
					}
					checkpointCompleted.resolve();
					return { processed: event.payload.items };
				}
				throw new Error("Unexpected event type");
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [checkpointTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		await conductor.invoke({ name: "checkpoint-task" }, { items: 5 });
		await checkpointCompleted.promise;
		await orchestrator.stop();

		// Should have processed all items
		expect(processedItems).toHaveBeenCalledTimes(5);
	}, 30000);

	test("step() with multiple steps in sequence", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "multi-step-task",
			payload: z.object({ x: z.number() }),
			returns: z.object({ result: z.number() }),
		});

		const step1Fn = vi.fn((n: number) => n + 1);
		const step2Fn = vi.fn((n: number) => n * 2);
		const step3Fn = vi.fn((n: number) => n - 3);
		const stepsCompleted = new Deferred<void>();

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
		});

		const multiStepTask = conductor.createTask(
			{ name: "multi-step-task" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					const a = await ctx.step("step1", () => step1Fn(event.payload.x));
					const b = await ctx.step("step2", () => step2Fn(a));
					const c = await ctx.step("step3", () => step3Fn(b));
					stepsCompleted.resolve();
					return { result: c };
				}
				throw new Error("Unexpected event type");
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [multiStepTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		await conductor.invoke({ name: "multi-step-task" }, { x: 5 });
		await stepsCompleted.promise;
		await orchestrator.stop();

		// All steps should execute once
		expect(step1Fn).toHaveBeenCalledTimes(1);
		expect(step1Fn).toHaveBeenCalledWith(5);

		expect(step2Fn).toHaveBeenCalledTimes(1);
		expect(step2Fn).toHaveBeenCalledWith(6);

		expect(step3Fn).toHaveBeenCalledTimes(1);
		expect(step3Fn).toHaveBeenCalledWith(12);
	}, 30000);

	test("step() reads its key only once the execution has saved steps", async () => {
		const db = await pool.child();
		databases.push(db);

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "read-steps" })]),
			context: {},
		});
		const reads: string[] = [];
		const loadStep = conductor.db.loadStep.bind(conductor.db);
		conductor.db.loadStep = async (args, opts) => {
			reads.push(args.key);
			return loadStep(args, opts);
		};
		const first = vi.fn(() => 1);
		const completed = new Deferred<void>();
		const task = conductor.createTask(
			{ name: "read-steps" },
			{ invocable: true },
			async (_event, ctx) => {
				await ctx.step("first", first);
				await ctx.sleep("pause", 50);
				await ctx.step("second", () => 2);
				completed.resolve();
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});
		await orchestrator.start();
		await conductor.invoke({ name: "read-steps" }, {});
		await completed.promise;
		await orchestrator.stop();

		// The first claim found no steps, so only the sleep read its key; the resumed attempt replays
		expect(first).toHaveBeenCalledTimes(1);
		expect(reads).toEqual(["pause", "first", "pause", "second"]);
	}, 30000);

	test("step() results are properly unwrapped after hangup", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "step-unwrap-task",
			payload: z.object({ items: z.array(z.string()) }),
			returns: z.object({ count: z.number() }),
		});

		let transformedValue: string[] | undefined;
		let countValue: number | undefined;
		const completed = new Deferred<void>();

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinitions]),
			context: {},
		});

		const stepUnwrapTask = conductor.createTask(
			{ name: "step-unwrap-task" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					const transformed = await ctx.step("transform", () => {
						return event.payload.items.map((item) => item.toUpperCase());
					});

					transformedValue = transformed;

					await ctx.sleep("pause", 100);

					const count = await ctx.step("count", () => {
						countValue = transformed.length;
						return transformed.length;
					});

					completed.resolve();
					return { count };
				}
				throw new Error("Unexpected event type");
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [stepUnwrapTask],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});

		await orchestrator.start();

		await conductor.invoke({ name: "step-unwrap-task" }, { items: ["apple", "banana", "cherry"] });
		await completed.promise;
		await orchestrator.stop();

		expect(transformedValue).toEqual(["APPLE", "BANANA", "CHERRY"]);
		expect(countValue).toBe(3);
	}, 30000);

	test("loadStep() returns saved steps after the claim moved to another orchestrator", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ sql: db.sql, context: {} });
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "reclaimed-task", queue: "default" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.invoke({ task_key: "reclaimed-task", queue: "default" });
		const execution = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "default",
				batchSize: 1,
				taskKeys: ["reclaimed-task"],
			})
		).executions[0];
		if (!execution) throw new Error("expected claimed execution");

		await db.client.saveStep({
			executionId: execution.id,
			queue: execution.queue,
			orchestratorId: execution.locked_by,
			claimToken: execution.claim_token,
			key: "side-effect",
			result: { result: 42 },
		});
		await db.sql`
			update pgconductor._private_executions
			set locked_by = ${crypto.randomUUID()}::uuid
			where id = ${execution.id}::uuid
		`;

		const cached = await db.client.loadStep({
			executionId: execution.id,
			queue: execution.queue,
			key: "side-effect",
		});
		expect(cached).toEqual({ result: 42 });
	});
});
