import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { setTimeout as sleep } from "node:timers/promises";
import { DefaultLogger } from "../../src/lib/logger";
import type { TaskContext } from "../../src/task-context";
import { waitForCondition, within } from "../test-utils";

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

	test("concurrent steps of the same name return the result that was saved first", async () => {
		const db = await pool.child();
		databases.push(db);

		const taskDefinitions = defineTask({
			name: "same-name-steps",
			returns: z.object({ results: z.array(z.number()) }),
		});
		const done = new Deferred<number[]>();
		const conductor = Conductor.create({
			pool: db.pool,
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
			pool: db.pool,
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
			pool: db.pool,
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
			pool: db.pool,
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
		const conductor = Conductor.create({ pool: db.pool, context: {} });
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

	describe("a callback with a ctx of its own can end the attempt", () => {
		async function run(
			handler: (ctx: TaskContext, attempt: number) => Promise<void>,
			options: { timeoutMs?: number; maxAttempts?: number } = {},
		) {
			const db = await pool.child();
			databases.push(db);
			const errors: string[] = [];
			const logger = new DefaultLogger();
			logger.error = (message) => errors.push(String(message));
			const conductor = Conductor.create({
				pool: db.pool,
				logger,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "nested" })]),
				context: { service: "from context" },
				middleware: [async (_attempt, next) => next({ added: "by middleware" })],
			});
			let attempts = 0;
			const task = conductor.createTask(
				{ name: "nested", ...options },
				{ invocable: true },
				async (_event, ctx) => handler(ctx, ++attempts),
			);
			const orchestrator = Orchestrator.create({
				conductor,
				tasks: [task],
				defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
			});
			await orchestrator.start();
			const id = await conductor.invoke({ name: "nested" }, {});
			const done = () => within(conductor.waitForResult(id, { pollIntervalMs: 20 }), 5000);
			const stop = () => within(orchestrator.stop(), 5000);
			return { db, conductor, id, errors, done, stop };
		}
		const forever = () => new Promise<void>(() => {});
		const untilStopped = async (ctx: TaskContext, started: Deferred<void>) => {
			while (true) {
				await ctx.checkpoint();
				started.resolve();
				await sleep(10);
			}
		};

		test("ctx.sleep() in a step suspends, and the step runs again after it", async () => {
			let calls = 0;
			const { errors, done, stop } = await run(async (outer) => {
				await outer.step("work", async (ctx) => {
					calls++;
					await ctx.sleep("nap", 50);
				});
			});
			expect(await done()).toBe("done");
			expect(calls).toBe(2);
			expect(await stop()).toBe("done");
			expect(errors).toEqual([]);
		}, 30000);

		test("a stop ends a step after the steps beside it saved their results", async () => {
			const started = new Deferred<void>();
			const { db, conductor, id, stop } = await run(async (outer) => {
				await Promise.all([
					outer.step("long", (ctx) => untilStopped(ctx, started)),
					outer.step("beside", async () => {
						await started.promise;
						await sleep(500);
					}),
				]);
			});
			await started.promise;
			expect(await stop()).toBe("done");
			expect(await conductor.getExecution(id)).toMatchObject({ status: "pending" });
			const steps = await db.sql`select key from pgconductor._private_steps`;
			expect([...steps]).toEqual([{ key: "beside" }]);
		}, 30000);

		test("a stop ends a signal handler at its next step", async () => {
			const started = new Deferred<void>();
			const { conductor, id, stop } = await run(async (outer) => {
				outer.onSignal("begin", async (_payload, _info, ctx) => {
					started.resolve();
					await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve));
					await ctx.step("close", async () => {});
				});
				await forever();
			});
			await conductor.signal(id, { name: "begin", id: "b1" });
			await started.promise;
			expect(await stop()).toBe("done");
			expect(await conductor.getExecution(id)).toMatchObject({ status: "pending" });
		}, 30000);

		test.each(["complete", "stop"] as const)(
			"a %s in a call inside a step inside a signal handler ends all of them",
			async (how) => {
				const started = new Deferred<void>();
				const { conductor, id, errors, done, stop } = await run(async (outer) => {
					outer.onSignal("begin", async (_payload, _info, handlerCtx) => {
						await handlerCtx.step("work", async (ctx) => {
							if (how === "complete") await ctx.complete();
							else await untilStopped(ctx, started);
						});
					});
					await forever();
				});
				await conductor.signal(id, { name: "begin", id: "b1" });
				if (how === "complete") expect(await done()).toBe("done");
				else await started.promise;
				expect(await stop()).toBe("done");
				expect(errors).toEqual([]);
			},
			30000,
		);

		test("it is the same execution with the same steps, context and middleware additions", async () => {
			const seen: object[] = [];
			const { db, id, errors, done, stop } = await run(async (outer) => {
				await outer.step("outer", async (ctx) => {
					const child = await ctx.step("inner", () => "saved");
					await ctx.setState({ from: "step" });
					seen.push({ child, id: ctx.executionId, extra: { ...ctx } });
				});
				seen.push({ inner: await outer.step("inner", () => "not run"), state: outer.state });
			});
			expect(await done()).toBe("done");
			await stop();
			expect(seen).toEqual([
				{ child: "saved", id, extra: { service: "from context", added: "by middleware" } },
				{ inner: "saved", state: { from: "step" } },
			]);
			const steps = await db.sql`select key from pgconductor._private_steps order by key`;
			expect(steps.map((step) => step.key)).toEqual(["inner", "outer"]);
			expect(errors).toEqual([]);
		}, 30000);

		test("a state write that lost its claim does not hold up the one of a signal handler", async () => {
			const started = new Deferred<void>();
			const suspended = new Deferred<void>();
			const { conductor, id, stop } = await run(async (outer) => {
				outer.onSignal("begin", async (_payload, _info, ctx) => {
					started.resolve();
					// Queued behind the write below, whose call never returns
					await suspended.promise;
					await ctx.setState({ from: "handler" });
				});
				outer.signal.addEventListener("abort", () => {
					void outer.setState({ from: "outside" });
					suspended.resolve();
				});
				await started.promise;
				// Gives up the claim while the handler runs
				await outer.waitForAny("wait", { other: { signal: "other" } });
			});
			await conductor.signal(id, { name: "begin", id: "b1" });
			await suspended.promise;
			expect(await stop()).toBe("done");
		}, 30000);

		test("a callback that calls the outer ctx is reported at the call, once", async () => {
			const { conductor, id, errors, done, stop } = await run(async (outer) => {
				outer.onSignal("save", async () => {
					await outer.setState({ saved: true });
				});
				await outer.step("work", async () => {
					await outer.step("inner", () => {});
					await outer.checkpoint();
				});
				await outer.untilIdle(async () => {
					while (!outer.state) await sleep(10);
				});
			});
			await conductor.signal(id, { name: "save", id: "s1" });
			expect(await done()).toBe("done");
			await stop();
			expect(errors.sort()).toEqual([
				expect.stringMatching(
					/^Task "nested": signal handler "save" calls a ctx .* ctx\.onSignal\("save", async \(payload, info, ctx\)/,
				),
				expect.stringMatching(
					/^Task "nested": step "work" calls a ctx .* ctx\.step\("work", async \(ctx\)/,
				),
			]);
		}, 30000);

		test("code beside a callback may use the outer ctx", async () => {
			const { conductor, id, errors, done, stop } = await run(async (outer) => {
				const handled = new Deferred<void>();
				outer.onSignal("input", async (_payload, _info, ctx) => {
					await ctx.setState({ handled: true });
					await sleep(100);
					handled.resolve();
				});
				let round = 0;
				const beside = (async () => {
					while (!handled.isSettled) await outer.step(`beside-${round++}`, () => sleep(10));
				})();
				await Promise.all([handled.promise, beside]);
			});
			await conductor.signal(id, { name: "input", id: "i1" });
			expect(await done()).toBe("done");
			await stop();
			expect(errors).toEqual([]);
		}, 30000);

		test("a step that hangs in the outer ctx is reported while the worker waits for it", async () => {
			const { errors, done, stop } = await run(
				async (outer, attempt) => {
					if (attempt > 1) return;
					await outer.step("work", async () => {
						await sleep(10);
						await outer.sleep("nap", 10);
					});
				},
				{ timeoutMs: 1000 },
			);
			// The timeout ends the wait
			expect(await done()).toBe("done");
			await stop();
			expect(errors).toEqual([
				expect.stringMatching(
					/^Task "nested": the attempt ended, but the worker still waits for its step "work"\. .* ctx\.step\("work", async \(ctx\)/,
				),
			]);
		}, 30000);
	});
});
