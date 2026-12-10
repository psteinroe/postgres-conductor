import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { PermanentError } from "../../src/permanent-error";
import { StepFailedError, StepTimeoutError } from "../../src/task-context";

describe("Step Retries", () => {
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

	async function setup(
		name: string,
		handler: Parameters<
			ReturnType<typeof Conductor.create<any, any, any>>["createTask"]
		>[2] extends infer H
			? H
			: never,
		options: { maxAttempts?: number } = {},
	) {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([defineTask({ name, payload: z.object({}) })]),
			context: {},
			clock: db.clock,
		});
		const task = conductor.createTask(
			{ name, maxAttempts: options.maxAttempts || 3 },
			{ invocable: true },
			handler as never,
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
		});
		await conductor.ensureInstalled();
		return { db, conductor, orchestrator };
	}

	async function execution(db: TestDatabase) {
		const [row] = await db.sql<
			{
				attempts: number;
				last_error: string | null;
				completed_at: Date | null;
				failed_at: Date | null;
				result: unknown;
				run_at: Date;
			}[]
		>`select attempts, last_error, completed_at, failed_at, result, run_at
			from pgconductor._private_executions where task_key <> 'pgconductor.maintenance'`;
		return row;
	}

	/** Drain until the execution ended: a drain stops before claiming what it released */
	async function settle(db: TestDatabase, orchestrator: Orchestrator) {
		for (let i = 0; i < 20; i++) {
			await orchestrator.drain();
			const row = await execution(db);
			if (row?.completed_at || row?.failed_at) return;
		}
		throw new Error("execution did not end");
	}

	test("retries the failing callback in later attempts that spend no attempt", async () => {
		const tries: number[] = [];
		let replays = 0;
		const { db, conductor, orchestrator } = await setup(
			"flaky",
			async (_event: unknown, ctx: any) => {
				replays++;
				const value = await ctx.step(
					"call",
					{ retries: { limit: 5, delay: 0 } },
					({ attempt }: { attempt: number }) => {
						tries.push(attempt);
						if (attempt < 4) throw new Error(`boom ${attempt}`);
						return attempt;
					},
				);
				return { value };
			},
			{ maxAttempts: 1 },
		);

		await conductor.invoke({ name: "flaky" }, {});
		await settle(db, orchestrator);

		expect(tries).toEqual([1, 2, 3, 4]);
		expect(replays).toBe(4);
		expect(await execution(db)).toMatchObject({ attempts: 1, result: { value: 4 } });
		const [attempts] = await db.sql<{ result: unknown }[]>`
			select result from pgconductor._private_steps where key = 'pgconductor.step-attempts:call'
		`;
		expect(attempts?.result).toEqual({ failures: 3, error: "boom 3" });
	}, 30000);

	test("saves the error once the tries are used up and throws it on every replay", async () => {
		const thrown: unknown[] = [];
		let calls = 0;
		const { db, conductor, orchestrator } = await setup(
			"exhausted",
			async (_event: unknown, ctx: any) => {
				try {
					await ctx.step("call", { retries: { limit: 1, delay: 0 } }, () => {
						calls++;
						throw new TypeError("still broken");
					});
				} catch (err) {
					thrown.push(err);
				}
				await ctx.sleep("nap", 0);
				return {};
			},
		);

		await conductor.invoke({ name: "exhausted" }, {});
		await settle(db, orchestrator);

		expect(calls).toBe(2);
		// once when the last try fails, once in the replay after the sleep
		expect(thrown).toHaveLength(2);
		for (const err of thrown) {
			expect(err).toBeInstanceOf(StepFailedError);
			expect(err).toMatchObject({
				stepKey: "call",
				attempts: 2,
				message: "still broken",
				errorName: "TypeError",
			});
		}
		expect((thrown[0] as StepFailedError).cause).toBeInstanceOf(TypeError);
		expect(await execution(db)).toMatchObject({ completed_at: expect.any(Date) });
	}, 30000);

	test("a step error the handler does not catch fails the attempt", async () => {
		const { db, conductor, orchestrator } = await setup(
			"uncaught",
			async (_event: unknown, ctx: any) => {
				await ctx.step("call", { retries: { limit: 0, delay: 0 } }, () => {
					throw new Error("nope");
				});
				return {};
			},
			{ maxAttempts: 1 },
		);

		await conductor.invoke({ name: "uncaught" }, {});
		await settle(db, orchestrator);

		expect(await execution(db)).toMatchObject({
			failed_at: expect.any(Date),
			last_error: "nope",
		});
	}, 30000);

	test("never retries a PermanentError", async () => {
		let calls = 0;
		const { db, conductor, orchestrator } = await setup(
			"permanent",
			async (_event: unknown, ctx: any) => {
				await ctx.step("call", { retries: { limit: 5, delay: 0 } }, () => {
					calls++;
					throw new PermanentError("bad input");
				});
				return {};
			},
		);

		await conductor.invoke({ name: "permanent" }, {});
		await settle(db, orchestrator);

		expect(calls).toBe(1);
		expect(await execution(db)).toMatchObject({
			attempts: 1,
			failed_at: expect.any(Date),
			last_error: "bad input",
		});
	}, 30000);

	test("a try that runs past the timeout fails and its signal aborts", async () => {
		const signals: AbortSignal[] = [];
		const thrown: unknown[] = [];
		const { db, conductor, orchestrator } = await setup(
			"slow",
			async (_event: unknown, ctx: any) => {
				try {
					await ctx.step(
						"call",
						{ timeout: 50, retries: { limit: 1, delay: 0 } },
						({ signal }: { signal: AbortSignal }) => {
							signals.push(signal);
							return new Promise(() => {});
						},
					);
				} catch (err) {
					thrown.push(err);
				}
				return {};
			},
		);

		await conductor.invoke({ name: "slow" }, {});
		await settle(db, orchestrator);

		expect(signals).toHaveLength(2);
		expect(signals.every((s) => s.aborted)).toBe(true);
		expect(signals[0]?.reason).toBeInstanceOf(StepTimeoutError);
		expect(thrown).toHaveLength(1);
		expect(thrown[0]).toMatchObject({ name: "StepFailedError", errorName: "StepTimeoutError" });
		expect(await execution(db)).toMatchObject({ completed_at: expect.any(Date) });
	}, 30000);

	test("waits for the backoff between tries", async () => {
		let calls = 0;
		const { db, conductor, orchestrator } = await setup(
			"backoff",
			async (_event: unknown, ctx: any) => {
				await ctx.step(
					"call",
					{ retries: { limit: 3, delay: "1h", backoff: "exponential" } },
					() => {
						calls++;
						throw new Error("down");
					},
				);
				return {};
			},
		);
		await db.clock.set(new Date("2026-01-01T00:00:00Z"));
		await conductor.invoke({ name: "backoff" }, {});

		const delays: number[] = [];
		for (let i = 0; i < 3; i++) {
			const before = db.clock.now().getTime();
			await orchestrator.drain();
			const { run_at } = (await execution(db)) || { run_at: new Date(0) };
			delays.push(Math.round((run_at.getTime() - before) / 3_600_000));
			await db.clock.set(run_at);
		}
		await orchestrator.drain();

		expect(delays).toEqual([1, 2, 4]);
		expect(calls).toBe(4);
		expect(await execution(db)).toMatchObject({ attempts: 1, last_error: "down" });
	}, 30000);
});
