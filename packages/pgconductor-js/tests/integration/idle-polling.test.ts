import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import type { ClaimResult } from "../../src/database-client";
import { Deferred } from "../../src/lib/deferred";
import { TaskSchemas } from "../../src/schemas";
import type { TaskContext } from "../../src/task-context";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";

const BASE = 1_000;
const IDLE = 20_000;
// Resolution of the fake time
const STEP = 250;
// Off the due times by more than BASE at every multiple of IDLE
const START = new Date("2030-01-01T12:00:17.300Z");

const work = defineTask({ name: "work", payload: z.object({}) });
const tasks = TaskSchemas.fromSchema([work]);

describe("idle polling", () => {
	let pool: TestDatabasePool;
	const cleanups: (() => Promise<unknown>)[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	});

	afterEach(async () => {
		vi.useRealTimers();
		for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	/** Runs a worker on fake timers; database time is set to the fake time before every claim */
	async function setup(
		handler: (ctx: TaskContext) => Promise<void>,
		{
			options = {},
			trigger,
		}: {
			options?: { actor?: boolean; maxAttempts?: number; window?: [string, string] };
			trigger?: { cron: string; name: string };
		} = {},
	) {
		const db = await pool.child();
		const conductor = Conductor.create({ pool: db.pool, tasks, context: {} });
		await conductor.ensureInstalled();
		const task = conductor.createTask(
			{ name: "work", ...options },
			trigger ? [{ invocable: true }, trigger] : { invocable: true },
			async (_event, ctx) => handler(ctx),
		);
		const worker = conductor.createWorker({
			queue: "default",
			tasks: [task],
			config: {
				pollIntervalMs: BASE,
				idlePollIntervalMs: IDLE,
				flushIntervalMs: 10,
				concurrency: 2,
			},
		});

		vi.useFakeTimers({ now: START });
		const polls: number[] = [];
		let claiming = 0;
		let afterClaim = async (result: ClaimResult) => result;
		const getExecutions = conductor.db.getExecutions.bind(conductor.db);
		conductor.db.getExecutions = async (args) => {
			polls.push(Date.now());
			claiming++;
			try {
				await db.clock.set(new Date());
				return await afterClaim(await getExecutions(args));
			} finally {
				claiming--;
			}
		};
		await db.clock.set(START);
		await worker.start(await db.registerOrchestrator());
		cleanups.push(() => worker.stop());

		/** Advances up to `ms`, letting the queries of each step finish; returns the last run_at seen */
		const run = async (ms: number, until = () => false) => {
			let runAt = 0;
			for (let elapsed = 0; elapsed < ms && !until(); elapsed += STEP) {
				vi.advanceTimersByTime(STEP);
				do {
					const [row] = await db.sql<{ run_at: Date }[]>`
						select run_at from pgconductor._private_executions
						where task_key = 'work' and is_available and run_at < 'infinity'
					`;
					if (row) runAt = row.run_at.getTime();
				} while (claiming > 0);
			}
			return runAt;
		};
		return {
			db,
			conductor,
			run,
			longestWait: () => Math.max(...polls.slice(1).map((at, i) => at - (polls[i] || 0))),
			onClaim: (callback: typeof afterClaim) => {
				afterClaim = callback;
			},
		};
	}

	type Setup = Awaited<ReturnType<typeof setup>>;
	type Case = {
		handler: (ctx: TaskContext, run: number) => Promise<void>;
		setup?: Parameters<typeof setup>[1];
		prepare?: (setup: Setup) => Promise<unknown>;
		/** The run that is due during a long wait */
		lastRun: number;
		/** When it is due; otherwise the last `run_at` seen before the run */
		due?: Date;
	};
	const invoke = ({ conductor }: Setup) => conductor.invoke(work, {});
	const cases: Record<string, Case> = {
		"a sleep": {
			handler: async (ctx) => ctx.sleep("nap", 47_300),
			prepare: invoke,
			lastRun: 2,
		},
		"a retry": {
			handler: async (_ctx, run) => {
				// The backoff after the third attempt is 60s
				if (run < 4) throw new Error("again");
			},
			setup: { options: { maxAttempts: 4 } },
			prepare: invoke,
			lastRun: 4,
		},
		"an alarm": {
			handler: async (ctx, run) => {
				if (run === 1) ctx.setAlarm(new Date(Date.now() + 47_300));
			},
			setup: { options: { actor: true } },
			prepare: invoke,
			lastRun: 2,
		},
		"a delayed signal": {
			handler: async () => {},
			setup: { options: { actor: true } },
			prepare: async (setup) => {
				const id = await invoke(setup);
				await setup.run(2 * BASE);
				await setup.conductor.signal(
					id,
					{ id: "wake", name: "wake" },
					{ at: new Date(Date.now() + 47_300) },
				);
			},
			lastRun: 2,
		},
		"a cron occurrence": {
			handler: async () => {},
			setup: { trigger: { cron: "0 */2 * * * *", name: "every-2min" } },
			lastRun: 1,
			due: new Date("2030-01-01T12:02:00Z"),
		},
		"a window opening": {
			handler: async () => {},
			setup: { options: { window: ["12:01", "13:00"] } },
			prepare: invoke,
			lastRun: 1,
			due: new Date("2030-01-01T12:01:00Z"),
		},
	};

	test.each(Object.entries(cases))("%s is on time during a long wait", async (_name, spec) => {
		const starts: number[] = [];
		const harness = await setup(async (ctx) => {
			starts.push(Date.now());
			await spec.handler(ctx, starts.length);
		}, spec.setup);
		await spec.prepare?.(harness);

		const runAt = await harness.run(180_000, () => starts.length === spec.lastRun);

		expect(starts).toHaveLength(spec.lastRun);
		const late = (starts.at(-1) || 0) - (spec.due?.getTime() || runAt);
		expect(late).toBeGreaterThan(-STEP);
		expect(late).toBeLessThanOrEqual(BASE + STEP);
		expect(harness.longestWait()).toBeGreaterThan(BASE + STEP);
	});

	test("a running execution is cancelled within the base interval with a free slot", async () => {
		const started = new Deferred<string>();
		let abortedAt = 0;
		const { db, conductor, run } = await setup(async (ctx) => {
			ctx.signal.addEventListener("abort", () => {
				abortedAt = Date.now();
			});
			started.resolve(ctx.executionId);
			await new Promise(() => {});
		});
		await conductor.invoke(work, {});
		await run(40_000);

		// Another client, so the worker gets no nudge
		await db.client.cancelExecution(await started.promise);
		const cancelledAt = Date.now();
		await run(IDLE, () => abortedAt > 0);
		expect(abortedAt).toBeGreaterThan(0);
		expect(abortedAt - cancelledAt).toBeLessThanOrEqual(BASE + STEP);
	});

	test("an execution whose claim response was lost runs as soon as without the option", async () => {
		let startedAt = 0;
		const { db, run, onClaim } = await setup(async () => {
			startedAt = Date.now();
		});
		await run(40_000);

		let lostAt = 0;
		onClaim(async (result) => {
			if (lostAt === 0 && result.executions.length > 0) {
				lostAt = Date.now();
				throw new Error("connection lost");
			}
			return result;
		});
		await db.client.invoke({ task_key: "work", queue: "default", payload: {} });
		await run(2 * IDLE, () => startedAt > 0);

		// 2s after the failed claim the next one releases the execution, and the one after claims it
		expect(lostAt).toBeGreaterThan(0);
		expect(startedAt - lostAt).toBeGreaterThan(0);
		expect(startedAt - lostAt).toBeLessThanOrEqual(2_000 + BASE + 2 * STEP);
	});

	async function installed() {
		const db = await pool.child();
		const conductor = Conductor.create({ pool: db.pool, tasks, context: {} });
		await conductor.ensureInstalled();
		return { db, conductor };
	}

	test("a claim too large for Postgres ends the quiet and is retried smaller", async () => {
		const started: number[] = [];
		const { db, run, onClaim } = await setup(async () => {
			started.push(Date.now());
		});
		// Idle for long enough to wait the long interval
		await run(60_000);
		let failures = 0;
		onClaim(async (result) => {
			if (failures >= 2) return result;
			failures++;
			// As if the statement had failed: nothing is claimed
			await db.sql`
				update pgconductor._private_executions
				set locked_by = null, locked_at = null, attempts = 0
				where task_key = 'work'
			`;
			throw Object.assign(new Error("total size of jsonb array elements"), { code: "54000" });
		});
		// Another process writes it, so nothing nudges the worker
		await db.sql`
			insert into pgconductor._private_executions (id, task_key, queue, payload)
			values (gen_random_uuid(), 'work', 'default', '{}'::jsonb)
		`;
		let failedAt = 0;
		await run(IDLE + BASE, () => {
			if (failures >= 2) failedAt ||= Date.now();
			return failures >= 2;
		});
		expect(failures).toBe(2);
		await run(10_000, () => started.length > 0);
		// Two executions, then one; that one failed too, so the next claim follows the error wait
		expect(started.length).toBe(1);
		expect((started[0] || 0) - failedAt).toBeLessThanOrEqual(2_000 + BASE + 2 * STEP);
	});

	test("only claimable rows due within the interval shorten the wait", async () => {
		const { db } = await installed();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "work", queue: "default", concurrency: 1 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const orchestratorId = await db.registerOrchestrator();
		const dueInMs = async () =>
			(
				await db.client.getExecutions({
					orchestratorId,
					queueName: "default",
					batchSize: 1,
					taskKeys: ["work"],
					dueWithinMs: IDLE,
				})
			).due_in_ms;
		const add = (task_key: string, inMs: number) =>
			db.client.invoke({
				task_key,
				queue: "default",
				payload: {},
				run_at: new Date(Date.now() + inMs),
			});

		await db.sql`
			update pgconductor._private_executions set run_at = 'infinity'
			where id = ${await add("work", 10_000)}::uuid
		`;
		await add("unregistered", 10_000);
		await add("unregistered", -10_000);
		await add("work", 10 * IDLE);
		expect(await dueInMs()).toBe(IDLE);

		await add("work", 15_000);
		const due = await dueInMs();
		expect(due).toBeGreaterThan(0);
		expect(due).toBeLessThanOrEqual(15_000);

		// The second one waits for the task's limit, however long it has been due
		await add("work", -90 * 24 * 60 * 60 * 1000);
		await add("work", -90 * 24 * 60 * 60 * 1000);
		await dueInMs();
		expect(await dueInMs()).toBe(0);
	});

	test("a client reports its writes that can make work claimable, and nothing else", async () => {
		const { db, conductor } = await installed();
		const orchestratorId = await db.registerOrchestrator();
		let nudges = 0;
		const remove = conductor.db.onWork(() => nudges++);
		const nudgesOf = async (write: () => Promise<unknown>) => {
			nudges = 0;
			await write();
			return nudges;
		};
		const id = await conductor.invoke(work, {});

		expect({
			invoke: await nudgesOf(() => conductor.invoke(work, {})),
			invokeBatch: await nudgesOf(() => conductor.invoke(work, [{ payload: {} }])),
			emit: await nudgesOf(() => conductor.db.emitEvent({ eventKey: "happened", payload: {} })),
			signal: await nudgesOf(() => conductor.signal(id, { id: "1", name: "go" })),
			signalWithStart: await nudgesOf(() =>
				conductor.signalWithStart({
					task: "work",
					key: "key",
					input: {},
					signal: { id: "1", name: "go" },
				}),
			),
			cancel: await nudgesOf(() => conductor.cancel(id)),
			claim: await nudgesOf(() =>
				conductor.db.getExecutions({
					orchestratorId,
					queueName: "default",
					batchSize: 1,
					taskKeys: [],
				}),
			),
			heartbeat: await nudgesOf(() => conductor.db.orchestratorHeartbeat({ orchestratorId })),
			staleRecovery: await nudgesOf(() =>
				conductor.db.recoverStaleOrchestrators({ maxAge: "1 hour" }),
			),
			failedWrite: await nudgesOf(() =>
				conductor.db.cancelExecution("no uuid").catch(() => undefined),
			),
		}).toEqual({
			invoke: 1,
			invokeBatch: 1,
			emit: 1,
			signal: 1,
			signalWithStart: 1,
			cancel: 1,
			claim: 0,
			heartbeat: 0,
			staleRecovery: 0,
			failedWrite: 0,
		});
		remove();
		expect(await nudgesOf(() => conductor.invoke(work, {}))).toBe(0);
	});
});
