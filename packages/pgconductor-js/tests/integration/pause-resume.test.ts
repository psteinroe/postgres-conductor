import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { waitForCondition } from "../test-utils";

describe("Pause and Resume", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];
	const orchestrators: Orchestrator[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.allSettled(orchestrators.map((o) => o.stop()));
		orchestrators.length = 0;
		await Promise.all(databases.map((db) => db.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup(handler: (ctx: any) => Promise<unknown>) {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "job", payload: z.object({}) })]),
			context: {},
		});
		const task = conductor.createTask({ name: "job" }, { invocable: true }, async (_event, ctx) => {
			await handler(ctx);
		});
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});
		orchestrators.push(orchestrator);
		await conductor.ensureInstalled();
		return { db, conductor, orchestrator };
	}

	test("a paused execution is not claimed until it is resumed", async () => {
		let runs = 0;
		const { conductor, orchestrator } = await setup(async () => {
			runs++;
			return {};
		});
		const id = await conductor.invoke({ name: "job" }, {});

		expect(await conductor.pause(id)).toBe(true);
		await orchestrator.drain();
		expect(runs).toBe(0);
		const paused = await conductor.getExecution(id);
		expect(paused).toMatchObject({ status: "pending", pausedAt: expect.any(Date) });

		expect(await conductor.resume(id)).toBe(true);
		await orchestrator.drain();
		expect(runs).toBe(1);
		expect(await conductor.getExecution(id)).toMatchObject({
			status: "completed",
			pausedAt: null,
		});
	}, 30000);

	test("a running execution stops at its worker's next poll and resumes after its steps", async () => {
		const started = new Deferred<void>();
		const aborted = new Deferred<void>();
		const firstStep: number[] = [];
		let runs = 0;
		const { db, conductor, orchestrator } = await setup(async (ctx) => {
			runs++;
			await ctx.step("first", () => {
				firstStep.push(runs);
				return 1;
			});
			if (runs === 1) {
				started.resolve();
				await new Promise<void>((resolve) => ctx.signal.addEventListener("abort", resolve));
				aborted.resolve();
			}
			await ctx.step("second", () => 2);
			return {};
		});
		await orchestrator.start();
		const id = await conductor.invoke({ name: "job" }, {});
		await started.promise;

		expect(await conductor.pause(id)).toBe(true);
		await aborted.promise;
		await waitForCondition(async () => {
			const [row] = await db.sql`
				select 1 from pgconductor._private_executions
				where id = ${id}::uuid and locked_by is null
			`;
			return row !== undefined;
		});
		// Released without spending an attempt, and left unclaimed
		await new Promise((resolve) => setTimeout(resolve, 200));
		const paused = await conductor.getExecution(id);
		expect(paused).toMatchObject({ status: "pending", attempts: 0, pausedAt: expect.any(Date) });
		expect(runs).toBe(1);

		await conductor.resume(id);
		await conductor.waitForResult(id, { pollIntervalMs: 20 });
		expect(runs).toBe(2);
		expect(firstStep).toEqual([1]);
	}, 30000);

	test("a signal received while paused takes effect when it resumes", async () => {
		const winners: string[] = [];
		const { db, conductor, orchestrator } = await setup(async (ctx) => {
			const winner = await ctx.waitForAny("wait", { go: { signal: "go", consume: true } });
			winners.push(winner.signal.id);
			return {};
		});
		await orchestrator.start();
		const id = await conductor.invoke({ name: "job" }, {});
		await waitForCondition(async () => {
			const [row] = await db.sql`
				select 1 from pgconductor._private_executions
				where id = ${id}::uuid and waiting_step_key = 'wait' and locked_by is null
			`;
			return row !== undefined;
		});

		await conductor.pause(id);
		await conductor.signal(id, { name: "go", id: "s1" });
		await new Promise((resolve) => setTimeout(resolve, 200));
		expect(winners).toEqual([]);
		const [stats] = await db.sql<{ paused: number; ready: number }[]>`
			select paused::int, ready::int from pgconductor.queue_stats where queue = 'default'
		`;
		expect(stats).toMatchObject({ paused: 1, ready: 0 });

		await conductor.resume(id);
		await conductor.waitForResult(id, { pollIntervalMs: 20 });
		expect(winners).toEqual(["s1"]);
	}, 30000);

	test("pausing an ended execution and resuming one that is not paused return false", async () => {
		const { conductor, orchestrator } = await setup(async () => ({}));
		const id = await conductor.invoke({ name: "job" }, {});
		expect(await conductor.resume(id)).toBe(false);
		await orchestrator.drain();
		expect(await conductor.pause(id)).toBe(false);
		expect(await conductor.pause("00000000-0000-0000-0000-000000000000")).toBe(false);
	}, 30000);

	test("a paused execution can be cancelled", async () => {
		const { conductor } = await setup(async () => ({}));
		const id = await conductor.invoke({ name: "job" }, {});
		await conductor.pause(id);
		expect(await conductor.cancel(id)).toBe(true);
		expect(await conductor.getExecution(id)).toMatchObject({ status: "cancelled" });
	}, 30000);
});
