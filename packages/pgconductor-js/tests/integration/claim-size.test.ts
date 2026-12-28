import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { Deferred } from "../../src/lib/deferred";
import { TaskSchemas } from "../../src/schemas";
import type { WorkerConfig } from "../../src/worker";
import { TestDatabasePool } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const tooLarge = () =>
	Object.assign(new Error("total size of jsonb array elements exceeds the maximum"), {
		code: "54000",
	});

describe("claim size", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	// Tasks "t0", "t1", ... with the given batch sizes, null for a task without batches
	async function setup(
		batchSizes: (number | null)[],
		defaultWorker: Partial<WorkerConfig>,
		{ handler = async () => {}, timeoutMs = 20 } = {},
	) {
		const db = await pool.child();
		const definitions = batchSizes.map((_, i) =>
			defineTask({ name: `t${i}`, payload: z.object({}) }),
		);
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema(definitions),
			context: {},
		});
		await conductor.ensureInstalled();
		const tasks = batchSizes.map((size, i) =>
			size === null
				? conductor.createTask({ name: `t${i}` }, { invocable: true }, async () => {})
				: conductor.createTask(
						{ name: `t${i}`, batch: { size, timeoutMs } },
						{ invocable: true },
						handler,
					),
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks,
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20, ...defaultWorker },
		});
		const seed = (count: number) =>
			db.sql`
				insert into pgconductor._private_executions (id, task_key, queue, payload)
				select gen_random_uuid(), 't0', 'default', '{}'::jsonb
				from generate_series(1, ${count}::integer)
			`;
		const completed = async () => {
			const [row] = await db.sql<{ count: number }[]>`
				select count(*)::integer as count from pgconductor._private_executions
				where task_key = 't0' and completed_at is not null and attempts = 1
			`;
			return row?.count;
		};
		// Sizes of the claims sent; those above the limit fail as Postgres would
		const claims: number[] = [];
		const limit = { value: Number.POSITIVE_INFINITY };
		const getExecutions = conductor.db.getExecutions.bind(conductor.db);
		conductor.db.getExecutions = async (args) => {
			if (args.batchSize > 0) claims.push(args.batchSize);
			if (args.batchSize > limit.value) throw tooLarge();
			return getExecutions(args);
		};
		return { db, conductor, orchestrator, seed, completed, claims, limit };
	}

	test("Postgres refuses a claim over 256 MB with SQLSTATE 54000 and claims nothing", async () => {
		const { db, conductor } = await setup([null], {});
		await db.sql`
			insert into pgconductor._private_executions (id, task_key, queue, payload)
			select gen_random_uuid(), 't0', 'default', jsonb_build_object('p', repeat('x', 135000000))
			from generate_series(1, 2)
		`;
		const claim = conductor.db.getExecutions({
			orchestratorId: await db.registerOrchestrator(),
			queueName: "default",
			batchSize: 2,
			taskKeys: ["t0"],
		});
		await expect(claim).rejects.toMatchObject({ code: "54000" });
		const rows = await db.sql`
			select id from pgconductor._private_executions
			where task_key = 't0' and locked_by is null and attempts = 0
		`;
		expect(rows.length).toBe(2);
	});

	test.each<[string, (number | null)[], Partial<WorkerConfig>, number]>([
		["a batch per slot", [50], { concurrency: 2 }, 100],
		["the smallest batch per slot", [50, 5], { concurrency: 2 }, 10],
		["one execution per slot of a mixed queue", [50, null], { concurrency: 2 }, 2],
		["at most 100 by default", [600], { concurrency: 2 }, 100],
		["one execution per slot above 100 slots", [50], { concurrency: 150 }, 150],
		["an explicit fetchBatchSize", [50], { concurrency: 2, fetchBatchSize: 7 }, 7],
	])("claims %s", async (_name, batchSizes, config, expected) => {
		const { orchestrator, seed, completed, claims } = await setup(batchSizes, config);
		await seed(30);
		await orchestrator.drain();
		expect(claims[0]).toBe(expected);
		expect(await completed()).toBe(30);
	});

	test("holds no more than the batches its slots run", async () => {
		const running = new Deferred<void>();
		const { db, orchestrator, seed, claims } = await setup(
			[10],
			{ concurrency: 2 },
			{ handler: () => running.promise, timeoutMs: 60_000 },
		);
		const locked = async () => {
			const [row] = await db.sql<{ count: number }[]>`
				select count(*)::integer as count from pgconductor._private_executions
				where task_key = 't0' and locked_by is not null
			`;
			return row?.count;
		};
		await orchestrator.start();
		try {
			// One batch runs and 5 members wait for the second one
			await seed(15);
			await waitForCondition(async () => (await locked()) === 15);
			const seen = claims.length;
			await waitForCondition(() => claims.length > seen + 1);
			expect(claims.at(-1)).toBe(5);
			// The rest of a new backlog stays available to other workers
			await seed(100);
			await waitForCondition(async () => (await locked()) !== 15);
			await new Promise((resolve) => setTimeout(resolve, 100));
			expect(await locked()).toBe(20);
		} finally {
			running.resolve();
			await orchestrator.stop();
		}
		expect(await locked()).toBe(0);
	});

	test("claims fewer executions while a claim is too large, then more again", async () => {
		const { orchestrator, seed, completed, claims, limit } = await setup([null], {
			concurrency: 40,
		});
		limit.value = 12;
		await seed(200);
		await orchestrator.drain();
		expect(await completed()).toBe(200);
		expect(claims.slice(0, 4)).toEqual([40, 20, 10, 12]);
		// It tries larger claims now and then, not after every one that fits
		const failed = claims.filter((size) => size > 12).length;
		expect(failed).toBeLessThan(claims.length / 2);

		limit.value = Number.POSITIVE_INFINITY;
		claims.length = 0;
		await seed(600);
		await orchestrator.drain();
		expect(claims).toContain(40);
		expect(await completed()).toBe(800);
	});

	test("waits between claims when a single execution is too large", async () => {
		const { orchestrator, seed, completed, claims, limit } = await setup([null], {
			concurrency: 8,
		});
		limit.value = 0;
		await seed(3);
		await orchestrator.start();
		try {
			await waitForCondition(async () => claims.length >= 4);
			await new Promise((resolve) => setTimeout(resolve, 300));
			expect(claims).toEqual([8, 4, 2, 1]);
			limit.value = Number.POSITIVE_INFINITY;
			await waitForCondition(async () => (await completed()) === 3);
		} finally {
			await orchestrator.stop();
		}
	});
});
