import { connect, type Sql } from "../fixtures/sql";
import { afterAll, beforeAll, beforeEach, describe, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

// A connection caches the plan of the claim. One made while the queue was empty scans the whole
// partition, for every claim of a later burst, until the partition is analyzed.
describe("a burst into a queue that was empty", () => {
	const BURST = 5000;
	const BATCH = 10;
	let pool: TestDatabasePool;
	let db: TestDatabase;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	beforeEach(async () => {
		db = await pool.child();
		await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
	});

	async function createQueue(queue: string) {
		await db.client.registerWorker({
			queueName: queue,
			taskSpecs: [{ key: "burst", queue, maxAttempts: 3 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await insert(db.sql, queue, 1);
		const [row] = await db.sql<{ partition: string }[]>`
			delete from pgconductor._private_executions where queue = ${queue}
			returning tableoid::regclass::text as partition
		`;
		if (!row) throw new Error("expected a partition of the queue");
		// The test decides when it is analyzed
		await db.sql.unsafe(`alter table ${row.partition} set (autovacuum_enabled = off)`);
		return row.partition;
	}

	const insert = (sql: Sql, queue: string, count: number) => sql`
		insert into pgconductor._private_executions (task_key, queue, payload)
		select 'burst', ${queue}, jsonb_build_object('text', repeat('x', 1500))
		from generate_series(1, ${count}::int)
	`;

	async function statistics(partition: string) {
		const [row] = await db.sql<{ pages: number; relpages: number; reltuples: number }[]>`
			select (pg_relation_size(oid) / current_setting('block_size')::int)::int as pages,
				relpages, reltuples::int as reltuples
			from pg_class where oid = ${partition}::regclass
		`;
		if (!row) throw new Error("expected the partition");
		return row;
	}

	function claims(queue: string, orchestratorId: string) {
		let generation = 0;
		const held: string[] = [];
		return async () => {
			const claimed = await db.client.getExecutions({
				orchestratorId,
				queueName: queue,
				batchSize: BATCH,
				taskKeys: ["burst"],
				held: { ids: held, generation: ++generation },
			});
			held.push(...claimed.executions.map(({ id }) => id));
			return claimed;
		};
	}

	// Heap blocks of the partition the claim read. Counted in the claim's transaction, so no other
	// statement is included
	async function heapBlocks(partition: string, claim: () => Promise<unknown>) {
		const count = async () => {
			const [row] = await db.sql<{ blocks: number }[]>`
				select pg_stat_get_xact_blocks_fetched(${partition}::regclass)::int as blocks
			`;
			if (!row) throw new Error("expected a count");
			return row.blocks;
		};
		await db.sql`begin`;
		try {
			const before = await count();
			await claim();
			return (await count()) - before;
		} finally {
			await db.sql`commit`;
		}
	}

	test("a claim reports the outgrown partition, and refreshing it ends the full scans", async () => {
		const partition = await createQueue("default");
		const claim = claims("default", await db.registerOrchestrator());
		await db.sql.unsafe(`vacuum analyze ${partition}`);
		for (let i = 0; i < 12; i++) expect((await claim()).stale_statistics).toBeNull();

		await insert(db.sql, "default", BURST);
		const { pages } = await statistics(partition);
		expect((await claim()).stale_statistics).toEqual({ partition, reason: "grown" });
		// The plan cached on the empty partition
		expect(await heapBlocks(partition, claim)).toBeGreaterThan(pages);

		await db.client.analyzePartition(partition);
		expect((await claim()).stale_statistics).toBeNull();
		expect(await heapBlocks(partition, claim)).toBeLessThan(pages / 4);
	}, 60_000);

	test("names the partition of any queue", async () => {
		for (const queue of [`it's a "Queue" \\ 1`, "Ünïcode-ÄÖ queue with a long name", "__"]) {
			const partition = await createQueue(queue);
			await insert(db.sql, queue, BURST);
			const { stale_statistics } = await claims(queue, await db.registerOrchestrator())();
			expect(stale_statistics).toEqual({ partition, reason: "grown" });
		}
	}, 60_000);

	test("leaves a partition alone while something else maintains it", async () => {
		const partition = await createQueue("default");
		await insert(db.sql, "default", BURST);
		const other = connect(db.url, { max: 1 });
		try {
			await other.begin(async (tx) => {
				await tx.unsafe(`lock table ${partition} in share update exclusive mode`);
				await db.client.analyzePartition(partition);
			});
			expect((await statistics(partition)).relpages).toBe(0);
		} finally {
			await other.end();
		}
	}, 60_000);

	test("a worker refreshes the statistics, again once a burst analyzed early commits", async () => {
		const definition = defineTask({ name: "burst" });
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([definition]),
			context: {},
		});
		// Slow, so that settling does not double the partition, which would refresh it anyway
		const task = conductor.createTask({ name: "burst" }, { invocable: true }, async () => {
			await new Promise((resolve) => setTimeout(resolve, 200));
		});
		const partition = await createQueue("default");
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50, concurrency: BATCH },
		});
		const other = connect(db.url, { max: 1 });
		await orchestrator.start();
		try {
			await other.begin(async (tx) => {
				await insert(tx, "default", BURST);
				await vi.waitFor(
					async () => expect((await statistics(partition)).relpages).toBeGreaterThan(512),
					{ timeout: 20_000, interval: 50 },
				);
				expect((await statistics(partition)).reltuples).toBeLessThan(BATCH);
			});
			await vi.waitFor(
				async () => expect((await statistics(partition)).reltuples).toBeGreaterThan(BURST / 2),
				{ timeout: 20_000, interval: 50 },
			);
		} finally {
			await orchestrator.stop();
			await other.end();
		}
	}, 60_000);
});
