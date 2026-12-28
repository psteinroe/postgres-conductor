import type { Sql } from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

// Reads of open executions must not read the history of a queue. Blocks are counted on the table of
// the default queue itself, so the counts do not depend on the shape of the plan.
describe("reads of open executions leave the history alone", () => {
	let pool: TestDatabasePool;
	let db: TestDatabase;
	let historyBlocks: number;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
		db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, payload, completed_at)
			select 'gone', 'default', '{}', now() from generate_series(1, 10000)
		`;
		await db.sql`
			insert into pgconductor._private_executions
				(task_key, queue, created_at, run_at, waiting_step_key, locked_at, failed_at, cancelled)
			select 'gone', 'default', now() - interval '2 days', run_at::timestamptz, step, locked_at, failed_at, cancelled
			from (values
				('-infinity', null, null::timestamptz, null::timestamptz, false),
				('infinity', 'pgconductor.idle', null, null, false),
				('infinity', 'wait', null, null, false),
				('infinity', 'cancelled but open', null, null, true),
				('-infinity', 'running', now(), null, false),
				('-infinity', 'failed', null, now() - interval '1 minute', true)
			) as execution (run_at, step, locked_at, failed_at, cancelled)
		`;
		await db.sql`vacuum analyze pgconductor._private_executions`;
		const [row] = await db.sql<{ blocks: number }[]>`
			select (pg_relation_size(tableoid) / current_setting('block_size')::int)::int as blocks
			from pgconductor._private_executions where queue = 'default' limit 1
		`;
		historyBlocks = row?.blocks || 0;
		expect(historyBlocks).toBeGreaterThan(100);
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	// Runs the statement in a transaction, whose block counters include no other statement's
	async function tableBlocks<T>(run: (sql: Sql) => PromiseLike<T>) {
		return db.sql.begin(async (tx) => {
			const [table] = await tx<{ oid: number }[]>`
				select tableoid::int as oid from pgconductor._private_executions
				where queue = 'default' limit 1
			`;
			if (!table) throw new Error("expected the partition of the default queue");
			const count = async () => {
				const [row] = await tx<{ blocks: number }[]>`
					select pg_stat_get_xact_blocks_fetched(${table.oid}::int::oid)::int as blocks
				`;
				return row?.blocks || 0;
			};
			const before = await count();
			const result = await run(tx);
			return { result, blocks: (await count()) - before };
		});
	}

	test("queue_stats", async () => {
		const { result, blocks } = await tableBlocks(
			(sql) => sql`
				select ready::int, running::int, suspended::int, idle::int, failed_last_hour::int
				from pgconductor.queue_stats where queue = 'default'
			`,
		);

		expect([...result]).toEqual([
			{ ready: 1, running: 1, suspended: 2, idle: 1, failed_last_hour: 0 },
		]);
		expect(blocks).toBeLessThan(historyBlocks / 4);
	});

	test("claiming executions of unregistered tasks, which finds those at infinity", async () => {
		const { result, blocks } = await tableBlocks((sql) =>
			new QueryBuilder(sql).buildClaimUnregisteredExecutions({
				claimant: crypto.randomUUID(),
				queueName: "default",
				taskKeys: ["kept"],
				graceDays: 1,
				batchSize: 100,
			}),
		);

		expect(result).toHaveLength(4);
		expect(blocks).toBeLessThan(historyBlocks / 4);
	});
});
