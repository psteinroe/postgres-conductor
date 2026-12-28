import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { install, openSession, waitUntilBlocked } from "../fixtures/sessions";
import type { Sql } from "../fixtures/sql";

// Settling a child, or an execution with result waiters or onSettled, looks up the executions it
// notifies in every queue
describe("notified executions", () => {
	let pool: TestDatabasePool;
	let db: TestDatabase;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
		db = await pool.child();
		await install(db);
		await db.sql`
			insert into pgconductor._private_queues (name)
			select 'queue-' || i from generate_series(1, 8) i
		`;
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function insertNotifying(key: string): Promise<string> {
		const id = crypto.randomUUID();
		const onSettled = { signal: { task_key: "parent", queue: "default", key } };
		await db.sql`
			insert into pgconductor._private_executions (id, task_key, on_settled)
			values (${id}::uuid, 'child', ${db.sql.json(onSettled)})
		`;
		return id;
	}

	test("a warmed connection does not plan the lookups again", async () => {
		const id = await insertNotifying("nobody");
		const lock = (sql: Sql) =>
			sql`select pgconductor._private_lock_notifying(array[${id}::uuid], '{}')`;
		// plpgsql tries five custom plans before it may keep a generic one
		for (let i = 0; i < 6; i++) await lock(db.sql);

		const [locks] = await db.sql.begin(async (tx) => {
			await lock(tx);
			// Planning a lookup locks every index of every partition, running it only those it reads
			return tx<{ held: number; indexes: number }[]>`
				select count(l.relation)::int as held, count(distinct i.indexrelid)::int as indexes
				from pg_inherits p
				join pg_index i on i.indrelid = p.inhrelid
				left join pg_locks l on l.relation = i.indexrelid and l.pid = pg_backend_pid()
				where p.inhparent = 'pgconductor._private_executions'::regclass
			`;
		});

		expect(locks?.indexes).toBeGreaterThan(100);
		expect(locks?.held).toBeLessThan((locks?.indexes || 0) / 2);
	});

	test("a target committed after the caller's snapshot is not returned", async () => {
		const id = await insertNotifying("late");
		const reader = await openSession(db);
		const writer = await openSession(db);
		try {
			await writer.sql`begin`;
			await writer.sql`select pg_advisory_xact_lock(1)`;
			// Takes its snapshot, then waits for the writer before it calls the function
			const reading = reader.sql<{ ids: string[] }[]>`
				with waited as materialized (select pg_advisory_xact_lock(1))
				select pgconductor._private_notified_executions(array[${id}::uuid]) as ids from waited
			`.execute();
			await waitUntilBlocked(db.sql, reader, writer);
			const target = crypto.randomUUID();
			await writer.sql`
				insert into pgconductor._private_executions (id, task_key, key)
				values (${target}::uuid, 'parent', 'late')
			`;
			await writer.sql`commit`;

			expect((await reading)[0]?.ids).toEqual([]);
			const [later] = await reader.sql<{ ids: string[] }[]>`
				select pgconductor._private_notified_executions(array[${id}::uuid]) as ids
			`;
			expect(later?.ids).toEqual([target]);
		} finally {
			await Promise.all([reader.end(), writer.end()]);
		}
	});
});
