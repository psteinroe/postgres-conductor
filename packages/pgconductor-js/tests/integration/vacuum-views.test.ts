import postgres from "postgres";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

describe("vacuum views", () => {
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

	async function install() {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "work" })]),
			context: {},
		});
		await conductor.ensureInstalled();
		return db;
	}

	test("table_stats lists each queue's partition and the other tables executions write", async () => {
		const db = await install();
		await db.sql`insert into pgconductor._private_queues (name) values ('Emails: High Priority')`;

		const rows = await db.sql<{ table: string; queue: string | null; dead_tuples: string }[]>`
			select "table", queue, dead_tuples from pgconductor.table_stats order by queue, "table"
		`;

		expect(rows.map((row) => row.queue)).toEqual([
			"default",
			"Emails: High Priority",
			"pgconductor.internal",
			null,
			null,
			null,
		]);
		expect(rows.filter((row) => row.queue === null).map((row) => row.table)).toEqual([
			"_private_custom_event_subscriptions",
			"_private_execution_signals",
			"_private_steps",
		]);
		for (const row of rows) expect(Number(row.dead_tuples)).toBeGreaterThanOrEqual(0);
	});

	test("vacuum_horizon shows a session holding a snapshot open, and not the querying one", async () => {
		const db = await install();
		const holder = postgres(db.url, {
			max: 1,
			onnotice: () => {},
			connection: { application_name: "report" },
		});
		try {
			let release = () => {};
			const released = new Promise<void>((resolve) => {
				release = resolve;
			});
			let opened = () => {};
			const open = new Promise<void>((resolve) => {
				opened = resolve;
			});
			const transaction = holder.begin("isolation level repeatable read", async (tx) => {
				await tx`select count(*) from pgconductor._private_queues`;
				opened();
				await released;
			});
			await open;

			const rows = await db.sql<{ kind: string; holder: string; state: string; xid_age: number }[]>`
				select kind, holder, state, xid_age from pgconductor.vacuum_horizon
			`;
			expect(rows).toEqual([
				{
					kind: "transaction",
					holder: "report",
					state: "idle in transaction",
					xid_age: expect.any(Number),
				},
			]);

			release();
			await transaction;
			expect(await db.sql`select * from pgconductor.vacuum_horizon`).toEqual([]);
		} finally {
			await holder.end();
		}
	});
});
