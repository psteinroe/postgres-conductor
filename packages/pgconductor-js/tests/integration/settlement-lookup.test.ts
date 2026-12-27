import postgres from "postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient, type ExecutionResult } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const OUTCOMES = [
	{ status: "completed", result: { ok: true } },
	{ status: "failed", error: "boom" },
	{ status: "permanently_failed", error: "boom" },
	{ status: "released", reschedule_in_ms: 1_000 },
	{ status: "idle", reschedule_in_ms: "infinity" },
	{
		status: "invoke_child",
		timeout_ms: "infinity",
		step_key: "child",
		child_task_name: "child",
		child_task_queue: "default",
		child_payload: null,
	},
] as const;

const BATCH = 3;
let pool: TestDatabasePool;
let db: TestDatabase;
let orchestratorId: string;
let partition: string;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
	db = await pool.child();
	await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
	await db.client.registerWorker({
		queueName: "default",
		taskSpecs: [
			{ key: "kept", queue: "default", maxAttempts: 3 },
			{ key: "removed", queue: "default", removeOnCompleteDays: 0, removeOnFailDays: 0 },
		],
		cronSchedules: [],
		eventSubscriptions: [],
	});
	const [row] = await db.sql<{ name: string }[]>`
		select c.relname as name
		from pg_class c
		join pg_inherits i on i.inhrelid = c.oid
		where i.inhparent = 'pgconductor._private_executions'::regclass
			and pg_get_expr(c.relpartbound, c.oid) = 'FOR VALUES IN (''default'')'
	`;
	if (!row) throw new Error("expected the partition of the default queue");
	partition = row.name;
	// The plans below are those of a queue with a history
	await db.sql`alter table pgconductor.${db.sql(partition)} set (autovacuum_enabled = off)`;
	await db.sql`
		insert into pgconductor._private_executions (task_key, queue, payload, completed_at)
		select 'kept', 'default', '{}', now() from generate_series(1, 20000)
	`;
	await db.sql`analyze pgconductor._private_executions`;
}, 60_000);

afterAll(async () => {
	await pool?.destroy();
});

beforeEach(async () => {
	orchestratorId = await db.registerOrchestrator();
});

async function claimBatch(taskKey = "kept") {
	for (let i = 0; i < BATCH; i++) {
		await db.client.invoke({ task_key: taskKey, queue: "default", payload: {} });
	}
	const { executions } = await db.client.getExecutions({
		orchestratorId,
		queueName: "default",
		batchSize: BATCH,
		taskKeys: [taskKey],
	});
	expect(executions).toHaveLength(BATCH);
	return executions.map((execution) => ({
		execution_id: execution.id,
		claim_token: execution.claim_token,
		task_key: execution.task_key,
	}));
}

// Through the locked_by index a settlement visits every row the orchestrator holds, and every one
// it settled that vacuum could not remove, once per write; a scan or the task_key index visits the
// queue's history.
describe("a settlement by id reads neither the locked_by index nor the history", () => {
	async function scans(results: ExecutionResult[]) {
		return await db.sql.begin(async (tx) => {
			const count = async () => {
				const [row] = await tx<{ table: number; locked_by: number; task_key: number }[]>`
					select
						pg_stat_get_xact_numscans(${`pgconductor.${partition}`}::regclass)::int as table,
						pg_stat_get_xact_numscans(${`pgconductor.idx_${partition}_locked_by`}::regclass)::int
							as locked_by,
						pg_stat_get_xact_numscans(${`pgconductor.idx_${partition}_task_key`}::regclass)::int
							as task_key
				`;
				if (!row) throw new Error("expected scan counts");
				return row;
			};
			const before = await count();
			await new QueryBuilder(tx).buildReturnExecutions({
				orchestratorId,
				queueName: "default",
				results,
				byId: true,
			});
			const after = await count();
			return {
				table: after.table - before.table,
				locked_by: after.locked_by - before.locked_by,
				task_key: after.task_key - before.task_key,
			};
		});
	}

	test.each(
		OUTCOMES.flatMap((outcome) => ["kept", "removed"].map((task) => ({ task, ...outcome }))),
	)("$status ($task)", async ({ task, ...outcome }) => {
		const claims = await claimBatch(task);
		const results = claims.map((claim) => ({ ...claim, ...outcome }));

		expect(await scans(results)).toEqual({ table: 0, locked_by: 0, task_key: 0 });

		const [row] = await db.sql<{ held: number }[]>`
				select count(*)::int as held from pgconductor._private_executions
				where locked_by = ${orchestratorId}::uuid
			`;
		expect(row?.held).toBe(0);
	});
});

describe("choosing the lookup", () => {
	test("large batches and the settlements after a slow one go by id, without a cached plan", async () => {
		const sql = postgres(db.url, { max: 1, onnotice: () => {} });
		const other = postgres(db.url, { max: 1 });
		const build = vi.spyOn(QueryBuilder.prototype, "buildReturnExecutions");
		try {
			const client = new DatabaseClient({ sql, logger: new DefaultLogger() });
			const settle = async (results: ExecutionResult[]) => {
				await client.returnExecutions({ orchestratorId, queueName: "default", results });
				return build.mock.lastCall?.[0].byId;
			};
			const cached = async () => {
				const [row] = await sql<{ count: number }[]>`
					select count(*)::int as count from pg_prepared_statements
					where statement like '%valid_results%' and statement not like '%pg_prepared_statements%'
				`;
				return row?.count;
			};
			const claims = await claimBatch();
			const [first, second, third] = claims.map((claim) => ({
				...claim,
				status: "completed" as const,
				result: {},
			}));
			if (!first || !second || !third) throw new Error("expected three claims");
			const missing = Array.from({ length: 200 }, () => ({
				...first,
				execution_id: crypto.randomUUID(),
			}));

			expect(await settle(missing)).toBe(true);
			expect(await cached()).toBe(0);
			// A large batch says nothing about the next one
			expect(await settle([first])).toBe(false);
			expect(await cached()).toBe(1);

			let slow: Promise<unknown> | undefined;
			await other.begin(async (tx) => {
				await tx`
					select 1 from pgconductor._private_executions
					where id = ${second.execution_id}::uuid for update
				`;
				slow = settle([second]);
				await tx`select pg_sleep(0.2)`;
			});
			expect(await slow).toBe(false);
			expect(await settle([third])).toBe(true);
			expect(await cached()).toBe(1);

			const rows = await db.sql`
				select 1 from pgconductor._private_executions
				where id = any(${claims.map((claim) => claim.execution_id)}::uuid[])
					and completed_at is not null
			`;
			expect(rows).toHaveLength(BATCH);
		} finally {
			build.mockRestore();
			await Promise.all([sql.end(), other.end()]);
		}
	});
});

describe.each([false, true])("settlement fence (by id: %s)", (byId) => {
	const settle = (settler: string, results: ExecutionResult[]) =>
		new QueryBuilder(db.sql).buildReturnExecutions({
			orchestratorId: settler,
			queueName: "default",
			results,
			byId,
		});
	const snapshot = (ids: string[]) => db.sql`
		select to_jsonb(e) as row from pgconductor._private_executions e
		where e.id = any(${ids}::uuid[]) order by e.id
	`;

	describe.each(OUTCOMES)("$status", (outcome) => {
		test.each([
			{ by: "another orchestrator", token: "own", held: true },
			{ by: "an earlier claim", token: "other", held: true },
			{ by: "a claim that was released", token: "own", held: false },
		])("changes nothing for $by", async ({ by, token, held }) => {
			const claims = await claimBatch();
			const ids = claims.map((claim) => claim.execution_id);
			if (!held) {
				// Releasing keeps the claim token, so only locked_by tells the claim is over
				await db.sql`
					update pgconductor._private_executions set locked_by = null, locked_at = null
					where id = any(${ids}::uuid[])
				`;
			}
			const before = await snapshot(ids);

			await settle(
				by === "another orchestrator" ? crypto.randomUUID() : orchestratorId,
				claims.map((claim) => ({
					...claim,
					...outcome,
					claim_token: token === "own" ? claim.claim_token : crypto.randomUUID(),
				})),
			);

			expect(await snapshot(ids)).toEqual(before);
			await db.sql`delete from pgconductor._private_executions where id = any(${ids}::uuid[])`;
		});
	});

	// Settlement waits for the row lock and must judge each row as the lock's holder left it
	test.each(["cancelled", "claimed again"])("sees a row %s while it waited", async (change) => {
		const claims = await claimBatch();
		const ids = claims.map((claim) => claim.execution_id);
		const other = postgres(db.url, { max: 1 });
		const watcher = postgres(db.url, { max: 1 });
		try {
			let settled: Promise<unknown> | undefined;
			await other.begin(async (tx) => {
				if (change === "cancelled") {
					await tx`
						update pgconductor._private_executions set cancelled = true, last_error = 'stop'
						where id = any(${ids}::uuid[])
					`;
				} else {
					await tx`
						update pgconductor._private_executions set claim_token = gen_random_uuid()
						where id = any(${ids}::uuid[])
					`;
				}
				// execute() sends it: a postgres.js query otherwise waits for its first await
				settled = settle(
					orchestratorId,
					claims.map((claim) => ({ ...claim, status: "completed", result: {} })),
				)?.execute();
				await waitForCondition(async () => {
					const [row] = await watcher<{ waiting: boolean }[]>`
						select exists (
							select 1 from pg_stat_activity
							where datname = current_database() and wait_event_type = 'Lock'
						) as waiting
					`;
					return row?.waiting === true;
				});
			});
			await settled;
		} finally {
			await Promise.all([other.end(), watcher.end()]);
		}

		const rows = await db.sql`
			select completed_at is not null as completed, failed_at is not null as failed,
				locked_by is not null as held
			from pgconductor._private_executions where id = any(${ids}::uuid[])
		`;
		const expected =
			change === "cancelled"
				? { completed: false, failed: true, held: false }
				: { completed: false, failed: false, held: true };
		expect(rows.map((row) => ({ ...row }))).toEqual(claims.map(() => expected));
	});
});
