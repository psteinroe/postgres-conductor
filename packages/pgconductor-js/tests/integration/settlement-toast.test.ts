import type { Sql } from "../fixtures/sql";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import type { ExecutionResult } from "../../src/database-client";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { incompressible } from "../test-utils";

// Settling an execution must not read its TOASTed payload and metadata: that work grows with their
// size, for every execution of the batch. Blocks are counted on the TOAST table itself, so the
// counts do not depend on the plan.
describe("settlement leaves TOASTed columns alone", () => {
	const BATCH = 5;
	let pool: TestDatabasePool;
	let db: TestDatabase;
	let orchestratorId: string;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
		db = await pool.child();
		await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{ key: "kept", queue: "default", maxAttempts: 3 },
				{ key: "removed", queue: "default", removeOnCompleteDays: 0, removeOnFailDays: 0 },
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		orchestratorId = await db.registerOrchestrator();
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function claimBatch(taskKey: string) {
		for (let i = 0; i < BATCH; i++) {
			await db.client.invoke({
				task_key: taskKey,
				queue: "default",
				payload: { text: incompressible(10_000) },
				metadata: { text: incompressible(4_000) },
			});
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

	// Runs the statement in a transaction, whose block counters include no other statement's
	async function toastBlocks(
		run: (sql: Sql) => PromiseLike<unknown> | null,
		{ rollback = false } = {},
	): Promise<number> {
		let blocks = 0;
		const undo = new Error("rollback");
		const counted = db.sql.begin(async (tx) => {
			const count = async () => {
				const [row] = await tx<{ blocks: number }[]>`
					select pg_stat_get_xact_blocks_fetched(c.reltoastrelid)::int as blocks
					from pg_class c
					where c.oid = (
						select tableoid from pgconductor._private_executions where queue = 'default' limit 1
					)
				`;
				if (!row) throw new Error("expected the partition of the default queue");
				return row.blocks;
			};
			const before = await count();
			await run(tx);
			blocks = (await count()) - before;
			if (rollback) throw undo;
		});
		await counted.catch((error) => {
			if (error !== undo) throw error;
		});
		return blocks;
	}

	const settle = (results: ExecutionResult[]) => (sql: Sql) => {
		const settlement = new QueryBuilder().buildReturnExecutions({
			orchestratorId,
			queueName: "default",
			results,
		});
		return settlement && sql.run(settlement);
	};

	test("the counter sees a read of the payloads", async () => {
		const claims = await claimBatch("kept");
		const ids = claims.map((claim) => claim.execution_id);
		const blocks = await toastBlocks(
			(sql) => sql`
				select md5(payload::text) from pgconductor._private_executions where id = any(${ids}::uuid[])
			`,
		);
		expect(blocks).toBeGreaterThanOrEqual(BATCH);
	});

	test.each([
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
	] as const)("$status reads none", async (outcome) => {
		const claims = await claimBatch("kept");

		expect(await toastBlocks(settle(claims.map((claim) => ({ ...claim, ...outcome }))))).toBe(0);

		const [row] = await db.sql<{ settled: number }[]>`
			select count(*)::int as settled from pgconductor._private_executions
			where id = any(${claims.map((claim) => claim.execution_id)}::uuid[]) and locked_by is null
		`;
		expect(row?.settled).toBe(BATCH);
	});

	// Deleting a row deletes its TOAST chunks, so these compare with a plain delete
	test.each([
		{ status: "completed", result: { ok: true } },
		{ status: "permanently_failed", error: "boom" },
	] as const)("$status with removal reads no more than a delete", async (outcome) => {
		const claims = await claimBatch("removed");
		const ids = claims.map((claim) => claim.execution_id);
		const remove = (sql: Sql) =>
			sql`delete from pgconductor._private_executions where id = any(${ids}::uuid[])`;
		const deletion = await toastBlocks(remove, { rollback: true });

		const settlement = await toastBlocks(settle(claims.map((claim) => ({ ...claim, ...outcome }))));

		expect(settlement).toBeLessThanOrEqual(deletion);
		const rows = await db.sql`
			select 1 from pgconductor._private_executions where id = any(${ids}::uuid[])
		`;
		expect(rows).toHaveLength(0);
	});
});
