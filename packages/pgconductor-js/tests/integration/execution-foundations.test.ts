import { setTimeout as sleep } from "node:timers/promises";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import postgres from "postgres";
import { Conductor } from "../../src/conductor";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

describe("execution foundations", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.all(databases.map((database) => database.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function database(): Promise<TestDatabase> {
		const database = await pool.child();
		databases.push(database);
		const conductor = Conductor.create({ sql: database.sql, context: {} });
		await conductor.ensureInstalled();
		return database;
	}

	function grouped(
		claimed: { locked_by: string; queue: string },
		result: Parameters<TestDatabase["client"]["returnExecutions"]>[0]["results"][number],
	) {
		return {
			orchestratorId: claimed.locked_by,
			queueName: claimed.queue,
			results: [result],
		};
	}

	test("registers and executes the same task key independently in two queues", async () => {
		const db = await database();

		await db.client.registerWorker({
			queueName: "queue-a",
			taskSpecs: [
				{
					key: "same-task",
					queue: "queue-a",
					maxAttempts: 2,
					removeOnCompleteDays: 0,
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.registerWorker({
			queueName: "queue-b",
			taskSpecs: [
				{
					key: "same-task",
					queue: "queue-b",
					maxAttempts: 7,
					removeOnCompleteDays: 1,
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const tasks = await db.sql<
			{ queue: string; key: string; max_attempts: number; remove_on_complete_days: number | null }[]
		>`
			select queue, key, max_attempts, remove_on_complete_days
			from pgconductor._private_tasks
			where key = 'same-task'
			order by queue
		`;
		expect([...tasks]).toEqual([
			{ queue: "queue-a", key: "same-task", max_attempts: 2, remove_on_complete_days: 0 },
			{ queue: "queue-b", key: "same-task", max_attempts: 7, remove_on_complete_days: 1 },
		]);

		const firstId = await db.client.invoke({ task_key: "same-task", queue: "queue-a" });
		const secondId = await db.client.invoke({ task_key: "same-task", queue: "queue-b" });
		expect(firstId).not.toBeNull();
		expect(secondId).not.toBeNull();

		const first = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "queue-a",
				batchSize: 1,
				taskKeys: ["same-task"],
			})
		).executions[0];
		const second = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "queue-b",
				batchSize: 1,
				taskKeys: ["same-task"],
			})
		).executions[0];
		expect(first?.queue).toBe("queue-a");
		expect(second?.queue).toBe("queue-b");
		if (!first || !second) throw new Error("expected both executions to be claimed");

		await db.client.returnExecutions(
			grouped(first, {
				execution_id: first.id,
				claim_token: first.claim_token,
				task_key: first.task_key,
				status: "completed",
			}),
		);
		await db.client.returnExecutions(
			grouped(second, {
				execution_id: second.id,
				claim_token: second.claim_token,
				task_key: second.task_key,
				status: "completed",
			}),
		);

		const remaining = await db.sql<{ queue: string; completed_at: Date | null }[]>`
			select queue, completed_at
			from pgconductor._private_executions
			where task_key = 'same-task'
			order by queue
		`;
		expect([...remaining]).toHaveLength(1);
		expect(remaining[0]?.queue).toBe("queue-b");
		expect(remaining[0]?.completed_at).not.toBeNull();
	});

	test("retention cleanup scopes duplicate execution IDs to the requested queue", async () => {
		const db = await database();

		for (const queue of ["queue-a", "queue-b"]) {
			await db.client.registerWorker({
				queueName: queue,
				taskSpecs: [{ key: "retained-task", queue, removeOnCompleteDays: 1 }],
				cronSchedules: [],
				eventSubscriptions: [],
			});
		}

		const executionId = await db.client.invoke({ task_key: "retained-task", queue: "queue-a" });
		const duplicateId = await db.client.invoke({ task_key: "retained-task", queue: "queue-b" });
		if (!executionId || !duplicateId) throw new Error("expected both executions");

		await db.sql`
			update pgconductor._private_executions
			set id = ${executionId}::uuid,
				completed_at = pgconductor._private_current_time() - interval '2 days'
			where id = ${duplicateId}::uuid and queue = 'queue-b'
		`;
		await db.sql`
			update pgconductor._private_executions
			set completed_at = pgconductor._private_current_time() - interval '2 days'
			where id = ${executionId}::uuid and queue = 'queue-a'
		`;

		await db.client.removeExecutions({ queueName: "queue-a", batchSize: 1 });

		const remaining = await db.sql<{ queue: string }[]>`
			select queue
			from pgconductor._private_executions
			where id = ${executionId}::uuid
			order by queue
		`;
		expect([...remaining]).toEqual([{ queue: "queue-b" }]);
	});

	test("retention cleanup removes the oldest terminal execution first", async () => {
		const db = await database();

		await db.client.registerWorker({
			queueName: "retention-order",
			taskSpecs: [
				{
					key: "retained-task",
					queue: "retention-order",
					removeOnCompleteDays: 1,
					removeOnFailDays: 1,
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const newerId = await db.client.invoke({
			task_key: "retained-task",
			queue: "retention-order",
		});
		const olderId = await db.client.invoke({
			task_key: "retained-task",
			queue: "retention-order",
		});
		if (!newerId || !olderId) throw new Error("expected both executions");

		await db.sql`
			update pgconductor._private_executions
			set failed_at = pgconductor._private_current_time() - interval '2 days'
			where id = ${newerId}::uuid and queue = 'retention-order'
		`;
		await db.sql`
			update pgconductor._private_executions
			set completed_at = pgconductor._private_current_time() - interval '3 days'
			where id = ${olderId}::uuid and queue = 'retention-order'
		`;

		await db.client.removeExecutions({ queueName: "retention-order", batchSize: 1 });

		const remaining = await db.sql<{ id: string }[]>`
			select id
			from pgconductor._private_executions
			where queue = 'retention-order'
		`;
		expect([...remaining]).toEqual([{ id: newerId }]);
	});

	test("retention cleanup batches that start at the previous batch's end remove everything expired", async () => {
		const db = await database();
		const queue = "retention-batches";
		await db.client.registerWorker({
			queueName: queue,
			taskSpecs: [
				{ key: "expiring", queue, removeOnCompleteDays: 1, removeOnFailDays: 1 },
				{ key: "kept", queue },
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		// Kept history between the expired rows, completed and failed rows interleaved, times that
		// differ by a microsecond, and three rows of one time that no batch of two can hold
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, completed_at, failed_at)
			select
				case when i % 3 = 0 then 'kept' else 'expiring' end,
				${queue},
				case when i % 2 = 0 then at end,
				case when i % 2 = 1 then at end
			from generate_series(1, 24) i
			cross join lateral (
				select pgconductor._private_current_time() - interval '3 days'
					+ (i / 6) * interval '1 microsecond' as at
			) t
		`;
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, completed_at)
			values ('expiring', ${queue}, pgconductor._private_current_time())
		`;

		let batches = 0;
		let batch: { hasMore: boolean; upTo: string | null } = { hasMore: true, upTo: null };
		while (batch.hasMore) {
			batch = await db.client.removeExecutions({
				queueName: queue,
				batchSize: 2,
				from: batch.upTo,
			});
			batches++;
		}

		expect(batches).toBe(9);
		const remaining = await db.sql<{ task_key: string; count: number }[]>`
			select task_key, count(*)::int as count
			from pgconductor._private_executions
			where queue = ${queue}
			group by task_key
			order by task_key
		`;
		expect([...remaining]).toEqual([
			{ task_key: "expiring", count: 1 },
			{ task_key: "kept", count: 8 },
		]);
	});

	test("retention cleanup removes what ended before a setting of 0 days", async () => {
		const db = await database();
		const queue = "retention-zero";
		await db.client.registerWorker({
			queueName: queue,
			taskSpecs: [
				{ key: "zero", queue, removeOnCompleteDays: 0, removeOnFailDays: 0 },
				{ key: "zero-completed", queue, removeOnCompleteDays: 0 },
				{ key: "thirty", queue, removeOnCompleteDays: 30, removeOnFailDays: 30 },
				{ key: "kept", queue },
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, completed_at, failed_at)
			select task_key, ${queue},
				case when state = 'completed' then ended_at end,
				case when state = 'failed' then ended_at end
			from unnest(array['zero', 'zero-completed', 'thirty', 'kept']) task_key
			cross join unnest(array['completed', 'failed', 'pending']) state
			cross join (select pgconductor._private_current_time() - interval '1 hour' as ended_at) t
		`;

		// Three are removed, so the second batch is the last one that finds any
		for (let batch = 0; batch < 3; batch++) {
			await db.client.removeExecutions({ queueName: queue, batchSize: 2 });
		}

		const remaining = await db.sql<{ execution: string }[]>`
			select task_key || ' ' || case
				when completed_at is not null then 'completed'
				when failed_at is not null then 'failed'
				else 'pending'
			end as execution
			from pgconductor._private_executions
			where queue = ${queue}
		`;
		expect(remaining.map((row) => row.execution).sort()).toEqual([
			"kept completed",
			"kept failed",
			"kept pending",
			"thirty completed",
			"thirty failed",
			"thirty pending",
			"zero pending",
			"zero-completed failed",
			"zero-completed pending",
		]);
	});

	test("retention cleanup skips locked executions without ending the cleanup loop", async () => {
		const db = await database();

		await db.client.registerWorker({
			queueName: "retention-lock",
			taskSpecs: [{ key: "retained-task", queue: "retention-lock", removeOnCompleteDays: 1 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const oldestId = await db.client.invoke({
			task_key: "retained-task",
			queue: "retention-lock",
		});
		const nextId = await db.client.invoke({
			task_key: "retained-task",
			queue: "retention-lock",
		});
		if (!oldestId || !nextId) throw new Error("expected both executions");

		await db.sql`
			update pgconductor._private_executions
			set completed_at = case id
				when ${oldestId}::uuid then pgconductor._private_current_time() - interval '3 days'
				else pgconductor._private_current_time() - interval '2 days'
			end
			where id = any(${[oldestId, nextId]}::uuid[]) and queue = 'retention-lock'
		`;

		const blockerSql = postgres(db.url, { max: 1 });
		let releaseLock = () => {};
		let markLocked = () => {};
		const lockRelease = new Promise<void>((resolve) => {
			releaseLock = resolve;
		});
		const locked = new Promise<void>((resolve) => {
			markLocked = resolve;
		});
		const blocker = blockerSql.begin(async (transaction) => {
			await transaction`
				select id
				from pgconductor._private_executions
				where id = ${oldestId}::uuid and queue = 'retention-lock'
				for update
			`;
			markLocked();
			await lockRelease;
		});

		try {
			await locked;
			const { hasMore } = await db.client.removeExecutions({
				queueName: "retention-lock",
				batchSize: 1,
			});
			expect(hasMore).toBe(true);

			const remaining = await db.sql<{ id: string }[]>`
				select id
				from pgconductor._private_executions
				where queue = 'retention-lock'
			`;
			expect([...remaining]).toEqual([{ id: oldestId }]);
		} finally {
			releaseLock();
			await blocker;
			await blockerSql.end();
		}
	});

	test("retains a parent when its permanently failed child is configured for removal", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "parent-retention",
			taskSpecs: [
				{ key: "parent", queue: "parent-retention", removeOnFailDays: 1 },
				{ key: "child", queue: "parent-retention", maxAttempts: 1, removeOnFailDays: 0 },
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const parentId = await db.client.invoke({ task_key: "parent", queue: "parent-retention" });
		if (!parentId) throw new Error("expected parent execution");
		const parent = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "parent-retention",
				batchSize: 1,
				taskKeys: ["parent"],
			})
		).executions[0];
		if (!parent) throw new Error("expected parent claim");

		await db.client.returnExecutions({
			orchestratorId: parent.locked_by,
			queueName: parent.queue,
			results: [
				{
					execution_id: parent.id,
					claim_token: parent.claim_token,
					task_key: parent.task_key,
					status: "invoke_child",
					timeout_ms: 5000,
					step_key: "child-step",
					child_task_name: "child",
					child_task_queue: "parent-retention",
					child_payload: null,
				},
			],
		});

		const childId = (
			await db.sql<{ id: string }[]>`
				select id from pgconductor._private_executions
				where parent_execution_id = ${parentId}::uuid
			`
		)[0]?.id;
		if (!childId) throw new Error("expected child execution");
		const child = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "parent-retention",
				batchSize: 1,
				taskKeys: ["child"],
			})
		).executions[0];
		if (!child) throw new Error("expected child claim");

		await db.client.returnExecutions({
			orchestratorId: child.locked_by,
			queueName: child.queue,
			results: [
				{
					execution_id: child.id,
					claim_token: child.claim_token,
					task_key: child.task_key,
					status: "permanently_failed",
					error: "child failed",
				},
			],
		});

		const retained = await db.sql<
			{ id: string; failed_at: Date | null; last_error: string | null }[]
		>`
			select id, failed_at, last_error from pgconductor._private_executions
			where id = ${parentId}::uuid
		`;
		expect(retained[0]?.id).toBe(parentId);
		expect(retained[0]?.failed_at).not.toBeNull();
		expect(retained[0]?.last_error).toContain("Child execution failed");
		expect(
			await db.sql`select 1 from pgconductor._private_executions where id = ${childId}::uuid`,
		).toHaveLength(0);
	});

	test("propagates a permanently failed child across queues to its parent", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "parent-queue",
			taskSpecs: [{ key: "parent", queue: "parent-queue", removeOnFailDays: 1 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.registerWorker({
			queueName: "child-queue",
			taskSpecs: [{ key: "child", queue: "child-queue", maxAttempts: 1, removeOnFailDays: 1 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const parentId = await db.client.invoke({ task_key: "parent", queue: "parent-queue" });
		if (!parentId) throw new Error("expected parent execution");
		const parent = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "parent-queue",
				batchSize: 1,
				taskKeys: ["parent"],
			})
		).executions[0];
		if (!parent) throw new Error("expected parent claim");

		await db.client.returnExecutions({
			orchestratorId: parent.locked_by,
			queueName: parent.queue,
			results: [
				{
					execution_id: parent.id,
					claim_token: parent.claim_token,
					task_key: parent.task_key,
					status: "invoke_child",
					timeout_ms: "infinity",
					step_key: "child-step",
					child_task_name: "child",
					child_task_queue: "child-queue",
					child_payload: null,
				},
			],
		});

		const child = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "child-queue",
				batchSize: 1,
				taskKeys: ["child"],
			})
		).executions[0];
		if (!child) throw new Error("expected child claim");
		await db.client.returnExecutions({
			orchestratorId: child.locked_by,
			queueName: child.queue,
			results: [
				{
					execution_id: child.id,
					claim_token: child.claim_token,
					task_key: child.task_key,
					status: "permanently_failed",
					error: "child failed",
				},
			],
		});

		const outcome = await db.sql<{ failed_at: Date | null; last_error: string | null }[]>`
			select failed_at, last_error
			from pgconductor._private_executions
			where id = ${parentId}::uuid
		`;
		expect(outcome[0]?.failed_at).not.toBeNull();
		expect(outcome[0]?.last_error).toBe("Child execution failed: child failed");
	});

	test("fails a completed child whose parent no longer waits on it, with its linked children", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "parent-queue",
			taskSpecs: [{ key: "parent", queue: "parent-queue" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.registerWorker({
			queueName: "child-queue",
			taskSpecs: [{ key: "child", queue: "child-queue" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const parentId = await db.client.invoke({ task_key: "parent", queue: "parent-queue" });
		if (!parentId) throw new Error("expected parent execution");
		const parent = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "parent-queue",
				batchSize: 1,
				taskKeys: ["parent"],
			})
		).executions[0];
		if (!parent) throw new Error("expected parent claim");
		await db.client.returnExecutions({
			orchestratorId: parent.locked_by,
			queueName: parent.queue,
			results: [
				{
					execution_id: parent.id,
					claim_token: parent.claim_token,
					task_key: parent.task_key,
					status: "invoke_child",
					timeout_ms: "infinity",
					step_key: "child-step",
					child_task_name: "child",
					child_task_queue: "child-queue",
					child_payload: null,
				},
			],
		});

		const child = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "child-queue",
				batchSize: 1,
				taskKeys: ["child"],
			})
		).executions[0];
		if (!child) throw new Error("expected child claim");
		// the parent stopped waiting while the child ran, which started a linked child
		await db.sql`
			update pgconductor._private_executions
			set waiting_on_execution_id = null, waiting_step_key = null
			where id = ${parentId}::uuid
		`;
		const [{ id: linkedId }] = await db.sql<[{ id: string }]>`
			insert into pgconductor._private_executions (task_key, queue, parent_execution_id, cancel_with_parent)
			values ('child', 'child-queue', ${child.id}::uuid, true)
			returning id
		`;
		await db.client.returnExecutions({
			orchestratorId: child.locked_by,
			queueName: child.queue,
			results: [
				{
					execution_id: child.id,
					claim_token: child.claim_token,
					task_key: child.task_key,
					status: "completed",
					result: { value: 1 },
				},
			],
		});

		const rows = await db.sql<
			{ id: string; completed_at: Date | null; failed_at: Date | null; last_error: string | null }[]
		>`
			select id, completed_at, failed_at, last_error
			from pgconductor._private_executions
			where id in (${parentId}::uuid, ${child.id}::uuid)
		`;
		expect(rows.find((row) => row.id === child.id)).toMatchObject({
			completed_at: null,
			failed_at: expect.any(Date),
			last_error: "Parent timed out before child completed",
		});
		expect(rows.find((row) => row.id === parentId)).toMatchObject({
			completed_at: null,
			failed_at: null,
		});
		// its result is discarded and it ends as failed, so its cancelWithParent children are
		// cancelled with it
		const [linked] = await db.sql<
			[{ failed_at: Date | null; cancelled: boolean; last_error: string | null }]
		>`
			select failed_at, cancelled, last_error
			from pgconductor._private_executions where id = ${linkedId}::uuid
		`;
		expect(linked).toMatchObject({
			failed_at: expect.any(Date),
			cancelled: true,
			last_error: "Parent timed out before child completed",
		});
		expect(
			await db.sql`select 1 from pgconductor._private_steps where execution_id = ${parentId}::uuid`,
		).toHaveLength(0);
	});

	test("cancellation fences a buffered completion and does not retry it", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "cancel-buffered",
			taskSpecs: [{ key: "cancelled", queue: "cancel-buffered", maxAttempts: 5 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const orchestratorId = await db.registerOrchestrator();
		const executionId = await db.client.invoke({ task_key: "cancelled", queue: "cancel-buffered" });
		if (!executionId) throw new Error("expected execution");
		const claimed = (
			await db.client.getExecutions({
				orchestratorId,
				queueName: "cancel-buffered",
				batchSize: 1,
				taskKeys: ["cancelled"],
			})
		).executions[0];
		if (!claimed) throw new Error("expected claim");
		await db.client.cancelExecution(executionId, { reason: "cancelled before flush" });
		await db.client.returnExecutions(
			grouped(claimed, {
				execution_id: claimed.id,
				claim_token: claimed.claim_token,
				task_key: claimed.task_key,
				status: "completed",
			}),
		);

		const outcome = await db.sql<
			{
				failed_at: Date | null;
				completed_at: Date | null;
				locked_by: string | null;
				attempts: number;
				last_error: string | null;
			}[]
		>`
			select failed_at, completed_at, locked_by, attempts, last_error
			from pgconductor._private_executions
			where id = ${executionId}::uuid
		`;
		expect(outcome[0]?.failed_at).not.toBeNull();
		expect(outcome[0]?.completed_at).toBeNull();
		expect(outcome[0]?.locked_by).toBeNull();
		expect(outcome[0]?.attempts).toBe(1);
		expect(outcome[0]?.last_error).toBe("cancelled before flush");
	});

	test("fences a replayed release after the same orchestrator re-claims the execution", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "replayed",
			taskSpecs: [{ key: "replayed-task", queue: "replayed", maxAttempts: 3 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const executionId = await db.client.invoke({ task_key: "replayed-task", queue: "replayed" });
		if (!executionId) throw new Error("expected execution id");

		const orchestratorId = await db.registerOrchestrator();
		const claim = async () => {
			const [execution] = (
				await db.client.getExecutions({
					orchestratorId,
					queueName: "replayed",
					batchSize: 1,
					taskKeys: ["replayed-task"],
				})
			).executions;
			if (!execution) throw new Error("expected claim");
			return execution;
		};

		const first = await claim();
		const release = {
			orchestratorId,
			queueName: "replayed",
			results: [
				{
					execution_id: first.id,
					claim_token: first.claim_token,
					task_key: first.task_key,
					status: "released" as const,
					reschedule_in_ms: 0,
				},
			],
		};
		await db.client.returnExecutions(release);
		await claim();

		// A retry after a lost commit acknowledgement sends the same statement again.
		await db.client.returnExecutions(release);

		const [row] = await db.sql<{ locked_by: string | null; attempts: number }[]>`
			select locked_by, attempts from pgconductor._private_executions
			where id = ${executionId}::uuid
		`;
		expect(row?.locked_by).toBe(orchestratorId);
		expect(row?.attempts).toBe(1);
	});

	test("retries a settlement whose connection was terminated", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "retried-settlement",
			taskSpecs: [{ key: "retried-settlement-task", queue: "retried-settlement" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.invoke({ task_key: "retried-settlement-task", queue: "retried-settlement" });
		const [claimed] = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "retried-settlement",
				batchSize: 1,
				taskKeys: ["retried-settlement-task"],
			})
		).executions;
		if (!claimed) throw new Error("expected claim");

		const blockerSql = postgres(db.url, { max: 1 });
		const settlerSql = postgres(db.url, { max: 1 });
		const settler = new DatabaseClient({ sql: settlerSql, logger: new DefaultLogger() });
		const abort = new AbortController();
		try {
			await blockerSql`begin`;
			await blockerSql`select 1 from pgconductor._private_executions where id = ${claimed.id}::uuid for update`;
			const settled = settler.returnExecutions(
				grouped(claimed, {
					execution_id: claimed.id,
					claim_token: claimed.claim_token,
					task_key: claimed.task_key,
					status: "completed",
				}),
				{ signal: abort.signal },
			);
			await waitForCondition(async () => {
				const [blocked] = await db.sql<{ count: number }[]>`
					select count(*)::int as count from pg_stat_activity
					where datname = current_database() and wait_event_type = 'Lock'
				`;
				return blocked?.count === 1;
			});
			await db.sql`
				select pg_terminate_backend(pid) from pg_stat_activity
				where datname = current_database() and wait_event_type = 'Lock'
			`;
			await blockerSql`commit`;

			await Promise.race([
				settled,
				sleep(5_000).then(() => {
					throw new Error("settlement was not retried");
				}),
			]);
		} finally {
			abort.abort();
			await Promise.all([blockerSql.end(), settlerSql.end()]);
		}

		const [row] = await db.sql<{ completed_at: Date | null }[]>`
			select completed_at from pgconductor._private_executions where id = ${claimed.id}::uuid
		`;
		expect(row?.completed_at).not.toBeNull();
	});

	test("cancelling a waiting parent permanently fails its pending child", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "cascade-parent",
			taskSpecs: [{ key: "parent", queue: "cascade-parent" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		await db.client.registerWorker({
			queueName: "cascade-child",
			taskSpecs: [{ key: "child", queue: "cascade-child" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const parentId = await db.client.invoke({ task_key: "parent", queue: "cascade-parent" });
		if (!parentId) throw new Error("expected parent execution");
		const parent = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "cascade-parent",
				batchSize: 1,
				taskKeys: ["parent"],
			})
		).executions[0];
		if (!parent) throw new Error("expected parent claim");
		await db.client.returnExecutions({
			orchestratorId: parent.locked_by,
			queueName: parent.queue,
			results: [
				{
					execution_id: parent.id,
					claim_token: parent.claim_token,
					task_key: parent.task_key,
					status: "invoke_child",
					timeout_ms: "infinity",
					step_key: "child-step",
					child_task_name: "child",
					child_task_queue: "cascade-child",
					child_payload: null,
				},
			],
		});
		const childId = (
			await db.sql<{ id: string }[]>`
			select id from pgconductor._private_executions where parent_execution_id = ${parentId}::uuid
		`
		)[0]?.id;
		if (!childId) throw new Error("expected child execution");
		await db.client.cancelExecution(parentId);
		const outcome = await db.sql<
			{
				id: string;
				failed_at: Date | null;
				waiting_on_execution_id: string | null;
			}[]
		>`
			select id, failed_at, waiting_on_execution_id
			from pgconductor._private_executions
			where id in (${parentId}::uuid, ${childId}::uuid)
			order by id
		`;
		expect(outcome).toHaveLength(2);
		expect(outcome.every((execution) => execution.failed_at !== null)).toBe(true);
		expect(
			outcome.find((execution) => execution.id === parentId)?.waiting_on_execution_id,
		).toBeNull();
	});

	test("orders equal-priority executions by created_at and id", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "enqueue-order",
			taskSpecs: [{ key: "ordered", queue: "enqueue-order" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const ids = await db.client.invokeBatch([
			{ task_key: "ordered", queue: "enqueue-order", priority: 0 },
			{ task_key: "ordered", queue: "enqueue-order", priority: 0 },
			{ task_key: "ordered", queue: "enqueue-order", priority: 0 },
		]);
		const expected = await db.sql<{ id: string }[]>`
			select id
			from pgconductor._private_executions
			where id = any(${db.sql.array(ids)}::uuid[])
			order by priority, run_at, created_at, id
		`;
		const claimed = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "enqueue-order",
				batchSize: 3,
				taskKeys: ["ordered"],
			})
		).executions;
		expect(claimed.map((execution) => execution.id)).toEqual(
			expected.map((execution) => execution.id),
		);
	});

	test("batch invoke without dedupe stores every spec and returns ids in spec order", async () => {
		const db = await database();
		const runAt = new Date("2030-01-01T00:00:00Z");
		const ids = await db.client.invokeBatch([
			{ task_key: "a", queue: "default", payload: { n: 1 }, priority: 5, group: "g" },
			{ task_key: "b", queue: "default", payload: { n: 2 }, run_at: runAt, metadata: { m: 1 } },
			{ task_key: "a", queue: "default", payload: { n: 3 }, cron_expression: "0 * * * *" },
		]);

		const rows = await db.sql`
			select id, task_key, payload, priority, "group", run_at, metadata, cron_expression
			from pgconductor._private_executions
		`;
		expect(ids.map((id) => rows.find((row) => row.id === id))).toEqual([
			expect.objectContaining({ task_key: "a", payload: { n: 1 }, priority: 5, group: "g" }),
			expect.objectContaining({
				task_key: "b",
				payload: { n: 2 },
				run_at: runAt,
				metadata: { m: 1 },
			}),
			expect.objectContaining({ task_key: "a", payload: { n: 3 }, cron_expression: "0 * * * *" }),
		]);
	});

	test("batch invoke without dedupe checks the metadata of every spec", async () => {
		const db = await database();

		await expect(
			db.client.invokeBatch([
				{ task_key: "a", queue: "default" },
				{ task_key: "a", queue: "default", metadata: { blob: "x".repeat(8192) } },
			]),
		).rejects.toThrow("Execution metadata must not exceed 8192 bytes");
		expect(await db.sql`select 1 from pgconductor._private_executions`).toHaveLength(0);
	});

	test("batch invoke replaces trace context on dedupe conflict", async () => {
		const db = await database();
		const spec = { task_key: "traced", queue: "default", dedupe_key: "same" };
		const traceContext = {
			traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
		};

		await db.client.invokeBatch([
			{
				...spec,
				trace_context: {
					traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
				},
			},
		]);
		await db.client.invokeBatch([{ ...spec, trace_context: traceContext }]);

		const executions = await db.sql<{ trace_context: unknown }[]>`
			select trace_context from pgconductor._private_executions where task_key = 'traced'
		`;
		expect(executions.map((execution) => execution.trace_context)).toEqual([traceContext]);
	});

	test("fences stale completion, failure, and release results after recovery and re-claim", async () => {
		const db = await database();
		await db.client.registerWorker({
			queueName: "fenced",
			taskSpecs: [{ key: "fenced-task", queue: "fenced", maxAttempts: 3 }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const executionId = await db.client.invoke({ task_key: "fenced-task", queue: "fenced" });
		if (!executionId) throw new Error("expected execution id");

		const oldOrchestrator = await db.registerOrchestrator();
		const oldClaim = (
			await db.client.getExecutions({
				orchestratorId: oldOrchestrator,
				queueName: "fenced",
				batchSize: 1,
				taskKeys: ["fenced-task"],
			})
		).executions[0];
		if (!oldClaim) throw new Error("expected old claim");

		await db.sql`
			update pgconductor._private_orchestrators
			set last_heartbeat_at = now() - interval '1 hour'
			where id = ${oldOrchestrator}::uuid
		`;
		await db.client.recoverStaleOrchestrators({ maxAge: "1 second" });

		const newOrchestrator = await db.registerOrchestrator();
		const currentClaim = (
			await db.client.getExecutions({
				orchestratorId: newOrchestrator,
				queueName: "fenced",
				batchSize: 1,
				taskKeys: ["fenced-task"],
			})
		).executions[0];
		if (!currentClaim) throw new Error("expected recovered execution to be re-claimed");

		const staleBase = {
			execution_id: executionId,
			claim_token: oldClaim.claim_token,
			task_key: "fenced-task",
		};
		await db.client.returnExecutions({
			orchestratorId: oldOrchestrator,
			queueName: "fenced",
			results: [
				{ ...staleBase, status: "completed" },
				{ ...staleBase, status: "failed", error: "stale" },
				{ ...staleBase, status: "released", reschedule_in_ms: 0 },
			],
		});

		const untouched = await db.sql<
			{
				completed_at: Date | null;
				failed_at: Date | null;
				locked_by: string;
			}[]
		>`
			select completed_at, failed_at, locked_by
			from pgconductor._private_executions
			where id = ${executionId}::uuid
		`;
		expect(untouched[0]?.completed_at).toBeNull();
		expect(untouched[0]?.failed_at).toBeNull();
		expect(untouched[0]?.locked_by).toBe(newOrchestrator);

		await db.client.returnExecutions(
			grouped(currentClaim, {
				execution_id: currentClaim.id,
				claim_token: currentClaim.claim_token,
				task_key: currentClaim.task_key,
				status: "completed",
			}),
		);
		const settled = await db.sql<{ completed_at: Date | null; locked_by: string | null }[]>`
			select completed_at, locked_by
			from pgconductor._private_executions
			where id = ${executionId}::uuid
		`;
		expect(settled[0]?.completed_at).not.toBeNull();
		expect(settled[0]?.locked_by).toBeNull();
	});
});
