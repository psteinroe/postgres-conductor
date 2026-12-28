import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { incompressible, waitForCondition } from "../test-utils";

describe("dead-letter queues (Postgres integration)", () => {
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

	test("retries, then delivers the final failure with payload and metadata", async () => {
		const db = await pool.child();
		databases.push(db);
		const payloadSchema = z.object({ value: z.string() });
		const value = incompressible(10_000);
		const sourceDefinition = defineTask({ name: "charge", payload: payloadSchema });
		const destinationDefinition = defineTask({
			name: "alternate-failure",
			queue: "dlq",
			payload: payloadSchema,
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([sourceDefinition, destinationDefinition]),
			context: {},
		});
		const seen: Array<{
			value: string;
			sourceQueue: string;
			sourceTask: string;
			attempts: number;
			error: string | null;
			failedAt: Date;
		}> = [];
		const destination = conductor.createTask(
			{ name: "alternate-failure", queue: "dlq" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name === "pgconductor.invoke") {
					if (!ctx.deadLetter) throw new Error("missing dead-letter metadata");
					seen.push({
						value: event.payload.value,
						sourceQueue: ctx.deadLetter.sourceQueue,
						sourceTask: ctx.deadLetter.sourceTaskKey,
						attempts: ctx.deadLetter.attempts,
						error: ctx.deadLetter.error,
						failedAt: ctx.deadLetter.failedAt,
					});
				}
			},
		);
		const source = conductor.createTask(
			{
				name: "charge",
				maxAttempts: 2,
				removeOnFail: true,
				deadLetter: { queue: "dlq", task: destination },
			},
			{ invocable: true },
			async () => {
				throw new Error("card declined");
			},
		);
		const sourceOrchestrator = Orchestrator.create({
			conductor,
			tasks: [source],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});
		await sourceOrchestrator.start();
		await conductor.invoke({ name: "charge" }, { value });
		await waitForCondition(async () => {
			const rows = await db.sql<{ attempts: number; released: boolean }[]>`
				select attempts, locked_by is null as released
				from pgconductor._private_executions
				where task_key = 'charge'
			`;
			return rows[0]?.attempts === 1 && rows[0].released;
		});
		const [retry] = await db.sql<{ run_at: Date }[]>`
			select run_at from pgconductor._private_executions
			where task_key = 'charge'
		`;
		if (!retry) throw new Error("expected persisted retry");
		const failedAt = new Date(retry.run_at.getTime() + 1);
		await db.client.setFakeTime({ date: failedAt });
		await waitForCondition(async () => {
			const rows = await db.sql<{ count: string }[]>`
				select count(*)::text as count from pgconductor._private_executions
				where queue = 'dlq'
				and dead_letter->>'sourceTaskKey' = 'charge'
			`;
			return rows[0]?.count === "1";
		});
		const sourceRows = await db.sql<{ id: string }[]>`
			select id from pgconductor._private_executions where task_key = 'charge'
		`;
		expect(sourceRows).toHaveLength(0);
		await sourceOrchestrator.stop();

		// The source registration created the destination partition, but the destination
		// worker was intentionally started later.
		const destinationOrchestrator = Orchestrator.create({
			conductor,
			workers: [
				conductor.createWorker({
					queue: "dlq",
					tasks: [destination],
					config: { pollIntervalMs: 10, flushIntervalMs: 10 },
				}),
			],
		});
		await destinationOrchestrator.start();
		await waitForCondition(async () => seen.length === 1);
		await destinationOrchestrator.stop();
		expect(seen).toEqual([
			{
				value,
				sourceQueue: "default",
				sourceTask: "charge",
				attempts: 2,
				error: "card declined",
				failedAt: expect.any(Date),
			},
		]);
		expect(seen[0]?.failedAt.getTime()).toBeGreaterThanOrEqual(failedAt.getTime());
	}, 60_000);

	test("ignores duplicate settlements and wrong worker identity", async () => {
		const db = await pool.child();
		databases.push(db);
		const payloadSchema = z.object({ value: z.string() });
		const sourceDefinition = defineTask({ name: "settle-source", payload: payloadSchema });
		const destinationDefinition = defineTask({
			name: "settle-destination",
			queue: "dlq",
			payload: payloadSchema,
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([sourceDefinition, destinationDefinition]),
			context: {},
		});
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "settle-source",
					queue: "default",
					maxAttempts: 1,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "settle-destination",
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const executionId = await db.client.invoke({
			task_key: "settle-source",
			queue: "default",
			payload: { value: "x" },
		});
		const orchestratorId = await db.registerOrchestrator();
		const claimed = (
			await db.client.getExecutions({
				orchestratorId,
				queueName: "default",
				batchSize: 1,
				taskKeys: ["settle-source"],
			})
		).executions;
		expect(claimed).toHaveLength(1);
		const execution = claimed[0]!;
		const result = {
			execution_id: execution.id,
			claim_token: execution.claim_token,
			task_key: execution.task_key,
			status: "permanently_failed" as const,
			error: "settlement failure",
		};
		await db.client.returnExecutions({
			orchestratorId,
			queueName: "default",
			results: [{ ...result }],
		});
		await db.client.returnExecutions({
			orchestratorId,
			queueName: "default",
			results: [{ ...result }],
		});
		const rows = await db.sql<{ count: string; source: string | null }[]>`
			select count(*)::text as count, min(dead_letter->>'sourceExecutionId') as source
			from pgconductor._private_executions where queue = 'dlq'
		`;
		expect(rows[0]).toEqual({ count: "1", source: executionId });

		// A result from a different worker is fenced out as well.
		await db.client.returnExecutions({
			orchestratorId: crypto.randomUUID(),
			queueName: "default",
			results: [{ ...result }],
		});
		const count = await db.sql<{ count: string }[]>`
			select count(*)::text as count from pgconductor._private_executions where queue = 'dlq'
		`;
		expect(count[0]?.count).toBe("1");
	}, 15000);

	test("removes a source whose delivery already exists", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ pool: db.pool, context: {} });
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "delivered-source",
					queue: "default",
					maxAttempts: 1,
					removeOnFailDays: 0,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "delivered-destination",
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const executionId = await db.client.invoke({
			task_key: "delivered-source",
			queue: "default",
			payload: {},
		});
		await db.sql`insert into pgconductor._private_queues (name) values ('dlq') on conflict do nothing`;
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, payload, dead_letter)
			values ('delivered-destination', 'dlq', '{}', jsonb_build_object('sourceExecutionId', ${executionId}::text))
		`;
		const orchestratorId = await db.registerOrchestrator();
		const [execution] = (
			await db.client.getExecutions({
				orchestratorId,
				queueName: "default",
				batchSize: 1,
				taskKeys: ["delivered-source"],
			})
		).executions;
		if (!execution) throw new Error("expected claimed execution");

		await db.client.returnExecutions({
			orchestratorId,
			queueName: execution.queue,
			results: [
				{
					execution_id: execution.id,
					claim_token: execution.claim_token,
					task_key: execution.task_key,
					status: "permanently_failed",
					error: "boom",
				},
			],
		});

		const [counts] = await db.sql<{ source: string; destination: string }[]>`
			select
				count(*) filter (where queue = 'default')::text as source,
				count(*) filter (where queue = 'dlq')::text as destination
			from pgconductor._private_executions
		`;
		expect(counts).toEqual({ source: "0", destination: "1" });
	}, 15000);

	test("cancellation never delivers to the DLQ", async () => {
		const db = await pool.child();
		databases.push(db);
		const sourceDefinition = defineTask({ name: "cancel-source", payload: z.object({}) });
		const destinationDefinition = defineTask({
			name: "cancel-destination",
			queue: "dlq",
			payload: z.object({}),
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([sourceDefinition, destinationDefinition]),
			context: {},
		});
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "cancel-source",
					queue: "default",
					maxAttempts: 1,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "cancel-destination",
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const id = (await db.client.invoke({
			task_key: "cancel-source",
			queue: "default",
			payload: {},
		}))!;
		expect(await db.client.cancelExecution(id)).toBe(true);
		const rows = await db.sql<{ failed_at: Date | null; cancelled: boolean }[]>`
			select failed_at, cancelled from pgconductor._private_executions where id = ${id}::uuid
		`;
		expect(rows[0]?.failed_at).not.toBeNull();
		expect(rows[0]?.cancelled).toBe(true);
		const destinationRows = await db.sql<{ count: string }[]>`
			select count(*)::text as count from pgconductor._private_executions where queue = 'dlq'
		`;
		expect(destinationRows[0]?.count).toBe("0");
	}, 15000);

	test("removes a claimed cancellation without delivering to the DLQ", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ pool: db.pool, context: {} });
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "cancelled-running-source",
					queue: "default",
					maxAttempts: 1,
					removeOnFailDays: 0,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "cancelled-running-destination",
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const executionId = await db.client.invoke({
			task_key: "cancelled-running-source",
			queue: "default",
			payload: {},
		});
		const orchestratorId = await db.registerOrchestrator();
		const [execution] = (
			await db.client.getExecutions({
				orchestratorId,
				queueName: "default",
				batchSize: 1,
				taskKeys: ["cancelled-running-source"],
			})
		).executions;
		if (!execution || !executionId) throw new Error("expected claimed execution");

		expect(await db.client.cancelExecution(executionId)).toBe(true);
		await db.client.returnExecutions({
			orchestratorId,
			queueName: execution.queue,
			results: [
				{
					execution_id: execution.id,
					claim_token: execution.claim_token,
					task_key: execution.task_key,
					status: "permanently_failed",
					error: "Task was cancelled",
				},
			],
		});

		const [counts] = await db.sql<{ source: string; destination: string }[]>`
			select
				count(*) filter (where queue = 'default')::text as source,
				count(*) filter (where queue = 'dlq')::text as destination
			from pgconductor._private_executions
		`;
		expect(counts).toEqual({ source: "0", destination: "0" });
	}, 15000);

	test("removes a parent failed by a claimed child cancellation without delivering to the DLQ", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ pool: db.pool, context: {} });
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "cancelled-child-parent",
					queue: "default",
					removeOnFailDays: 0,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "cancelled-parent-destination",
				},
				{
					key: "cancelled-child",
					queue: "default",
					maxAttempts: 1,
					removeOnFailDays: 0,
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const parentId = await db.client.invoke({
			task_key: "cancelled-child-parent",
			queue: "default",
			payload: {},
		});
		const parent = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "default",
				batchSize: 1,
				taskKeys: ["cancelled-child-parent"],
			})
		).executions[0];
		if (!parent || !parentId) throw new Error("expected claimed parent execution");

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
					child_task_name: "cancelled-child",
					child_task_queue: "default",
					child_payload: {},
				},
			],
		});
		const childOrchestratorId = await db.registerOrchestrator();
		const child = (
			await db.client.getExecutions({
				orchestratorId: childOrchestratorId,
				queueName: "default",
				batchSize: 1,
				taskKeys: ["cancelled-child"],
			})
		).executions[0];
		if (!child) throw new Error("expected claimed child execution");

		expect(await db.client.cancelExecution(child.id)).toBe(true);
		await db.client.returnExecutions({
			orchestratorId: childOrchestratorId,
			queueName: child.queue,
			results: [
				{
					execution_id: child.id,
					claim_token: child.claim_token,
					task_key: child.task_key,
					status: "permanently_failed",
					error: "Task was cancelled",
				},
			],
		});

		const [counts] = await db.sql<{ source: string; destination: string }[]>`
			select
				count(*) filter (where queue = 'default')::text as source,
				count(*) filter (where queue = 'dlq')::text as destination
			from pgconductor._private_executions
			where id = ${parentId}::uuid or queue = 'dlq'
		`;
		expect(counts).toEqual({ source: "0", destination: "0" });
	}, 15000);

	test("fails the waiting ancestors of a failed child and delivers them to their DLQ", async () => {
		const note = incompressible(10_000);
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ pool: db.pool, context: {} });
		await conductor.ensureInstalled();
		const queues = {
			workflows: [{ key: "root", queue: "workflows" }],
			default: [
				{
					key: "step-parent",
					queue: "default",
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "step-parent-failed",
				},
			],
			children: [{ key: "leaf", queue: "children", maxAttempts: 1 }],
		};
		for (const [queueName, taskSpecs] of Object.entries(queues)) {
			await db.client.registerWorker({
				queueName,
				taskSpecs,
				cronSchedules: [],
				eventSubscriptions: [],
			});
		}
		const orchestratorId = await db.registerOrchestrator();
		const claim = async (queueName: string, taskKey: string) => {
			const [execution] = (
				await db.client.getExecutions({
					orchestratorId,
					queueName,
					batchSize: 1,
					taskKeys: [taskKey],
				})
			).executions;
			if (!execution) throw new Error(`expected claimed ${taskKey}`);
			return execution;
		};
		const invokeChild = async (
			parent: { id: string; queue: string; task_key: string; claim_token: string },
			child: { key: string; queue: string },
		) => {
			await db.client.returnExecutions({
				orchestratorId,
				queueName: parent.queue,
				results: [
					{
						execution_id: parent.id,
						claim_token: parent.claim_token,
						task_key: parent.task_key,
						status: "invoke_child",
						timeout_ms: "infinity",
						step_key: "child",
						child_task_name: child.key,
						child_task_queue: child.queue,
						child_payload: { from: parent.task_key, note },
					},
				],
			});
		};

		await db.client.invoke({ task_key: "root", queue: "workflows" });
		const root = await claim("workflows", "root");
		await invokeChild(root, { key: "step-parent", queue: "default" });
		const parent = await claim("default", "step-parent");
		await invokeChild(parent, { key: "leaf", queue: "children" });
		const leaf = await claim("children", "leaf");
		await db.client.returnExecutions({
			orchestratorId,
			queueName: "children",
			results: [
				{
					execution_id: leaf.id,
					claim_token: leaf.claim_token,
					task_key: leaf.task_key,
					status: "permanently_failed",
					error: "boom",
				},
			],
		});

		const failed = await db.sql<{ id: string; last_error: string | null; waiting: boolean }[]>`
			select id, last_error, waiting_on_execution_id is not null as waiting
			from pgconductor._private_executions
			where id in (${root.id}::uuid, ${parent.id}::uuid, ${leaf.id}::uuid) and failed_at is not null
			order by created_at
		`;
		expect(failed).toEqual([
			{ id: root.id, last_error: "Child execution failed: boom", waiting: false },
			{ id: parent.id, last_error: "Child execution failed: boom", waiting: false },
			{ id: leaf.id, last_error: "boom", waiting: false },
		]);
		const delivered = await db.sql<{ task_key: string; payload: unknown; dead_letter: unknown }[]>`
			select task_key, payload, dead_letter from pgconductor._private_executions where queue = 'dlq'
		`;
		expect(delivered).toEqual([
			{
				task_key: "step-parent-failed",
				payload: { from: "root", note },
				dead_letter: expect.objectContaining({
					sourceExecutionId: parent.id,
					sourceQueue: "default",
					sourceTaskKey: "step-parent",
					error: "Child execution failed: boom",
					attempts: 1,
				}),
			},
		]);
	}, 15000);

	test("rejects direct self-targets in the database but permits cross-queue identity", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({ pool: db.pool, context: {} });
		await conductor.ensureInstalled();
		await expect(
			db.client.registerWorker({
				queueName: "default",
				taskSpecs: [
					{
						key: "self",
						queue: "default",
						maxAttempts: 1,
						deadLetterQueue: "default",
					},
				],
				cronSchedules: [],
				eventSubscriptions: [],
			}),
		).rejects.toThrow();

		await expect(
			db.client.registerWorker({
				queueName: "default",
				taskSpecs: [
					{
						key: "same-name",
						queue: "default",
						maxAttempts: 1,
						deadLetterQueue: "other-queue",
						deadLetterTaskKey: "same-name",
					},
				],
				cronSchedules: [],
				eventSubscriptions: [],
			}),
		).resolves.toEqual([]);
	}, 15000);

	test("rolls back the source settlement when destination insertion fails", async () => {
		const db = await pool.child();
		databases.push(db);
		const payloadSchema = z.object({ value: z.string() });
		const sourceDefinition = defineTask({ name: "rollback-source", payload: payloadSchema });
		const destinationDefinition = defineTask({
			name: "rollback-destination",
			queue: "dlq",
			payload: payloadSchema,
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([sourceDefinition, destinationDefinition]),
			context: {},
		});
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{
					key: "rollback-source",
					queue: "default",
					maxAttempts: 1,
					deadLetterQueue: "dlq",
					deadLetterTaskKey: "rollback-destination",
				},
			],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const id = await db.client.invoke({
			task_key: "rollback-source",
			queue: "default",
			payload: { value: "rollback" },
		});
		const claimed = (
			await db.client.getExecutions({
				orchestratorId: await db.registerOrchestrator(),
				queueName: "default",
				batchSize: 1,
				taskKeys: ["rollback-source"],
			})
		).executions;
		const execution = claimed[0]!;
		if (!execution.locked_by) throw new Error("execution was not claimed");
		const lockedBy = execution.locked_by;
		await db.sql.unsafe(`
			create function public.fail_dlq_insert() returns trigger language plpgsql as $$
			begin raise exception 'forced destination failure'; end;
			$$;
			create trigger fail_dlq_insert before insert on pgconductor._private_executions
			for each row when (new.queue = 'dlq') execute function public.fail_dlq_insert();
		`);
		const settlement = {
			execution_id: execution.id,
			claim_token: execution.claim_token,
			task_key: execution.task_key,
			status: "permanently_failed" as const,
			error: "rollback failure",
		};
		await expect(
			db.client.returnExecutions({
				orchestratorId: lockedBy,
				queueName: "default",
				results: [settlement],
			}),
		).rejects.toThrow("forced destination failure");
		const afterRollback = await db.sql<
			{ failed_at: Date | null; locked_by: string | null; attempts: number }[]
		>`select failed_at, locked_by, attempts from pgconductor._private_executions where id = ${id}::uuid`;
		expect(afterRollback[0]?.failed_at).toBeNull();
		expect(afterRollback[0]?.locked_by).toBe(lockedBy);
		expect(afterRollback[0]?.attempts).toBe(1);
		await db.sql.unsafe(
			`drop trigger fail_dlq_insert on pgconductor._private_executions; drop function public.fail_dlq_insert();`,
		);
		await db.client.returnExecutions({
			orchestratorId: lockedBy,
			queueName: "default",
			results: [settlement],
		});
		const finalRows = await db.sql<{ source: string | null; source_failed: string }[]>`
			select dead_letter->>'sourceExecutionId' as source, (select failed_at is not null from pgconductor._private_executions where id = ${id}::uuid)::text as source_failed
			from pgconductor._private_executions where queue = 'dlq'
		`;
		expect(Array.from(finalRows)).toEqual([{ source: id, source_failed: "true" }]);
	}, 20000);
});
