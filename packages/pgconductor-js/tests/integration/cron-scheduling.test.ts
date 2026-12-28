import postgres from "postgres";
import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitFor } from "../../src/lib/wait-for";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { loseFirstResponse, waitForCondition } from "../test-utils";

describe("Cron Scheduling", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	test("cron schedule is created on worker startup", async () => {
		const db = await pool.child();

		const taskDefinition = defineTask({
			name: "daily-report",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		const reportTask = conductor.createTask(
			{ name: "daily-report" },
			[{ invocable: true }, { cron: "0 0 9 * * *", name: "daily-9am" }], // Every day at 9am
			async () => {},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [reportTask],
		});

		await orchestrator.start();
		await waitFor(200);

		// Check that cron schedule was created
		const schedules = await db.sql<Array<{ dedupe_key: string; run_at: Date }>>`
			SELECT dedupe_key, run_at
			FROM pgconductor._private_executions
			WHERE task_key = 'daily-report'
				AND dedupe_key LIKE 'scheduled::%'
		`;

		expect(schedules.length).toBe(1);
		expect(schedules[0]?.dedupe_key).toMatch(/^scheduled::daily-9am::\d+$/);

		// Verify run_at is in the future and at 9 AM UTC
		const runAt = new Date(schedules[0]!.run_at);
		expect(runAt.getTime()).toBeGreaterThan(Date.now());
		expect(runAt.getUTCHours()).toBe(9);
		expect(runAt.getUTCMinutes()).toBe(0);
		expect(runAt.getUTCSeconds()).toBe(0);

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("cron execution schedules next occurrence", async () => {
		const db = await pool.child();
		await db.clock.set(new Date("2024-01-01T12:00:00Z"));

		const taskDefinition = defineTask({
			name: "frequent-sync",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
			clock: db.clock,
		});

		const executions = vi.fn(() => {});

		const syncTask = conductor.createTask(
			{ name: "frequent-sync" },
			[{ invocable: true }, { cron: "*/3 * * * * *", name: "every-3sec" }], // Every 3 seconds
			async () => {
				executions();
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [syncTask],
			defaultWorker: {
				pollIntervalMs: 100,
				flushIntervalMs: 100,
			},
		});

		await orchestrator.start();
		await db.clock.advance("3s");

		await waitForCondition(() => executions.mock.calls.length >= 1, 7000);

		// A completed cron execution durably creates a distinct next occurrence.
		await waitForCondition(async () => {
			const schedules = await db.sql<Array<{ count: number }>>`
				SELECT count(*)::integer AS count
				FROM pgconductor._private_executions
				WHERE task_key = 'frequent-sync'
					AND dedupe_key LIKE 'scheduled::%'
			`;
			return (schedules[0]?.count ?? 0) >= 2;
		}, 7000);

		await db.clock.advance("3s");
		await waitForCondition(() => executions.mock.calls.length >= 2, 7000);

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("multiple cron triggers for same task", async () => {
		const db = await pool.child();

		const taskDefinition = defineTask({
			name: "multi-schedule",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		const executions = vi.fn(() => {});

		const multiTask = conductor.createTask(
			{ name: "multi-schedule" },
			[
				{ invocable: true },
				{ cron: "0 0 9 * * *", name: "daily-9am" }, // 9 AM daily
				{ cron: "0 0 17 * * *", name: "daily-5pm" }, // 5 PM daily
			],
			async () => {
				executions();
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [multiTask],
			defaultWorker: {
				pollIntervalMs: 100,
				flushIntervalMs: 100,
			},
		});

		// Check that both schedules are created
		await orchestrator.start();
		await waitFor(200);

		const schedules = await db.sql<Array<{ dedupe_key: string; run_at: Date }>>`
			SELECT dedupe_key, run_at
			FROM pgconductor._private_executions
			WHERE task_key = 'multi-schedule'
				AND dedupe_key LIKE 'scheduled::%'
			ORDER BY run_at
		`;

		expect(schedules.length).toBe(2);

		// Check both cron expressions are present (order may vary)
		const dedupeKeys = schedules.map((s) => s.dedupe_key);
		const has9am = dedupeKeys.some((key) => key.startsWith("scheduled::daily-9am::"));
		const has5pm = dedupeKeys.some((key) => key.startsWith("scheduled::daily-5pm::"));

		expect(has9am).toBe(true);
		expect(has5pm).toBe(true);

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("removing cron trigger cleans up stale schedules", async () => {
		const db = await pool.child();

		const taskDefinition = defineTask({
			name: "cleanup-test",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		// First worker with two cron schedules
		const task1 = conductor.createTask(
			{ name: "cleanup-test" },
			[
				{ invocable: true },
				{ cron: "0 0 9 * * *", name: "morning" }, // 9 AM
				{ cron: "0 0 17 * * *", name: "evening" }, // 5 PM
			],
			async () => {},
		);

		let orchestrator = Orchestrator.create({
			conductor,
			tasks: [task1],
		});

		await orchestrator.start();
		await waitFor(200);
		await orchestrator.stop();

		// Verify 2 schedules exist (only check new format with cron_expression)
		let schedules = await db.sql<Array<{ dedupe_key: string; cron_expression: string | null }>>`
			SELECT dedupe_key, cron_expression
			FROM pgconductor._private_executions
			WHERE task_key = 'cleanup-test'
		`;
		const withCronExpression = schedules.filter((s) => s.cron_expression !== null);
		expect(withCronExpression.length).toBe(2);

		// Second worker with only one cron schedule
		const task2 = conductor.createTask(
			{ name: "cleanup-test" },
			[{ invocable: true }, { cron: "0 0 9 * * *", name: "morning" }], // Only 9 AM
			async () => {},
		);

		orchestrator = Orchestrator.create({
			conductor,
			tasks: [task2],
		});

		await orchestrator.start();
		await waitFor(200);
		await orchestrator.stop();

		// Verify only 1 schedule remains (5 PM should be cleaned up)
		const remainingSchedules = await db.sql<Array<{ dedupe_key: string }>>`
			SELECT dedupe_key
			FROM pgconductor._private_executions
			WHERE task_key = 'cleanup-test'
				AND cron_expression IS NOT NULL
		`;
		expect(remainingSchedules.length).toBe(1);
		expect(remainingSchedules[0]?.dedupe_key).toMatch(/^scheduled::morning::\d+$/);

		await db.destroy();
	}, 30000);

	test("cron task with invocable trigger works", async () => {
		const db = await pool.child();

		const taskDefinition = defineTask({
			name: "hybrid-task",
			payload: z.object({ value: z.number() }),
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		const executions = vi.fn((payload: { value: number }) => payload.value);

		const hybridTask = conductor.createTask(
			{ name: "hybrid-task" },
			[
				{ invocable: true },
				{ cron: "0 0 12 * * *", name: "daily-noon" }, // Noon daily
			],
			async (event) => {
				if (event.name === "pgconductor.invoke") {
					executions(event.payload);
				}
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [hybridTask],
			defaultWorker: {
				pollIntervalMs: 100,
				flushIntervalMs: 100,
			},
		});

		await orchestrator.start();

		// Manual invocation should work
		await conductor.invoke({ name: "hybrid-task" }, { value: 42 });
		await waitFor(500);

		expect(executions).toHaveBeenCalledTimes(1);
		expect(executions).toHaveBeenCalledWith({ value: 42 });

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("task context can dynamically schedule cron executions", async () => {
		const db = await pool.child();

		const schedulerDefinition = defineTask({
			name: "dynamic-scheduler",
		});

		const dynamicTargetDefinition = defineTask({
			name: "dynamic-target",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([schedulerDefinition, dynamicTargetDefinition]),
			context: {},
		});

		const targetExecutions = vi.fn(() => {});

		const dynamicTask = conductor.createTask(
			{ name: "dynamic-target" },
			{ invocable: true },
			async () => {
				targetExecutions();
			},
		);

		const schedulerTask = conductor.createTask(
			{ name: "dynamic-scheduler" },
			{ invocable: true },
			async (_event, ctx) => {
				await ctx.schedule(
					{ name: "dynamic-target" },
					"reporting",
					{ cron: "*/2 * * * * *" },
					{ source: "dynamic" },
				);
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [dynamicTask, schedulerTask],
			defaultWorker: {
				pollIntervalMs: 100,
				flushIntervalMs: 100,
			},
		});

		await orchestrator.start();
		await conductor.invoke({ name: "dynamic-scheduler" }, {});
		await waitForCondition(() => targetExecutions.mock.calls.length >= 1, 20_000);

		let nextSchedule: { dedupe_key: string } | undefined;
		await waitForCondition(async () => {
			[nextSchedule] = await db.sql<Array<{ dedupe_key: string }>>`
				SELECT dedupe_key
				FROM pgconductor._private_executions
				WHERE task_key = 'dynamic-target'
					AND cron_expression IS NOT NULL
					AND run_at > pgconductor._private_current_time()
				ORDER BY run_at
				LIMIT 1
			`;
			return nextSchedule !== undefined;
		}, 20_000);

		expect(nextSchedule?.dedupe_key).toMatch(/^dynamic::reporting::\d+$/);

		await orchestrator.stop();
		await db.destroy();
	}, 40000);

	test("task context can unschedule dynamic cron executions", async () => {
		const db = await pool.child();
		await db.clock.set(new Date("2024-01-01T12:00:00Z"));

		const schedulerDefinition = defineTask({
			name: "dynamic-scheduler",
		});

		const unschedulerDefinition = defineTask({
			name: "dynamic-unscheduler",
		});

		const dynamicTargetDefinition = defineTask({
			name: "dynamic-target",
		});

		const markerDefinition = defineTask({
			name: "marker",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([
				schedulerDefinition,
				unschedulerDefinition,
				dynamicTargetDefinition,
				markerDefinition,
			]),
			context: {},
			clock: db.clock,
		});

		const targetExecutions = vi.fn(() => {});

		const dynamicTask = conductor.createTask(
			{ name: "dynamic-target" },
			{ invocable: true },
			async () => {
				targetExecutions();
			},
		);

		const schedulerTask = conductor.createTask(
			{ name: "dynamic-scheduler" },
			{ invocable: true },
			async (_event, ctx) => {
				await ctx.schedule({ name: "dynamic-target" }, "reporting", { cron: "*/2 * * * * *" }, {});
			},
		);

		let unscheduled = false;
		const unschedulerTask = conductor.createTask(
			{ name: "dynamic-unscheduler" },
			{ invocable: true },
			async (_event, ctx) => {
				await ctx.unschedule({ name: "dynamic-target" }, "reporting");
				unscheduled = true;
			},
		);

		let marked = false;
		const markerTask = conductor.createTask({ name: "marker" }, { invocable: true }, async () => {
			marked = true;
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [dynamicTask, schedulerTask, unschedulerTask, markerTask],
			defaultWorker: {
				pollIntervalMs: 100,
				flushIntervalMs: 100,
			},
		});

		await orchestrator.start();
		await conductor.invoke({ name: "dynamic-scheduler" }, {});
		await waitForCondition(async () => {
			const scheduled = await db.sql`
				select id from pgconductor._private_executions where task_key = 'dynamic-target'
			`;
			return scheduled.length > 0;
		});
		await db.clock.advance("2s");
		await waitForCondition(() => targetExecutions.mock.calls.length >= 1, 7000);
		await waitForCondition(async () => {
			const active = await db.sql<Array<{ count: number }>>`
				SELECT count(*)::integer AS count
				FROM pgconductor._private_executions
				WHERE task_key = 'dynamic-target'
					AND locked_at IS NOT NULL
					AND completed_at IS NULL
					AND failed_at IS NULL
			`;
			return (active[0]?.count ?? 0) === 0;
		});

		const runsBeforeUnschedule = targetExecutions.mock.calls.length;
		await conductor.invoke({ name: "dynamic-unscheduler" }, {});
		await waitForCondition(() => unscheduled);

		const futureSchedules = await db.sql<Array<{ id: string }>>`
			SELECT id
			FROM pgconductor._private_executions
			WHERE task_key = 'dynamic-target'
				AND cron_expression IS NOT NULL
				AND run_at > pgconductor._private_current_time()
		`;

		expect(futureSchedules.length).toBe(0);

		// Claims take the execution due first, so an occurrence left behind would be claimed no later
		// than the marker: it ran by now, or is still live
		await db.clock.advance("4s");
		await conductor.invoke({ name: "marker" }, {});
		await waitForCondition(() => marked);
		const live = await db.sql`
			select id from pgconductor._private_executions
			where task_key = 'dynamic-target' and completed_at is null and failed_at is null
		`;
		expect(live.length).toBe(0);
		expect(targetExecutions.mock.calls.length).toBe(runsBeforeUnschedule);

		await orchestrator.stop();
		await db.destroy();
	}, 40000);

	test("cron with second-level precision executes frequently", async () => {
		const db = await pool.child();
		await db.clock.set(new Date("2024-01-01T12:00:00Z"));

		const taskDefinition = defineTask({
			name: "frequent-task",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
			clock: db.clock,
		});

		const executions = vi.fn(() => {});

		const frequentTask = conductor.createTask(
			{ name: "frequent-task" },
			[{ invocable: true }, { cron: "*/2 * * * * *", name: "every-2sec" }], // Every 2 seconds
			async () => {
				executions();
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [frequentTask],
			defaultWorker: {
				pollIntervalMs: 50,
				flushIntervalMs: 50,
			},
		});

		await orchestrator.start();

		// Every 2 seconds bring one execution
		for (const count of [1, 2]) {
			await db.clock.advance("2s");
			await waitForCondition(() => executions.mock.calls.length >= count);
		}

		expect(executions.mock.calls.length).toBeGreaterThanOrEqual(2);

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("cron task with failure still reschedules next execution", async () => {
		const db = await pool.child();
		await db.clock.set(new Date("2024-01-01T12:00:00Z"));

		const taskDefinition = defineTask({
			name: "flaky-cron",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
			clock: db.clock,
		});

		let attemptCount = 0;
		let failedId = "";
		const executions = vi.fn((id: string) => {
			attemptCount++;
			// Fail first attempt, succeed on subsequent
			if (attemptCount === 1) {
				failedId = id;
				throw new Error("Task fails");
			}
		});

		const flakyTask = conductor.createTask(
			{ name: "flaky-cron", maxAttempts: 5 },
			[{ invocable: true }, { cron: "*/2 * * * * *", name: "every-2sec" }], // Every 2 seconds
			async (_event, ctx) => {
				executions(ctx.executionId);
			},
		);

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [flakyTask],
			defaultWorker: {
				pollIntervalMs: 50,
				flushIntervalMs: 50,
			},
		});

		await orchestrator.start();

		const failedOccurrence = async () => {
			const [execution] = await db.sql<{ released: boolean; completed: boolean }[]>`
				select locked_by is null as released, completed_at is not null as completed
				from pgconductor._private_executions
				where id = ${failedId}::uuid
			`;
			return execution;
		};

		// The first occurrence fails
		await db.clock.advance("2s");
		await waitForCondition(() => attemptCount >= 1);
		await waitForCondition(async () => (await failedOccurrence())?.released === true);

		// It succeeds once its backoff (15s) is over
		await db.clock.advance("16s");
		await waitForCondition(async () => (await failedOccurrence())?.completed === true);

		// Should have at least attempted twice (fail + success)
		expect(attemptCount).toBeGreaterThanOrEqual(2);

		// Verify next cron execution is scheduled without sampling at a claim boundary.
		let nextExecution: Array<{ run_at: Date; dedupe_key: string }> = [];
		await waitForCondition(async () => {
			nextExecution = await db.sql<Array<{ run_at: Date; dedupe_key: string }>>`
				SELECT run_at, dedupe_key
				FROM pgconductor._private_executions
				WHERE task_key = 'flaky-cron'
					AND dedupe_key LIKE 'scheduled::%'
					AND run_at > pgconductor._private_current_time()
				ORDER BY run_at
				LIMIT 1
			`;
			return nextExecution.length === 1;
		});

		expect(nextExecution[0]?.dedupe_key).toMatch(/^scheduled::.*::\d+$/);

		await orchestrator.stop();
		await db.destroy();
	}, 30000);

	test("dedupe prevents duplicate cron executions", async () => {
		const db = await pool.child();

		const taskDefinition = defineTask({
			name: "dedupe-cron",
		});

		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([taskDefinition]),
			context: {},
		});

		const executions = vi.fn(() => {});

		const cronTask = conductor.createTask(
			{ name: "dedupe-cron" },
			[{ invocable: true }, { cron: "0 0 14 * * *", name: "daily-2pm" }], // 2 PM daily
			async () => {
				executions();
			},
		);

		// Start two orchestrators with same cron
		const orchestrator1 = Orchestrator.create({
			conductor,
			tasks: [cronTask],
		});

		const orchestrator2 = Orchestrator.create({
			conductor,
			tasks: [cronTask],
		});

		await orchestrator1.start();
		await orchestrator2.start();

		await waitFor(500);

		// Check database - should only have one scheduled execution
		const schedules = await db.sql<Array<{ dedupe_key: string }>>`
			SELECT dedupe_key
			FROM pgconductor._private_executions
			WHERE task_key = 'dedupe-cron'
				AND dedupe_key LIKE 'scheduled::%'
		`;

		expect(schedules.length).toBe(1);

		await orchestrator1.stop();
		await orchestrator2.stop();

		// Wait a bit for connections to fully close
		await waitFor(100);

		await db.destroy();
	}, 30000);

	test("a retried next-occurrence scheduling leaves the running occurrence as it is", async () => {
		const db = await pool.child();
		const started: string[] = [];
		const nextStarted = new Deferred<void>();
		const release = new Deferred<void>();
		const conductor = Conductor.create({
			// the first scheduling commits, and its response is lost once the occurrence it started runs
			sql: loseFirstResponse(db.sql, "scheduled::every-second::", {
				beforeLoss: () => nextStarted.promise,
			}),
			tasks: TaskSchemas.fromSchema([defineTask({ name: "every-second" })]),
			context: {},
		});
		const task = conductor.createTask(
			{ name: "every-second" },
			[{ invocable: true }, { cron: "* * * * * *", name: "every-second" }],
			async (_e, ctx) => {
				started.push(ctx.executionId);
				nextStarted.resolve();
				await release.promise;
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { concurrency: 2, pollIntervalMs: 20, flushIntervalMs: 10 },
		});

		await conductor.ensureInstalled();
		await orchestrator.start();
		// the scheduling occurrence starts once its scheduling returned
		await waitForCondition(() => started.length === 2);
		const rows = await db.sql<{ id: string; failed: boolean; last_error: string | null }[]>`
			select id, failed_at is not null as failed, last_error
			from pgconductor._private_executions
			where id = any(${db.sql.array(started, 2951)}::uuid[]) or last_error is not null
		`;
		release.resolve();
		await orchestrator.stop();

		expect(rows.map(({ failed, last_error }) => ({ failed, last_error }))).toEqual([
			{ failed: false, last_error: null },
			{ failed: false, last_error: null },
		]);

		await db.destroy();
	});

	test("registration stores cron priority and removes overdue occurrences of dropped schedules", async () => {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();

		const overdue = new Date(Date.now() - 60_000);
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "overdue-cron", queue: "default" }],
			cronSchedules: [
				{
					task_key: "overdue-cron",
					queue: "default",
					run_at: overdue,
					dedupe_key: `scheduled::dropped::${Math.floor(overdue.getTime() / 1000)}`,
					cron_expression: "0 * * * * *",
					priority: 5,
				},
			],
			eventSubscriptions: [],
		});

		const scheduled = await db.sql<{ priority: number }[]>`
			select priority from pgconductor._private_executions where task_key = 'overdue-cron'
		`;
		expect(scheduled.map((execution) => execution.priority)).toEqual([5]);

		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "overdue-cron", queue: "default" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const remaining = await db.sql`
			select id from pgconductor._private_executions where task_key = 'overdue-cron'
		`;
		expect(remaining).toHaveLength(0);

		await db.destroy();
	});

	test("schedule and unschedule remove overdue occurrences", async () => {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();

		const spec = { task_key: "overdue-dynamic", queue: "default", cron_expression: "0 * * * * *" };
		const overdue = new Date(Date.now() - 60_000);
		const occurrences = () => db.sql<{ run_at: Date }[]>`
			select run_at from pgconductor._private_executions where task_key = 'overdue-dynamic'
		`;

		await db.client.scheduleCronExecution({
			spec: { ...spec, run_at: overdue },
			scheduleName: "reporting",
		});
		await db.client.unscheduleCronExecution({
			taskKey: spec.task_key,
			queue: spec.queue,
			scheduleName: "reporting",
		});
		expect(await occurrences()).toHaveLength(0);

		const next = new Date(Math.ceil(Date.now() / 1000) * 1000 + 60_000);
		await db.client.scheduleCronExecution({
			spec: { ...spec, run_at: overdue },
			scheduleName: "reporting",
		});
		await db.client.scheduleCronExecution({
			spec: { ...spec, run_at: next },
			scheduleName: "reporting",
		});
		expect((await occurrences()).map((execution) => execution.run_at)).toEqual([next]);

		await db.destroy();
	});

	describe("an occurrence that ran and is suspended", () => {
		// The occurrence ran (it stored its successor before its handler started), started a
		// child that ends with it, and sleeps
		async function suspend(db: TestDatabase, taskKey: string) {
			const [occurrence] = await db.sql<{ id: string }[]>`
				update pgconductor._private_executions
				set run_at = 'infinity'
				where task_key = ${taskKey}
				returning id
			`;
			if (!occurrence) throw new Error("no occurrence");
			await db.sql`
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				values (${occurrence.id}::uuid, 'default', 'pgconductor.next-occurrence', '{}'::jsonb)
			`;
			const [child] = await db.sql<{ id: string }[]>`
				insert into pgconductor._private_executions (
					task_key, queue, parent_execution_id, cancel_with_parent, run_at
				)
				values ('child', 'default', ${occurrence.id}::uuid, true, 'infinity')
				returning id
			`;
			if (!child) throw new Error("no child");
			const state = async (id: string) => {
				const [row] = await db.sql<{ steps: number; cancelled: boolean | null }[]>`
					select
						(select count(*)::int from pgconductor._private_steps where execution_id = ${id}::uuid) as steps,
						(select cancelled and failed_at is not null from pgconductor._private_executions where id = ${id}::uuid) as cancelled
				`;
				return row;
			};
			return { occurrence: () => state(occurrence.id), child: () => state(child.id) };
		}

		const spec = {
			task_key: "suspended-dynamic",
			queue: "default",
			cron_expression: "0 0 0 * * *",
		};

		test("is kept when its schedule is replaced, and cancelled when it is removed", async () => {
			const db = await pool.child();
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			await db.client.scheduleCronExecution({
				spec: { ...spec, run_at: new Date("2030-01-01T00:00:00Z") },
				scheduleName: "nightly",
			});
			const suspended = await suspend(db, spec.task_key);

			await db.client.scheduleCronExecution({
				spec: { ...spec, run_at: new Date("2030-01-02T00:00:00Z") },
				scheduleName: "nightly",
			});
			expect(await suspended.occurrence()).toEqual({ steps: 1, cancelled: false });

			await db.client.unscheduleCronExecution({
				taskKey: spec.task_key,
				queue: spec.queue,
				scheduleName: "nightly",
			});
			expect({
				occurrence: await suspended.occurrence(),
				child: await suspended.child(),
				pending: (
					await db.sql`
						select id from pgconductor._private_executions
						where task_key = ${spec.task_key} and failed_at is null
					`
				).length,
			}).toEqual({
				occurrence: { steps: 1, cancelled: true },
				child: { steps: 0, cancelled: true },
				pending: 0,
			});

			await db.destroy();
		});

		test("is cancelled when registration drops its schedule", async () => {
			const db = await pool.child();
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			const runAt = new Date("2030-01-01T00:00:00Z");
			const register = (cronSchedules: { run_at: Date; dedupe_key: string }[]) =>
				db.client.registerWorker({
					queueName: "default",
					taskSpecs: [{ key: "suspended-cron", queue: "default" }],
					cronSchedules: cronSchedules.map((schedule) => ({
						...schedule,
						task_key: "suspended-cron",
						queue: "default",
						cron_expression: "0 0 0 * * *",
					})),
					eventSubscriptions: [],
				});
			await register([
				{ run_at: runAt, dedupe_key: `scheduled::nightly::${runAt.getTime() / 1000}` },
			]);
			const suspended = await suspend(db, "suspended-cron");

			await register([]);
			expect({
				occurrence: await suspended.occurrence(),
				child: await suspended.child(),
			}).toEqual({
				occurrence: { steps: 1, cancelled: true },
				child: { steps: 0, cancelled: true },
			});

			await db.destroy();
		});
	});

	test("scheduling the occurrence that is running keeps it", async () => {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();

		const schedule = {
			spec: {
				task_key: "running-dynamic",
				queue: "default",
				run_at: new Date("2030-01-01T00:00:00Z"),
				cron_expression: "0 0 0 * * *",
			},
			scheduleName: "nightly",
		};
		await db.client.scheduleCronExecution(schedule);
		await db.sql`
			update pgconductor._private_executions
			set locked_at = now(), locked_by = gen_random_uuid(), claim_token = gen_random_uuid()
		`;
		await db.client.scheduleCronExecution(schedule);

		const occurrences = await db.sql`
			select failed_at, last_error, locked_at is not null as running
			from pgconductor._private_executions
		`;
		expect(occurrences).toEqual([{ failed_at: null, last_error: null, running: true }]);

		await db.destroy();
	});

	describe("a schedule with a long history", () => {
		const slot = Date.parse("2030-01-01T00:00:00Z") / 1000;

		async function ended(db: TestDatabase, dedupeKeys: string[], taskKey = "history") {
			await db.sql`
				insert into pgconductor._private_executions (
					task_key, queue, dedupe_key, cron_expression, run_at, completed_at
				)
				select ${taskKey}, 'default', key, '* * * * *', now(), now()
				from unnest(${dedupeKeys}::text[]) key
			`;
		}
		const schedule = (db: TestDatabase, scheduleName: string, at = slot) =>
			db.client.scheduleCronExecution({
				spec: {
					task_key: "history",
					queue: "default",
					run_at: new Date(at * 1000),
					cron_expression: "* * * * *",
				},
				scheduleName,
			});

		// Table blocks are counted in the statement's transaction, so no other statement adds to them
		test("schedule statements read neither ended occurrences nor the task's backlog", async () => {
			const db = await pool.child();
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			const past = Array.from({ length: 10_000 }, (_, i) => slot - 60 * (i + 1));
			await ended(
				db,
				past.map((at) => `dynamic::nightly::${at}`),
			);
			await ended(
				db,
				past.map((at) => `scheduled::tick::${at}`),
			);
			await db.sql`
				insert into pgconductor._private_executions (task_key, queue, run_at)
				select 'history', 'default', now() + interval '1 day' from generate_series(1, 10000)
			`;
			await db.sql`analyze pgconductor._private_executions`;

			const blocksRead = async (run: () => Promise<unknown>) => {
				const fetched = async () => {
					const [row] = await db.sql<{ blocks: number; size: number }[]>`
						select
							pg_stat_get_xact_blocks_fetched(p.oid)::int as blocks,
							(pg_relation_size(p.oid) / current_setting('block_size')::int)::int as size
						from (
							select tableoid as oid from pgconductor._private_executions
							where queue = 'default' limit 1
						) p
					`;
					if (!row) throw new Error("expected the partition of the default queue");
					return row;
				};
				await db.sql`begin`;
				const before = await fetched();
				await run();
				const after = await fetched();
				await db.sql`rollback`;
				expect(before.size).toBeGreaterThan(200);
				return after.blocks - before.blocks;
			};

			expect(await blocksRead(() => schedule(db, "nightly"))).toBeLessThan(40);
			expect(
				await blocksRead(() =>
					db.client.unscheduleCronExecution({
						taskKey: "history",
						queue: "default",
						scheduleName: "nightly",
					}),
				),
			).toBeLessThan(40);
			expect(
				await blocksRead(() =>
					db.client.registerWorker({
						queueName: "default",
						taskSpecs: [{ key: "history", queue: "default" }],
						cronSchedules: [
							{
								task_key: "history",
								queue: "default",
								run_at: new Date(slot * 1000),
								dedupe_key: `scheduled::tick::${slot}`,
								cron_expression: "* * * * *",
							},
						],
						eventSubscriptions: [],
					}),
				),
			).toBeLessThan(40);

			await db.destroy();
		});

		test("only its own ended occurrences at the slot or later take the slot", async () => {
			const db = await pool.child();
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			await ended(db, [
				`dynamic::ended-before::${slot - 1}`,
				`dynamic::ended-at::${slot}`,
				`dynamic::ended-after::${slot + 86_400}`,
				`dynamic::other-2::${slot + 60}`,
				`dynamic::othe::${slot + 60}`,
			]);
			await ended(db, [`dynamic::other-task::${slot + 60}`], "another-task");

			const placed: Record<string, boolean> = {};
			for (const name of ["ended-before", "ended-at", "ended-after", "other", "other-task"]) {
				placed[name] = await schedule(db, name);
			}
			expect(placed).toEqual({
				"ended-before": true,
				"ended-at": false,
				"ended-after": false,
				other: true,
				"other-task": true,
			});

			await db.destroy();
		});
	});

	test("worker registration keeps dynamic schedules", async () => {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();

		await db.client.scheduleCronExecution({
			spec: {
				task_key: "user-report",
				queue: "default",
				run_at: new Date(Date.now() + 60_000),
				cron_expression: "0 * * * * *",
			},
			scheduleName: "user-1",
		});

		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "user-report", queue: "default" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});

		const schedules = await db.sql<{ dedupe_key: string }[]>`
			select dedupe_key from pgconductor._private_executions where task_key = 'user-report'
		`;
		expect(schedules).toHaveLength(1);

		await db.destroy();
	});

	test("worker registration matches stale schedules by task and name", async () => {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();

		const runAt = new Date(Date.now() + 60_000);
		const schedule = (taskKey: string) => ({
			task_key: taskKey,
			queue: "default",
			run_at: runAt,
			dedupe_key: `scheduled::daily::${Math.floor(runAt.getTime() / 1000)}`,
			cron_expression: "0 * * * * *",
		});
		const taskSpecs = [
			{ key: "task-a", queue: "default" },
			{ key: "task-b", queue: "default" },
		];

		await db.client.registerWorker({
			queueName: "default",
			taskSpecs,
			cronSchedules: [schedule("task-a"), schedule("task-b")],
			eventSubscriptions: [],
		});
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs,
			cronSchedules: [schedule("task-b")],
			eventSubscriptions: [],
		});

		const schedules = await db.sql<{ task_key: string }[]>`
			select task_key from pgconductor._private_executions where cron_expression is not null
		`;
		expect(schedules.map((execution) => execution.task_key)).toEqual(["task-b"]);

		await db.destroy();
	});

	test("changing a cron expression replaces the pending schedule", async () => {
		const db = await pool.child();
		const taskDefinition = defineTask({ name: "report" });

		for (const cron of ["0 0 9 * * *", "0 0 10 * * *"]) {
			const conductor = Conductor.create({
				sql: db.sql,
				tasks: TaskSchemas.fromSchema([taskDefinition]),
				context: {},
			});
			const orchestrator = Orchestrator.create({
				conductor,
				tasks: [conductor.createTask({ name: "report" }, { cron, name: "daily" }, async () => {})],
			});
			await orchestrator.start();
			await orchestrator.stop();
		}

		const schedules = await db.sql<{ cron_expression: string }[]>`
			select cron_expression from pgconductor._private_executions where task_key = 'report'
		`;
		expect(schedules.map((execution) => execution.cron_expression)).toEqual(["0 0 10 * * *"]);

		await db.destroy();
	}, 30000);
	test("every occurrence of a dynamic schedule gets its payload and priority", async () => {
		const db = await pool.child();
		await db.clock.set(new Date("2024-01-01T12:00:30Z"));
		const conductor = Conductor.create({
			sql: db.sql,
			clock: db.clock,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "report", payload: z.object({ userId: z.string() }) }),
			]),
			context: {},
		});
		await conductor.ensureInstalled();
		const events: unknown[] = [];
		const report = conductor.createTask({ name: "report" }, { invocable: true }, async (event) => {
			events.push(event);
		});
		const drain = () => Orchestrator.create({ conductor, tasks: [report] }).drain();

		await conductor.db.scheduleCronExecution({
			spec: {
				task_key: "report",
				queue: "default",
				payload: { userId: "u1" },
				run_at: new Date("2024-01-01T12:01:00Z"),
				cron_expression: "* * * * *",
				priority: 3,
			},
			scheduleName: "user-u1",
		});
		await db.clock.set(new Date("2024-01-01T12:01:00Z"));
		await drain();
		await db.clock.set(new Date("2024-01-01T12:02:00Z"));
		await drain();

		const event = { name: "pgconductor.invoke", payload: { userId: "u1" } };
		expect(events).toEqual([event, event]);
		const pending = await db.sql`
			select payload, priority from pgconductor._private_executions
			where task_key = 'report' and is_available
		`;
		expect(pending).toEqual([{ payload: { userId: "u1" }, priority: 3 }]);

		await db.destroy();
	}, 30000);

	describe("replacing a schedule while an occurrence schedules its successor", () => {
		const runAt = new Date("2030-01-01T00:00:00Z");
		const replacedAt = new Date("2030-01-01T00:05:00Z");

		async function claimOccurrence(db: TestDatabase) {
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			await db.client.scheduleCronExecution({
				spec: { task_key: "tick", queue: "default", run_at: runAt, cron_expression: "* * * * *" },
				scheduleName: "every-minute",
			});
			await db.sql`
				update pgconductor._private_executions
				set locked_at = now(), locked_by = gen_random_uuid(), claim_token = gen_random_uuid()
			`;
		}

		function scheduleSuccessor(sql: postgres.Sql) {
			const next = new Date(runAt.getTime() + 60_000);
			return sql`
				select pgconductor._private_schedule_next_occurrence(
					e.id, e.queue, e.locked_by, e.claim_token, ${next.toISOString()}::timestamptz,
					${`dynamic::every-minute::${next.getTime() / 1000}`}
				)
				from pgconductor._private_executions e
				where e.locked_by is not null
			`;
		}

		function replaceSchedule(db: TestDatabase) {
			return db.client.scheduleCronExecution({
				spec: {
					task_key: "tick",
					queue: "default",
					run_at: replacedAt,
					cron_expression: "*/5 * * * *",
				},
				scheduleName: "every-minute",
			});
		}

		async function pendingOccurrences(db: TestDatabase) {
			const rows = await db.sql<{ run_at: Date }[]>`
				select run_at from pgconductor._private_executions where task_key = 'tick' and is_available
			`;
			return rows.map((row) => row.run_at);
		}

		test("a successor scheduled after the replacement is not inserted", async () => {
			const db = await pool.child();
			await claimOccurrence(db);

			await replaceSchedule(db);
			await scheduleSuccessor(db.sql);

			expect(await pendingOccurrences(db)).toEqual([replacedAt]);
			await db.destroy();
		});

		test("a replacement concurrent with the successor removes it", async () => {
			const db = await pool.child();
			await claimOccurrence(db);
			const successorSql = postgres(db.url, { max: 1 });
			const observer = postgres(db.url, { max: 1 });
			const inserted = new Deferred<void>();
			const commit = new Deferred<void>();

			try {
				const successor = successorSql.begin(async (sql) => {
					await scheduleSuccessor(sql);
					inserted.resolve();
					await commit.promise;
				});
				await inserted.promise;
				let replaced = false;
				const replacing = replaceSchedule(db).finally(() => {
					replaced = true;
				});
				// The replacement either finished without seeing the uncommitted successor or waits for it
				await waitForCondition(async () => {
					const rows = await observer`
						select 1 from pg_stat_activity
						where datname = current_database() and wait_event_type = 'Lock'
					`;
					return replaced || rows.length === 1;
				});
				commit.resolve();
				await successor;
				await replacing;
			} finally {
				commit.resolve();
				await successorSql.end();
				await observer.end();
			}

			expect(await pendingOccurrences(db)).toEqual([replacedAt]);
			await db.destroy();
		});
	});

	describe("removing a schedule while an occurrence is about to schedule its successor", () => {
		// Blocks the worker right before it inserts the next occurrence of a schedule
		function pauseSuccessor(conductor: Conductor<any, any, any, any, any, any, any>) {
			const paused = new Deferred<void>();
			const resume = new Deferred<void>();
			const scheduleNext = conductor.db.scheduleNextCronExecution.bind(conductor.db);
			conductor.db.scheduleNextCronExecution = async (args, opts) => {
				paused.resolve();
				await resume.promise;
				return scheduleNext(args, opts);
			};
			return { paused: paused.promise, resume: () => resume.resolve() };
		}

		async function liveOccurrences(db: TestDatabase) {
			const rows = await db.sql<{ run_at: Date }[]>`
				select run_at from pgconductor._private_executions
				where task_key = 'tick' and completed_at is null and failed_at is null and not cancelled
			`;
			return rows.map((row) => row.run_at);
		}

		test("unschedule leaves no live occurrence", async () => {
			const db = await pool.child();
			await db.clock.set(new Date("2024-01-01T12:00:30Z"));
			const conductor = Conductor.create({
				sql: db.sql,
				clock: db.clock,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "tick", payload: z.object({}) })]),
				context: {},
			});
			await conductor.ensureInstalled();
			const tick = conductor.createTask({ name: "tick" }, { invocable: true }, async () => {});
			const orchestrator = () =>
				Orchestrator.create({
					conductor,
					tasks: [tick],
					defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
				});

			await orchestrator().drain();
			await conductor.db.scheduleCronExecution({
				spec: {
					task_key: "tick",
					queue: "default",
					payload: {},
					run_at: new Date("2024-01-01T12:01:00Z"),
					cron_expression: "* * * * *",
				},
				scheduleName: "every-minute",
			});

			const successor = pauseSuccessor(conductor);
			await db.clock.set(new Date("2024-01-01T12:01:00Z"));
			const running = orchestrator();
			await running.start();
			try {
				await successor.paused;
				await db.client.unscheduleCronExecution({
					taskKey: "tick",
					queue: "default",
					scheduleName: "every-minute",
				});
				successor.resume();

				await waitForCondition(async () => {
					const rows = await db.sql`
						select 1 from pgconductor._private_executions
						where task_key = 'tick' and run_at = '2024-01-01T12:01:00Z'
							and completed_at is null and failed_at is null
					`;
					return rows.length === 0;
				});
			} finally {
				successor.resume();
				await running.stop();
			}

			expect(await liveOccurrences(db)).toEqual([]);
			await db.destroy();
		}, 30000);

		test("registration without the schedule leaves no live occurrence", async () => {
			const db = await pool.child();
			await db.clock.set(new Date("2024-01-01T12:00:30Z"));
			const conductor = Conductor.create({
				sql: db.sql,
				clock: db.clock,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "tick", payload: z.object({}) })]),
				context: {},
			});
			await conductor.ensureInstalled();
			const scheduled = conductor.createTask(
				{ name: "tick" },
				[{ invocable: true }, { cron: "* * * * *", name: "every-minute" }],
				async () => {},
			);
			const unscheduled = conductor.createTask(
				{ name: "tick" },
				{ invocable: true },
				async () => {},
			);

			await Orchestrator.create({ conductor, tasks: [scheduled] }).drain();

			const successor = pauseSuccessor(conductor);
			await db.clock.set(new Date("2024-01-01T12:01:00Z"));
			const running = Orchestrator.create({
				conductor,
				tasks: [scheduled],
				defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
			});
			await running.start();
			try {
				await successor.paused;
				await Orchestrator.create({ conductor, tasks: [unscheduled] }).drain();
				successor.resume();

				await waitForCondition(async () => {
					const rows = await db.sql`
						select 1 from pgconductor._private_executions
						where task_key = 'tick' and run_at = '2024-01-01T12:01:00Z'
							and completed_at is null and failed_at is null
					`;
					return rows.length === 0;
				});
			} finally {
				successor.resume();
				await running.stop();
			}

			expect(await liveOccurrences(db)).toEqual([]);
			await db.destroy();
		}, 30000);
	});

	describe("the slot a removal or replacement computed is taken meanwhile", () => {
		const slot = new Date("2024-01-01T12:01:00Z");
		const nextSlot = new Date("2024-01-01T12:02:00Z");
		const seconds = (date: Date) => date.getTime() / 1000;

		// The occurrence of `slot` is running and stored its successor at `nextSlot`
		async function runningWithSuccessor(
			db: TestDatabase,
			prefix: string,
			payload: { version?: number },
		) {
			const [running] = await db.sql<{ id: string }[]>`
				insert into pgconductor._private_executions (
					task_key, queue, payload, dedupe_key, cron_expression, run_at, locked_by, locked_at,
					claim_token, attempts
				)
				values (
					'report', 'default', ${db.sql.json(payload)},
					${`${prefix}::${seconds(slot)}`}, '* * * * *', ${slot.toISOString()}::timestamptz,
					gen_random_uuid(), now(), gen_random_uuid(), 1
				)
				returning id
			`;
			if (!running) throw new Error("no occurrence");
			await db.sql`
				insert into pgconductor._private_steps (execution_id, queue, key, result)
				values (${running.id}::uuid, 'default', 'pgconductor.next-occurrence', '{}'::jsonb)
			`;
			await db.sql`
				insert into pgconductor._private_executions (
					task_key, queue, payload, dedupe_key, cron_expression, run_at
				)
				values (
					'report', 'default', ${db.sql.json(payload)},
					${`${prefix}::${seconds(nextSlot)}`}, '* * * * *', ${nextSlot.toISOString()}::timestamptz
				)
			`;
			return running.id;
		}

		async function occurrences(db: TestDatabase) {
			return db.sql<
				{ run_at: Date; available: boolean; cancelled: boolean; cron: string; payload: unknown }[]
			>`
				select run_at, is_available as available, cancelled, cron_expression as cron, payload
				from pgconductor._private_executions
				where task_key = 'report' and failed_at is null and completed_at is null
				order by run_at
			`;
		}

		test("ctx.schedule() moves on to the next slot", async () => {
			const db = await pool.child();
			await db.clock.set(new Date("2024-01-01T12:00:30Z"));
			const conductor = Conductor.create({
				sql: db.sql,
				clock: db.clock,
				tasks: TaskSchemas.fromSchema([
					defineTask({ name: "report", payload: z.object({ version: z.number() }) }),
					defineTask({ name: "planner" }),
				]),
				context: {},
			});
			await conductor.ensureInstalled();
			await runningWithSuccessor(db, "dynamic::nightly", { version: 1 });
			const report = conductor.createTask({ name: "report" }, { invocable: true }, async () => {});
			const planner = conductor.createTask(
				{ name: "planner" },
				{ invocable: true },
				async (_event, ctx) => {
					// computes `slot`, whose occurrence is already running
					await ctx.schedule({ name: "report" }, "nightly", { cron: "* * * * *" }, { version: 2 });
				},
			);
			await conductor.invoke({ name: "planner" }, {});
			await Orchestrator.create({ conductor, tasks: [report, planner] }).drain();

			// the replacement takes the next slot instead of deleting it and placing nothing
			expect(await occurrences(db)).toEqual([
				{
					run_at: slot,
					available: false,
					cancelled: false,
					cron: "* * * * *",
					payload: { version: 1 },
				},
				{
					run_at: nextSlot,
					available: true,
					cancelled: false,
					cron: "* * * * *",
					payload: { version: 2 },
				},
			]);
			await db.destroy();
		}, 30000);

		test("registration moves a changed static schedule on to the next slot", async () => {
			const db = await pool.child();
			await db.clock.set(new Date("2024-01-01T12:00:30Z"));
			const conductor = Conductor.create({
				sql: db.sql,
				clock: db.clock,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "report" })]),
				context: {},
			});
			await conductor.ensureInstalled();
			await runningWithSuccessor(db, "scheduled::every-minute", {});
			// a new cron with the same times: registration computes `slot`
			const report = conductor.createTask(
				{ name: "report" },
				[{ invocable: true }, { cron: "*/1 * * * *", name: "every-minute" }],
				async () => {},
			);
			await Orchestrator.create({ conductor, tasks: [report] }).drain();

			// the running occurrence of the old cron is cancelled and the new cron owns the next slot,
			// instead of the running one moving to the new cron and its successor being deleted
			expect(await occurrences(db)).toEqual([
				{ run_at: slot, available: false, cancelled: true, cron: "* * * * *", payload: {} },
				{ run_at: nextSlot, available: true, cancelled: false, cron: "*/1 * * * *", payload: {} },
			]);
			await db.destroy();
		}, 30000);

		test("unschedule fails an occurrence released while it runs", async () => {
			const db = await pool.child();
			await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
			const [occurrence] = await db.sql<{ id: string }[]>`
				insert into pgconductor._private_executions (
					task_key, queue, dedupe_key, cron_expression, run_at, locked_by, locked_at, attempts
				)
				values (
					'report', 'default', 'dynamic::nightly::1000', '* * * * *', now(), gen_random_uuid(),
					now(), 1
				)
				returning id
			`;
			if (!occurrence) throw new Error("no occurrence");
			const releaseSql = postgres(db.url, { max: 1 });
			const observer = postgres(db.url, { max: 1 });
			try {
				let unscheduling: Promise<void> | undefined;
				// stale recovery: holds the claimed row, releases it once unschedule waits for it
				await releaseSql.begin(async (sql) => {
					await sql`
						select 1 from pgconductor._private_executions where id = ${occurrence.id}::uuid for update
					`;
					unscheduling = db.client.unscheduleCronExecution({
						taskKey: "report",
						queue: "default",
						scheduleName: "nightly",
					});
					await waitForCondition(async () => {
						const rows = await observer`
							select 1 from pg_stat_activity
							where datname = current_database() and cardinality(pg_blocking_pids(pid)) > 0
						`;
						return rows.length > 0;
					});
					await sql`
						update pgconductor._private_executions set locked_by = null, locked_at = null
						where id = ${occurrence.id}::uuid
					`;
				});
				if (!unscheduling) throw new Error("unschedule did not start");
				await unscheduling;
			} finally {
				await releaseSql.end();
				await observer.end();
			}

			// neither left available nor uncancelled: its next claim would start a successor
			const [row] = await db.sql<{ failed: boolean; last_error: string | null }[]>`
				select failed_at is not null as failed, last_error
				from pgconductor._private_executions where id = ${occurrence.id}::uuid
			`;
			expect(row).toEqual({ failed: true, last_error: "Schedule removed" });
			await db.destroy();
		}, 30000);
	});
});
