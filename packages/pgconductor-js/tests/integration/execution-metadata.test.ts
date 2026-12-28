import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { defineEvent } from "../../src/event-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const metadataSchema = z.object({ tenant: z.string(), replyTo: z.string().optional() });

describe("execution metadata (Postgres integration)", () => {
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

	async function child() {
		const db = await pool.child();
		databases.push(db);
		return db;
	}

	test("invoked executions see their metadata, and none when not set", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "record" })]),
			metadata: metadataSchema,
			context: {},
		});
		const seen: unknown[] = [];
		const task = conductor.createTask({ name: "record" }, { invocable: true }, async (_e, ctx) => {
			seen.push(ctx.metadata);
		});
		const orchestrator = Orchestrator.create({ conductor, tasks: [task] });

		await conductor.ensureInstalled();
		await conductor.invoke({ name: "record" }, {}, { metadata: { tenant: "acme" } });
		await conductor.invoke({ name: "record" }, [
			{ payload: {}, metadata: { tenant: "globex" } },
			{ payload: {} },
		]);
		await orchestrator.drain();

		expect(seen).toHaveLength(3);
		expect(seen).toContainEqual({ tenant: "acme" });
		expect(seen).toContainEqual({ tenant: "globex" });
		expect(seen).toContainEqual(undefined);
	});

	test("children inherit metadata, and an override applies to that child only", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "parent" }),
				defineTask({ name: "child", payload: z.object({ label: z.string() }) }),
			]),
			metadata: metadataSchema,
			context: {},
		});
		const seen: Record<string, unknown> = {};
		const childTask = conductor.createTask(
			{ name: "child" },
			{ invocable: true },
			async (event, ctx) => {
				seen[event.payload.label] = ctx.metadata;
			},
		);
		const parentTask = conductor.createTask(
			{ name: "parent" },
			{ invocable: true },
			async (_e, ctx) => {
				await ctx.invokeAndWait("inherited", { name: "child" }, { label: "inherited" });
				await ctx.invokeAndWait(
					"overridden",
					{ name: "child" },
					{ label: "overridden" },
					{ metadata: (metadata) => ({ tenant: metadata?.tenant || "", replyTo: "thread-2" }) },
				);
				await ctx.invokeAndWait("after", { name: "child" }, { label: "after" });
				seen.parent = ctx.metadata;
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [parentTask, childTask],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});

		await orchestrator.start();
		await conductor.invoke(
			{ name: "parent" },
			{},
			{ metadata: { tenant: "acme", replyTo: "thread-1" } },
		);
		await waitForCondition(() => "parent" in seen);
		await orchestrator.stop();

		expect(seen).toEqual({
			inherited: { tenant: "acme", replyTo: "thread-1" },
			overridden: { tenant: "acme", replyTo: "thread-2" },
			after: { tenant: "acme", replyTo: "thread-1" },
			parent: { tenant: "acme", replyTo: "thread-1" },
		});
	});

	test("event-triggered executions inherit metadata from conductor.emit and ctx.emit", async () => {
		const db = await child();
		const orderPlaced = defineEvent({
			name: "order.placed",
			payload: z.object({ source: z.string() }),
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "emitter" })]),
			events: [orderPlaced],
			metadata: metadataSchema,
			context: {},
		});
		const seen: Record<string, unknown> = {};
		const listener = conductor.createTask(
			{ name: "listener" },
			{ event: "order.placed" },
			async (event, ctx) => {
				seen[event.payload.source] = ctx.metadata;
			},
		);
		const emitter = conductor.createTask(
			{ name: "emitter" },
			{ invocable: true },
			async (_e, ctx) => {
				await ctx.emit("order.placed", { source: "ctx" });
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [listener, emitter],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});

		await orchestrator.start();
		await conductor.emit("order.placed", { source: "conductor" }, { metadata: { tenant: "acme" } });
		await conductor.invoke({ name: "emitter" }, {}, { metadata: { tenant: "globex" } });
		await waitForCondition(() => Object.keys(seen).length === 2);
		await orchestrator.stop();

		expect(seen).toEqual({ conductor: { tenant: "acme" }, ctx: { tenant: "globex" } });
	});

	test("ctx.signalWithStart and ctx.emit inherit metadata or take an override", async () => {
		const db = await child();
		const orderPlaced = defineEvent({
			name: "order.placed",
			payload: z.object({ source: z.string() }),
		});
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "starter" }),
				defineTask({ name: "session", payload: z.object({ label: z.string() }) }),
			]),
			events: [orderPlaced],
			metadata: metadataSchema,
			context: {},
		});
		const seen: Record<string, unknown> = {};
		const errors: string[] = [];
		const ids: string[] = [];
		const session = conductor.createTask(
			{ name: "session" },
			{ invocable: true },
			async (event, ctx) => {
				seen[event.payload.label] = ctx.metadata;
				if (event.payload.label === "inherited") {
					await ctx.waitForAny("idle", { more: { signal: "more" } });
				}
			},
		);
		const listener = conductor.createTask(
			{ name: "listener" },
			{ event: "order.placed" },
			async (event, ctx) => {
				seen[`event-${event.payload.source}`] = ctx.metadata;
			},
		);
		const starter = conductor.createTask(
			{ name: "starter" },
			{ invocable: true },
			async (_e, ctx) => {
				const start = (stepKey: string, key: string, options: object = {}) =>
					ctx.signalWithStart(stepKey, {
						task: "session",
						key,
						signal: { name: "more", id: stepKey },
						input: { label: stepKey },
						...options,
					});
				ids.push((await start("inherited", "a")).id);
				await start("overridden", "b", { metadata: { tenant: "acme", replyTo: "thread-2" } });
				await start("function", "c", {
					metadata: (metadata: { tenant: string } | undefined) => ({
						tenant: metadata?.tenant || "",
						replyTo: "thread-3",
					}),
				});
				// signals the running execution, which keeps its metadata
				ids.push((await start("existing", "a", { metadata: { tenant: "other" } })).id);
				await ctx.emit("order.placed", { source: "inherited" });
				await ctx.emit(
					"order.placed",
					{ source: "function" },
					{ metadata: (metadata) => ({ tenant: metadata?.tenant || "", replyTo: "thread-4" }) },
				);
				await start("invalid", "d", { metadata: { tenant: 1 } }).catch((err: Error) =>
					errors.push(err.message),
				);
				await ctx
					.emit("order.placed", { source: "invalid" }, { metadata: { tenant: 1 } as never })
					.catch((err: Error) => errors.push(err.message));
				seen.starter = ctx.metadata;
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [starter, session, listener],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});

		await orchestrator.start();
		await conductor.invoke(
			{ name: "starter" },
			{},
			{ metadata: { tenant: "acme", replyTo: "thread-1" } },
		);
		await waitForCondition(() => Object.keys(seen).length === 6);
		await waitForCondition(async () => {
			const [row] = await db.sql`
				select 1 from pgconductor._private_executions
				where key = 'a' and completed_at is not null
			`;
			return row !== undefined;
		});
		await orchestrator.stop();

		const inherited = { tenant: "acme", replyTo: "thread-1" };
		expect(seen).toEqual({
			starter: inherited,
			inherited,
			overridden: { tenant: "acme", replyTo: "thread-2" },
			function: { tenant: "acme", replyTo: "thread-3" },
			"event-inherited": inherited,
			"event-function": { tenant: "acme", replyTo: "thread-4" },
		});
		expect(ids[1]).toBe(ids[0]);
		expect(errors).toHaveLength(2);
		for (const error of errors) expect(error).toContain("Invalid metadata: tenant:");
		const sessions = await db.sql<{ key: string; metadata: unknown }[]>`
			select key, metadata from pgconductor._private_executions
			where task_key = 'session' order by key
		`;
		expect(sessions.map((row) => row.key)).toEqual(["a", "b", "c"]);
		expect(sessions[0]?.metadata).toEqual(inherited);
	});

	test("retries, resumes and dead-letter deliveries keep metadata", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "flaky" }),
				defineTask({ name: "failures", queue: "dlq" }),
			]),
			metadata: metadataSchema,
			context: {},
		});
		const seen: unknown[] = [];
		const failures = conductor.createTask(
			{ name: "failures", queue: "dlq" },
			{ invocable: true },
			async (_e, ctx) => {
				seen.push({ deadLetter: ctx.metadata });
			},
		);
		const flaky = conductor.createTask(
			{ name: "flaky", maxAttempts: 2, deadLetter: { queue: "dlq", task: failures } },
			{ invocable: true },
			async (_e, ctx) => {
				await ctx.sleep("pause", 0);
				seen.push(ctx.metadata);
				throw new Error("boom");
			},
		);
		const config = { pollIntervalMs: 10, flushIntervalMs: 10 };
		const orchestrator = Orchestrator.create({
			conductor,
			workers: [
				conductor.createWorker({ queue: "default", tasks: [flaky], config }),
				conductor.createWorker({ queue: "dlq", tasks: [failures], config }),
			],
		});

		await db.client.setFakeTime({ date: new Date("2024-01-01T12:00:00Z") });
		await orchestrator.start();
		await conductor.invoke({ name: "flaky" }, {}, { metadata: { tenant: "acme" } });
		let retryAt: Date | undefined;
		await waitForCondition(async () => {
			const [row] = await db.sql<{ run_at: Date }[]>`
				select run_at from pgconductor._private_executions
				where task_key = 'flaky' and last_error is not null and locked_by is null
			`;
			retryAt = row?.run_at;
			return retryAt !== undefined;
		});
		await db.client.setFakeTime({ date: new Date((retryAt?.getTime() || 0) + 1) });
		await waitForCondition(() => seen.length === 3);
		await orchestrator.stop();
		await db.client.clearFakeTime();

		expect(seen).toEqual([
			{ tenant: "acme" },
			{ tenant: "acme" },
			{ deadLetter: { tenant: "acme" } },
		]);
	});

	test("every occurrence of a ctx.schedule schedule gets its metadata", async () => {
		const db = await child();
		await db.clock.set(new Date("2024-01-01T12:00:30Z"));
		const conductor = Conductor.create({
			pool: db.pool,
			clock: db.clock,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "scheduler", payload: z.object({ replace: z.boolean().optional() }) }),
				defineTask({ name: "report", payload: z.object({ label: z.string() }) }),
			]),
			metadata: metadataSchema,
			context: {},
		});
		await conductor.ensureInstalled();
		const seen: Record<string, unknown[]> = {};
		const errors: string[] = [];
		const report = conductor.createTask(
			{ name: "report" },
			{ invocable: true },
			async (event, ctx) => {
				(seen[event.payload.label] ||= []).push(ctx.metadata);
			},
		);
		const scheduler = conductor.createTask(
			{ name: "scheduler" },
			{ invocable: true },
			async (event, ctx) => {
				const schedule = (label: string, options: object = {}) =>
					ctx.schedule({ name: "report" }, label, { cron: "* * * * *", ...options }, { label });
				if (event.payload.replace) {
					await schedule("overridden", { metadata: { tenant: "initech" } });
					return;
				}
				await schedule("inherited");
				await schedule("overridden", { metadata: { tenant: "globex" } });
				await schedule("function", {
					metadata: (metadata: { tenant: string } | undefined) => ({
						tenant: metadata?.tenant || "",
						replyTo: "thread-2",
					}),
				});
				await schedule("invalid", { metadata: { tenant: 1 } }).catch((err: Error) =>
					errors.push(err.message),
				);
			},
		);
		const drain = () => Orchestrator.create({ conductor, tasks: [report, scheduler] }).drain();

		await conductor.invoke({ name: "scheduler" }, {}, { metadata: { tenant: "acme" } });
		await drain();
		await db.clock.set(new Date("2024-01-01T12:01:00Z"));
		await drain();
		await db.clock.set(new Date("2024-01-01T12:02:00Z"));
		await drain();
		await conductor.invoke(
			{ name: "scheduler" },
			{ replace: true },
			{ metadata: { tenant: "acme" } },
		);
		await drain();
		await db.clock.set(new Date("2024-01-01T12:03:00Z"));
		await drain();

		const acme = { tenant: "acme" };
		const thread = { tenant: "acme", replyTo: "thread-2" };
		expect(seen).toEqual({
			inherited: [acme, acme, acme],
			overridden: [{ tenant: "globex" }, { tenant: "globex" }, { tenant: "initech" }],
			function: [thread, thread, thread],
		});
		expect(errors).toHaveLength(1);
		expect(errors[0]).toContain("Invalid metadata: tenant:");
	}, 30000);

	test("metadata is validated against the schema and limited to 8 KB", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "noop" })]),
			events: [defineEvent({ name: "ping", payload: z.object({}) })],
			metadata: z.object({ tenant: z.string() }).passthrough(),
			context: {},
		});
		await conductor.ensureInstalled();

		await expect(
			conductor.invoke({ name: "noop" }, {}, { metadata: { tenant: 1 } as never }),
		).rejects.toThrow("Invalid metadata: tenant:");
		await expect(conductor.emit("ping", {}, { metadata: { tenant: 1 } as never })).rejects.toThrow(
			"Invalid metadata: tenant:",
		);

		const oversized = { tenant: "acme", blob: "x".repeat(8192) };
		await expect(conductor.invoke({ name: "noop" }, {}, { metadata: oversized })).rejects.toThrow(
			"Execution metadata must not exceed 8192 bytes",
		);
		await expect(conductor.emit("ping", {}, { metadata: oversized })).rejects.toThrow(
			"Execution metadata must not exceed 8192 bytes",
		);
		await conductor.invoke({ name: "noop" }, {}, { metadata: { tenant: "acme", blob: "x" } });
	});

	test("an oversized ctx.invokeAndWait override fails only the invoking attempt", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "parent" }),
				defineTask({ name: "child" }),
				defineTask({ name: "bystander" }),
			]),
			context: {},
		});
		const childTask = conductor.createTask({ name: "child" }, { invocable: true }, async () => {});
		const parentTask = conductor.createTask(
			{ name: "parent", maxAttempts: 1 },
			{ invocable: true },
			async (_e, ctx) => {
				await ctx.invokeAndWait(
					"child",
					{ name: "child" },
					{},
					{ metadata: { blob: "x".repeat(8192) } },
				);
			},
		);
		const bystander = conductor.createTask(
			{ name: "bystander" },
			{ invocable: true },
			async () => {},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [parentTask, childTask, bystander],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10, flushBatchSize: 10 },
		});

		await conductor.ensureInstalled();
		await conductor.invoke({ name: "parent" }, {});
		await conductor.invoke({ name: "bystander" }, {});
		await orchestrator.drain();

		const rows = await db.sql<
			{ task_key: string; completed: boolean; last_error: string | null }[]
		>`
			select task_key, completed_at is not null as completed, last_error
			from pgconductor._private_executions
			where task_key in ('parent', 'child', 'bystander')
			order by task_key
		`;
		expect(rows).toHaveLength(2);
		expect(rows[0]).toMatchObject({ task_key: "bystander", completed: true });
		expect(rows[1]?.task_key).toBe("parent");
		expect(rows[1]?.last_error).toContain("Execution metadata must not exceed 8192 bytes");
	});

	test("oversized context overrides throw and write nothing, with a size check only where needed", async () => {
		const db = await child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "sender" }),
				defineTask({ name: "session" }),
			]),
			events: [defineEvent({ name: "ping", payload: z.object({}) })],
			context: {},
		});
		await conductor.ensureInstalled();
		const checkMetadata = vi.spyOn(conductor.db, "checkMetadata");
		const oversized = { blob: "x".repeat(8192) };
		const seen: Record<string, unknown> = {};
		const count = async () =>
			(
				await db.sql`
					select
						(select count(*)::int from pgconductor._private_executions) as executions,
						(select count(*)::int from pgconductor._private_execution_signals) as signals,
						(select count(*)::int from pgconductor._private_steps) as steps
				`
			)[0];

		const sender = conductor.createTask(
			{ name: "sender", maxAttempts: 1 },
			{ invocable: true },
			async (_e, ctx) => {
				const start = (step: string, key: string, metadata: Record<string, string>) =>
					ctx.signalWithStart(step, {
						task: "session",
						key,
						signal: { name: "more", id: step },
						metadata,
					});
				const errorOf = (call: Promise<unknown>) =>
					call.then(
						() => "no error",
						(err: Error) => err.message,
					);

				seen.first = await start("first", "a", { blob: "x" });
				seen.before = await count();
				seen.errors = [
					await errorOf(ctx.emit("ping", {}, { metadata: oversized })),
					await errorOf(start("new", "b", oversized)),
					await errorOf(start("existing", "a", oversized)),
				];
				seen.stored = await start("first", "a", oversized).catch((err: Error) => err.message);
				seen.checks = checkMetadata.mock.calls.length;
				// Their SQL has no size check before it writes, so they keep the separate one
				seen.checkedErrors = [
					await errorOf(ctx.invoke("invoke", { name: "session" }, {}, { metadata: oversized })),
					await errorOf(
						ctx.schedule(
							{ name: "session" },
							"nightly",
							{ cron: "0 0 * * *", metadata: oversized },
							{},
						),
					),
				];
				seen.after = await count();
			},
		);
		await conductor.invoke({ name: "sender" }, {});
		await Orchestrator.create({ conductor, tasks: [sender] }).drain();

		const tooLarge = expect.stringContaining("Execution metadata must not exceed 8192 bytes");
		expect(seen).toEqual({
			first: { id: expect.any(String), started: true },
			before: { executions: expect.any(Number), signals: 1, steps: 1 },
			errors: [tooLarge, tooLarge, tooLarge],
			stored: seen.first,
			checks: 0,
			checkedErrors: [tooLarge, tooLarge],
			after: seen.before,
		});
		expect(checkMetadata).toHaveBeenCalledTimes(2);
	});
});
