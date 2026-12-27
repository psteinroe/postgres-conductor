import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineEvent } from "../../src/event-definition";
import { Deferred } from "../../src/lib/deferred";
import { Orchestrator } from "../../src/orchestrator";
import { EventSchemas, TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";

const chain = defineTask({ name: "chain", payload: z.object({ depth: z.number() }) });
const leaf = defineTask({ name: "leaf", queue: "other", payload: z.object({}) });
const sleeper = defineTask({ name: "sleeper", payload: z.object({}) });
const racer = defineTask({ name: "racer", payload: z.object({}) });
const session = defineTask({ name: "session", payload: z.object({}) });
const pinged = defineTask({ name: "pinged" });
const ping = defineEvent({ name: "ping", payload: z.object({}) });

// Workers poll once a minute, so within a test's time only early claims find work
describe("early claims", () => {
	let pool: TestDatabasePool;
	const cleanups: (() => Promise<unknown>)[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60_000);

	afterEach(async () => {
		for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup() {
		const db = await pool.child();
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([chain, leaf, sleeper, racer, session, pinged]),
			events: EventSchemas.fromSchema([ping]),
			context: {},
		});
		const reached = new Map<string, Deferred<void>>();
		const on = (name: string) => {
			const deferred = reached.get(name) || new Deferred<void>();
			reached.set(name, deferred);
			return deferred;
		};
		const invocable = { invocable: true } as const;
		const config = { pollIntervalMs: 60_000, wakeIntervalMs: 20 };
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [
				conductor.createTask({ name: "chain" }, invocable, async (event, ctx) => {
					const { depth } = event.payload;
					if (depth > 0) await ctx.invokeAndWait("next", { name: "chain" }, { depth: depth - 1 });
					else await ctx.invokeAndWait("leaf", { name: "leaf", queue: "other" }, {});
					if (depth === 3) on("chain").resolve();
				}),
				conductor.createTask({ name: "sleeper" }, invocable, async (_event, ctx) => {
					await ctx.sleep("nap", 200);
					on("sleeper").resolve();
				}),
				conductor.createTask({ name: "racer" }, invocable, async (_event, ctx) => {
					const { id } = await ctx.invoke("leaf", { name: "leaf", queue: "other" }, {});
					await ctx.waitForResult("result", id);
					on("racer").resolve();
				}),
				conductor.createTask({ name: "session", actor: true }, invocable, async (_event, ctx) => {
					ctx.onSignal("go", async () => {
						ctx.setAlarm(new Date(Date.now() + 100));
						await ctx.invoke(
							"leaf",
							{ name: "leaf", queue: "other" },
							{},
							{ onSettled: { signal: { task: { name: "session" }, key: "key" } } },
						);
					});
					ctx.onSettled(() => on("settled").resolve());
					await ctx.untilIdle(async () => {});
				}),
				conductor.createTask({ name: "pinged" }, { event: "ping" }, async () => {
					on("pinged").resolve();
				}),
			],
			defaultWorker: config,
			workers: [
				conductor.createWorker({
					queue: "other",
					tasks: [
						conductor.createTask({ name: "leaf", queue: "other" }, invocable, async () => {}),
					],
					config,
				}),
			],
			handleSignals: false,
		});
		await conductor.ensureInstalled();
		await orchestrator.start();
		cleanups.push(() => orchestrator.stop());
		return { conductor, reached: (name: string) => on(name).promise };
	}

	test("a chain of children across queues runs without a poll", async () => {
		const { conductor, reached } = await setup();
		await conductor.invoke({ name: "chain" }, { depth: 3 });
		await reached("chain");
	});

	test("a sleep ends on time without a poll", async () => {
		const { conductor, reached } = await setup();
		await conductor.invoke({ name: "sleeper" }, {});
		await reached("sleeper");
	});

	test("waiting for the result of another queue's execution ends without a poll", async () => {
		const { conductor, reached } = await setup();
		await conductor.invoke({ name: "racer" }, {});
		await reached("racer");
	});

	test("a signal starts an actor, and a settled run wakes it, without a poll", async () => {
		const { conductor, reached } = await setup();
		await conductor.signalWithStart({
			task: "session",
			key: "key",
			input: {},
			signal: { id: "1", name: "go" },
		});
		await reached("settled");
	});

	test("an event reaches its handler without a poll", async () => {
		const { conductor, reached } = await setup();
		await conductor.emit("ping", {});
		await reached("pinged");
	});

	test("work written by another process waits for the poll", async () => {
		const { conductor, reached } = await setup();
		const other = Conductor.create({
			sql: conductor.db["sql"],
			tasks: TaskSchemas.fromSchema([sleeper]),
			context: {},
		});
		await other.invoke({ name: "sleeper" }, {});
		const first = await Promise.race([
			reached("sleeper").then(() => "ran"),
			new Promise((resolve) => setTimeout(resolve, 1_000, "waiting")),
		]);
		expect(first).toBe("waiting");
	});
});
