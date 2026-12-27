import { randomBytes } from "node:crypto";
import postgres from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import type { DatabaseClient } from "../../src/database-client";
import { defineEvent } from "../../src/event-definition";
import { Orchestrator } from "../../src/orchestrator";
import { EventSchemas, TaskSchemas } from "../../src/schemas";
import { StepReader } from "../../src/step-reader";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

let pool: TestDatabasePool;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
	await pool?.destroy();
});

const KB = 1024;

/** Records every step read: the keys asked for, and what the statement returned */
function recordReads(db: DatabaseClient) {
	const reads: { keys: string[]; page: string[]; bytes: number }[] = [];
	const loadStep = db.loadStep.bind(db);
	const loadSteps = db.loadSteps.bind(db);
	db.loadStep = async (args, opts) => {
		reads.push({ keys: [args.key], page: [], bytes: 0 });
		return loadStep(args, opts);
	};
	db.loadSteps = async (args, opts) => {
		const steps = await loadSteps(args, opts);
		const page = steps.filter(({ requested }) => !requested);
		reads.push({
			keys: args.keys,
			page: page.map(({ key }) => key),
			bytes: page.reduce((sum, { result }) => sum + JSON.stringify(result).length, 0),
		});
		return steps;
	};
	return reads;
}

describe("StepReader", () => {
	/** An execution with steps s0, s1, ... saved in this order */
	async function saved(results: (postgres.JSONValue | null)[]) {
		const db = await pool.child();
		const conductor = Conductor.create({ sql: db.sql, context: {} });
		await conductor.ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "replayed", queue: "default" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		const id = await db.client.invoke({ task_key: "replayed", queue: "default" });
		if (!id) throw new Error("not invoked");
		for (let from = 0; from < results.length; from += 1000) {
			await db.sql`
				insert into pgconductor._private_steps (execution_id, queue, key, result, created_at)
				select ${id}::uuid, 'default', 's' || (${from}::int + i - 1), nullif(r, 'null'::jsonb),
					now() - interval '1 day' + (${from}::int + i) * interval '1 millisecond'
				from jsonb_array_elements(${db.sql.json(results.slice(from, from + 1000))}::jsonb)
					with ordinality as t(r, i)
			`;
		}
		const reads = recordReads(db.client);
		const reader = () =>
			new StepReader(db.client, { id, queue: "default" }, new AbortController().signal);
		return { db, id, reads, reader };
	}

	async function save(db: TestDatabase, id: string, key: string, result: postgres.JSONValue) {
		await db.sql`
			insert into pgconductor._private_steps (execution_id, queue, key, result)
			values (${id}::uuid, 'default', ${key}, ${db.sql.json(result)})
		`;
	}

	test("replays 1000 steps in a few reads", async () => {
		const { reads, reader } = await saved(Array.from({ length: 1000 }, (_, n) => ({ n })));
		const steps = reader();
		for (let n = 0; n < 1000; n++) expect(await steps.load(`s${n}`)).toEqual({ n });

		expect(reads.map(({ keys, page }) => [keys[0], page.length])).toEqual([
			["s0", 0],
			["s1", 100],
			["s102", 400],
			["s503", 496],
		]);
	});

	test("reading a few of many saved steps does not read the others", async () => {
		const { reads, reader } = await saved(Array.from({ length: 5000 }, (_, n) => ({ n })));
		const one = reader();
		await one.load("s0");
		await one.load("new");
		await one.load("new-too");
		expect(reads.flatMap(({ page }) => page)).toEqual([]);

		// Scattered steps: the pages nobody reads do not grow
		const scattered = reader();
		for (const n of [0, 1000, 2000, 3000, 4000]) {
			expect(await scattered.load(`s${n}`)).toEqual({ n });
		}
		expect(Math.max(...reads.map(({ page }) => page.length))).toBe(100);
	});

	test("a step stored after a read did not find it is found", async () => {
		const { db, id, reader } = await saved([1, 2, 3]);
		const steps = reader();
		for (const key of ["s0", "s1", "s2"]) await steps.load(key);
		expect(await steps.load("late")).toBeUndefined();
		await save(db, id, "late", "stored");
		expect(await steps.load("late")).toBe("stored");
	});

	test("a page is limited by the size of its json text, not its compressed size", async () => {
		// 60 KB each, stored in under 1 KB
		const { reads, reader } = await saved(
			Array.from({ length: 200 }, (_, n) => ({ n, text: "x".repeat(60 * KB) })),
		);
		const steps = reader();
		for (let n = 0; n < 200; n++) expect(await steps.load(`s${n}`)).toMatchObject({ n });

		expect(Math.max(...reads.map(({ bytes }) => bytes))).toBeLessThan((1024 + 64) * KB);
		expect(reads.length).toBeLessThan(25);
	});

	test("results too large for a page are read when asked for", async () => {
		const compressible = "x".repeat(200 * KB);
		const incompressible = randomBytes(100 * KB).toString("base64");
		const results = [1, 2, compressible, 3, incompressible, null, 4];
		const { reads, reader } = await saved(results);
		const steps = reader();
		for (const [n, result] of results.entries()) expect(await steps.load(`s${n}`)).toEqual(result);

		expect(reads.map(({ keys }) => keys)).toEqual([["s0"], ["s1"], ["s2"], ["s4"]]);
		expect(reads[1]?.page).toEqual(["s2", "s3", "s4", "s5", "s6"]);
		expect(reads[1]?.bytes).toBeLessThan(KB);
	});

	test("steps asked for at once are read together, and callers share no result", async () => {
		const { reads, reader } = await saved(Array.from({ length: 20 }, (_, n) => ({ n })));
		const steps = reader();
		const keys = Array.from({ length: 10 }, (_, n) => `s${9 - n}`);
		const loaded = await Promise.all([...keys, "missing"].map((key) => steps.load(key)));
		expect(loaded).toEqual([...keys.map((_, n) => ({ n: 9 - n })), undefined]);
		expect(reads).toHaveLength(1);

		const [a, b] = await Promise.all([steps.load("s10"), steps.load("s10")]);
		const c = await steps.load("s10");
		expect([a, b, c]).toEqual([{ n: 10 }, { n: 10 }, { n: 10 }]);
		expect(new Set([a, b, c]).size).toBe(3);
	});

	test("a failed read rejects its callers and the next one reads again", async () => {
		const { db, reader } = await saved([1, 2, 3]);
		const steps = reader();
		await steps.load("s0");
		const loadSteps = db.client.loadSteps;
		db.client.loadSteps = async () => {
			throw new Error("connection lost");
		};
		await expect(Promise.all([steps.load("s1"), steps.load("s2")])).rejects.toThrow(
			"connection lost",
		);
		db.client.loadSteps = loadSteps;
		expect(await steps.load("s1")).toBe(2);
		expect(await steps.load("s2")).toBe(3);
	});
});

describe("replays with read-ahead", () => {
	async function run(handler: Parameters<typeof build>[1], options: { maxAttempts?: number } = {}) {
		const db = await pool.child();
		const { conductor, task } = build(db, handler);
		const reads = recordReads(conductor.db);
		await conductor.ensureInstalled();
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 1 },
		});
		await orchestrator.start();
		try {
			const id = await conductor.invoke({ name: "wf" }, {});
			if (!id) throw new Error("not invoked");
			// Throws when the execution fails
			await conductor.waitForResult(id, { pollIntervalMs: 20 });
			return { reads };
		} finally {
			await orchestrator.stop();
		}
	}

	const wf = defineTask({ name: "wf" });
	const ping = defineEvent({ name: "ping", payload: z.object({ n: z.number() }) });

	function build(
		db: TestDatabase,
		handler: (ctx: Context, sql: TestDatabase["sql"]) => Promise<void>,
	) {
		const conductor = create(db);
		const task = conductor.createTask({ name: "wf" }, { invocable: true }, (_event, ctx) =>
			handler(ctx, db.sql),
		);
		return { conductor, task };
	}
	const create = (db: TestDatabase) =>
		Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([wf]),
			events: EventSchemas.fromSchema([ping]),
			context: {},
		});
	type Handler = Parameters<ReturnType<typeof create>["createTask"]>[2];
	type Context = Parameters<Handler>[1];

	test("an event that dispatch stores during the replay is found", async () => {
		let attempts = 0;
		const received: { attempt: number; n: number }[] = [];
		await run(async (ctx, sql) => {
			attempts += 1;
			const pings = await ctx.subscribe("ping", { event: ping });
			for (let n = 0; n < 5; n++) await ctx.step(`s${n}`, () => n);
			await ctx.sleep("pause", 0);
			await ctx.step("emit", async () => {
				await ctx.emit("ping", { n: 7 });
			});
			await waitForCondition(async () => {
				const rows = await sql`
					select 1 from pgconductor._private_steps
					where execution_id = ${ctx.executionId}::uuid and key = 'ping'
				`;
				return rows.length === 1;
			});
			const { payload } = await pings.wait({ timeout: "1m" });
			received.push({ attempt: attempts, n: payload.n });
		});
		expect(received).toEqual([{ attempt: 2, n: 7 }]);
	});

	test("every callback runs once and every replay sees the saved results", async () => {
		const runs = new Map<string, number>();
		const wrong: string[] = [];
		const { reads } = await run(async (ctx) => {
			const step = async (key: string, size = 0) => {
				const value = await ctx.step(key, () => {
					runs.set(key, (runs.get(key) || 0) + 1);
					return { key, text: "x".repeat(size) };
				});
				if (value.key !== key || value.text.length !== size) wrong.push(key);
				// A caller owns its result
				value.key = "changed";
			};
			for (let round = 0; round < 6; round++) {
				for (let n = 0; n < 30; n++) await step(`${round}-${n}`, n % 10 === 0 ? 80 * KB : 0);
				await step(`${round}-3`);
				await Promise.all([9, 2, 5, 0, 7].map((n) => step(`${round}-parallel-${n}`)));
				await Promise.all([step(`${round}-twice`), step(`${round}-twice`)]);
				const nothing = await ctx.step(`${round}-void`, () => {});
				if (nothing !== undefined && nothing !== null) wrong.push("void");
				await ctx.sleep(`${round}-pause`, 0);
			}
		});
		expect(wrong).toEqual([]);
		const twice = [...runs].filter(([key, count]) => count > 1 && !key.endsWith("-twice"));
		expect(twice).toEqual([]);
		expect(reads.length).toBeGreaterThan(0);
	}, 30000);
});
