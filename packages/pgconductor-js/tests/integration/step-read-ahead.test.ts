import { connect } from "../fixtures/sql";
import { randomBytes } from "node:crypto";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { DatabaseClient, type JsonValue } from "../../src/database-client";
import { defineEvent } from "../../src/event-definition";
import { DefaultLogger } from "../../src/lib/logger";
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

/** Records the keys of every read, and the json text a page held for steps not asked for */
function recordReads(db: DatabaseClient) {
	const reads: { keys: string[]; ahead: number }[] = [];
	const lists: number[] = [];
	const loadStep = db.loadStep.bind(db);
	const loadSteps = db.loadSteps.bind(db);
	const listSteps = db.listSteps.bind(db);
	db.loadStep = async (args, opts) => {
		reads.push({ keys: [args.key], ahead: 0 });
		return loadStep(args, opts);
	};
	db.loadSteps = async (args, opts) => {
		const steps = await loadSteps(args, opts);
		const ahead = steps.slice(1).filter(({ included }) => included);
		reads.push({
			keys: args.keys,
			ahead: ahead.reduce((sum, { result }) => sum + JSON.stringify(result).length, 0),
		});
		return steps;
	};
	db.listSteps = async (args, opts) => {
		const steps = await listSteps(args, opts);
		lists.push(steps ? steps.length : -1);
		return steps;
	};
	return { reads, lists };
}

/** The same numbers for the same seed */
function random(seed: number): (below: number) => number {
	let state = seed;
	return (below) => {
		state = (state * 1103515245 + 12345) % 2147483648;
		return Math.floor((state / 2147483648) * below);
	};
}

describe("StepReader", () => {
	/** An execution with steps s0, s1, ... saved in this order */
	async function saved(results: (JsonValue | null)[]) {
		const db = await pool.child();
		const conductor = Conductor.create({ pool: db.pool, context: {} });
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
		const { reads, lists } = recordReads(db.client);
		const reader = () =>
			new StepReader(db.client, { id, queue: "default" }, new AbortController().signal);
		return { db, id, reads, lists, reader };
	}

	async function save(db: TestDatabase, id: string, key: string, result: JsonValue) {
		await db.sql`
			insert into pgconductor._private_steps (execution_id, queue, key, result)
			values (${id}::uuid, 'default', ${key}, ${db.sql.json(result)})
		`;
	}

	const numbered = (count: number) => Array.from({ length: count }, (_, n) => ({ n }));

	test("replays 1000 steps in a few reads", async () => {
		const { reads, lists, reader } = await saved(numbered(1000));
		const steps = reader();
		for (let n = 0; n < 1000; n++) expect(await steps.load(`s${n}`)).toEqual({ n });
		expect(reads.length + lists.length).toBeLessThan(25);
	});

	test("a replay of ten steps reads them one by one", async () => {
		const { reads, lists, reader } = await saved(numbered(10));
		const steps = reader();
		for (let n = 0; n < 10; n++) expect(await steps.load(`s${n}`)).toEqual({ n });
		expect(reads.map(({ keys }) => keys)).toEqual(numbered(10).map(({ n }) => [`s${n}`]));
		expect(lists).toEqual([]);
	});

	test("a few steps of a long history do not scan it", async () => {
		const { reads, lists, reader } = await saved(numbered(6000));
		const steps = reader();
		// Up to the 11th step nothing but the steps asked for is read, then the scan is refused
		for (let n = 0; n < 19; n++) expect(await steps.load(`s${n * 300}`)).toEqual({ n: n * 300 });
		expect(lists).toEqual([-1]);
		expect(reads.every(({ keys }) => keys.length === 1)).toBe(true);
		// It is worth it after twice as many
		for (let n = 0; n < 19; n++) await steps.load(`s${n * 300 + 1}`);
		expect(lists[1]).toBeGreaterThan(0);
	});

	test("steps saved while a replay runs are found, also after its list ended", async () => {
		const { db, id, reader } = await saved(numbered(30));
		const steps = reader();
		for (let n = 0; n < 30; n++) await steps.load(`s${n}`);
		expect(await steps.load("late")).toBeUndefined();
		await save(db, id, "late", "stored");
		expect(await steps.load("late")).toBe("stored");
	});

	test("steps read ahead are limited by their json text, not its compressed size", async () => {
		// 60 KB each, stored in under 1 KB
		const { reads, reader } = await saved(
			numbered(100).map(({ n }) => ({ n, text: "x".repeat(60 * KB) })),
		);
		const steps = reader();
		for (let n = 0; n < 100; n++) expect(await steps.load(`s${n}`)).toMatchObject({ n });
		expect(Math.max(...reads.map(({ ahead }) => ahead))).toBeLessThanOrEqual(256 * KB);
		expect(reads.length).toBeLessThan(60);
	});

	test("results too large for a page are read when asked for", async () => {
		const results = [
			...numbered(12),
			"x".repeat(200 * KB),
			1,
			randomBytes(100 * KB).toString("base64"),
			null,
			2,
		];
		const { reads, reader } = await saved(results);
		const steps = reader();
		for (const [n, result] of results.entries()) expect(await steps.load(`s${n}`)).toEqual(result);
		expect(Math.max(...reads.map(({ ahead }) => ahead))).toBeLessThan(KB);
		expect(reads.slice(-2).map(({ keys }) => keys)).toEqual([["s12"], ["s14"]]);
	});

	test("steps asked for at once come from one page, and callers share no result", async () => {
		const { reads, reader } = await saved(numbered(60));
		const steps = reader();
		for (let n = 0; n < 12; n++) await steps.load(`s${n}`);
		const before = reads.length;
		const keys = Array.from({ length: 20 }, (_, n) => `s${31 - n}`);
		const loaded = await Promise.all(keys.map((key) => steps.load(key)));
		expect(loaded).toEqual(keys.map((_, n) => ({ n: 31 - n })));
		expect(reads.length).toBe(before);

		const same = await Promise.all([steps.load("s40"), steps.load("s40"), steps.load("s40")]);
		expect(same).toEqual([{ n: 40 }, { n: 40 }, { n: 40 }]);
		expect(new Set(same).size).toBe(3);
	});

	test.each(["listSteps", "loadSteps"] as const)(
		"a failing %s leaves the replay reading one by one",
		async (method) => {
			const { db, reads, reader } = await saved(numbered(40));
			let failed = 0;
			db.client[method] = async () => {
				failed += 1;
				throw new Error("statement timeout");
			};
			const steps = reader();
			for (let n = 0; n < 40; n += 4) {
				const four = [n, n + 1, n + 2, n + 3];
				const loaded = await Promise.all(four.map((i) => steps.load(`s${i}`)));
				expect(loaded).toEqual(four.map((i) => ({ n: i })));
			}
			expect(failed).toBe(1);
			expect(reads).toHaveLength(40);
		},
	);

	test("random reads find every step stored before them, while others are stored", async () => {
		for (let seed = 1; seed <= 12; seed++) {
			const next = random(seed * 7919);
			const count = 20 + next(150);
			const results = Array.from({ length: count }, (_, n) =>
				next(12) === 0 ? null : { n, text: "x".repeat(next(9) === 0 ? next(90 * KB) : next(200)) },
			);
			const { db, id } = await saved(results);
			const sql = connect(db.url, { max: 4 });
			try {
				const steps = new StepReader(
					new DatabaseClient({ pool: sql.pool, logger: new DefaultLogger() }),
					{ id, queue: "default" },
					new AbortController().signal,
				);
				const stored = new Map<string, unknown>(results.map((result, n) => [`s${n}`, result]));
				const started = new Map<string, unknown>();
				let position = 0;
				let written = 0;
				const check = async (key: string) => {
					const existed = stored.has(key);
					const result = await steps.load(key);
					const expected = stored.has(key) ? stored.get(key) : started.get(key);
					if (result === undefined) {
						if (existed) throw new Error(`seed ${seed}: ${key} was stored but not found`);
						return;
					}
					expect(result, `seed ${seed}: ${key}`).toEqual(expected);
					// The caller owns it
					if (result && typeof result === "object") Object.assign(result, { n: "changed" });
				};
				const write = async () => {
					const key = `w${written++}`;
					const value = { key };
					started.set(key, value);
					await sql`
						insert into pgconductor._private_steps (execution_id, queue, key, result)
						values (${id}::uuid, 'default', ${key}, ${sql.json(value)})
					`;
					stored.set(key, value);
				};
				const pick = () => {
					const kind = next(20);
					// A deploy removed steps, or moved one
					if (kind === 0) position += next(15);
					if (kind === 1) return `s${next(count)}`;
					if (kind === 2) return `w${next(written + 3)}`;
					return `s${position++}`;
				};
				while (position < count) {
					const parallel = next(4) === 0 ? 1 + next(25) : 1;
					const work = Array.from({ length: parallel }, () => check(pick()));
					if (next(5) === 0) work.push(write());
					await Promise.all(work);
				}
			} finally {
				await sql.end();
			}
		}
	}, 60000);
});

describe("handlers with read-ahead", () => {
	const event = defineEvent({
		name: "ping",
		payload: z.object({ id: z.string() }),
		filterable: ["id"],
	});
	const setup = async (readAhead: boolean) => {
		const db = await pool.child();
		const conductor = Conductor.create({
			pool: db.pool,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "wf", payload: z.object({ seed: z.number() }) }),
				defineTask({
					name: "work",
					payload: z.object({ n: z.number().optional() }),
					returns: z.object({ got: z.number() }),
				}),
			]),
			events: EventSchemas.fromSchema([event]),
			context: {},
		});
		// Without a list, every step is read by itself, as before there was a StepReader
		if (!readAhead) conductor.db.listSteps = async () => [];
		await conductor.ensureInstalled();
		return { db, conductor };
	};

	/** Runs the workflows of the seeds, and returns what each handler saw, ran and stored */
	async function run(readAhead: boolean, seeds: number[]) {
		const { db, conductor } = await setup(readAhead);
		const { reads } = recordReads(conductor.db);
		const seen = new Map<number, Map<string, string>>();
		const callbacks: string[] = [];
		const deployed = new Set<number>();
		const thrown = new Set<number>();
		const changed: string[] = [];

		const wf = conductor.createTask(
			{ name: "wf", maxAttempts: 100 },
			{ invocable: true },
			async ({ payload: { seed } }, ctx) => {
				const next = random(seed);
				const log = seen.get(seed) || new Map<string, string>();
				seen.set(seed, log);
				// A replay must see what the attempts before it saw
				const see = (key: string, value: unknown) => {
					const text = JSON.stringify(value) || "undefined";
					const before = log.get(key);
					if (before !== undefined && before !== text) changed.push(`${seed} ${key}`);
					log.set(key, text);
				};
				const step = async (key: string, size = 0) => {
					const value = await ctx.step(key, () => {
						callbacks.push(`${seed} ${key}`);
						return size < 0 ? null : { key, text: "x".repeat(size) };
					});
					see(key, value);
					if (value) value.key = "changed by the caller";
				};
				const operations: ((key: string) => Promise<void>)[] = [
					(key) => step(key, next(3000)),
					(key) => step(key, -1),
					async (key) => {
						const sizes = Array.from({ length: 2 + next(8) }, () => next(100));
						await Promise.all(sizes.map((size, i) => step(`${key}/${i}`, size)));
					},
					async (key) => {
						await ctx.sleep(key, 0);
					},
					async (key) => {
						const child = await ctx.invoke(key, { name: "work" }, { n: next(100) });
						see(key, child.started);
						const outcome = await ctx.waitForResult(`${key}/result`, child.id);
						see(`${key}/result`, outcome);
					},
					async (key) => {
						see(key, await ctx.invokeAndWait(key, { name: "work" }, { n: next(100) }));
					},
					async (key) => {
						const id = `${seed} ${key}`;
						const filter = { id: [id] };
						const subscription = await ctx.subscribe(key, { event, filter });
						await ctx.step(`${key}/emit`, async () => {
							await ctx.emit("ping", { id });
						});
						if (next(2) === 0) see(key, await subscription.wait());
						else see(key, await ctx.waitForAny(`${key}/any`, { subscription }));
					},
					async (key) => {
						await ctx.step(`${key}/send`, async () => {
							await ctx.sendSignal(ctx.executionId, { name: key, id: key, payload: key });
						});
						see(key, await ctx.waitForAny(key, { sent: { signal: key } }));
					},
					async (key) => {
						const started = await ctx.signalWithStart(key, {
							task: "work",
							key: `${seed} ${key}`,
							signal: { name: "input", id: key },
							input: {},
						});
						see(key, started.started);
					},
				];
				const some = async (prefix: string, count: number) => {
					for (let i = 0; i < count; i++) {
						const operation = operations[next(3) === 0 ? next(operations.length) : 0];
						await operation?.(`${prefix}${i}`);
					}
				};

				await some("a", 15);
				// A deploy meanwhile removed steps, added some and reordered others
				const kept = Array.from({ length: 25 }, (_, n) => n);
				const order = deployed.has(seed)
					? [...kept.filter((n) => n % 7 !== 3).reverse(), 100, 101, 102]
					: kept;
				for (const n of order) await step(`changing${n}`, n * 10);
				await some("b", 15);
				if (!deployed.has(seed)) {
					deployed.add(seed);
					await ctx.sleep("deploy", 0);
				}
				if (!thrown.has(seed)) {
					thrown.add(seed);
					throw new Error("retry");
				}
				await some("c", 10);
			},
		);
		const work = conductor.createTask(
			{ name: "work" },
			{ invocable: true },
			async ({ payload }) => ({ got: payload.n || 0 }),
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [wf, work],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 1, concurrency: 20 },
		});
		await orchestrator.start();
		try {
			for (const seed of seeds) await conductor.invoke({ name: "wf" }, { seed });
			await waitForCondition(async () => {
				// Retries do not wait for their backoff
				await db.sql`
					update pgconductor._private_executions set run_at = now()
					where last_error = 'retry' and locked_by is null and run_at > now()
						and waiting_step_key is null
				`;
				const [row] = await db.sql`
					select count(*)::int as open from pgconductor._private_executions
					where task_key in ('wf', 'work') and completed_at is null and failed_at is null
				`;
				return row?.open === 0;
			}, 50_000);
		} finally {
			await orchestrator.stop();
		}
		const executions = await db.sql`
			select task_key, count(*)::int as count, 
				array_agg(distinct last_error) filter (where failed_at is not null) as failed
			from pgconductor._private_executions where task_key in ('wf', 'work') group by 1 order by 1
		`;
		const steps = await db.sql`
			select e.payload->>'seed' as seed, s.key
			from pgconductor._private_steps s
			join pgconductor._private_executions e on e.id = s.execution_id
			where e.task_key = 'wf' order by 1, 2
		`;
		return {
			pages: reads.filter(({ keys }) => keys.length > 1).length,
			changed,
			behaviour: {
				seen: [...seen].map(([seed, log]) => [seed, [...log].sort()]).sort(),
				callbacks: callbacks.sort(),
				executions: [...executions],
				steps: [...steps],
			},
		};
	}

	test("random workflows behave as when every step is read by itself", async () => {
		const seeds = Array.from({ length: 12 }, (_, n) => 1000 + n * 37);
		const [ahead, oneByOne] = await Promise.all([run(true, seeds), run(false, seeds)]);
		expect(ahead.pages).toBeGreaterThan(12);
		expect(oneByOne.pages).toBe(0);
		expect([ahead.changed, oneByOne.changed]).toEqual([[], []]);
		expect(ahead.behaviour.executions).toMatchObject([
			{ task_key: "wf", count: 12, failed: null },
			{ task_key: "work", failed: null },
		]);
		expect(ahead.behaviour).toEqual(oneByOne.behaviour);
	}, 60000);
});
