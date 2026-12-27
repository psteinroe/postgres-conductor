import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import postgres from "postgres";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { DatabaseClient, type Payload } from "../../src/database-client";
import { ExecutionStarter } from "../../src/execution-starter";
import { DefaultLogger } from "../../src/lib/logger";
import { Orchestrator } from "../../src/orchestrator";
import type { StartExecutionArgs } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { install, openSession, outcome, waitUntilBlocked } from "../fixtures/sessions";
import { loseFirstResponse } from "../test-utils";

type Spec = Partial<StartExecutionArgs["spec"]>;

describe("ctx.invoke calls made at once (Postgres integration)", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		vi.restoreAllMocks();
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

	async function installed() {
		const db = await child();
		await install(db);
		await db.sql`insert into pgconductor._private_queues (name) values ('other'), ('it''s') on conflict do nothing`;
		return db;
	}

	/** A claimed execution, and the arguments of its calls */
	async function claimed(db: TestDatabase) {
		const orchestratorId = await db.registerOrchestrator();
		const claimToken = crypto.randomUUID();
		const [row] = await db.sql<{ id: string }[]>`
			insert into pgconductor._private_executions (task_key, locked_by, locked_at, claim_token)
			values ('parent', ${orchestratorId}, now(), ${claimToken})
			returning id
		`;
		const id = row?.id || "";
		const call = (key: string, spec: Spec = {}, cancelWithParent = false): StartExecutionArgs => ({
			executionId: id,
			queue: "default",
			orchestratorId,
			claimToken,
			key,
			spec: {
				task_key: "work",
				queue: "default",
				payload: { key },
				dedupe_key: `${id}:${key}`,
				...spec,
			},
			cancelWithParent,
		});
		return { id, call };
	}

	const starter = (client: DatabaseClient) =>
		new ExecutionStarter(client, new AbortController().signal);

	const startAll = (client: DatabaseClient, calls: StartExecutionArgs[]) => {
		const starting = starter(client);
		return Promise.all(calls.map((args) => starting.start(args)));
	};

	test("a handler starting many executions at once uses few statements, and one call its own", async () => {
		const db = await child();
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "starter" }),
				defineTask({ name: "work", payload: z.object({ i: z.number() }) }),
			]),
			context: {},
		});
		const together = vi.spyOn(conductor.db, "startExecutions");
		const alone = vi.spyOn(conductor.db, "startExecution");
		const attempts: { id: string; started: boolean }[][] = [];
		const work = conductor.createTask({ name: "work" }, { invocable: true }, async () => {});
		const parent = conductor.createTask(
			{ name: "starter" },
			{ invocable: true },
			async (_e, ctx) => {
				const many = await Promise.all(
					Array.from({ length: 501 }, (_, i) => ctx.invoke(`c${i}`, { name: "work" }, { i })),
				);
				const one = await ctx.invoke("one", { name: "work" }, { i: -1 });
				attempts.push([...many, one]);
				if (attempts.length === 1) await ctx.sleep("replay", 1);
			},
		);
		const orchestrator = Orchestrator.create({ conductor, tasks: [parent, work] });
		await conductor.ensureInstalled();
		await conductor.invoke({ name: "starter" }, {});
		await db.clock.advance("1s");
		await orchestrator.drain();
		await db.clock.advance("1m");
		await orchestrator.drain();

		// 500 together, and the 501st and the later call each on their own
		expect(together).toHaveBeenCalledTimes(1);
		expect(alone).toHaveBeenCalledTimes(2);
		expect(attempts).toHaveLength(2);
		expect(attempts[1]).toEqual(attempts[0]);
		expect(attempts[0]?.every(({ started }) => started)).toBe(true);
		const rows = await db.sql<{ id: string; i: number }[]>`
			select id, (payload->>'i')::int as i from pgconductor._private_executions
			where task_key = 'work'
		`;
		const byId = new Map(rows.map(({ id, i }) => [id, i]));
		expect(rows).toHaveLength(502);
		expect(attempts[0]?.map(({ id }) => byId.get(id))).toEqual([
			...Array.from({ length: 501 }, (_, i) => i),
			-1,
		]);
	}, 60000);

	test("random calls made at once store and return the same as one after another", async () => {
		const db = await installed();
		// Mulberry32: a failure names its seed
		const random = (seed: number) => () => {
			seed = (seed + 0x6d2b79f5) | 0;
			let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
			t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
			return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
		};
		const together = vi.spyOn(db.client, "startExecutions");
		const rounds = 40;

		for (let seed = 1; seed <= rounds; seed++) {
			const run = async (atOnce: boolean) => {
				const next = random(seed);
				const pick = <T>(values: readonly [T, ...T[]]): T =>
					values[Math.floor(next() * values.length)] || values[0];
				const maybe = <T>(value: T) => (next() < 0.3 ? value : undefined);
				const { id, call } = await claimed(db);
				const scope = `${seed}:${atOnce}`;
				// Executions holding some of the dedupe keys, in every state
				const states = ["pending", "running", "completed", "failed", "cancelled", "throttled"];
				for (const [n, state] of states.entries()) {
					await db.sql`
						insert into pgconductor._private_executions (
							task_key, queue, payload, dedupe_key, locked_at, locked_by, completed_at, failed_at,
							cancelled, singleton_on
						) values (
							'work', ${n % 2 ? "other" : "default"}, ${db.sql.json({ state })}, ${`${scope}:${n}`},
							${state === "running" ? db.sql`now()` : null},
							${state === "running" ? crypto.randomUUID() : null},
							${state === "completed" ? db.sql`now()` : null},
							${state === "failed" ? db.sql`now()` : null},
							${state === "cancelled"},
							${state === "throttled" ? db.sql`now()` : null}
						)
					`;
				}
				// Steps stored by an earlier attempt
				await db.sql`
					insert into pgconductor._private_steps (execution_id, queue, key, result) values
						(${id}, 'default', 's0', ${db.sql.json({ id, started: true })}),
						(${id}, 'default', 's1', ${db.sql.json({ id })})
				`;
				const calls = Array.from({ length: 2 + Math.floor(next() * 25) }, () => {
					const key = `s${Math.floor(next() * 40)}`;
					const dedupe = next() < 0.6 ? `${scope}:${Math.floor(next() * 12)}` : `${id}:${key}`;
					return call(
						key,
						{
							task_key: pick(["work", "more"]),
							queue: pick(["default", "other", "it's"]),
							payload: pick<Payload | null>([
								null,
								{ text: `a "quoted" \\ ü ${key}`, n: 1.5 },
								{ list: [1, null] },
							]),
							dedupe_key: dedupe,
							run_at: maybe(new Date("2030-01-01T00:00:00.123Z")),
							priority: maybe(7),
							group: maybe("g"),
							trace_context: maybe({ traceparent: "00-abc" }),
							metadata: maybe({ tenant: "t" }),
							on_settled: maybe({
								signal: { task_key: "parent", queue: "default", key: "k" },
							}),
						},
						next() < 0.3,
					);
				});

				let returned: ({ id: string; started: boolean } | null)[] = [];
				if (atOnce) returned = await startAll(db.client, calls);
				else for (const args of calls) returned.push(await db.client.startExecution(args));

				const rows = await db.sql<
					{ id: string; task_key: string; queue: string; dedupe_key: string; ordinary: boolean }[]
				>`
					select id, task_key, queue, payload, trace_context, metadata, priority, "group",
						dedupe_key, parent_execution_id, cancel_with_parent, on_settled, cancelled, is_available,
						attempts, singleton_on is null as ordinary, completed_at is null as open,
						failed_at is null as unfailed,
						case when run_at > '2029-01-01' then run_at end as run_at, abs(extract(epoch from run_at - created_at)) < 5 as due_now
					from pgconductor._private_executions
					where dedupe_key like ${`${scope}:%`} or dedupe_key like ${`${id}:%`}
					order by created_at, id
				`;
				const steps = await db.sql<{ key: string; result: object }[]>`
					select key, result from pgconductor._private_steps where execution_id = ${id} order by key
				`;
				// Ids differ between the runs: name each execution by its unique key
				let text = JSON.stringify({ returned, steps });
				for (const row of rows)
					text = text.replaceAll(
						row.id,
						`<${[row.task_key, row.queue, row.dedupe_key, row.ordinary].join()}>`,
					);
				const stored = rows.map((row) => JSON.stringify({ ...row, id: null })).sort();
				return [text, ...stored].join("\n").replaceAll(id, "<parent>").replaceAll(scope, "<run>");
			};
			expect(await run(true), `seed ${seed}`).toBe(await run(false));
		}
		expect(together).toHaveBeenCalledTimes(rounds);
		// None fell back to single statements
		for (const { type } of together.mock.settledResults) expect(type).toBe("fulfilled");
	}, 60000);

	test("executions started at once are created in the order of the calls", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const keys = Array.from({ length: 50 }, (_, i) => `k${(i * 37) % 50}`);
		await startAll(
			db.client,
			keys.map((key) => call(key)),
		);
		const rows = await db.sql<{ key: string }[]>`
			select payload->>'key' as key from pgconductor._private_executions
			where task_key = 'work' order by created_at, id
		`;
		expect(rows.map(({ key }) => key)).toEqual(keys);
	});

	test("a call the database refuses fails alone", async () => {
		const db = await installed();
		const { id, call } = await claimed(db);
		const starting = starter(db.client);
		const circular: { self?: object } = {};
		circular.self = circular;
		const results = await Promise.allSettled(
			[
				call("a"),
				call("unknown-queue", { queue: "missing" }),
				call("nul", { payload: { text: "\u0000" } }),
				call("invalid-date", { run_at: new Date(Number.NaN) }),
				call("circular", { payload: JSON.parse("{}") }),
				call("b"),
			].map((args) => {
				if (args.key === "circular") Object.assign(args.spec, { payload: circular });
				return starting.start(args);
			}),
		);
		expect(results.map(({ status }) => status)).toEqual([
			"fulfilled",
			"rejected",
			"rejected",
			"rejected",
			"rejected",
			"fulfilled",
		]);
		const steps = await db.sql<{ key: string }[]>`
			select key from pgconductor._private_steps where execution_id = ${id} order by key
		`;
		expect(steps.map(({ key }) => key)).toEqual(["a", "b"]);
	});

	test("starts nothing once the claim is lost", async () => {
		const db = await installed();
		const { id, call } = await claimed(db);
		await db.sql`
			update pgconductor._private_executions set claim_token = gen_random_uuid() where id = ${id}
		`;
		expect(await startAll(db.client, [call("a"), call("b")])).toEqual([null, null]);
		const rows = await db.sql`
			select id from pgconductor._private_executions where task_key = 'work'
		`;
		expect(rows).toHaveLength(0);
	});

	test("a lost response starts no second executions", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const client = new DatabaseClient({
			sql: loseFirstResponse(db.sql, "started_executions"),
			logger: new DefaultLogger(),
		});
		const started = await startAll(client, [call("a"), call("b")]);
		const rows = await db.sql<{ id: string }[]>`
			select id from pgconductor._private_executions where task_key = 'work' order by payload->>'key'
		`;
		expect(started).toEqual(rows.map(({ id }) => ({ id, started: true })));
		expect(rows).toHaveLength(2);
	});

	test("large payloads are split over statements", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const together = vi.spyOn(db.client, "startExecutions");
		const text = "x".repeat(300 * 1024);
		const started = await startAll(
			db.client,
			["a", "b", "c", "d", "e", "f"].map((key) => call(key, { payload: { text } })),
		);
		expect(new Set(started.map((row) => row?.id)).size).toBe(6);
		expect(together).toHaveBeenCalledTimes(2);
	});

	test("two executions starting the same keys in opposite order do not deadlock", async () => {
		const db = await installed();
		const one = await claimed(db);
		const two = await claimed(db);
		const keys = ["a", "b", "c", "d"];
		const calls = ({ call }: typeof one, order: string[]) =>
			order.map((key) => call(key, { dedupe_key: `shared:${key}` }));
		const a = await openSession(db);
		const b = await openSession(db);
		try {
			const start = (session: typeof a, args: StartExecutionArgs[]) =>
				startAll(new DatabaseClient({ sql: session.sql, logger: new DefaultLogger() }), args);
			await a.sql`begin`;
			const first = await start(a, calls(one, keys));
			const waiting = start(b, calls(two, keys.toReversed()));
			const done = outcome(waiting);
			await waitUntilBlocked(db.sql, b, a);
			await a.sql`commit`;
			expect(await done).toBe("ok");
			expect(first.every((row) => row?.started)).toBe(true);
			expect((await waiting).toReversed()).toEqual(
				first.map((row) => ({ id: row?.id, started: false })),
			);
		} finally {
			await Promise.allSettled([a.end(), b.end()]);
		}

		// And racing for real, with fresh keys each round
		const sql = postgres(db.url, { max: 2, onnotice: () => {} });
		const client = new DatabaseClient({ sql, logger: new DefaultLogger() });
		const together = vi.spyOn(client, "startExecutions");
		try {
			for (let round = 0; round < 20; round++) {
				const names = Array.from({ length: 40 }, (_, i) => `r${round}-${i}`);
				const [x, y] = await Promise.all([
					startAll(client, calls(one, names)),
					startAll(client, calls(two, names.toReversed())),
				]);
				expect(y.toReversed().map((row) => row?.id)).toEqual(x.map((row) => row?.id));
				for (const [i, row] of y.toReversed().entries()) expect(row?.started).toBe(!x[i]?.started);
			}
			for (const { type } of together.mock.settledResults) expect(type).toBe("fulfilled");
		} finally {
			await sql.end();
		}
	}, 60000);
});
