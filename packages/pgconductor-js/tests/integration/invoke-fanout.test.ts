import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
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
import {
	install,
	openSession,
	outcome,
	settle,
	waitUntilBlocked,
	type Session,
} from "../fixtures/sessions";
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
					Array.from({ length: 209 }, (_, i) => ctx.invoke(`c${i}`, { name: "work" }, { i })),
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

		// 100 in each of two statements, then too few to share one: 9, and the later call
		expect(together).toHaveBeenCalledTimes(2);
		expect(alone).toHaveBeenCalledTimes(10);
		expect(attempts).toHaveLength(2);
		expect(attempts[1]).toEqual(attempts[0]);
		expect(attempts[0]?.every(({ started }) => started)).toBe(true);
		const rows = await db.sql<{ id: string; i: number }[]>`
			select id, (payload->>'i')::int as i from pgconductor._private_executions
			where task_key = 'work'
		`;
		const byId = new Map(rows.map(({ id, i }) => [id, i]));
		expect(rows).toHaveLength(210);
		expect(attempts[0]?.map(({ id }) => byId.get(id))).toEqual([
			...Array.from({ length: 209 }, (_, i) => i),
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
				const maybe = <T>(value: T) => (next() < 0.3 ? value : null);
				const { id, call } = await claimed(db);
				const scope = `${seed}:${atOnce}`;
				// Executions holding some of the dedupe keys, in every state: keys the calls pass, and
				// default ones whose step was never stored
				const states = ["pending", "running", "completed", "failed", "cancelled", "throttled"];
				const holders = states.flatMap((state, n) => [
					{ state, queue: n % 2 ? "other" : "default", key: `${scope}:${n}` },
					...["default", "other", "it's"].map((queue) => ({
						state,
						queue,
						key: `${id}:s${n + 2}`,
					})),
				]);
				for (const { state, queue, key } of holders) {
					await db.sql`
						insert into pgconductor._private_executions (
							task_key, queue, payload, dedupe_key, locked_at, locked_by, completed_at, failed_at,
							cancelled, singleton_on
						) values (
							'work', ${queue}, ${db.sql.json({ state })}, ${key},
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
				const calls = Array.from({ length: 15 + Math.floor(next() * 30) }, () => {
					const key = `s${Math.floor(next() * 60)}`;
					const dedupe = next() < 0.2 ? `${scope}:${Math.floor(next() * 12)}` : `${id}:${key}`;
					// Required: a new field of a started execution must be compared here too
					const spec: Required<
						Omit<
							StartExecutionArgs["spec"],
							| "throttle"
							| "debounce"
							| "cron_expression"
							| "parent_execution_id"
							| "parent_step_key"
							| "parent_timeout_ms"
						>
					> = {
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
					};
					return call(key, spec, next() < 0.3);
				});

				let returned: ({ id: string; started: boolean } | null)[] = [];
				if (atOnce) returned = await startAll(db.client, calls);
				else for (const args of calls) returned.push(await db.client.startExecution(args));

				const rows = await db.sql<
					{ id: string; task_key: string; queue: string; dedupe_key: string; ordinary: boolean }[]
				>`
					select id, task_key, queue, dedupe_key, singleton_on is null as ordinary,
						-- Every column, so one that only one of the statements sets shows
						to_jsonb(e) - '{id,created_at,run_at,locked_at,locked_by,completed_at,failed_at,singleton_on}'::text[]
							as stored,
						case when run_at > '2029-01-01' then run_at end as run_at,
						abs(extract(epoch from run_at - created_at)) < 5 as due_now
					from pgconductor._private_executions e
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
		// Nearly every round shares a statement, and none fell back to single ones
		expect(together.mock.calls.length).toBeGreaterThan(rounds / 2);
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

	/** Enough calls to share a statement */
	const keys = Array.from({ length: 12 }, (_, i) => `k${String(i).padStart(2, "0")}`);

	test("a call the database refuses fails alone", async () => {
		const db = await installed();
		const { id, call } = await claimed(db);
		const together = vi.spyOn(db.client, "startExecutions");
		const starting = starter(db.client);
		const circular = call("circular");
		const loop: { self?: object } = {};
		loop.self = loop;
		Object.assign(circular.spec, { payload: loop });
		const refused = [
			call("unknown-queue", { queue: "missing" }),
			call("nul", { payload: { text: "\u0000" } }),
			call("invalid-date", { run_at: new Date(Number.NaN) }),
			circular,
		];
		const results = await Promise.allSettled(
			[...keys.map((key) => call(key)), ...refused].map((args) => starting.start(args)),
		);
		expect(together).toHaveBeenCalledTimes(1);
		expect(results.map(({ status }) => status)).toEqual([
			...keys.map(() => "fulfilled"),
			...refused.map(() => "rejected"),
		]);
		const steps = await db.sql<{ key: string }[]>`
			select key from pgconductor._private_steps where execution_id = ${id} order by key
		`;
		expect(steps.map(({ key }) => key)).toEqual(keys);
	});

	test("few calls, and calls with a dedupe key of their own, use their own statements", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const together = vi.spyOn(db.client, "startExecutions");
		await startAll(
			db.client,
			keys.slice(0, 9).map((key) => call(key)),
		);
		const own = await startAll(
			db.client,
			keys.map((key) => call(`own-${key}`, { dedupe_key: "shared" })),
		);
		expect(together).not.toHaveBeenCalled();
		expect(own.filter((row) => row?.started)).toHaveLength(1);
		expect(new Set(own.map((row) => row?.id)).size).toBe(1);
	});

	test("a step key used twice at once starts what the first call names", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const twice = call("k00", { task_key: "more", dedupe_key: "other" });
		const started = await startAll(db.client, [...keys.map((key) => call(key)), twice]);
		expect(started.at(-1)).toEqual(started[0]);
		const rows = await db.sql`
			select id from pgconductor._private_executions where task_key in ('work', 'more')
		`;
		expect(rows).toHaveLength(keys.length);
	});

	test("a lost response starts no second executions, also when some were removed since", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const client = new DatabaseClient({
			sql: loseFirstResponse(db.sql, "started_executions", {
				// One completed and was removed (removeOnComplete), one was cancelled
				beforeLoss: async () => {
					await db.sql`delete from pgconductor._private_executions where payload->>'key' = 'k00'`;
					await db.sql`
						select pgconductor.cancel_execution(id) from pgconductor._private_executions
						where payload->>'key' = 'k01'
					`;
				},
			}),
			logger: new DefaultLogger(),
		});
		const started = await startAll(
			client,
			keys.map((key) => call(key)),
		);
		const rows = await db.sql<{ id: string }[]>`
			select id from pgconductor._private_executions where task_key = 'work' order by payload->>'key'
		`;
		expect(started.every((row) => row?.started)).toBe(true);
		expect(started.slice(1).map((row) => row?.id)).toEqual(rows.map(({ id }) => id));
	});

	test("large payloads are split over statements", async () => {
		const db = await installed();
		const { call } = await claimed(db);
		const together = vi.spyOn(db.client, "startExecutions");
		const text = "x".repeat(10 * 1024);
		const started = await startAll(
			db.client,
			Array.from({ length: 50 }, (_, i) => call(`k${i}`, { payload: { text } })),
		);
		expect(new Set(started.map((row) => row?.id)).size).toBe(50);
		expect(together).toHaveBeenCalledTimes(2);
	});

	// Each writer runs while the calls hold the starting execution, uncommitted. What it leaves must
	// not depend on whether the calls shared a statement.
	describe.each([
		{ statements: "a shared statement", atOnce: true },
		{ statements: "statements of their own", atOnce: false },
	])("writers waiting for $statements", ({ atOnce }) => {
		async function during(write: (session: Session, parent: StartExecutionArgs) => unknown) {
			const db = await installed();
			const { id, call } = await claimed(db);
			const a = await openSession(db);
			const b = await openSession(db);
			try {
				const client = new DatabaseClient({ sql: a.sql, logger: new DefaultLogger() });
				const together = vi.spyOn(client, "startExecutions");
				const calls = keys.map((key) => call(key, {}, true));
				await a.sql`begin`;
				if (atOnce) await startAll(client, calls);
				else for (const args of calls) await client.startExecution(args);
				expect(together).toHaveBeenCalledTimes(atOnce ? 1 : 0);
				const written = outcome(Promise.resolve(write(b, call("writer"))));
				await waitUntilBlocked(db.sql, b, a);
				await a.sql`commit`;
				expect(await written).toBe("ok");
			} finally {
				await Promise.allSettled([a.end(), b.end()]);
			}
			const [parent] = await db.sql`
				select cancelled, signal_count, failed_at is not null as failed
				from pgconductor._private_executions where id = ${id}
			`;
			const children = await db.sql<{ cancelled: boolean; failed: boolean }[]>`
				select cancelled, failed_at is not null as failed
				from pgconductor._private_executions where parent_execution_id = ${id}
			`;
			return { parent, children };
		}

		test("a signal is stored after them", async () => {
			const { parent, children } = await during(
				({ sql }, { executionId }) =>
					sql`select pgconductor.signal_execution(${executionId}::uuid, 'n'::text, 'id'::text)`,
			);
			expect(parent).toMatchObject({ signal_count: 1, failed: false });
			expect(children).toHaveLength(keys.length);
		});

		test("a cancellation flags the starting execution", async () => {
			const { parent, children } = await during(
				({ sql }, { executionId }) =>
					sql`select pgconductor.cancel_execution(${executionId}::uuid)`,
			);
			expect(parent).toMatchObject({ cancelled: true, failed: false });
			expect(children).toHaveLength(keys.length);
		});

		test("a permanent failure cancels all they started with cancelWithParent", async () => {
			const { parent, children } = await during(
				({ sql }, { executionId, orchestratorId, claimToken }) =>
					settle(sql, orchestratorId, [
						{
							execution_id: executionId,
							claim_token: claimToken,
							task_key: "parent",
							status: "permanently_failed",
							error: "failed",
						},
					]),
			);
			expect(parent).toMatchObject({ failed: true });
			expect(children).toHaveLength(keys.length);
			expect(children.every(({ failed, cancelled }) => failed && cancelled)).toBe(true);
		});
	});

	test("starts nothing when the claim ends while the statement waits for it", async () => {
		const db = await installed();
		const { id, call } = await claimed(db);
		const a = await openSession(db);
		const b = await openSession(db);
		try {
			await a.sql`begin`;
			await a.sql`
				update pgconductor._private_executions set locked_by = null, locked_at = null, claim_token = null
				where id = ${id}
			`;
			const client = new DatabaseClient({ sql: b.sql, logger: new DefaultLogger() });
			const starting = startAll(
				client,
				keys.map((key) => call(key)),
			);
			await waitUntilBlocked(db.sql, b, a);
			await a.sql`commit`;
			expect(await starting).toEqual(keys.map(() => null));
		} finally {
			await Promise.allSettled([a.end(), b.end()]);
		}
		const rows = await db.sql`
			select id from pgconductor._private_executions where task_key = 'work'
		`;
		expect(rows).toHaveLength(0);
	});
});
