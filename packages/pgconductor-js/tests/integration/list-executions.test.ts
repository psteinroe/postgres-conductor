import { z } from "zod";
import { afterAll, afterEach, beforeAll, describe, expect, expectTypeOf, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

const requestDefinition = defineTask({
	name: "request",
	payload: z.object({ id: z.string(), owner: z.string(), wait: z.boolean() }),
	returns: z.object({ done: z.string() }),
});

describe("listing executions", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60_000);

	afterEach(async () => {
		await Promise.all(databases.map((database) => database.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	test("lists a task's executions with their payloads, open ones and by payload fields", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([requestDefinition]),
			context: {},
		});
		// Requests that wait stay open, suspended at their sleep; the others complete.
		const task = conductor.createTask(
			{ name: "request" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name !== "pgconductor.invoke") throw new Error("unexpected event");
				if (event.payload.wait) await ctx.sleep("wait", "1h");
				return { done: event.payload.id };
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});
		await conductor.ensureInstalled();

		const first = await conductor.invoke(
			{ name: "request" },
			{ id: "r1", owner: "ann", wait: true },
		);
		await conductor.invoke({ name: "request" }, { id: "r2", owner: "bea", wait: true });
		await conductor.invoke({ name: "request" }, { id: "r3", owner: "ann", wait: false });
		await orchestrator.drain();

		const all = await conductor.listExecutions({ task: { name: "request" } });
		expect(all.map((execution) => execution.payload.id)).toEqual(["r1", "r2", "r3"]);
		expect(all.map((execution) => execution.status)).toEqual(["pending", "pending", "completed"]);
		expect(all[2]?.result).toEqual({ done: "r3" });

		const open = await conductor.listExecutions({ task: { name: "request" }, open: true });
		expect(open.map((execution) => execution.payload.id)).toEqual(["r1", "r2"]);

		const ann = await conductor.listExecutions({
			task: { name: "request" },
			where: { owner: "ann" },
			open: true,
		});
		expect(ann.map((execution) => execution.id)).toEqual([first]);

		expect(
			await conductor.listExecutions({ task: { name: "request" }, offset: 1, limit: 1 }),
		).toMatchObject([{ payload: { id: "r2" } }]);
		const newest = await conductor.listExecutions({ task: { name: "request" }, order: "desc" });
		expect(newest.map((execution) => execution.payload.id)).toEqual(["r3", "r2", "r1"]);
		expect((await conductor.getExecution(first))?.payload).toEqual({
			id: "r1",
			owner: "ann",
			wait: true,
		});
	});

	test("filters by metadata, and shows where an execution waits and the steps it saved", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([requestDefinition]),
			metadata: z.object({ origin: z.object({ thread: z.string() }), tenant: z.string() }),
			context: {},
		});
		const task = conductor.createTask(
			{ name: "request" },
			{ invocable: true },
			async (event, ctx) => {
				if (event.name !== "pgconductor.invoke") throw new Error("unexpected event");
				for (let i = 0; i < 12; i++) await ctx.step(`step-${i}`, () => i);
				if (event.payload.wait) {
					await ctx.waitForAny("approval", { approved: { signal: "approve" } }, { timeout: "1h" });
				}
				return { done: event.payload.id };
			},
		);
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 10, flushIntervalMs: 10 },
		});
		await conductor.ensureInstalled();

		const waiting = await conductor.invoke(
			{ name: "request" },
			{ id: "r1", owner: "ann", wait: true },
			{ metadata: { origin: { thread: "t1" }, tenant: "acme" } },
		);
		await conductor.invoke(
			{ name: "request" },
			{ id: "r2", owner: "ann", wait: false },
			{ metadata: { origin: { thread: "t2" }, tenant: "acme" } },
		);
		await orchestrator.drain();

		const t1 = await conductor.listExecutions({
			task: { name: "request" },
			metadata: { origin: { thread: "t1" } },
			open: true,
		});
		expect(t1.map((execution) => execution.id)).toEqual([waiting]);
		expectTypeOf(t1[0]?.metadata).toEqualTypeOf<
			{ origin: { thread: string }; tenant: string } | null | undefined
		>();
		expect(t1[0]?.metadata).toEqual({ origin: { thread: "t1" }, tenant: "acme" });
		expect(t1[0]?.waitingStepKey).toBe("approval");

		const acme = await conductor.listExecutions({
			task: { name: "request" },
			metadata: { tenant: "acme" },
			where: { owner: "ann" },
		});
		expect(acme.map((execution) => execution.payload.id)).toEqual(["r1", "r2"]);
		expect(acme[1]?.waitingStepKey).toBeNull();
		expect(
			await conductor.listExecutions({ task: { name: "request" }, metadata: { tenant: "globex" } }),
		).toEqual([]);
		expect((await conductor.getExecution(waiting))?.waitingStepKey).toBe("approval");

		expect(await conductor.getSteps(waiting)).toEqual({
			count: 12,
			recent: [2, 3, 4, 5, 6, 7, 8, 9, 10, 11].map((i) => `step-${i}`),
		});
		expect(await conductor.getSteps(waiting, { limit: 2 })).toEqual({
			count: 12,
			recent: ["step-10", "step-11"],
		});
		expect(await conductor.getSteps("00000000-0000-0000-0000-000000000000")).toEqual({
			count: 0,
			recent: [],
		});
	});

	test("the open metadata filter reads one partition through the open executions' index", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([requestDefinition]),
			context: {},
		});
		await conductor.ensureInstalled();
		await db.sql`insert into pgconductor._private_queues (name) values ('default'), ('other') on conflict do nothing`;

		const query = new QueryBuilder(db.sql).buildListExecutions({
			task: { key: "request", queue: "default" },
			metadata: { tenant: "acme" },
			open: true,
			order: "asc",
			limit: 100,
			offset: 0,
		});
		await db.sql`set enable_seqscan = off`;
		await db.sql`set plan_cache_mode = force_generic_plan`;
		const { string } = await query.describe();
		await db.sql.unsafe(`prepare list as ${string}`);
		const plan = await db.sql.unsafe<{ "QUERY PLAN": string }[]>(
			`explain execute list('request', 'default', '{"tenant": "acme"}', 100, 0)`,
		);
		const text = plan.map((row) => row["QUERY PLAN"]).join("\n");
		expect(text).toMatch(/_task_key_queue_created_at_id_idx/);
		// pruned to the default partition
		expect(text.match(/ on executions_/g)).toHaveLength(1);
	});

	async function seeded() {
		const db = await pool.child();
		databases.push(db);
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
		await db.sql`insert into pgconductor._private_queues (name) values ('default'), ('other') on conflict do nothing`;
		// Of ten rows three are open, one of them running, six completed and one failed. Rows are
		// stored out of time order, and three share each time, so the id decides between them.
		await db.sql`
			insert into pgconductor._private_executions
				(id, task_key, queue, created_at, completed_at, failed_at, locked_at, locked_by, payload, metadata)
			select md5(i::text)::uuid, case when i % 4 = 0 then 'it''s \\ other' else 'request' end, queue, at,
				case when i % 10 > 3 then at end, case when i % 10 = 3 then at end,
				case when i % 10 = 0 then at end, case when i % 10 = 0 then gen_random_uuid() end,
				jsonb_build_object('group', i % 7), jsonb_build_object('tenant', i % 3)
			from (values ('default'), ('other')) queues(queue),
				generate_series(1, 3000) i,
				lateral (select timestamptz '2024-01-01' + (i * 7919 % 3000) / 3 * interval '1 second' as at) t
		`;
		await db.sql`analyze pgconductor._private_executions`;
		return db;
	}

	// The reference is the query as it was before open and ended executions were read separately
	test("random pages equal those of one sort over all executions of the task", async () => {
		const db = await seeded();
		let state = 42;
		const random = (below: number) => {
			state = (state * 1103515245 + 12345) % 2 ** 31;
			return Math.floor((state / 2 ** 31) * below);
		};
		let listed = 0;
		for (let i = 0; i < 300; i++) {
			const task = {
				key: ["request", "it's \\ other", "absent"][random(10) % 3] || "request",
				queue: random(4) ? "default" : "other",
			};
			const where = random(3) ? undefined : { group: random(8) };
			const metadata = random(3) ? undefined : { tenant: random(4) };
			const open = random(3) === 0;
			const order = random(2) ? "asc" : "desc";
			const limit = random(60);
			const offset = random(2) ? random(50) : random(2600);
			const direction = order === "desc" ? db.sql`desc` : db.sql`asc`;
			const expected = await db.sql<{ id: string }[]>`
				select id from pgconductor._private_executions
				where task_key = ${task.key} and queue = ${task.queue}
					${open ? db.sql`and completed_at is null and failed_at is null` : db.sql``}
					${where ? db.sql`and payload @> ${db.sql.json(where)}` : db.sql``}
					${metadata ? db.sql`and metadata @> ${db.sql.json(metadata)}` : db.sql``}
				order by created_at ${direction}, id ${direction}
				limit ${limit} offset ${offset}
			`;
			const args = { task, where, metadata, open, order, limit, offset } as const;
			const page = await db.client.listExecutions(args);
			expect(
				page.map((row) => row.id),
				JSON.stringify(args),
			).toEqual(expected.map((row) => row.id));
			listed += page.length;
		}
		expect(listed).toBeGreaterThan(2_000);
	}, 30_000);

	// Table blocks are counted in the statement's transaction, so no other statement adds to them
	test.each(["force_custom_plan", "force_generic_plan"])(
		"a page does not read the task's other executions (%s)",
		async (mode) => {
			const db = await seeded();
			const [before] = await db.sql<{ pages: number }[]>`
				select sum(relpages)::int as pages from pg_class where relname like 'executions\\_default%'
			`;
			expect(before?.pages).toBeGreaterThan(50);
			await db.sql.unsafe(`set plan_cache_mode = ${mode}`);
			const blocks = await db.sql.begin(async (tx) => {
				const fetched = async () => {
					const [row] = await tx<{ blocks: number }[]>`
						select sum(pg_stat_get_xact_blocks_fetched(oid))::int as blocks
						from pg_class where relname like 'executions\\_default%'
					`;
					if (!row) throw new Error("expected the partition of the default queue");
					return row.blocks;
				};
				const start = await fetched();
				const page = await new QueryBuilder(tx).buildListExecutions({
					task: { key: "request", queue: "default" },
					order: "desc",
					limit: 5,
					offset: 0,
				});
				expect(page).toHaveLength(5);
				return (await fetched()) - start;
			});
			expect(blocks).toBeLessThan(30);
		},
	);
});
