import type { Sql } from "postgres";
import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineEvent } from "../../src/event-definition";
import { Orchestrator } from "../../src/orchestrator";
import { QueryBuilder } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { install, openSession, outcome, type Session } from "../fixtures/sessions";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

describe("queue partitions", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];
	const sessions: Session[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.allSettled(sessions.map((session) => session.end()));
		sessions.length = 0;
		await Promise.all(databases.map((db) => db.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function executeOnEachQueue(db: TestDatabase, queues: string[]) {
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema(queues.map((queue) => defineTask({ name: "work", queue }))),
			context: {},
		});
		const executed: string[] = [];
		const orchestrator = Orchestrator.create({
			conductor,
			workers: queues.map((queue) =>
				conductor.createWorker({
					queue,
					tasks: [
						conductor.createTask({ name: "work", queue }, { invocable: true }, async () => {
							executed.push(queue);
						}),
					],
					config: { pollIntervalMs: 10, flushIntervalMs: 10 },
				}),
			),
		});
		await orchestrator.start();
		for (const queue of queues) {
			await conductor.invoke({ name: "work", queue }, {});
		}
		await waitForCondition(() => executed.length === queues.length);
		await orchestrator.stop();
		expect(executed.toSorted()).toEqual(queues.toSorted());
	}

	test("queues that differ only in '-' and '_' get separate partitions", async () => {
		const db = await pool.child();
		databases.push(db);

		await executeOnEachQueue(db, ["a-b", "a_b"]);
	}, 30_000);

	test("long queue names with a shared prefix get separate partitions", async () => {
		const db = await pool.child();
		databases.push(db);
		const prefix = "a".repeat(70);

		await executeOnEachQueue(db, [`${prefix}-first`, `${prefix}-second`]);
	}, 30_000);

	// claims and settlement inline the queue name as a literal
	test("claims and settles executions of queues whose names need quoting", async () => {
		const db = await pool.child();
		databases.push(db);
		const queues = ["it's", "back\\'slash"];

		await executeOnEachQueue(db, queues);

		const rows = await db.sql<{ queue: string }[]>`
			select queue from pgconductor._private_executions where completed_at is not null
		`;
		expect(rows.map((row) => row.queue).toSorted()).toEqual(queues.toSorted());
	}, 30_000);

	async function openSessions(db: TestDatabase) {
		const holder = await openSession(db);
		const other = await openSession(db);
		sessions.push(holder, other);
		return { holder: holder.sql, other: other.sql };
	}

	function register(db: TestDatabase, queueName: string) {
		return db.client.registerWorker(
			{ queueName, taskSpecs: [], cronSchedules: [], eventSubscriptions: [] },
			{ signal: new AbortController().signal },
		);
	}

	test("a new queue's partition is the one Postgres creates as a partition", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const queues = ["attached", "it's \"q\\u"];
		for (const queue of queues) await register(db, queue);
		await db.sql.unsafe(`
			create table pgconductor.reference partition of pgconductor._private_executions
			for values in ('reference') with (fillfactor=70)
		`);

		// Everything the catalogs say about a partition; idx_* are the indexes only partitions have
		const describePartition = async (queue: string) => {
			const [row] = await db.sql<[{ relation: string; description: unknown }]>`
				with part as (
					select c.*, c.oid::regclass::text as name
					from pg_class c
					where c.relispartition and c.relkind = 'r'
						and (c.relname = ${queue} or c.relname like '%\\_' || left(md5(${queue}), 8))
				)
				select part.name as relation, jsonb_build_object(
					'table', jsonb_build_array(relowner, relacl, reloptions, relam, reltablespace, relpersistence,
						relreplident, relrowsecurity, relforcerowsecurity, relnatts, relchecks, relhastriggers),
					'columns', (
						select jsonb_agg(jsonb_build_array(attnum, attname, atttypid, atttypmod, attcollation,
							attnotnull, attgenerated, attidentity, attstorage, attcompression, attstattarget, attacl,
							attislocal, attinhcount, attisdropped, pg_get_expr(d.adbin, d.adrelid)) order by attnum)
						from pg_attribute a
						left join pg_attrdef d on d.adrelid = a.attrelid and d.adnum = a.attnum
						where a.attrelid = part.oid and attnum > 0
					),
					'constraints', (
						select jsonb_agg(v order by v::text) from (
							select jsonb_build_array(contype, conrelid = part.oid, convalidated, condeferrable, conislocal,
								coninhcount, connoinherit, confdeltype, conkey, confkey, conparentid,
								case when conrelid <> part.oid then conrelid::regclass::text end,
								replace(pg_get_constraintdef(oid), part.name, 'part')) as v
							from pg_constraint where part.oid in (conrelid, confrelid)
						) constraints
					),
					'indexes', (
						select jsonb_agg(v order by v::text) from (
							select jsonb_build_array(indisunique, indisprimary, indisvalid, inhparent::regclass::text,
								regexp_replace(pg_get_indexdef(indexrelid), '^.* USING ', '')) as v
							from pg_index left join pg_inherits on inhrelid = indexrelid
							where indrelid = part.oid and indexrelid::regclass::text not like 'pgconductor.idx\\_%'
						) indexes
					),
					'triggers', (
						select jsonb_agg(v order by v::text) from (
							select jsonb_build_array(tgfoid::regproc, tgtype, tgenabled, tgisinternal,
								tgconstrrelid::regclass::text, tgdeferrable) as v
							from pg_trigger where tgrelid = part.oid
						) triggers
					)
				) as description
				from part
			`;
			return row.description;
		};

		const reference = await describePartition("reference");
		for (const queue of queues) expect(await describePartition(queue)).toEqual(reference);
	}, 30_000);

	test("a new queue waits for no transaction that read or invoked, and holds up no other queue", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const { holder, other } = await openSessions(db);
		await holder`begin`;
		await holder`select * from pgconductor.queue_stats`;
		await holder`select pgconductor.invoke('parent')`;

		await db.sql`begin`;
		await db.sql`set local lock_timeout = '5s'`;
		await register(db, "added");
		// its transaction still open: an invocation of another queue does not wait for it either
		await other`set lock_timeout = '5s'`;
		await other`select pgconductor.invoke('parent')`;
		await db.sql`commit`;
		await holder`commit`;

		await other`select pgconductor.invoke('work', 'added')`;
		const rows = await db.sql<{ queue: string; count: number }[]>`
			select queue, count(*)::int from pgconductor._private_executions group by queue order by queue
		`;
		expect([...rows]).toEqual([
			{ queue: "added", count: 1 },
			{ queue: "default", count: 2 },
		]);
	}, 30_000);

	test("a new queue gives way to an open transaction that signalled, and is registered after it", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const { holder, other } = await openSessions(db);
		await holder`begin`;
		const [{ id }] = await holder<[{ id: string }]>`
			select id from pgconductor.signal_with_start(
				p_task_key => 'parent', p_queue => 'default', p_key => 'k', p_id => '1', p_name => 's'
			)
		`;

		let registered = false;
		// one statement: it tries again itself, without the client's growing backoff
		const registering = outcome(
			other`insert into pgconductor._private_queues (name) values ('added')`,
		).then((result) => {
			registered = true;
			return result;
		});
		// writes of other queues go on, each held up by one attempt at most
		await db.sql`set lock_timeout = '5s'`;
		for (let signal = 0; signal < 20; signal++) {
			await db.sql`
				select pgconductor.signal_with_start(
					p_task_key => 'parent', p_queue => 'default', p_key => 'other', p_id => ${`${signal}`}, p_name => 's'
				)
			`;
		}
		// needs a table that the registration may have locked while it waits for the holder's
		const step = await outcome(
			holder`
				insert into pgconductor._private_steps (execution_id, queue, key) values (${id}, 'default', 'step')
			`,
		);
		expect(registered).toBe(false);
		await holder`commit`;

		expect(step).toBe("ok");
		expect(await registering).toBe("ok");
		// the bound ends with the transaction
		const [{ lock_timeout }] = await other<[{ lock_timeout: string }]>`show lock_timeout`;
		expect(lock_timeout).toBe("0");
	}, 30_000);

	test("a new queue behind a transaction that stays open fails for the client to try again", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const { holder, other } = await openSessions(db);
		await holder`begin`;
		await holder`lock table pgconductor._private_steps in row exclusive mode`;

		const result = await outcome(
			other`insert into pgconductor._private_queues (name) values ('added')`,
		);

		expect(result).toMatch(/^55P03/);
	}, 30_000);

	test("the rest of a registration that added a queue does not hold up other queues while it waits", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		await register(db, "dead-letters");
		const holder = await openSession(db);
		const other = await openSession(db);
		sessions.push(holder, other);
		const [{ id }] = await other.sql<[{ id: string }]>`select id from pgconductor.invoke('parent')`;
		const [{ pid }] = await db.sql<[{ pid: number }]>`select pg_backend_pid() as pid`;
		await holder.sql`begin`;
		await holder.sql`
			select 1 from pgconductor._private_queues where name = 'dead-letters' for update
		`;

		// attaches the partition of the new queue, then waits for the row of its dead letter queue
		const registered = db.client.registerWorker(
			{
				queueName: "added",
				taskSpecs: [
					{
						key: "work",
						queue: "added",
						deadLetterQueue: "dead-letters",
						deadLetterTaskKey: "dead",
					},
				],
				cronSchedules: [],
				eventSubscriptions: [],
			},
			{ signal: new AbortController().signal },
		);
		await waitForCondition(async () => {
			const [{ blocked }] = await holder.sql<[{ blocked: boolean }]>`
				select ${holder.pid}::int = any(pg_blocking_pids(${pid}::int)) as blocked
			`;
			return blocked;
		}, 10_000);
		await other.sql`set lock_timeout = '5s'`;
		const step = await outcome(
			other.sql`
				insert into pgconductor._private_steps (execution_id, queue, key) values (${id}, 'default', 'step')
			`,
		);
		await holder.sql`commit`;

		expect(step).toBe("ok");
		expect(await registered).toEqual([]);
	}, 30_000);

	test("a later change of the executions table reaches the partition of a new queue, and dropping the queue removes it", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		await register(db, "added");
		await db.sql.unsafe(`
			alter table pgconductor._private_executions
				add column extra integer not null default 7, add constraint extra_positive check (extra > 0);
			create index extra_index on pgconductor._private_executions (extra);
			alter table pgconductor._private_executions drop column last_error;
			alter table pgconductor._private_executions drop constraint chk_executions_event_delivery_parent;
		`);

		const shapes = await db.sql<{ columns: string[]; checks: string[]; indexes: number }[]>`
			select
				(select array_agg(attname::text order by attname) from pg_attribute
					where attrelid = c.oid and attnum > 0 and not attisdropped) as columns,
				(select array_agg(conname::text order by conname) from pg_constraint
					where conrelid = c.oid and contype = 'c') as checks,
				(select count(*)::int from pg_index where indrelid = c.oid) as indexes
			from pg_class c
			where c.relkind = 'r' and c.relispartition and c.relname like 'executions\\_%'
		`;
		expect(shapes).toHaveLength(3);
		expect(shapes[0]?.columns).toContain("extra");
		expect(shapes[0]?.columns).not.toContain("last_error");
		expect(shapes[0]?.checks).toEqual(["extra_positive"]);
		for (const shape of shapes) expect(shape).toEqual(shapes[0]);

		await db.sql`select pgconductor.drop_queue('added')`;
		const left = await db.sql`select 1 from pg_class where relname like '%executions\\_added%'`;
		expect(left).toHaveLength(0);
	}, 30_000);

	// a signal is stored before the step it resolves: a registration holding steps while it waits for
	// signals would block the transaction it waits for, so under steady signals it would never finish
	test("a new queue holds no other table while it waits for a transaction that signalled", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const holder = await openSession(db);
		const other = await openSession(db);
		sessions.push(holder, other);
		await holder.sql`begin`;
		await holder.sql`
			select pgconductor.signal_with_start(
				p_task_key => 'parent', p_queue => 'default', p_key => 'k', p_id => '1', p_name => 's'
			)
		`;

		const registering = outcome(
			other.sql`insert into pgconductor._private_queues (name) values ('added')`,
		);
		let locks: { table: string; granted: boolean }[] = [];
		await waitForCondition(async () => {
			locks = await db.sql<{ table: string; granted: boolean }[]>`
				select relation::regclass::text as table, granted from pg_locks
				where pid = ${other.pid} and mode = 'ShareRowExclusiveLock'
					and relation::regclass::text like 'pgconductor.\\_private\\_%'
			`;
			return locks.some(({ granted }) => !granted);
		}, 20_000);
		await holder.sql`commit`;
		expect(await registering).toBe("ok");

		expect([...locks]).toEqual([
			{ table: "pgconductor._private_execution_signals", granted: false },
		]);
	}, 30_000);

	test("new queues registered at the same time all get their partition", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const { holder, other } = await openSessions(db);
		const queues = ["one", "two"];
		const add = (sql: Sql, names: string[]) =>
			outcome(sql`
				insert into pgconductor._private_queues (name)
				select name from unnest(${names}::text[]) name order by name on conflict do nothing
			`);

		const results = await Promise.all([
			add(holder, queues),
			add(other, queues),
			add(db.sql, ["three"]),
		]);

		expect(results).toEqual(["ok", "ok", "ok"]);
		const partitions = await db.sql<{ bound: string }[]>`
			select pg_get_expr(relpartbound, oid) as bound from pg_class
			where relispartition and relkind = 'r' order by bound
		`;
		expect(partitions.map(({ bound }) => bound)).toEqual([
			"FOR VALUES IN ('default')",
			"FOR VALUES IN ('one')",
			"FOR VALUES IN ('pgconductor.internal')",
			"FOR VALUES IN ('three')",
			"FOR VALUES IN ('two')",
		]);
	}, 30_000);

	test("a cached claim plan covers only the partition of its queue", async () => {
		const db = await pool.child();
		databases.push(db);
		await executeOnEachQueue(db, ["first", "second"]);
		const orchestratorId = await db.registerOrchestrator();

		// A plan locks every partition it covers, also those it prunes when it runs
		const locked = await db.sql.begin(async (tx) => {
			await tx`set local plan_cache_mode = force_generic_plan`;
			await new QueryBuilder(tx).buildGetExecutions({
				orchestratorId,
				queueName: "first",
				batchSize: 1,
				taskKeys: ["work"],
				held: { ids: [], generation: 1 },
			});
			return await tx<{ partition: string }[]>`
				select distinct c.relname as partition
				from pg_locks l
				join pg_class c on c.oid = l.relation
				where l.pid = pg_backend_pid() and c.relkind = 'r' and c.relname like 'executions\\_%'
			`;
		});

		expect(locked.map((row) => row.partition)).toEqual([
			expect.stringMatching(/^executions_first_/),
		]);
	}, 30_000);

	test("drop_queue drops only the partition of the given queue", async () => {
		const db = await pool.child();
		databases.push(db);

		await executeOnEachQueue(db, ["a-b", "a_b"]);
		await db.sql`
			insert into pgconductor._private_steps (key, execution_id, queue)
			select 'step', id, queue from pgconductor._private_executions
		`;
		await db.sql`select pgconductor.drop_queue('a-b')`;

		const rows = await db.sql<{ queue: string }[]>`
			select distinct queue from pgconductor._private_executions
		`;
		expect(rows.map((row) => row.queue)).toEqual(["a_b"]);
	}, 30_000);

	test("drop_queue removes its subscriptions so other subscribers still receive events", async () => {
		const db = await pool.child();
		databases.push(db);
		const event = defineEvent({ name: "thing.happened", payload: z.object({}) });
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "on-thing", queue: "doomed", payload: z.object({}) }),
				defineTask({ name: "on-thing", payload: z.object({}) }),
			]),
			events: [event],
			context: {},
		});
		const handler = vi.fn(async () => {});
		const config = { pollIntervalMs: 10, flushIntervalMs: 10 };
		const orchestrator = Orchestrator.create({
			conductor,
			workers: [
				conductor.createWorker({
					queue: "doomed",
					tasks: [
						conductor.createTask(
							{ name: "on-thing", queue: "doomed" },
							{ event: "thing.happened" },
							async () => {},
						),
					],
					config,
				}),
				conductor.createWorker({
					queue: "default",
					tasks: [conductor.createTask({ name: "on-thing" }, { event: "thing.happened" }, handler)],
					config,
				}),
			],
		});
		await orchestrator.start();
		await db.sql`select pgconductor.drop_queue('doomed')`;

		await conductor.emit("thing.happened", {});
		await waitForCondition(() => handler.mock.calls.length === 1);
		await orchestrator.stop();

		const rows = await db.sql<{ source: string }[]>`
			select 'task' as source from pgconductor._private_tasks where queue = 'doomed'
			union all
			select 'subscription' from pgconductor._private_custom_event_subscriptions where queue = 'doomed'
		`;
		expect(rows.map((row) => row.source)).toEqual([]);
	}, 30_000);

	test("drop_queue clears dead-letter destinations in the dropped queue", async () => {
		const db = await pool.child();
		databases.push(db);
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: TaskSchemas.fromSchema([
				defineTask({ name: "charge" }),
				defineTask({ name: "failed-charge", queue: "doomed" }),
			]),
			context: {},
		});
		const destination = conductor.createTask(
			{ name: "failed-charge", queue: "doomed" },
			{ invocable: true },
			async () => {},
		);
		const source = conductor.createTask(
			{ name: "charge", maxAttempts: 1, deadLetter: { queue: "doomed", task: destination } },
			{ invocable: true },
			async () => {
				throw new Error("card declined");
			},
		);
		const config = { pollIntervalMs: 10, flushIntervalMs: 10 };
		const orchestrator = Orchestrator.create({
			conductor,
			workers: [
				conductor.createWorker({ queue: "doomed", tasks: [destination], config }),
				conductor.createWorker({ queue: "default", tasks: [source], config }),
			],
		});
		await orchestrator.start();
		await db.sql`select pgconductor.drop_queue('doomed')`;

		await conductor.invoke({ name: "charge" }, {});
		await waitForCondition(async () => {
			const rows = await db.sql`
				select 1 from pgconductor._private_executions
				where task_key = 'charge' and failed_at is not null
			`;
			return rows.length === 1;
		});
		await orchestrator.stop();
	}, 30_000);
});
