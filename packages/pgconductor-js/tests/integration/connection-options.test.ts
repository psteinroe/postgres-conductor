import { once } from "node:events";
import net from "node:net";
import pg from "pg";
import { afterAll, beforeAll, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { Connections, createPool } from "../../src/lib/connections";
import { sql } from "../../src/lib/sql";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { createTestClock } from "../../src/testing";
import { TestDatabasePool } from "../fixtures/test-database";
import { within } from "../test-utils";

// What the app decides about its connections: their transaction, options and type parsers

let databases: TestDatabasePool;

beforeAll(async () => {
	databases = await TestDatabasePool.create();
});

afterAll(async () => {
	await databases?.destroy();
});

const options = { prepare: true, onIdleError: () => {} };
const pid = sql<[{ pid: number }]>`select pg_backend_pid() as pid`;

test("a conductor on a client does not migrate, which would commit the caller's transaction", async () => {
	const db = await databases.child();
	await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
	await db.sql`create table orders (id int primary key)`;
	// one migration behind
	await db.sql`
		delete from pgconductor.schema_migrations
		where version = (select max(version) from pgconductor.schema_migrations)
	`;

	const client = await db.pool.connect();
	try {
		await client.query("begin");
		await client.query("insert into orders (id) values (1)");
		await expect(Conductor.create({ client, context: {} }).ensureInstalled()).rejects.toThrow(
			"client",
		);
		await client.query("rollback");
	} finally {
		client.release();
	}
	expect(await db.sql`select id from orders`).toEqual([]);
});

test("a missing password fails start() instead of being retried", async ({ skip }) => {
	const db = await databases.child();
	const url = new URL(db.url);
	url.password = "wrong";
	const probe = new pg.Client({ connectionString: url.href });
	const isAccepted = await probe.connect().then(
		() => true,
		() => false,
	);
	await probe.end();
	skip(isAccepted, "this server asks for no password, like the shared one of tools/devenv");
	url.password = "";
	const conductor = Conductor.create({ connectionString: url.href, context: {} });
	const orchestrator = Orchestrator.create({ conductor, handleSignals: false });
	const started = orchestrator.start();
	started.catch(() => {});
	try {
		expect(await within(started, 3_000)).toBe("done");
		await expect(started).rejects.toThrow("password");
	} finally {
		await orchestrator.stop();
		await conductor.close();
	}

	// Dropping a database waits for every connection that is still logging in, up to a minute
	expect(await within(db.destroy(), 5_000)).toBe("done");
});

test("a statement the app's query_timeout gave up on takes its connection with it", async () => {
	const db = await databases.child();
	const pool = new pg.Pool({ connectionString: db.url, max: 1, query_timeout: 300 });
	const connections = Connections.of(pool, options);
	const [before] = await connections.run(pid);
	await expect(connections.run(sql`select pg_sleep(2)`)).rejects.toThrow("Query read timeout");
	const [after] = await connections.run(pid);
	expect(after.pid).not.toBe(before.pid);

	// the same in a transaction, which has no use for a rollback on that connection
	const slow = connections.transaction((run) => run(sql`select pg_sleep(2)`));
	await expect(slow).rejects.toThrow("Query read timeout");
	const [last] = await connections.run(pid);
	expect(last.pid).not.toBe(after.pid);
	await pool.end();
});

test("the connect timeout bounds connecting, not the wait for a free connection", async () => {
	const db = await databases.child();
	const pool = createPool(`${db.url}?max=1`, 200);
	const connections = Connections.of(pool, options);
	const busy = connections.run(sql`select pg_sleep(0.6)`);
	const [row] = await connections.run(sql<[{ n: number }]>`select 1 as n`);
	expect(row.n).toBe(1);
	await busy;
	await connections.close();

	const silent = net.createServer(() => {}).listen(0, "127.0.0.1");
	await once(silent, "listening");
	const { port } = silent.address() as net.AddressInfo;
	const unanswered = createPool(`postgres://postgres:secret@127.0.0.1:${port}/none`, 200);
	for (const each of [
		Connections.of(unanswered, options),
		Connections.of(unanswered, options).own(),
	]) {
		await expect(each.run(pid)).rejects.toMatchObject({ code: "CONNECT_TIMEOUT" });
		await each.close();
	}
	silent.close();
});

test("the type parsers an app sets for itself do not reach a conductor's results", async () => {
	const db = await databases.child();
	const { builtins } = pg.types;
	const changed: number[] = [
		builtins.BOOL,
		builtins.INT4,
		builtins.INT8,
		builtins.FLOAT8,
		builtins.TEXT,
		builtins.UUID,
		builtins.JSON,
		builtins.JSONB,
		builtins.TIMESTAMPTZ,
		1009, // text[]
	];
	const parsers = changed.map((oid) => [oid, pg.types.getTypeParser(oid)] as const);

	// The fixture reads with the parsers as they were
	const clock = createTestClock(db.pool);
	const task = defineTask({
		name: "typed",
		payload: z.object({ n: z.number() }),
		returns: z.object({ ok: z.boolean() }),
	});
	const conductor = Conductor.create({ pool: db.pool, tasks: [task], context: {}, clock });
	await conductor.ensureInstalled();
	try {
		for (const oid of changed) pg.types.setTypeParser(oid, (value: string) => `app:${value}`);
		await clock.set(new Date("2024-01-01T12:00:00Z"));
		expect(clock.now().getUTCFullYear()).toBe(2024);

		const seen: unknown[] = [];
		const handler = conductor.createTask(
			{ name: "typed" },
			{ invocable: true },
			async (event, ctx) => {
				seen.push(event.payload, await ctx.step("twice", () => ({ n: 2 })));
				return { ok: true };
			},
		);
		const id = await conductor.invoke({ name: "typed" }, { n: 1 });
		await Orchestrator.create({ conductor, tasks: [handler], handleSignals: false }).drain();

		expect(seen).toEqual([{ n: 1 }, { n: 2 }]);
		const [row] = await Connections.of(db.pool, options).run(
			sql<[{ names: string[] }]>`select array['a', 'b,c', null]::text[] as names`,
		);
		expect(row.names).toEqual(["a", "b,c", null]);
		const execution = await conductor.getExecution(id);
		expect(execution).toMatchObject({ id, status: "completed", result: { ok: true }, listens: [] });
		expect(execution?.createdAt).toBeInstanceOf(Date);
	} finally {
		for (const [oid, parser] of parsers) pg.types.setTypeParser(oid, parser);
	}
});

test("fake time outlives the connection it was set on, which a cancelled statement closes", async () => {
	const db = await databases.child();
	await db.clock.set(new Date("2024-01-01T12:00:00Z"));
	const [before] = await db.sql<{ pid: number }[]>`select pg_backend_pid() as pid`;
	const connections = Connections.of(db.pool, options);
	const cancelled = connections.run(sql`select pg_sleep(30)`, {
		deadline: AbortSignal.timeout(100),
	});
	await expect(cancelled).rejects.toThrow("timeout");
	const [after] = await db.sql<{ pid: number; year: number }[]>`
		select pg_backend_pid() as pid,
			extract(year from pgconductor._private_current_time())::int as year
	`;
	expect(after?.pid).not.toBe(before?.pid);
	expect(after?.year).toBe(2024);
});
