// What Postgres Conductor relies on node-postgres for: values, prepared statements, lost
// connections, deadlines and closing
import net from "node:net";
import { Client, Pool, types } from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Connections, type ConnectionOptions } from "../../src/connections";
import { DatabaseClient } from "../../src/database-client";
import type { Logger } from "../../src/lib/logger";
import { json, raw, sql, type Statement } from "../../src/lib/sql";
import { Orchestrator } from "../../src/orchestrator";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition, within } from "../test-utils";

let databases: TestDatabasePool;
const cleanups: (() => unknown)[] = [];

beforeAll(async () => {
	databases = await TestDatabasePool.create();
}, 60000);

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

afterAll(async () => {
	await databases?.destroy();
});

function recordingLogger() {
	const warnings: string[] = [];
	const logger: Logger = {
		info: () => {},
		debug: () => {},
		error: () => {},
		warn: (message) => {
			warnings.push(String(message));
		},
	};
	return { logger, warnings };
}

function connect(options: ConnectionOptions) {
	const { logger, warnings } = recordingLogger();
	const connections = new Connections(options, logger);
	cleanups.push(() => connections.close());
	const run = <T>(statement: Statement<T>, deadline?: AbortSignal) =>
		connections.use((session) => session.run(statement), { signal: deadline });
	return { connections, run, warnings };
}

const backend = sql<[{ pid: number }]>`select pg_backend_pid() as pid`;

async function waitForLockWait(db: TestDatabase, count = 1) {
	await waitForCondition(async () => {
		const rows = await db.sql`
			select 1 from pg_stat_activity
			where datname = current_database() and wait_event_type = 'Lock'
		`;
		return rows.length === count;
	});
}

const running = (db: TestDatabase, text: string) => db.sql<{ pid: number }[]>`
	select pid from pg_stat_activity
	where datname = current_database() and state = 'active' and pid <> pg_backend_pid()
		and query like ${`%${text}%`}
`;

describe("values", () => {
	test("arrive and return as they are, whatever parsers the app sets", async () => {
		const db = await databases.child();
		const { run } = connect({ connectionString: db.url });
		const timestamptz = types.getTypeParser(types.builtins.TIMESTAMPTZ);
		const jsonb = types.getTypeParser(types.builtins.JSONB);
		types.setTypeParser(types.builtins.TIMESTAMPTZ, (value) => value);
		types.setTypeParser(types.builtins.JSONB, (value) => value);
		cleanups.push(() => {
			types.setTypeParser(types.builtins.TIMESTAMPTZ, timestamptz);
			types.setTypeParser(types.builtins.JSONB, jsonb);
		});
		const at = new Date("2024-03-31T01:30:00.123Z");
		const tricky = [`a"b`, "c,d", "\\", "{}", "", "null"];
		const nested = [{ list: [1, "2", null], text: `'"\\` }];
		const [row] = await run(sql`
			select ${at}::timestamptz as at, ${null}::text as nothing, ${false}::boolean as no,
				${tricky}::text[] as texts, ${json(nested)}::jsonb as nested, ${json(null)}::jsonb as json_null,
				${json("text")}::jsonb as json_text, ${1.5}::float8 as fraction,
				9007199254740993::bigint as big, 7::integer as small, array[true, false] as booleans
		`);
		expect(row).toEqual({
			at,
			nothing: null,
			no: false,
			texts: tricky,
			nested,
			json_null: null,
			json_text: "text",
			fraction: 1.5,
			big: "9007199254740993",
			small: 7,
			booleans: [true, false],
		});
	});

	test("undefined is refused instead of stored as null", async () => {
		const db = await databases.child();
		const { run } = connect({ connectionString: db.url });
		const missing: { value?: string } = {};
		// @ts-expect-error undefined is no value
		await expect(run(sql`select ${missing.value}::text`)).rejects.toThrow(
			"undefined is not a value",
		);
		// The connection is free again
		expect(await run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
	});
});

describe("prepared statements", () => {
	const prepared = sql<{ name: string; statement: string }[]>`
		select name, statement from pg_prepared_statements where name like 'pgconductor_%' order by name
	`;

	test("a connection prepares each statement once, under a name that depends only on its text", async () => {
		const db = await databases.child();
		const first = connect({ connectionString: `${db.url}?max=1` });
		const second = connect({ connectionString: `${db.url}?max=1` });
		const names: string[][] = [];
		for (const { run } of [first, second]) {
			for (const n of [1, 2, 3]) await run(sql`select ${n}::integer as n`);
			await run(sql`select ${1}::integer as other`);
			const rows = (await run(prepared)).filter((row) => row.statement.startsWith("select $1"));
			expect(rows).toHaveLength(2);
			names.push(rows.map((row) => row.name));
		}
		expect(names[0]).toEqual(names[1]);
	});

	test("settlement prepares one statement per queue, however many executions it settles", async () => {
		const db = await databases.child();
		const client = new DatabaseClient({
			connectionString: `${db.url}?max=1`,
			logger: recordingLogger().logger,
		});
		cleanups.push(() => client.close());
		await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
		for (const queueName of ["a", "b", "a", "b'\\"]) {
			for (const count of [1, 3]) {
				await client.returnExecutions({
					orchestratorId: crypto.randomUUID(),
					queueName,
					results: Array.from({ length: count }, () => ({
						execution_id: crypto.randomUUID(),
						claim_token: crypto.randomUUID(),
						task_key: "task",
						status: "completed" as const,
					})),
				});
			}
		}
		const rows = await client["connections"].use((session) => session.run(prepared));
		const settlements = rows.filter((row) => row.statement.includes("result_data as ("));
		expect(settlements).toHaveLength(3);
	});

	test("preparedStatements: false prepares none, also on the orchestrator's own connection", async () => {
		const db = await databases.child();
		const { connections, run } = connect({
			connectionString: `${db.url}?max=1`,
			preparedStatements: false,
		});
		const own = connect(connections.single());
		for (const client of [run, own.run]) {
			expect(await client(sql`select ${1}::integer as n`)).toEqual([{ n: 1 }]);
			expect(await client(prepared)).toEqual([]);
		}
	});

	test.each([
		{ name: "the connection lost its prepared statements", spoil: "discard all" },
		{
			name: "a migration changed what the statement returns",
			spoil: "alter table changing alter column value type text",
		},
	])("a statement still runs once $name", async ({ spoil }) => {
		const db = await databases.child();
		const { run, warnings } = connect({ connectionString: `${db.url}?max=1` });
		await db.sql`create table changing (value integer)`;
		await db.sql`insert into changing values (1)`;
		const read = () => run(sql`select * from changing where ${true}::boolean`);
		expect(await read()).toEqual([{ value: 1 }]);
		const [before] = await run(backend);

		await run(raw(spoil));
		const value = spoil.startsWith("alter") ? "1" : 1;
		expect(await read()).toEqual([{ value }]);
		expect(warnings).toHaveLength(1);

		// A new connection replaced it, on which everything is prepared again
		expect(await read()).toEqual([{ value }]);
		expect(warnings).toHaveLength(1);
		const [after] = await run(backend);
		expect(after.pid).not.toBe(before.pid);
	});

	test("a name another client of a pooler prepared already does not fail a statement", async () => {
		const db = await databases.child();
		const { connections, run } = connect({ connectionString: `${db.url}?max=1` });
		const other = connect({ connectionString: `${db.url}?max=1` });
		const statement = sql`select ${1}::integer as shared`;
		await other.run(statement);
		const [row] = (await other.run(prepared)).filter((r) => r.statement.includes("as shared"));

		// As if the pooler handed this server connection on
		await connections.use((session) => session.script(`prepare "${row?.name}" as select 2`));
		expect(await run(statement)).toEqual([{ shared: 1 }]);
	});
});

describe("lost connections", () => {
	test("a statement whose connection ends fails with a connection error, and the next one runs", async () => {
		const db = await databases.child();
		const { run } = connect({ connectionString: `${db.url}?max=1` });
		const sleeping = run(sql`select pg_sleep(30)`);
		sleeping.catch(() => {});
		await waitForCondition(async () => (await running(db, "pg_sleep(30)")).length === 1);
		const [target] = await running(db, "pg_sleep(30)");
		await db.sql`select pg_terminate_backend(${target?.pid || 0}::integer)`;

		// admin_shutdown when Postgres could still say so
		await expect(sleeping).rejects.toMatchObject({
			code: expect.stringMatching(/^(57P01|CONNECTION_CLOSED)$/),
		});
		expect(await run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
	});

	test("a socket that closes under a statement is a connection error", async () => {
		const sockets = new Set<net.Socket>();
		const db = await databases.child();
		const target = new URL(db.url);
		const server = net.createServer((socket) => {
			const upstream = net.connect(Number(target.port || 5432), target.hostname);
			sockets.add(socket);
			socket.pipe(upstream).pipe(socket);
			socket.on("error", () => {});
			upstream.on("error", () => {});
		});
		await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
		cleanups.push(() => server.close());
		const address = server.address();
		if (!address || typeof address === "string") throw new Error("the proxy has no port");
		const url = new URL(db.url);
		url.hostname = "127.0.0.1";
		url.port = String(address.port);

		const { run } = connect({ connectionString: url.toString() });
		const sleeping = run(sql`select pg_sleep(30)`);
		sleeping.catch(() => {});
		await waitForCondition(async () => (await running(db, "pg_sleep(30)")).length === 1);
		for (const socket of sockets) socket.destroy();
		await expect(sleeping).rejects.toMatchObject({ code: "CONNECTION_CLOSED" });
		expect(await run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
	});

	test.each(["a connection string", "a pool without an error listener"])(
		"an idle connection of %s may end",
		async (kind) => {
			const db = await databases.child();
			const pool = new Pool({ connectionString: db.url, max: 1 });
			cleanups.push(() => pool.end());
			const { run, warnings } = connect(
				kind === "a connection string" ? { connectionString: `${db.url}?max=1` } : { pool },
			);
			const [before] = await run(backend);
			await db.sql`select pg_terminate_backend(${before.pid}::integer)`;
			await waitForCondition(() => warnings.length === 1);
			const [after] = await run(backend);
			expect(after.pid).not.toBe(before.pid);
		},
	);

	test("the error listener of a pool passed in stays the only one", async () => {
		const pool = new Pool();
		const listener = vi.fn();
		pool.on("error", listener);
		connect({ pool });
		connect({ pool });
		expect(pool.listeners("error")).toEqual([listener]);
	});
});

describe("deadlines", () => {
	test("cancel the statement and keep the connection", async () => {
		const db = await databases.child();
		const { run } = connect({ connectionString: `${db.url}?max=1` });
		const [before] = await run(backend);
		const deadline = new AbortController();
		const sleeping = run(sql`select pg_sleep(30)`, deadline.signal);
		sleeping.catch(() => {});
		await waitForCondition(async () => (await running(db, "pg_sleep(30)")).length === 1);

		const reason = new Error("deadline");
		deadline.abort(reason);
		await expect(sleeping).rejects.toBe(reason);
		// Runs on the same connection, unharmed by the cancellation
		const [after] = await run(backend);
		expect(after.pid).toBe(before.pid);
		expect(await running(db, "pg_sleep(30)")).toEqual([]);
	});

	test.each([
		{ cancelAfterMs: 20, stored: 0 },
		{ cancelAfterMs: 5_000, stored: 1 },
	])(
		"leave a statement $cancelAfterMs ms to end before they cancel it",
		async ({ cancelAfterMs, stored }) => {
			const db = await databases.child();
			const { connections, run } = connect({ connectionString: `${db.url}?max=1` });
			await db.sql`create table notes (id integer)`;
			const deadline = new AbortController();
			const insert = connections.use(
				(session) => session.run(sql`insert into notes select 1 from pg_sleep(0.5)`),
				{ signal: deadline.signal, cancelAfterMs },
			);
			insert.catch(() => {});
			await waitForCondition(async () => (await running(db, "pg_sleep(0.5)")).length === 1);
			deadline.abort(new Error("deadline"));
			await expect(insert).rejects.toThrow("deadline");
			// Waits for the connection
			expect(await run(sql`select id from notes`)).toHaveLength(stored);
		},
	);

	test("undo a transaction whose statement they cancel", async () => {
		const db = await databases.child();
		const { connections, run } = connect({ connectionString: `${db.url}?max=1` });
		await db.sql`create table notes (id integer)`;
		const deadline = new AbortController();
		const transaction = connections.transaction(
			async (tx) => {
				await tx.run(sql`insert into notes values (1)`);
				await tx.run(sql`select pg_sleep(30)`);
			},
			{ signal: deadline.signal },
		);
		transaction.catch(() => {});
		await waitForCondition(async () => (await running(db, "pg_sleep(30)")).length === 1);
		deadline.abort(new Error("deadline"));
		await expect(transaction).rejects.toThrow("deadline");
		expect(await run(sql`select id from notes`)).toEqual([]);
	});

	test("end the wait for a connection, which goes to the next statement", async () => {
		const db = await databases.child();
		const { connections, run } = connect({ connectionString: `${db.url}?max=1` });
		const { promise: held, resolve: release } = Promise.withResolvers<void>();
		const holding = connections.use(() => held);
		await expect(run(sql`select 1`, AbortSignal.timeout(50))).rejects.toThrow("timeout");
		const next = run(sql`select 1 as one`);
		release();
		await holding;
		expect(await next).toEqual([{ one: 1 }]);
	});

	test("free the connection of a server that no longer answers", async () => {
		const db = await databases.child();
		const target = new URL(db.url);
		let silent = false;
		const sockets: net.Socket[] = [];
		const server = net.createServer((socket) => {
			const upstream = net.connect(Number(target.port || 5432), target.hostname);
			sockets.push(socket, upstream);
			const old = () => silent && sockets.indexOf(socket) === 0;
			socket.on("data", (data) => !old() && upstream.write(data));
			upstream.on("data", (data) => !old() && socket.write(data));
			for (const s of [socket, upstream]) s.on("error", () => {});
			socket.on("close", () => upstream.destroy());
		});
		await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
		cleanups.push(() => {
			for (const socket of sockets) socket.destroy();
			server.close();
		});
		const address = server.address();
		if (!address || typeof address === "string") throw new Error("the proxy has no port");
		const url = new URL(db.url);
		url.hostname = "127.0.0.1";
		url.port = String(address.port);

		const { run } = connect({ connectionString: `${url}?max=1` });
		await run(sql`select 1`);
		silent = true;
		await expect(run(sql`select 1`, AbortSignal.timeout(50))).rejects.toThrow("timeout");
		expect(await run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
	}, 20_000);
});

describe("connection options", () => {
	test("max in the connection string sets the pool size", async () => {
		const db = await databases.child();
		const { run } = connect({ connectionString: `${db.url}?max=3` });
		const rows = await Promise.all(
			Array.from({ length: 12 }, () =>
				run(sql<[{ pid: number }]>`select pg_backend_pid() as pid, pg_sleep(0.02)`),
			),
		);
		expect(new Set(rows.map(([row]) => row.pid)).size).toBe(3);
	});

	test.each(["0", "", "abc", "1.5"])("max=%s in the connection string is refused", (max) => {
		expect(() => connect({ connectionString: `postgres://localhost/db?max=${max}` })).toThrow(
			"max in the connection string must be a positive integer",
		);
	});

	test("the orchestrator's own connection logs in with the password of the pool", async () => {
		const db = await databases.child();
		const url = new URL(db.url);
		const password = vi.fn(async () => decodeURIComponent(url.password));
		const pool = new Pool({
			host: url.hostname,
			port: Number(url.port || 5432),
			user: decodeURIComponent(url.username),
			password,
			database: url.pathname.slice(1),
		});
		cleanups.push(() => pool.end());
		const { connections } = connect({ pool });
		const own = connect(connections.single());
		expect(await own.run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
		expect(password).toHaveBeenCalled();
		expect(pool.totalCount).toBe(0);
	});
});

describe("a client passed in", () => {
	test("runs concurrent calls one after another, in the caller's transaction", async () => {
		const db = await databases.child();
		await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
		const client = new Client({ connectionString: db.url });
		await client.connect();
		cleanups.push(() => client.end());
		const warning = vi.spyOn(process, "emitWarning");
		cleanups.push(() => warning.mockRestore());

		await client.query("begin");
		const conductor = Conductor.create({ client, context: {} });
		await Promise.all(
			["a", "b", "c", "d"].map((key) => conductor.db.invoke({ task_key: key, queue: "default" })),
		);
		// node-postgres deprecated sending statements while another one runs
		expect(warning).not.toHaveBeenCalled();
		const count = async () =>
			(await db.sql`select 1 from pgconductor._private_executions where queue = 'default'`).length;
		expect(await count()).toBe(0);
		await client.query("commit");
		expect(await count()).toBe(4);
	});

	test("neither migrates nor runs an orchestrator", async () => {
		const db = await databases.child();
		const client = new Client({ connectionString: db.url });
		await client.connect();
		cleanups.push(() => client.end());
		const conductor = Conductor.create({ client, context: {}, logger: recordingLogger().logger });
		await expect(conductor.ensureInstalled()).rejects.toThrow("not a client");
		await expect(Orchestrator.create({ conductor }).start()).rejects.toThrow("not a client");
	});
});

test("close() fails the statements that run or wait, and leaves a pool passed in open", async () => {
	const db = await databases.child();
	const { connections, run } = connect({ connectionString: `${db.url}?max=1` });
	const sleeping = run(sql`select pg_sleep(30)`);
	const waiting = run(sql`select 1`);
	const settled = Promise.allSettled([sleeping, waiting]);
	await waitForCondition(async () => (await running(db, "pg_sleep(30)")).length === 1);
	expect(await within(connections.close(), 1_500)).toBe("done");
	expect((await settled).map(({ status }) => status)).toEqual(["rejected", "rejected"]);

	const passedIn = connect({ pool: db.pool });
	await passedIn.connections.close();
	expect(await passedIn.run(sql`select 1 as one`)).toEqual([{ one: 1 }]);
});

test("a statement that waits on a lock is cancelled by its deadline and never runs", async () => {
	const db = await databases.child();
	const { run } = connect({ connectionString: db.url });
	await db.sql`create table counters (n integer)`;
	await db.sql`insert into counters values (0)`;
	const holder = new Client({ connectionString: db.url });
	await holder.connect();
	cleanups.push(() => holder.end());
	await holder.query("begin");
	await holder.query("select 1 from counters for update");
	const deadline = new AbortController();
	const update = run(sql`update counters set n = n + 1`, deadline.signal);
	update.catch(() => {});
	await waitForLockWait(db);
	deadline.abort(new Error("deadline"));
	await expect(update).rejects.toThrow("deadline");
	await waitForLockWait(db, 0);
	await holder.query("commit");
	expect(await run(sql`select n from counters`)).toEqual([{ n: 0 }]);
});
