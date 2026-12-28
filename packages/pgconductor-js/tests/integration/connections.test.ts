import { once } from "node:events";
import net from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient } from "../../src/database-client";
import { Connections } from "../../src/lib/connections";
import { DefaultLogger } from "../../src/lib/logger";
import { sql } from "../../src/lib/sql";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

// What happens to statements when their connection breaks, their caller gives up on them or their
// prepared statement is outdated. An unhandled error event would end the process, and fail the run

let databases: TestDatabasePool;
let db: TestDatabase;
let pool: pg.Pool;
let connections: Connections;

beforeAll(async () => {
	databases = await TestDatabasePool.create();
	db = await databases.child();
	await db.sql`create table notes (id integer primary key)`;
});

beforeEach(() => {
	pool = new pg.Pool({ connectionString: db.url, max: 2, idleTimeoutMillis: 0 });
	connections = Connections.of(pool, { prepare: true, onIdleError: () => {} });
});

afterEach(async () => {
	await pool.end();
	await db.sql`truncate notes`;
});

afterAll(async () => {
	await databases?.destroy();
});

const value = (n: number) => sql<[{ value: number }]>`select ${n}::int as value`;

const activity = () =>
	db.sql<{ pid: number }[]>`
		select pid from pg_stat_activity
		where datname = current_database() and state = 'active' and query like '%pg_sleep%'
			and pid <> pg_backend_pid()
	`;

const cutAll = () =>
	db.sql`
		select pg_terminate_backend(pid) from pg_stat_activity
		where datname = current_database() and pid <> pg_backend_pid()
	`;

describe("a connection the server ends", () => {
	test("during a statement: the statement fails, later ones work", async () => {
		const running = connections.run(sql`select pg_sleep(30)`);
		const failed = expect(running).rejects.toMatchObject({ code: "57P01" });
		await waitForCondition(async () => (await activity()).length === 1);
		await cutAll();
		await failed;
		expect(await connections.run(value(1))).toEqual([{ value: 1 }]);
	});

	test("while it is idle: the next statement works", async () => {
		await connections.run(value(1));
		await cutAll();
		await waitForCondition(() => pool.totalCount === 0);
		expect(await connections.run(value(2))).toEqual([{ value: 2 }]);
	});

	test("between two statements of a transaction: it fails as a lost connection, nothing is stored", async () => {
		const failed = connections.transaction(async (run) => {
			await run(sql`insert into notes (id) values (1)`);
			await cutAll();
			await sleep(100);
			await run(sql`insert into notes (id) values (2)`);
		});
		await expect(failed).rejects.toMatchObject({ code: "CONNECTION_CLOSED" });
		expect(await connections.run(sql`select id from notes`)).toEqual([]);
	});
});

test("a client that got a signal retries when its connection is lost", async () => {
	const conductor = Conductor.create({ pool, context: {} });
	await conductor.ensureInstalled();
	await conductor.db.getDatabaseTime();
	// Closed without the pool knowing yet, as after a failover
	const client = await pool.connect();
	client.release();
	client.connection.stream.destroy();
	const time = await conductor.db.getDatabaseTime({ signal: new AbortController().signal });
	expect(time).toBeInstanceOf(Date);
});

test("a database that refuses connections fails with a code retries go by", async () => {
	const refused = new DatabaseClient({
		connectionString: "postgres://postgres@127.0.0.1:1/none",
		logger: new DefaultLogger(),
	});
	await expect(refused.getDatabaseTime()).rejects.toMatchObject({ code: "ECONNREFUSED" });
	await refused.close();
});

describe("a deadline", () => {
	test("also closes a connection of a pool with pg's pipeline option", async () => {
		const pipelined = new pg.Pool({ connectionString: db.url, max: 1, pipeline: true });
		const client = await pipelined.connect();
		client.release();
		const closed = new Promise((resolve) => client.connection.stream.once("close", resolve));
		const running = Connections.of(pipelined, { prepare: true, onIdleError: () => {} }).run(
			sql`select pg_sleep(30)`,
			{ deadline: AbortSignal.timeout(50) },
		);
		await expect(running).rejects.toThrow();
		await closed;
		await waitForCondition(async () => (await activity()).length === 0, 5_000);
		await pipelined.end();
	});

	test("rejects at once and cancels the statement on the server", async () => {
		const deadline = new AbortController();
		const running = connections.run(sql`select pg_sleep(30)`, { deadline: deadline.signal });
		const failed = expect(running).rejects.toThrow("enough");
		await waitForCondition(async () => (await activity()).length === 1);
		deadline.abort(new Error("enough"));
		await failed;
		await waitForCondition(async () => (await activity()).length === 0, 5_000);
	});

	test.each([
		{ seconds: 0.2, connection: "keeps" },
		{ seconds: 30, connection: "loses" },
	])(
		"with cancelAfterMs, a statement of $seconds s $connection its connection",
		async ({ seconds, connection }) => {
			const [{ pid }] = await connections.run(
				sql<[{ pid: number }]>`select pg_backend_pid() as pid`,
			);
			const running = connections.run(sql`select pg_sleep(${seconds}::float8)`, {
				deadline: AbortSignal.timeout(50),
				cancelAfterMs: 500,
			});
			await expect(running).rejects.toThrow();
			await waitForCondition(async () => (await activity()).length === 0, 5_000);
			const [after] = await connections.run(sql<[{ pid: number }]>`select pg_backend_pid() as pid`);
			expect(after.pid === pid).toBe(connection === "keeps");
		},
	);

	test("every other statement still gets its own rows", async () => {
		// More statements than connections, so they wait behind the ones given up on
		const answers = await Promise.all(
			Array.from({ length: 200 }, async (_, n) => {
				if (n % 4 !== 0) return connections.run(value(n)).then(([row]) => row.value === n);
				const deadline = new AbortController();
				setTimeout(() => deadline.abort(new Error("enough")), n % 7);
				return connections
					.run(sql`select pg_sleep(0.02), ${n}::int as value`, { deadline: deadline.signal })
					.then(
						() => true,
						(error: Error) => error.message === "enough",
					);
			}),
		);
		expect(answers.every(Boolean)).toBe(true);
	});

	test("ends the wait for a connection, which later statements then get", async () => {
		const held = await Promise.all([pool.connect(), pool.connect()]);
		const waiting = connections.run(value(1), {
			deadline: AbortSignal.timeout(50),
		});
		await expect(waiting).rejects.toThrow();
		for (const client of held) client.release();
		expect(await connections.run(value(2))).toEqual([{ value: 2 }]);
		await waitForCondition(() => pool.idleCount === pool.totalCount);
	});

	test("rolls a transaction back", async () => {
		const deadline = new AbortController();
		const running = connections.transaction(
			async (run) => {
				await run(sql`insert into notes (id) values (1)`);
				await run(sql`select pg_sleep(30)`);
			},
			{ deadline: deadline.signal },
		);
		const failed = expect(running).rejects.toThrow("enough");
		await waitForCondition(async () => (await activity()).length === 1);
		deadline.abort(new Error("enough"));
		await failed;
		await waitForCondition(async () => (await activity()).length === 0, 5_000);
		expect(await connections.run(sql`select id from notes`)).toEqual([]);
	});
});

test("a prepared statement a schema change outdated runs all the same", async () => {
	const read = () => connections.run(sql`select * from notes`);
	await connections.run(sql`insert into notes (id) values (1)`);
	expect(await read()).toEqual([{ id: 1 }]);
	await db.sql`alter table notes add column text text`;
	try {
		expect(await read()).toEqual([{ id: 1, text: null }]);
		expect(await read()).toEqual([{ id: 1, text: null }]);
	} finally {
		await db.sql`alter table notes drop column text`;
	}
});

describe("close()", () => {
	const closing = (config: pg.PoolConfig = {}) =>
		Connections.of(new pg.Pool({ connectionString: db.url, max: 1, ...config }), {
			prepare: true,
			onIdleError: () => {},
		});

	test("ends running and waiting statements at once, and more than one call is fine", async () => {
		const closed = closing();
		const statements = [closed.run(sql`select pg_sleep(30)`), closed.run(value(1))];
		const failed = Promise.all(
			statements.map((each) => expect(each).rejects.toMatchObject({ code: "CONNECTION_ENDED" })),
		);
		await waitForCondition(async () => (await activity()).length === 1);
		const start = Date.now();
		await Promise.all([closed.close(), closed.close()]);
		await failed;
		expect(Date.now() - start).toBeLessThan(1_000);
		await expect(closed.run(value(1))).rejects.toMatchObject({ code: "CONNECTION_ENDED" });
	});

	test("does not wait for a server that never answers", async () => {
		const silent = net.createServer(() => {}).listen(0, "127.0.0.1");
		await once(silent, "listening");
		const { port } = silent.address() as net.AddressInfo;
		const closed = closing({ connectionString: `postgres://postgres@127.0.0.1:${port}/none` });
		const failed = expect(closed.run(value(1))).rejects.toMatchObject({ code: "CONNECTION_ENDED" });
		const start = Date.now();
		await closed.close();
		await failed;
		expect(Date.now() - start).toBeLessThan(3_000);
		silent.close();
	});
});

// pg reports the error before whoever asked for the connection could listen to it
test("a connection the server ends in the packet that opens it fails its statement only", async () => {
	const message = (type: string, body: Buffer) => {
		const head = Buffer.alloc(5);
		head.write(type);
		head.writeInt32BE(body.length + 4, 1);
		return Buffer.concat([head, body]);
	};
	const server = net.createServer((socket) => {
		socket.on("error", () => {});
		socket.once("data", () => {
			socket.end(
				Buffer.concat([
					message("R", Buffer.alloc(4)),
					message("Z", Buffer.from("I")),
					message("E", Buffer.from("SFATAL\0C57P01\0Mterminating connection\0\0")),
				]),
			);
		});
	});
	server.listen(0, "127.0.0.1");
	await once(server, "listening");
	const { port } = server.address() as net.AddressInfo;
	const ended = Connections.of(
		new pg.Pool({ connectionString: `postgres://postgres@127.0.0.1:${port}/none` }),
		{ prepare: true, onIdleError: () => {} },
	);
	await expect(ended.run(value(1))).rejects.toMatchObject({ code: "CONNECTION_CLOSED" });
	await expect(ended.transaction(async () => {})).rejects.toMatchObject({
		code: "CONNECTION_CLOSED",
	});
	await ended.close();
	server.close();
});

test("a statement with an undefined value is refused, not sent with null", async () => {
	await expect(async () => connections.run(sql`select ${undefined}::int`)).rejects.toThrow(
		"undefined in a statement",
	);
});

test("own() connects like the pool, with its password", async () => {
	const url = new URL(db.url);
	const configured = new pg.Pool({
		host: url.hostname,
		port: Number(url.port),
		user: url.username,
		password: url.password,
		database: db.name,
	});
	const own = Connections.of(configured, { prepare: true, onIdleError: () => {} }).own();
	expect(await own.run(value(1))).toEqual([{ value: 1 }]);
	await own.close();
	await configured.end();
});

describe("closeSilent()", () => {
	const pidOf = async () =>
		(await connections.run(sql<[{ pid: number }]>`select pg_backend_pid() as pid`))[0].pid;
	test("closes idle connections nothing arrived on since, and keeps the others", async () => {
		const [quiet, heard] = await Promise.all([pool.connect(), pool.connect()]);
		heard.release();
		const pid = await pidOf();
		const since = performance.now();
		expect(await pidOf()).toBe(pid);
		quiet.release();
		expect(pool.idleCount).toBe(2);

		connections.closeSilent(since);
		await waitForCondition(() => pool.totalCount === 1 && pool.idleCount === 1);
		expect(await pidOf()).toBe(pid);
	});

	test("closes one the app gives back later, once a statement gets it", async () => {
		const client = await pool.connect();
		const { rows } = await client.query("select pg_backend_pid() as pid");
		connections.closeSilent(performance.now());
		client.release();
		expect(await pidOf()).not.toBe(rows[0].pid);
	});

	test("ends only the statement that can run again", async () => {
		await db.sql`insert into notes (id) values (1)`;
		const locked = sql<{ id: number }[]>`select id from notes for update`;
		let once: Promise<unknown> | undefined;
		let repeatable: Promise<unknown> | undefined;
		await db.sql.begin(async (tx) => {
			await tx`select id from notes for update`;
			once = connections.run(locked);
			repeatable = connections.run(locked, { repeatable: true });
			const failed = expect(repeatable).rejects.toMatchObject({ code: "CONNECTION_CLOSED" });
			await waitForCondition(async () => {
				// A transaction sees the same activity until it clears it
				await tx`select pg_stat_clear_snapshot()`;
				const waiting = await tx`
					select pid from pg_stat_activity
					where datname = current_database() and wait_event_type = 'Lock'
				`;
				return waiting.length === 2;
			});
			connections.closeSilent(performance.now());
			await failed;
		});
		expect(await once).toEqual([{ id: 1 }]);
	});

	test("leaves a statement alone whose connection was heard since", async () => {
		await connections.run(value(1));
		const since = performance.now();
		await connections.run(value(1));
		const running = connections.run(sql`select pg_sleep(0.3)`, { repeatable: true });
		connections.closeSilent(since);
		await expect(running).resolves.toHaveLength(1);
	});
});
