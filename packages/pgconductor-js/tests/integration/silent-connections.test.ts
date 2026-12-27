// Connections whose peer is gone without a reset (a failover, a dead host): nothing they send is
// answered, and no error ever ends their statements. The proxy forwards to Postgres until told
// to swallow everything on the connections it has; new ones work.
import net from "node:net";
import { afterAll, afterEach, beforeAll, describe, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient } from "../../src/database-client";
import { Deferred } from "../../src/lib/deferred";
import type { Logger } from "../../src/lib/logger";
import { Orchestrator } from "../../src/orchestrator";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

async function startProxy(target: URL) {
	const sockets = new Set<net.Socket>();
	const silent = new Set<net.Socket>();
	// Connections that sent something nobody will answer
	const waiting = new Set<net.Socket>();
	const server = net.createServer((client) => {
		const upstream = net.connect(Number(target.port || 5432), target.hostname);
		const pairs = [
			[client, upstream],
			[upstream, client],
		] as const;
		for (const [from, to] of pairs) {
			sockets.add(from);
			from.on("data", (data) => {
				if (!silent.has(from)) to.write(data);
				else if (from === client) waiting.add(client);
			});
			from.on("error", () => {});
			from.on("close", () => {
				sockets.delete(from);
				if (!silent.has(from)) to.destroy();
			});
		}
	});
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	const address = server.address();
	if (!address || typeof address === "string") throw new Error("the proxy has no port");
	const url = new URL(target);
	url.hostname = "127.0.0.1";
	url.port = String(address.port);
	return {
		url: url.toString(),
		silence: () => {
			for (const socket of sockets) silent.add(socket);
		},
		waiting: () => waiting.size,
		close: () => {
			for (const socket of sockets) socket.destroy();
			server.close();
		},
	};
}

const silentLogger: Logger = { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} };

describe("silent connections", () => {
	let pool: TestDatabasePool;
	const cleanups: (() => unknown)[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup(db: TestDatabase, handler: (n: number) => Promise<void>) {
		const proxy = await startProxy(new URL(db.url));
		const warnings: string[] = [];
		const logger: Logger = {
			info: () => {},
			debug: () => {},
			warn: (...args: unknown[]) => {
				warnings.push(args.map(String).join(" "));
			},
			error: () => {},
		};
		const conductor = Conductor.create({
			connectionString: proxy.url,
			tasks: TaskSchemas.fromSchema([defineTask({ name: "work" })]),
			context: {},
			logger,
		});
		let runs = 0;
		const task = conductor.createTask({ name: "work" }, { invocable: true }, async () => {
			await handler(++runs);
		});
		await conductor.ensureInstalled();
		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 50, flushIntervalMs: 50 },
			// A heartbeat not answered within a third of the stale age is sent again
			heartbeatIntervalMs: 200,
			staleAfterMs: 3_000,
			handleSignals: false,
		});
		cleanups.push(
			() => proxy.close(),
			() => conductor.close(),
			() => orchestrator.stop(),
		);
		const invoke = () =>
			db.sql`select pgconductor.invoke(p_task_key => 'work', p_queue => 'default')`;
		const count = async () => {
			const [row] = await db.sql<{ done: number; attempts: number }[]>`
				select count(*) filter (where completed_at is not null)::integer as done,
					coalesce(max(attempts), 0)::integer as attempts
				from pgconductor._private_executions where task_key = 'work'
			`;
			return row;
		};
		const replaced = () => warnings.some((warning) => warning.includes("replacing them"));
		return { proxy, orchestrator, invoke, count, replaced };
	}

	test("a worker replaces them, settles what it ran and goes on claiming", async () => {
		const db = await pool.child();
		const running = new Deferred<void>();
		const finish = new Deferred<void>();
		const t = await setup(db, async (n) => {
			if (n > 1) return;
			running.resolve();
			await finish.promise;
		});
		await t.orchestrator.start();
		await t.invoke();
		await running.promise;

		t.proxy.silence();
		finish.resolve();
		await t.invoke();

		await waitForCondition(async () => (await t.count())?.done === 2);
		// The first one settled with the claim it ran under
		expect(await t.count()).toEqual({ done: 2, attempts: 1 });
		expect(t.orchestrator.info.isRunning).toBe(true);
	}, 40_000);

	test("stop() finishes when a claim waits on one, and settles what the worker ran", async () => {
		const db = await pool.child();
		const running = new Deferred<void>();
		const finish = new Deferred<void>();
		const t = await setup(db, async () => {
			running.resolve();
			await finish.promise;
		});
		await t.orchestrator.start();
		await t.invoke();
		await running.promise;

		t.proxy.silence();
		// The heartbeat's connection and the pool's, on which the worker polls its running execution
		await waitForCondition(() => t.proxy.waiting() >= 2);
		const stopped = t.orchestrator.stop();
		finish.resolve();
		await stopped;

		expect(await t.count()).toEqual({ done: 1, attempts: 1 });
		const rows = await db.sql`select id from pgconductor._private_orchestrators`;
		expect(rows).toHaveLength(0);
	}, 40_000);

	test("replacing connections ends no statement that cannot run again", async () => {
		const db = await pool.child();
		const client = new DatabaseClient({ connectionString: db.url, logger: silentLogger });
		cleanups.push(() => client.close());
		await db.sql`create table held (id integer primary key)`;
		await db.sql`insert into held values (1)`;
		const backends = async () => {
			const [row] = await db.sql<{ count: number }[]>`
				select count(*)::integer as count from pg_stat_activity
				where datname = current_database() and pid <> pg_backend_pid()
			`;
			return row?.count || 0;
		};
		const query = client["query"].bind(client);
		const old = client["sql"];
		let runs = 0;
		let unrepeatable: Promise<unknown> | undefined;
		let repeatable: Promise<unknown> | undefined;
		await db.sql.begin(async (tx) => {
			await tx`select id from held for update`;
			const wait = (sql: typeof old) => sql`select id from held for update`;
			unrepeatable = query(wait);
			repeatable = query(
				(sql) => {
					runs++;
					return wait(sql);
				},
				{ signal: new AbortController().signal },
			);
			await waitForCondition(async () => {
				const [row] = await tx<{ count: number }[]>`
					select count(*)::integer as count from pg_locks where not granted
				`;
				return (row?.count || 0) >= 2;
			});
			client.replaceConnections();
			await waitForCondition(() => runs === 2);
		});
		expect(await unrepeatable).toHaveLength(1);
		expect(await repeatable).toHaveLength(1);
		// The old pool is closed, and only the new one's connection is left
		await waitForCondition(async () => (await backends()) === 1);
		await expect(old`select 1`).rejects.toMatchObject({ code: "CONNECTION_ENDED" });
	}, 40_000);

	test("a blocked event loop replaces nothing", async () => {
		const db = await pool.child();
		const t = await setup(db, async () => {});
		await t.orchestrator.start();
		// Blocks once a heartbeat was sent, so its answer waits in the socket longer than a heartbeat may
		const send = DatabaseClient.prototype.orchestratorHeartbeat;
		let blocked = 0;
		const spy = vi
			.spyOn(DatabaseClient.prototype, "orchestratorHeartbeat")
			.mockImplementation(function (this: DatabaseClient, ...args) {
				const sent = send.apply(this, args);
				if (blocked++ === 0) {
					setImmediate(() =>
						setImmediate(() => {
							Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 2_000);
						}),
					);
				}
				return sent;
			});
		cleanups.push(() => spy.mockRestore());
		await waitForCondition(() => blocked >= 4);

		expect(t.replaced()).toBe(false);
		await t.invoke();
		await waitForCondition(async () => (await t.count())?.done === 1);
	}, 40_000);

	test("a settlement waiting on a lock is not given up on while heartbeats are answered", async () => {
		const db = await pool.child();
		const running = new Deferred<void>();
		const finish = new Deferred<void>();
		const t = await setup(db, async () => {
			running.resolve();
			await finish.promise;
		});
		await t.orchestrator.start();
		await t.invoke();
		await running.promise;

		await db.sql.begin(async (tx) => {
			await tx`select id from pgconductor._private_executions where task_key = 'work' for update`;
			finish.resolve();
			const read = async () => {
				const [row] = await tx<{ at: Date }[]>`
					select last_heartbeat_at as at from pgconductor._private_orchestrators
				`;
				return row?.at.getTime() || 0;
			};
			// Twice as long as an unanswered heartbeat waits
			const from = await read();
			await waitForCondition(async () => (await read()) - from > 2_000);
		});

		await waitForCondition(async () => (await t.count())?.done === 1);
		expect(await t.count()).toEqual({ done: 1, attempts: 1 });
		expect(t.replaced()).toBe(false);
	}, 40_000);
});
