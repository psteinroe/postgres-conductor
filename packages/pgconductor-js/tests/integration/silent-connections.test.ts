// Connections whose peer is gone without a reset (a failover, a dead host): nothing they send is
// answered, and no error ever ends their statements. The proxy forwards to Postgres until told
// to swallow everything on the connections it has; new ones work.
import net from "node:net";
import pg from "pg";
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

// In the statement of a heartbeat, and in no other
const HEARTBEAT = "last_heartbeat_at = clock_timestamp()";

async function startProxy(target: URL) {
	const sockets = new Set<net.Socket>();
	const open: [client: net.Socket, upstream: net.Socket][] = [];
	const silent = new Set<net.Socket>();
	// Connections that sent something nobody will answer
	const waiting = new Set<net.Socket>();
	// Told by what they sent: the port Postgres sees is another one when its own is mapped (Docker)
	const heartbeats = new Set<net.Socket>();
	const server = net.createServer((client) => {
		const upstream = net.connect(Number(target.port || 5432), target.hostname);
		open.push([client, upstream]);
		const pairs = [
			[client, upstream],
			[upstream, client],
		] as const;
		for (const [from, to] of pairs) {
			sockets.add(from);
			from.on("data", (data) => {
				if (from === client && data.includes(HEARTBEAT)) heartbeats.add(client);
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
		/** All connections, or only those that sent heartbeats. Returns how many */
		silence: ({ onlyHeartbeats = false } = {}) => {
			const pairs = open.filter(([client]) => !onlyHeartbeats || heartbeats.has(client));
			for (const socket of pairs.flat()) silent.add(socket);
			return pairs.length;
		},
		waiting: () => waiting.size,
		close: () => {
			for (const socket of sockets) socket.destroy();
			server.close();
		},
	};
}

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

	async function setup(
		db: TestDatabase,
		handler: (n: number) => Promise<void>,
		{ poolOptions }: { poolOptions?: pg.PoolConfig } = {},
	) {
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
		const appPool = new pg.Pool({ connectionString: proxy.url, max: 5, ...poolOptions });
		cleanups.push(() => appPool.end());
		const conductor = Conductor.create({
			...(poolOptions ? { pool: appPool } : { connectionString: proxy.url }),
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
		const closed = () => warnings.some((warning) => warning.includes("closing them"));
		return { proxy, orchestrator, invoke, count, closed };
	}

	test.each([
		{ source: "a connection string", poolOptions: undefined },
		{ source: "the app's pool", poolOptions: {} },
		{
			source: "a pool with pipeline, query_timeout and maxLifetimeSeconds",
			poolOptions: { pipeline: true, query_timeout: 30_000, maxLifetimeSeconds: 1 },
		},
	])(
		"a worker on $source closes them, settles and goes on",
		async ({ poolOptions }) => {
			const db = await pool.child();
			const running = new Deferred<void>();
			const finish = new Deferred<void>();
			const t = await setup(
				db,
				async (n) => {
					if (n > 1) return;
					running.resolve();
					await finish.promise;
				},
				{ poolOptions },
			);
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
		},
		40_000,
	);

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

	test("when only the heartbeat's falls silent, the worker keeps the one it uses", async () => {
		const db = await pool.child();
		const t = await setup(db, async () => {});
		await t.orchestrator.start();
		const backends = (heartbeat: boolean) =>
			db.sql<{ pid: number }[]>`
				select pid from pg_stat_activity
				where datname = current_database() and pid <> pg_backend_pid()
					and (query like ${`%${HEARTBEAT}%`}) = ${heartbeat}
			`;
		await waitForCondition(async () => (await backends(true)).length === 1);
		const before = (await backends(false)).map(({ pid }) => pid);

		expect(t.proxy.silence({ onlyHeartbeats: true })).toBe(1);
		await waitForCondition(() => t.closed());
		await t.invoke();
		await waitForCondition(async () => (await t.count())?.done === 1);

		expect(await t.count()).toEqual({ done: 1, attempts: 1 });
		const after = (await backends(false)).map(({ pid }) => pid);
		expect(before.some((pid) => after.includes(pid))).toBe(true);
	}, 40_000);

	test("a blocked event loop closes nothing", async () => {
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

		expect(t.closed()).toBe(false);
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
		expect(t.closed()).toBe(false);
	}, 40_000);
});
