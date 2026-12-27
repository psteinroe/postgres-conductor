// Connections whose peer is gone without a reset (a failover, a dead host): nothing they send is
// answered, and no error ever ends their statements. The proxy forwards to Postgres until told
// to swallow everything on the connections it has; new ones work.
import net from "node:net";
import { afterAll, afterEach, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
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
