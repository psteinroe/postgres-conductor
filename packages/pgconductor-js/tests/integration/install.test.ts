import postgres, { type Sql } from "postgres";
import { afterAll, afterEach, beforeAll, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient } from "../../src/database-client";
import { Deferred } from "../../src/lib/deferred";
import { DefaultLogger } from "../../src/lib/logger";
import { waitFor } from "../../src/lib/wait-for";
import { MigrationStore } from "../../src/migration-store";
import { Orchestrator } from "../../src/orchestrator";
import { SchemaManager } from "../../src/schema-manager";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const latest = new MigrationStore().getLatestMigrationNumber();

let pool: TestDatabasePool;
const databases: TestDatabase[] = [];
const connections: Sql[] = [];

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterEach(async () => {
	vi.useRealTimers();
	vi.restoreAllMocks();
	await Promise.all(connections.map((sql) => sql.end({ timeout: 1 })));
	connections.length = 0;
	await Promise.all(databases.map((db) => db.destroy()));
	databases.length = 0;
});

afterAll(async () => {
	await pool?.destroy();
});

async function child() {
	const db = await pool.child({ installed: false });
	databases.push(db);
	return db;
}

function connect(db: TestDatabase) {
	const sql = postgres(db.url, { max: 1, onnotice: () => {} });
	connections.push(sql);
	return sql;
}

function client(sql: Sql) {
	return new DatabaseClient({ sql, logger: new DefaultLogger() });
}

async function until(predicate: () => Promise<boolean>) {
	while (!(await predicate())) {
		await waitFor(20);
	}
}

function breakingMigration(sql: string) {
	const getMigration = MigrationStore.prototype.getMigration;
	vi.spyOn(MigrationStore.prototype, "getMigration").mockImplementation(function (
		this: MigrationStore,
		version: number,
	) {
		if (version === latest + 1) {
			return { version, name: "breaking", sql, breaking: true };
		}
		return getMigration.call(this, version);
	});
}

test("ensureInstalled completes a database that has only migration 0", async () => {
	const db = await child();
	const conductor = Conductor.create({ sql: connect(db), context: {} });
	const bootstrap = new MigrationStore().getMigration(0);
	if (!bootstrap) throw new Error("missing bootstrap migration");
	await conductor.db.applyMigration(bootstrap);
	expect(await conductor.db.getInstalledMigrationNumber()).toBe(0);

	await conductor.ensureInstalled();

	expect(await conductor.db.getInstalledMigrationNumber()).toBe(latest);
});

test("concurrent fresh installs both succeed", async () => {
	const db = await child();
	const a = Conductor.create({ sql: connect(db), context: {} });
	const b = Conductor.create({ sql: connect(db), context: {} });

	// Both read "not installed"; B continues once A has finished
	const bothRead = new Deferred<void>();
	const aDone = new Deferred<void>();
	let reads = 0;
	for (const [conductor, gate] of [
		[a, null],
		[b, aDone],
	] as const) {
		const original = conductor.db.getInstalledMigrationNumber.bind(conductor.db);
		vi.spyOn(conductor.db, "getInstalledMigrationNumber").mockImplementationOnce(async (opts) => {
			const version = await original(opts);
			reads += 1;
			if (reads === 2) bothRead.resolve();
			await bothRead.promise;
			if (gate) await gate.promise;
			return version;
		});
	}

	const installA = a.ensureInstalled().finally(() => aDone.resolve());
	await Promise.all([installA, b.ensureInstalled()]);

	expect(await a.db.getInstalledMigrationNumber()).toBe(latest);
});

test("ensureInstalled survives a lost bootstrap commit response", async () => {
	const db = await child();
	const sql = connect(db);
	let begins = 0;
	// The first transaction commits, then fails like a dropped connection
	const lossy = new Proxy(sql, {
		get(target, prop) {
			if (prop !== "begin") return Reflect.get(target, prop);
			return async (...args: Parameters<Sql["begin"]>) => {
				const result = await target.begin(...args);
				begins += 1;
				if (begins === 1) {
					throw Object.assign(new Error("injected ECONNRESET"), { code: "ECONNRESET" });
				}
				return result;
			};
		},
	});
	const conductor = Conductor.create({ sql: lossy, context: {} });

	await conductor.ensureInstalled();

	expect(begins).toBeGreaterThan(1);
	expect(await conductor.db.getInstalledMigrationNumber()).toBe(latest);
});

test("ensureInstalled rejects a schema newer than the code", async () => {
	const db = await child();
	const conductor = Conductor.create({ sql: connect(db), context: {} });
	await conductor.ensureInstalled();
	await db.sql`
		insert into pgconductor.schema_migrations (version, name)
		values (${latest + 1}, 'future')
	`;

	await expect(conductor.ensureInstalled()).rejects.toThrow(
		"The database schema is newer than this version of Postgres Conductor",
	);
});

test("breaking migration waits for an orchestrator that registers after the others exited", async () => {
	const db = await child();
	const migrator = client(connect(db));
	const registrar = client(connect(db));
	await new SchemaManager(migrator).ensureLatest(new AbortController().signal);
	breakingMigration("select 1");

	// An older orchestrator registers between the exit check and the migration
	const lateId = crypto.randomUUID();
	const countActiveOrchestratorsBelow = migrator.countActiveOrchestratorsBelow.bind(migrator);
	vi.spyOn(migrator, "countActiveOrchestratorsBelow").mockImplementationOnce(async (args, opts) => {
		const remaining = await countActiveOrchestratorsBelow(args, opts);
		await registrar.registerOrchestrator({
			orchestratorId: lateId,
			version: "old",
			migrationNumber: latest,
		});
		return remaining;
	});

	// Connections open on a timer, so open them before the timers are faked
	await registrar.getInstalledMigrationNumber();
	await db.sql`select 1`;
	// The wait between two exit checks runs on fake timers
	vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
	const pollUntil = (condition: () => boolean | Promise<boolean>) =>
		waitForCondition(async () => {
			vi.advanceTimersByTime(2500);
			return condition();
		});

	const migrating = new SchemaManager(migrator).ensureLatest(new AbortController().signal);
	let settled = false;
	migrating.finally(() => (settled = true)).catch(() => {});

	await pollUntil(
		async () =>
			settled ||
			(
				await db.sql`
					select 1 from pgconductor._private_orchestrators
					where id = ${lateId}::uuid and shutdown_reason is not null
				`
			).length > 0,
	);
	expect(await registrar.getInstalledMigrationNumber()).toBe(latest);

	const heartbeat = await registrar.orchestratorHeartbeat({ orchestratorId: lateId });
	expect(heartbeat?.shutdown_reason).toBe("breaking_migration");
	await registrar.orchestratorShutdown({ orchestratorId: lateId });

	await pollUntil(() => settled);
	expect((await migrating).migrated).toBe(true);
	expect(await registrar.getInstalledMigrationNumber()).toBe(latest + 1);
}, 30000);

test("an older orchestrator that registers during a breaking migration does not start", async () => {
	const db = await child();
	const migrator = client(connect(db));
	const blocker = connect(db);
	const conductor = Conductor.create({ sql: connect(db), context: {} });
	await conductor.ensureInstalled();

	// The migration holds its locks until the test releases the advisory lock
	await blocker`select pg_advisory_lock(4242)`;
	const migrating = migrator.applyMigration(
		{
			version: latest + 1,
			name: "breaking",
			sql: "select pg_advisory_xact_lock(4242)",
			breaking: true,
		},
		{ fence: true },
	);
	const waitingOnLock = async (count: number) =>
		(
			await db.sql`
				select 1 from pg_stat_activity
				where datname = current_database() and wait_event_type = 'Lock'
			`
		).length === count;
	await until(() => waitingOnLock(1));

	const orchestrator = Orchestrator.create({ conductor });
	const starting = orchestrator.start();
	starting.catch(() => {});
	await until(() => waitingOnLock(2));
	await blocker`select pg_advisory_unlock(4242)`;

	expect(await migrating).toBe("applied");
	await expect(starting).rejects.toThrow("newer_migration_detected");
	await orchestrator.stopped.catch(() => {});
	expect(await db.sql`select id from pgconductor._private_orchestrators`).toEqual([]);
}, 30000);

/** Another process with the migration lock, which its own connection can take again to migrate. */
async function lockHolder(db: TestDatabase) {
	const sql = connect(db);
	await sql`select pg_advisory_lock(hashtext('pgconductor:migrations'))`;
	return {
		sql,
		client: client(sql),
		release: () => sql`select pg_advisory_unlock(hashtext('pgconductor:migrations'))`,
	};
}

/** Resolves once the client found the migration lock busy. */
function foundBusy(db: DatabaseClient) {
	const busy = new Deferred<void>();
	const applyMigration = db.applyMigration.bind(db);
	vi.spyOn(db, "applyMigration").mockImplementation(async (...args) => {
		const status = await applyMigration(...args);
		if (status === "busy") busy.resolve();
		return status;
	});
	return busy.promise;
}

test("a waiting process sees that another one migrated without taking the lock", async () => {
	const db = await child();
	const holder = await lockHolder(db);
	const waiter = client(connect(db));
	const busy = foundBusy(waiter);

	const waiting = new SchemaManager(waiter).ensureLatest(new AbortController().signal);
	await busy;
	await new SchemaManager(holder.client).ensureLatest(new AbortController().signal);

	// The lock is still held, as by one of many processes that wait together
	expect(await waiting).toEqual({ migrated: false, shouldShutdown: false });
	expect(await waiter.getInstalledMigrationNumber()).toBe(latest);
}, 15000);

test("a schema that becomes newer than the code during the wait is rejected", async () => {
	const db = await child();
	const holder = await lockHolder(db);
	const conductor = Conductor.create({ sql: connect(db), context: {} });
	const busy = foundBusy(conductor.db);
	const waiting = conductor.ensureInstalled();
	waiting.catch(() => {});
	await busy;

	// In one transaction, so the waiting process never reads its own latest version
	await holder.sql.begin(async (tx) => {
		for (const migration of new MigrationStore().getAllMigrations()) {
			await tx.unsafe(migration.sql);
			await tx`
				insert into pgconductor.schema_migrations (version, name)
				values (${migration.version}, ${migration.name})
			`;
		}
		await tx`
			insert into pgconductor.schema_migrations (version, name) values (${latest + 1}, 'future')
		`;
	});

	await expect(waiting).rejects.toThrow(
		"The database schema is newer than this version of Postgres Conductor",
	);
}, 15000);

test("a waiting process migrates when the one holding the lock did not", async () => {
	const db = await child();
	const holder = await lockHolder(db);
	const waiter = client(connect(db));
	const busy = foundBusy(waiter);

	const waiting = new SchemaManager(waiter).ensureLatest(new AbortController().signal);
	await busy;
	expect(await holder.client.getInstalledMigrationNumber()).toBe(-1);
	await holder.release();

	expect(await waiting).toEqual({ migrated: true, shouldShutdown: false });
	expect(await waiter.getInstalledMigrationNumber()).toBe(latest);
}, 15000);

test("aborting ends the wait for another process's migration without another statement", async () => {
	const db = await child();
	await lockHolder(db);
	const waiter = client(connect(db));
	const reads = vi.spyOn(waiter, "getInstalledMigrationNumber");
	const controller = new AbortController();
	const applyMigration = waiter.applyMigration.bind(waiter);
	vi.spyOn(waiter, "applyMigration").mockImplementation(async (...args) => {
		const status = await applyMigration(...args);
		setImmediate(() => controller.abort());
		return status;
	});

	await expect(new SchemaManager(waiter).ensureLatest(controller.signal)).rejects.toThrow();

	expect(reads).toHaveBeenCalledTimes(1);
	expect(waiter.applyMigration).toHaveBeenCalledTimes(1);
}, 15000);

test("a current schema takes one read", async () => {
	const db = await child();
	const current = client(connect(db));
	await new SchemaManager(current).ensureLatest(new AbortController().signal);
	const reads = vi.spyOn(current, "getInstalledMigrationNumber");
	const applies = vi.spyOn(current, "applyMigration");

	await new SchemaManager(current).ensureLatest(new AbortController().signal);

	expect(reads).toHaveBeenCalledTimes(1);
	expect(applies).not.toHaveBeenCalled();
});

test("newer orchestrators that wait together apply a breaking migration once, after the older one exits", async () => {
	const db = await child();
	const migrators = [client(connect(db)), client(connect(db)), client(connect(db))];
	const older = client(connect(db));
	await new SchemaManager(older).ensureLatest(new AbortController().signal);
	const olderId = crypto.randomUUID();
	await older.registerOrchestrator({
		orchestratorId: olderId,
		version: "old",
		migrationNumber: latest,
	});
	await db.sql`create table public.applied (at timestamptz default clock_timestamp())`;
	breakingMigration("insert into public.applied default values");
	vi.spyOn(MigrationStore.prototype, "getLatestMigrationNumber").mockReturnValue(latest + 1);

	const migrating = Promise.all(
		migrators.map((db) => new SchemaManager(db).ensureLatest(new AbortController().signal)),
	);
	migrating.catch(() => {});
	await until(
		async () =>
			(await older.orchestratorHeartbeat({ orchestratorId: olderId }))?.shutdown_reason ===
			"breaking_migration",
	);
	expect(await older.getInstalledMigrationNumber()).toBe(latest);
	await older.orchestratorShutdown({ orchestratorId: olderId });

	for (const { shouldShutdown } of await migrating) expect(shouldShutdown).toBe(false);
	expect(await older.getInstalledMigrationNumber()).toBe(latest + 1);
	expect(await db.sql`select 1 from public.applied`).toHaveLength(1);
}, 30000);
