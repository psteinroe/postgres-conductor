import postgres from "postgres";
import { test, expect, describe, beforeAll, afterAll, afterEach, vi } from "vitest";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";
import { DatabaseClient } from "../../src/database-client";
import { SchemaManager } from "../../src/schema-manager";
import { MigrationStore } from "../../src/migration-store";
import { DefaultLogger } from "../../src/lib/logger";
import { Deferred } from "../../src/lib/deferred";
import { waitFor } from "../../src/lib/wait-for";
import { waitForCondition } from "../test-utils";

describe("SchemaManager", () => {
	const latest = new MigrationStore().getLatestMigrationNumber();
	/** A migration after the latest, which tests fake. */
	const next = latest + 1;
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.all(databases.map((db) => db.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	test("ensureLatest works on clean database", async () => {
		const db = await pool.child();
		databases.push(db);
		const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
		const schemaManager = new SchemaManager(client);

		const controller = new AbortController();
		const result = await schemaManager.ensureLatest(controller.signal);

		expect(result.shouldShutdown).toBe(false);
		expect(result.migrated).toBe(true);

		const tables = await db.sql<{ table_name: string }[]>`
			SELECT table_name
			FROM information_schema.tables
			WHERE table_schema = 'pgconductor'
			ORDER BY table_name
		`;

		const tableNames = tables.map((t) => t.table_name);
		expect(tableNames).toContain("schema_migrations");
		expect(tableNames).toContain("_private_tasks");
		expect(tableNames).toContain("_private_executions");
		expect(tableNames).not.toContain("_private_event_subscriptions");

		// Calling again should report no migration needed
		const result2 = await schemaManager.ensureLatest(controller.signal);
		expect(result2.shouldShutdown).toBe(false);
		expect(result2.migrated).toBe(false);
	}, 30000);

	test("breaking migration waits for signalled older orchestrators to exit", async () => {
		const db = await pool.child();
		databases.push(db);
		const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
		const controller = new AbortController();
		await new SchemaManager(client).ensureLatest(controller.signal);

		const olderId = crypto.randomUUID();
		await client.registerOrchestrator({
			orchestratorId: olderId,
			version: "old",
			migrationNumber: latest,
		});

		const getMigration = MigrationStore.prototype.getMigration;
		const spy = vi.spyOn(MigrationStore.prototype, "getMigration").mockImplementation(function (
			this: MigrationStore,
			version: number,
		) {
			if (version === next) {
				return { version, name: "breaking", sql: "select 1", breaking: true };
			}
			return getMigration.call(this, version);
		});

		try {
			const migrating = new SchemaManager(client).ensureLatest(controller.signal);

			const state = await Promise.race([
				migrating.then(() => "migrated"),
				waitFor(3000).then(() => "waiting"),
			]);
			expect(state).toBe("waiting");

			const heartbeat = await client.orchestratorHeartbeat({ orchestratorId: olderId });
			expect(heartbeat?.shutdown_reason).toBe("breaking_migration");

			// An older orchestrator restarted after the first sweep is signalled too
			const restartedId = crypto.randomUUID();
			const { shutdown_reason } = await client.registerOrchestrator({
				orchestratorId: restartedId,
				version: "old",
				migrationNumber: latest,
			});
			expect(shutdown_reason).toBeNull();
			await waitForCondition(
				async () =>
					(await client.orchestratorHeartbeat({ orchestratorId: restartedId }))?.shutdown_reason ===
					"breaking_migration",
				5000,
			);
			expect(
				await Promise.race([migrating.then(() => "migrated"), waitFor(100).then(() => "waiting")]),
			).toBe("waiting");

			await client.orchestratorShutdown({ orchestratorId: olderId });
			await client.orchestratorShutdown({ orchestratorId: restartedId });

			const result = await migrating;
			expect(result.migrated).toBe(true);
			expect(await client.getInstalledMigrationNumber()).toBe(next);
		} finally {
			spy.mockRestore();
		}
	}, 30000);

	test("aborting stops waiting for older orchestrators to exit", async () => {
		const db = await pool.child();
		databases.push(db);
		const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
		await new SchemaManager(client).ensureLatest(new AbortController().signal);

		await client.registerOrchestrator({
			orchestratorId: crypto.randomUUID(),
			version: "old",
			migrationNumber: latest,
		});

		const getMigration = MigrationStore.prototype.getMigration;
		const spy = vi.spyOn(MigrationStore.prototype, "getMigration").mockImplementation(function (
			this: MigrationStore,
			version: number,
		) {
			if (version === next) {
				return { version, name: "breaking", sql: "select 1", breaking: true };
			}
			return getMigration.call(this, version);
		});

		try {
			const controller = new AbortController();
			const migrating = new SchemaManager(client).ensureLatest(controller.signal);
			migrating.catch(() => {});
			await waitFor(300);
			controller.abort();

			const state = await Promise.race([
				migrating.then(
					() => "migrated",
					() => "aborted",
				),
				waitFor(1000).then(() => "waiting"),
			]);
			expect(state).toBe("aborted");
			expect(await client.getInstalledMigrationNumber()).toBe(latest);
		} finally {
			spy.mockRestore();
		}
	}, 30000);

	describe("the index on ended executions", () => {
		const migration = 4;
		const indexes = (db: TestDatabase) => db.sql<{ table: string; valid: boolean; oid: number }[]>`
			select t.relname as table, i.indisvalid as valid, i.indexrelid::int as oid
			from pg_index i
			join pg_class t on t.oid = i.indrelid
			where pg_get_indexdef(i.indexrelid) ~ '\\(task_key, created_at\\) WHERE'
				and t.relname ~ '^(_private_executions|executions_(default|later))'
			order by t.relname
		`;
		const installedBefore = async () => {
			const db = await pool.child();
			databases.push(db);
			const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
			const store = new MigrationStore();
			for (let version = 0; version < migration; version++) {
				const earlier = store.getMigration(version);
				if (earlier) await client.applyMigration(earlier);
			}
			const adding = store.getMigration(migration);
			if (!adding) throw new Error("no migration");
			return { db, client, adding };
		};

		test("gives up on the lock while a transaction writes, and is tried again", async () => {
			const { db, client, adding } = await installedBefore();
			const other = postgres(db.url, { max: 1 });
			const release = new Deferred<void>();
			const locked = new Deferred<void>();
			const writing = other.begin(async (tx) => {
				await tx`insert into pgconductor._private_executions (task_key, queue) values ('t', 'default')`;
				locked.resolve();
				await release.promise;
			});
			await locked.promise;

			expect(await client.applyMigration(adding)).toBe("busy");
			expect(await client.getInstalledMigrationNumber()).toBe(migration - 1);
			expect(await indexes(db)).toHaveLength(0);

			release.resolve();
			await writing;
			expect(await client.applyMigration(adding)).toBe("applied");
			const [setting] = await db.sql`show lock_timeout`;
			expect(setting).toEqual({ lock_timeout: "0" });

			// a queue created later gets the index too
			await db.sql`insert into pgconductor._private_queues (name) values ('later')`;
			const after = await indexes(db);
			expect(after.map((index) => index.table.replace(/_[0-9a-f]{8}$/, ""))).toEqual([
				"_private_executions",
				"executions_default",
				"executions_later",
			]);
			expect(after.every((index) => index.valid)).toBe(true);
			await other.end();
		}, 30000);

		test("does not wait for a transaction that only read", async () => {
			const { db, client, adding } = await installedBefore();
			const other = postgres(db.url, { max: 1 });
			await other.begin(async (tx) => {
				await tx`select 1 from pgconductor._private_executions`;
				expect(await client.applyMigration(adding)).toBe("applied");
			});
			await other.end();
		}, 30000);

		test.each([true, false])(
			"built beforehand (valid: %s)",
			async (valid) => {
				const { db, client, adding } = await installedBefore();
				// as documented in docs/content/scaling/live-migrations
				const [row] = await db.sql<{ statement: string }[]>`
				select format(
					'create index concurrently if not exists %I on pgconductor.%I (task_key, created_at) where completed_at is not null or failed_at is not null',
					'idx_' || c.relname || '_task_ended',
					c.relname
				) as statement
				from pg_inherits i
				join pg_class c on c.oid = i.inhrelid
				where i.inhparent = 'pgconductor._private_executions'::regclass
					and c.relname like 'executions_default_%'
			`;
				if (!row) throw new Error("no partition");
				await db.sql.unsafe(row.statement);
				if (!valid) {
					await db.sql`
					update pg_index set indisvalid = false
					where indexrelid = (select oid from pg_class where relname like 'idx_executions_default_%_task_ended')
				`;
				}
				const [built] = await indexes(db);
				expect(built?.valid).toBe(valid);

				expect(await client.applyMigration(adding)).toBe("applied");
				const after = await indexes(db);
				expect(after.map((index) => index.valid)).toEqual([true, true]);
				expect(after[1]?.oid === built?.oid).toBe(valid);
			},
			30000,
		);
	});

	test("a database installed up to any earlier migration upgrades to the latest, with its executions", async () => {
		const store = new MigrationStore();
		for (let installed = 1; installed < latest; installed++) {
			const db = await pool.child();
			databases.push(db);
			const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
			// As a release that knew migrations up to `installed` left the database
			for (let version = 0; version <= installed; version++) {
				const migration = store.getMigration(version);
				if (migration) await client.applyMigration(migration);
			}
			expect(await client.getInstalledMigrationNumber()).toBe(installed);
			const [{ id }] = await db.sql<[{ id: string }]>`
				select id from pgconductor.invoke('upgraded', p_payload => '{"kept": true}'::jsonb)
			`;

			const result = await new SchemaManager(client).ensureLatest(new AbortController().signal);

			expect(result.migrated).toBe(true);
			expect(await client.getInstalledMigrationNumber()).toBe(latest);
			const [kept] = await db.sql<{ payload: unknown }[]>`
				select payload from pgconductor._private_executions where id = ${id}
			`;
			expect(kept?.payload).toEqual({ kept: true });
		}
	}, 60000);
});
