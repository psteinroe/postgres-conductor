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
		const db = await pool.child({ installed: false });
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
		const db = await pool.child({ installed: false });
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

		const checks = vi.spyOn(client, "countActiveOrchestratorsBelow");
		// The wait between two checks runs on fake timers
		vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
		const pollUntil = (condition: () => boolean | Promise<boolean>) =>
			waitForCondition(async () => {
				vi.advanceTimersByTime(2500);
				return condition();
			});

		try {
			let settled = false;
			const migrating = new SchemaManager(client).ensureLatest(controller.signal);
			const settle = () => {
				settled = true;
			};
			migrating.then(settle, settle);
			// Two more checks started, so the first of them returned and left it waiting
			const keepsWaiting = async () => {
				const seen = checks.mock.calls.length;
				await pollUntil(() => settled || checks.mock.calls.length >= seen + 2);
				return settled ? "migrated" : "waiting";
			};

			expect(await keepsWaiting()).toBe("waiting");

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
			await pollUntil(
				async () =>
					(await client.orchestratorHeartbeat({ orchestratorId: restartedId }))?.shutdown_reason ===
					"breaking_migration",
			);
			expect(await keepsWaiting()).toBe("waiting");

			await client.orchestratorShutdown({ orchestratorId: olderId });
			await client.orchestratorShutdown({ orchestratorId: restartedId });

			await pollUntil(() => settled);
			const result = await migrating;
			expect(result.migrated).toBe(true);
			expect(await client.getInstalledMigrationNumber()).toBe(next);
		} finally {
			vi.useRealTimers();
			spy.mockRestore();
		}
	}, 30000);

	test("aborting stops waiting for older orchestrators to exit", async () => {
		const db = await pool.child({ installed: false });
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

	describe("the exchange of the schedule index", () => {
		const migration = 10;
		const indexes = async (db: TestDatabase) => {
			const rows = await db.sql<{ name: string; valid: boolean; oid: number }[]>`
				select c.relname as name, i.indisvalid as valid, c.oid::int as oid
				from pg_index i
				join pg_class c on c.oid = i.indexrelid
				where c.relname like 'idx_executions_default_%schedule'
				order by c.relname
			`;
			return rows.map((row) => ({ ...row, name: row.name.replace(/^.*?_[0-9a-f]{8}_/, "") }));
		};
		const installedBefore = async () => {
			const db = await pool.child({ installed: false });
			databases.push(db);
			const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
			const store = new MigrationStore();
			for (let version = 0; version < migration; version++) {
				const earlier = store.getMigration(version);
				if (earlier) await client.applyMigration(earlier);
			}
			const exchange = store.getMigration(migration);
			if (!exchange) throw new Error("no migration");
			return { db, client, exchange };
		};
		const build = (db: TestDatabase) => db.sql`
			select format(
				'create index concurrently %I on pgconductor.%I (task_key, split_part(dedupe_key, ''::'', 2)) where cron_expression is not null and completed_at is null and failed_at is null',
				'idx_' || c.relname || '_open_schedule', c.relname
			) as statement
			from pg_class c where c.relname like 'executions_default_%' and c.relkind = 'r'
		`;

		test("gives up on the lock and is tried again", async () => {
			const { db, client, exchange } = await installedBefore();
			const other = postgres(db.url, { max: 1 });
			const release = new Deferred<void>();
			const locked = new Deferred<void>();
			const reading = other.begin(async (tx) => {
				await tx`select 1 from pgconductor._private_executions`;
				locked.resolve();
				await release.promise;
			});
			await locked.promise;

			expect(await client.applyMigration(exchange)).toBe("busy");
			expect(await client.getInstalledMigrationNumber()).toBe(migration - 1);
			expect((await indexes(db)).map(({ name }) => name)).toEqual(["schedule"]);

			release.resolve();
			await reading;
			await other.end();
			expect(await client.applyMigration(exchange)).toBe("applied");
			expect((await indexes(db)).map(({ name }) => name)).toEqual(["open_schedule"]);
			const [setting] = await db.sql`show lock_timeout`;
			expect(setting).toEqual({ lock_timeout: "0" });
		}, 30000);

		test("keeps an index built beforehand, unless that build failed", async () => {
			for (const valid of [true, false]) {
				const { db, client, exchange } = await installedBefore();
				const [row] = await build(db);
				await db.sql.unsafe(row?.statement);
				if (!valid) {
					await db.sql`
						update pg_index set indisvalid = false
						where indexrelid = (select oid from pg_class where relname like 'idx_executions_default_%_open_schedule')
					`;
				}
				const built = (await indexes(db)).find(({ name }) => name === "open_schedule");
				expect(built?.valid).toBe(valid);

				expect(await client.applyMigration(exchange)).toBe("applied");
				const after = await indexes(db);
				expect(after).toMatchObject([{ name: "open_schedule", valid: true }]);
				expect(after[0]?.oid === built?.oid).toBe(valid);
			}
		}, 30000);
	});

	test("a database installed up to any earlier migration upgrades to the latest, with its executions", async () => {
		const store = new MigrationStore();
		for (let installed = 1; installed < latest; installed++) {
			const db = await pool.child({ installed: false });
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

			// its queues have the indexes a new queue gets
			await db.sql`insert into pgconductor._private_queues (name) values ('created-after')`;
			const indexes = await db.sql<{ queue: string; definitions: string[] }[]>`
				select queue.name as queue,
					array_agg(replace(pg_get_indexdef(i.indexrelid), c.relname, 'partition') order by
						replace(pg_get_indexdef(i.indexrelid), c.relname, 'partition')) as definitions
				from (values ('default'), ('created-after')) queue(name)
				join pg_class c on c.relname like 'executions\\_%'
					and pg_get_expr(c.relpartbound, c.oid) = format('FOR VALUES IN (%L)', queue.name)
				join pg_index i on i.indrelid = c.oid
				where pg_get_indexdef(i.indexrelid) like '%INDEX idx\\_%'
				group by queue.name
				order by queue.name
			`;
			expect(indexes.map(({ queue }) => queue)).toEqual(["created-after", "default"]);
			expect(indexes[1]?.definitions).toEqual(indexes[0]?.definitions);
		}
	}, 60000);
});
