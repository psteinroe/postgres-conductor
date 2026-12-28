import type { Pool } from "pg";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { inject } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { SchemaManager } from "../../src/schema-manager";
import { createTestClock, type TestClock } from "../../src/testing";
import { connect, type PoolSql } from "./sql";

function databaseUrl(masterUrl: string, name: string): string {
	return masterUrl.replace(/\/[^/]+$/, `/${name}`);
}

function databaseName(run: string): string {
	return `pgc_run_${run}_${crypto.randomUUID().replace(/-/g, "")}`;
}

async function runOnMaster(masterUrl: string, ...statements: string[]): Promise<void> {
	const master = connect(masterUrl, { max: 1 });
	try {
		for (const statement of statements) await master.unsafe(statement);
	} finally {
		await master.end();
	}
}

export class TestDatabase {
	public readonly sql: PoolSql;
	public readonly client: DatabaseClient;
	public readonly clock: TestClock;
	public readonly name: string;
	public readonly url: string;
	private readonly masterUrl: string;

	/** The pool of `sql`, for what a test runs on the same connection */
	get pool(): Pool {
		return this.sql.pool;
	}

	private constructor(sql: PoolSql, name: string, masterUrl: string, url: string) {
		this.sql = sql;
		this.client = new DatabaseClient({ pool: sql.pool, logger: new DefaultLogger() });
		this.clock = createTestClock(sql.pool);
		this.name = name;
		this.masterUrl = masterUrl;
		this.url = url;
	}

	/** A clone of the database `template`, or an empty database without one. */
	static async create(masterUrl: string, run: string, template?: string): Promise<TestDatabase> {
		const name = databaseName(run);
		await runOnMaster(
			masterUrl,
			template ? `create database ${name} template ${template}` : `create database ${name}`,
		);

		const testDbUrl = databaseUrl(masterUrl, name);
		// Use max: 1 to ensure only one connection, making fake time work reliably
		const sql = connect(testDbUrl, { max: 1 });

		return new TestDatabase(sql, name, masterUrl, testDbUrl);
	}

	// Claims need a registered owner
	async registerOrchestrator(orchestratorId: string = crypto.randomUUID()): Promise<string> {
		await this.client.registerOrchestrator({ orchestratorId, version: "test", migrationNumber: 1 });
		return orchestratorId;
	}

	async close(): Promise<void> {
		await this.sql.end();
	}

	async destroy(): Promise<void> {
		await this.sql.end();
		await runOnMaster(this.masterUrl, `drop database if exists ${this.name} with (force)`);
	}
}

const runLock = (run: string) => `hashtextextended('pgconductor:test-run:${run}', 0)`;

/**
 * Claims a run id on a server that other runs may use too. The names of the run's databases contain
 * it, and a session lock shows that the run is alive, so a later run drops the databases of runs that
 * were killed and never those of a running one. `release()` drops what is left of this run.
 */
export async function claimRun(
	masterUrl: string,
): Promise<{ id: string; release: () => Promise<void> }> {
	const id = crypto.randomUUID().replace(/-/g, "").slice(0, 12);
	// One connection for the whole run, because the lock ends with it
	const sql = connect(masterUrl, { max: 1 });
	const dropDatabases = async (run: string) => {
		const rows = await sql<{ name: string }[]>`
			select datname as name from pg_database where starts_with(datname, ${`pgc_run_${run}_`})
		`;
		for (const { name } of rows) await sql.unsafe(`drop database if exists ${name} with (force)`);
	};
	try {
		await sql.unsafe(`select pg_advisory_lock(${runLock(id)})`);
		const runs = await sql<{ run: string }[]>`
			select distinct substring(datname from '^pgc_run_([0-9a-f]{12})_') as run
			from pg_database where datname ~ '^pgc_run_[0-9a-f]{12}_'
		`;
		for (const { run } of runs) {
			const [row] = await sql.unsafe<{ dead: boolean }[]>(
				`select pg_try_advisory_lock(${runLock(run)}) as dead`,
			);
			if (!row?.dead) continue;
			await dropDatabases(run);
			await sql.unsafe(`select pg_advisory_unlock(${runLock(run)})`);
		}
	} catch (err) {
		await sql.end();
		throw err;
	}
	return {
		id,
		release: async () => {
			try {
				await dropDatabases(id);
			} finally {
				await sql.end();
			}
		},
	};
}

/** Creates a database of the run with the latest schema for `TestDatabase.create()` to clone. */
export async function createTemplate(masterUrl: string, run: string): Promise<string> {
	const name = databaseName(run);
	await runOnMaster(masterUrl, `create database ${name}`);
	const sql = connect(databaseUrl(masterUrl, name), { max: 1 });
	try {
		const client = new DatabaseClient({ pool: sql.pool, logger: new DefaultLogger() });
		await new SchemaManager(client).ensureLatest(new AbortController().signal);
	} finally {
		await sql.end();
	}
	// Postgres refuses to clone a database someone is connected to
	await runOnMaster(masterUrl, `alter database ${name} with allow_connections false`);
	return name;
}

/** `settings` configure the container only, never a server given by `DATABASE_URL`. */
export async function startPostgres(
	settings: string[] = [],
): Promise<{ url: string; stop: () => Promise<unknown> }> {
	// If DATABASE_URL is set (e.g., in CI), use it instead of starting a container
	const databaseUrl = process.env.DATABASE_URL;
	if (databaseUrl) {
		return { url: databaseUrl, stop: async () => {} };
	}

	const container = await new PostgreSqlContainer("postgres:15")
		.withCommand(["postgres", ...["wal_level=logical", ...settings].flatMap((s) => ["-c", s])])
		.start();
	return { url: container.getConnectionUri(), stop: () => container.stop() };
}

export class TestDatabasePool {
	private readonly masterUrl: string;
	private readonly children: TestDatabase[] = [];

	private constructor(
		masterUrl: string,
		private readonly run: string,
		private readonly template?: string,
	) {
		this.masterUrl = masterUrl;
	}

	// The integration project's global setup provides the server's URL, the run's claim and the name
	// of the template database. A pool of another server has no template
	static async create(masterUrl?: string): Promise<TestDatabasePool> {
		return masterUrl
			? new TestDatabasePool(masterUrl, "unclaimed")
			: new TestDatabasePool(inject("databaseUrl"), inject("testRun"), inject("templateDatabase"));
	}

	/**
	 * A database of its own with the latest schema installed. Tests of installing or migrating pass
	 * `installed: false` for an empty one.
	 */
	async child({ installed = true }: { installed?: boolean } = {}): Promise<TestDatabase> {
		if (installed && !this.template) throw new Error("This pool has no template database");
		const db = await TestDatabase.create(
			this.masterUrl,
			this.run,
			installed ? this.template : undefined,
		);
		this.children.push(db);
		return db;
	}

	async destroy(): Promise<void> {
		// Close all child connections
		await Promise.all(this.children.map((child) => child.sql.end()));

		// Drop all databases
		const master = connect(this.masterUrl, { max: 1 });
		try {
			await Promise.all(
				this.children.map((child) =>
					master.unsafe(`drop database if exists ${child.name} with (force)`),
				),
			);
		} finally {
			await master.end();
		}

		this.children.length = 0;
	}
}
