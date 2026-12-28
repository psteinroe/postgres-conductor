import postgres, { type Sql } from "postgres";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { inject } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { SchemaManager } from "../../src/schema-manager";
import { createTestClock, type TestClock } from "../../src/testing";

function databaseUrl(masterUrl: string, name: string): string {
	return masterUrl.replace(/\/[^/]+$/, `/${name}`);
}

function uniqueName(prefix: string): string {
	return `${prefix}_${crypto.randomUUID().replace(/-/g, "_")}`;
}

async function runOnMaster(masterUrl: string, ...statements: string[]): Promise<void> {
	const master = postgres(masterUrl, { max: 1, onnotice: () => {} });
	try {
		for (const statement of statements) await master.unsafe(statement);
	} finally {
		await master.end();
	}
}

export class TestDatabase {
	public readonly sql: Sql;
	public readonly client: DatabaseClient;
	public readonly clock: TestClock;
	public readonly name: string;
	public readonly url: string;
	private readonly masterUrl: string;

	private constructor(sql: Sql, name: string, masterUrl: string, url: string) {
		this.sql = sql;
		this.client = new DatabaseClient({ sql, logger: new DefaultLogger() });
		this.clock = createTestClock(sql);
		this.name = name;
		this.masterUrl = masterUrl;
		this.url = url;
	}

	/** A clone of the database `template`, or an empty database without one. */
	static async create(masterUrl: string, template?: string): Promise<TestDatabase> {
		const name = uniqueName("pgc_test");
		await runOnMaster(
			masterUrl,
			template ? `create database ${name} template ${template}` : `create database ${name}`,
		);

		const testDbUrl = databaseUrl(masterUrl, name);
		// Use max: 1 to ensure only one connection, making fake time work reliably
		const sql = postgres(testDbUrl, { max: 1 });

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

/**
 * Creates a database with the latest schema for `TestDatabase.create()` to clone, under a unique
 * name, because a server given by `DATABASE_URL` may be shared. Returns its name and drops it with
 * `drop()`.
 */
export async function createTemplate(
	masterUrl: string,
): Promise<{ name: string; drop: () => Promise<void> }> {
	const name = uniqueName("pgc_test_template");
	const drop = () => runOnMaster(masterUrl, `drop database if exists ${name} with (force)`);

	try {
		await runOnMaster(masterUrl, `create database ${name}`);
		const sql = postgres(databaseUrl(masterUrl, name), { max: 1, onnotice: () => {} });
		try {
			const client = new DatabaseClient({ sql, logger: new DefaultLogger() });
			await new SchemaManager(client).ensureLatest(new AbortController().signal);
		} finally {
			await sql.end();
		}
		// Postgres refuses to clone a database someone is connected to
		await runOnMaster(masterUrl, `alter database ${name} with allow_connections false`);
	} catch (err) {
		await drop().catch((dropErr) => console.error(`Failed to drop ${name}`, dropErr));
		throw err;
	}

	return { name, drop };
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
		private readonly template?: string,
	) {
		this.masterUrl = masterUrl;
	}

	// The integration project's global setup starts one Postgres and provides its URL and the name
	// of the template database. A pool of another server has no template
	static async create(masterUrl?: string): Promise<TestDatabasePool> {
		return masterUrl
			? new TestDatabasePool(masterUrl)
			: new TestDatabasePool(inject("databaseUrl"), inject("templateDatabase"));
	}

	/**
	 * A database of its own with the latest schema installed. Tests of installing or migrating pass
	 * `installed: false` for an empty one.
	 */
	async child({ installed = true }: { installed?: boolean } = {}): Promise<TestDatabase> {
		if (installed && !this.template) throw new Error("This pool has no template database");
		const db = await TestDatabase.create(this.masterUrl, installed ? this.template : undefined);
		this.children.push(db);
		return db;
	}

	async destroy(): Promise<void> {
		// Close all child connections
		await Promise.all(this.children.map((child) => child.sql.end()));

		// Drop all databases
		const master = postgres(this.masterUrl, { max: 1, onnotice: () => {} });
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
