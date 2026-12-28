import { afterAll, beforeAll, expect, test } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { sql } from "../../src/lib/sql";
import { TestDatabasePool } from "../fixtures/test-database";

let pool: TestDatabasePool;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
	await pool?.destroy();
});

async function backendsOf(client: DatabaseClient): Promise<Set<number>> {
	const connections = client["connections"];
	const rows = await Promise.all(
		Array.from({ length: 30 }, () =>
			connections.run(sql<{ pid: number }[]>`select pg_backend_pid() as pid, pg_sleep(0.02)`),
		),
	);
	return new Set(rows.map(([row]) => row?.pid || 0));
}

test.each([
	{ query: "?max=3", size: 3 },
	{ query: "?max=3&prepare=false", size: 3 },
	{ query: "?max=0", size: 1 },
])("a connection string with $query opens $size connections", async ({ query, size }) => {
	const db = await pool.child();
	const client = new DatabaseClient({
		connectionString: `${db.url}${query}`,
		logger: new DefaultLogger(),
	});
	const own = client.withOwnConnection();
	try {
		const [backends, ownBackends] = await Promise.all([backendsOf(client), backendsOf(own)]);
		expect(backends.size).toBe(size);
		expect(ownBackends.size).toBe(1);
		expect(backends.isDisjointFrom(ownBackends)).toBe(true);
	} finally {
		await Promise.all([client.close(), own.close()]);
	}
});
