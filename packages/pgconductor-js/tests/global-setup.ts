import type { TestProject } from "vitest/node";
import { claimRun, createTemplate, startPostgres } from "./fixtures/test-database";
import { sharedPostgres } from "./fixtures/shared-postgres";

// The container is thrown away, so it need not survive a crash
const NO_DURABILITY = ["fsync=off", "synchronous_commit=off", "full_page_writes=off"];

export default async function setup(project: TestProject) {
	const shared = sharedPostgres();
	const postgres = shared
		? { url: shared, stop: async () => {} }
		: await startPostgres(NO_DURABILITY);
	try {
		const run = await claimRun(postgres.url);
		try {
			project.provide("databaseUrl", postgres.url);
			project.provide("testRun", run.id);
			project.provide("templateDatabase", await createTemplate(postgres.url, run.id));
		} catch (err) {
			await run.release();
			throw err;
		}
		// For tests/integration/testing.test.ts, which only uses the public API
		process.env.DATABASE_URL = postgres.url;
		return async () => {
			try {
				await run.release();
			} finally {
				await postgres.stop();
			}
		};
	} catch (err) {
		await postgres.stop();
		throw err;
	}
}

declare module "vitest" {
	export interface ProvidedContext {
		databaseUrl: string;
		/** This run's claim, part of the names of its databases (`claimRun`) */
		testRun: string;
		/** A database with the schema installed, which `TestDatabasePool` clones */
		templateDatabase: string;
	}
}
