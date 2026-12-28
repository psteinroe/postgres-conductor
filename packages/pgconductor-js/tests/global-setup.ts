import type { TestProject } from "vitest/node";
import { createTemplate, startPostgres } from "./fixtures/test-database";

// The container is thrown away, so it need not survive a crash
const NO_DURABILITY = ["fsync=off", "synchronous_commit=off", "full_page_writes=off"];

export default async function setup(project: TestProject) {
	const postgres = await startPostgres(NO_DURABILITY);
	try {
		const template = await createTemplate(postgres.url);
		project.provide("databaseUrl", postgres.url);
		project.provide("templateDatabase", template.name);
		// For tests/integration/testing.test.ts, which only uses the public API
		process.env.DATABASE_URL = postgres.url;
		return async () => {
			try {
				await template.drop();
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
		/** A database with the schema installed, which `TestDatabasePool` clones */
		templateDatabase: string;
	}
}
