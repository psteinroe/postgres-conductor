import { connect } from "../../tests/fixtures/sql";
import { Conductor } from "../../src/conductor";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { TestDatabasePool, startPostgres } from "../../tests/fixtures/test-database";

const taskDefinitions = [
	defineTask({ name: "simple" }),
	defineTask({ name: "with-steps" }),
	defineTask({ name: "work" }),
	defineTask({ name: "work-q1", queue: "q1" }),
	defineTask({ name: "work-q2", queue: "q2" }),
	defineTask({ name: "work-q3", queue: "q3" }),
	defineTask({ name: "work-q4", queue: "q4" }),
	defineTask({ name: "unlimited" }),
	defineTask({ name: "limited" }),
] as const;

export class BenchmarkDatabase {
	static async create() {
		const postgres = await startPostgres();
		const pool = await TestDatabasePool.create(postgres.url);
		const db = await pool.child({ installed: false });

		// The test fixture's single connection serializes every worker; benchmark with a real pool
		const sql = connect(db.url, {
			max: Number(process.env.PERF_POOL_SIZE || 10),
		});
		const conductor = Conductor.create({
			pool: sql.pool,
			tasks: TaskSchemas.fromSchema(taskDefinitions),
			context: {},
		});

		return { conductor, db, pool, postgres, sql };
	}

	static async cleanup(ctx: BenchmarkContext): Promise<void> {
		await ctx.sql.end();
		await ctx.pool.destroy();
		await ctx.postgres.stop();
	}
}

export type BenchmarkContext = Awaited<ReturnType<typeof BenchmarkDatabase.create>>;
