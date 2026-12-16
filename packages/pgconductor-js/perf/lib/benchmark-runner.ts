import type { Orchestrator } from "../../src/orchestrator";
import type { BenchmarkContext } from "../fixtures/benchmark-database";

export type BenchmarkScenario = {
	orchestrator: Orchestrator;
	invoke: () => Promise<void>;
	/** How many executions `invoke` creates; every one must complete within the drain */
	tasks: number;
};

export type BenchmarkResult = {
	name: string;
	/** Median drain time of the measured iterations */
	durationMs: number;
	samplesMs: number[];
	tasksProcessed: number;
};

const ITERATIONS = Number(process.env.PERF_ITERATIONS || 5);

export async function runScenario(
	name: string,
	scenario: BenchmarkScenario,
	ctx: BenchmarkContext,
): Promise<BenchmarkResult> {
	const { orchestrator, invoke, tasks } = scenario;

	// 1. Ensure schema installed (not measured)
	await ctx.conductor.ensureInstalled();

	// 2. Start and stop orchestrator to register tasks and create partitions (not measured)
	await orchestrator.start();
	await orchestrator.stop();

	// 3. One warm-up iteration opens the pool's connections and prepares statements on them
	const samplesMs: number[] = [];
	for (let i = 0; i <= ITERATIONS; i++) {
		await reset(ctx);
		await invoke();

		const start = performance.now();
		await orchestrator.drain();
		const durationMs = performance.now() - start;

		const completed = await countCompleted(ctx);
		if (completed !== tasks) {
			throw new Error(`${name}: drain returned with ${completed} of ${tasks} executions completed`);
		}
		if (i > 0) samplesMs.push(durationMs);
	}
	await reset(ctx);

	const sorted = [...samplesMs].sort((a, b) => a - b);
	return {
		name,
		durationMs: sorted[Math.floor(sorted.length / 2)] || 0,
		samplesMs,
		tasksProcessed: tasks,
	};
}

// Benchmark tasks run on user queues; the internal queue and maintenance executions are left out
async function countCompleted(ctx: BenchmarkContext): Promise<number> {
	const [row] = await ctx.sql<{ count: number }[]>`
		select count(*)::int as count
		from pgconductor._private_executions
		where completed_at is not null
			and queue not like 'pgconductor.%'
			and task_key not like 'pgconductor.%'
	`;
	return row?.count || 0;
}

async function reset(ctx: BenchmarkContext): Promise<void> {
	await ctx.sql`
		delete from pgconductor._private_executions
		where queue not like 'pgconductor.%' and task_key not like 'pgconductor.%'
	`;
}
