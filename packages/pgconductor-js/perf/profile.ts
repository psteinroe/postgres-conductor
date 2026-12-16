import { BenchmarkDatabase } from "./fixtures/benchmark-database";
import { createBenchmarks } from "./benchmarks";
import { runScenario } from "./lib/benchmark-runner";

// Times every DatabaseClient call the workers make during one scenario
async function main() {
	const name = process.argv[2] || "scaling/1-queue-1000";
	const ctx = await BenchmarkDatabase.create();
	try {
		const db = ctx.conductor.db as unknown as Record<string, unknown>;
		const stats = new Map<string, { calls: number; ms: number }>();
		for (const method of ["getExecutions", "returnExecutions", "saveStep", "loadStep"]) {
			const original = db[method];
			if (typeof original !== "function") continue;
			db[method] = async (...args: unknown[]) => {
				const start = performance.now();
				try {
					return await original.apply(ctx.conductor.db, args);
				} finally {
					const s = stats.get(method) || { calls: 0, ms: 0 };
					s.calls++;
					s.ms += performance.now() - start;
					stats.set(method, s);
				}
			};
		}
		const scenario = createBenchmarks(ctx)[name];
		if (!scenario) throw new Error(`unknown scenario ${name}`);
		const result = await runScenario(name, scenario, ctx);
		console.log(name, result.durationMs.toFixed(0), "ms median");
		for (const [method, s] of stats) {
			console.log(`  ${method}: ${s.calls} calls, ${(s.ms / s.calls).toFixed(2)}ms avg`);
		}
	} finally {
		await BenchmarkDatabase.cleanup(ctx);
	}
}
void main();
