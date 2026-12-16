import { Orchestrator } from "../src/orchestrator";
import { BenchmarkDatabase } from "./fixtures/benchmark-database";

// End-to-end latency of single invocations against a running orchestrator: invoke → completed_at,
// and invoke → result seen by conductor.waitForResult()
async function main() {
	const ctx = await BenchmarkDatabase.create();
	try {
		const simple = ctx.conductor.createTask(
			{ name: "simple" },
			{ invocable: true },
			async () => {},
		);
		const orchestrator = Orchestrator.create({
			conductor: ctx.conductor,
			tasks: [simple],
			defaultWorker: { pollIntervalMs: Number(process.env.POLL || 1000) },
		});
		await ctx.conductor.ensureInstalled();
		await orchestrator.start();
		const latencies: number[] = [];
		for (let i = 0; i < 10; i++) {
			const start = performance.now();
			const id = await ctx.conductor.invoke({ name: "simple" }, {});
			if (!id) throw new Error("throttled");
			for (;;) {
				const [row] =
					await ctx.sql`select completed_at from pgconductor._private_executions where id = ${id}`;
				if (row?.completed_at) break;
				await new Promise((r) => setTimeout(r, 5));
			}
			latencies.push(performance.now() - start);
		}
		await orchestrator.stop();
		console.log("invoke → completed (ms):", latencies.map((l) => l.toFixed(0)).join(", "));
	} finally {
		await BenchmarkDatabase.cleanup(ctx);
	}
}
void main();
