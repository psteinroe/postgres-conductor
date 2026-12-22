import createSql from "postgres";
import { Orchestrator } from "../src/orchestrator";
import { BenchmarkDatabase } from "./fixtures/benchmark-database";

// Steady load while another connection holds a snapshot open (the MVCC horizon), then after it
// lets go. Reports, every SAMPLE_S seconds, claim and settle latency, backlog, and the dead tuples,
// HOT updates and autovacuum runs of the default queue's partition.
//
//   pnpm perf:health
//   RATE=1000 PHASE_S=90 PIN=0 REMOVE=0 pnpm perf:health
//
// RATE invocations per second, PHASE_S seconds per phase (baseline, pinned, released), PIN=0 skips
// the pinned phase, REMOVE=1 removes completed executions when they settle (removeOnComplete: true),
// AUTOVACUUM=default keeps the partition's storage parameters as installed and AUTOVACUUM=off
// turns autovacuum off for it; any other value is a list of storage parameters set on it, to compare.
const RATE = Number(process.env.RATE || 500);
const PHASE_S = Number(process.env.PHASE_S || 60);
const SAMPLE_S = Number(process.env.SAMPLE_S || 5);
const PIN = process.env.PIN !== "0";
const REMOVE = process.env.REMOVE === "1";
const AUTOVACUUM = process.env.AUTOVACUUM || "default";
const CONCURRENCY = Number(process.env.CONCURRENCY || 50);

type Timings = { getExecutions: number[]; returnExecutions: number[] };

function percentile(values: number[], p: number): number {
	if (values.length === 0) return 0;
	const sorted = [...values].sort((a, b) => a - b);
	return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] || 0;
}

function one<T>(rows: readonly T[]): T {
	const [row] = rows;
	if (row === undefined) throw new Error("expected a row");
	return row;
}

async function main() {
	const ctx = await BenchmarkDatabase.create();
	const pinner = createSql(ctx.db.url, { max: 1, onnotice: () => {} });
	const monitor = createSql(ctx.db.url, { max: 1, onnotice: () => {} });
	try {
		const simple = ctx.conductor.createTask(
			{ name: "simple", removeOnComplete: REMOVE },
			{ invocable: true },
			async () => {},
		);

		// Time the worker's claim and settlement statements
		const timings: Timings = { getExecutions: [], returnExecutions: [] };
		const db = ctx.conductor.db;
		const getExecutions = db.getExecutions.bind(db);
		const returnExecutions = db.returnExecutions.bind(db);
		db.getExecutions = async (args) => {
			const start = performance.now();
			try {
				return await getExecutions(args);
			} finally {
				timings.getExecutions.push(performance.now() - start);
			}
		};
		db.returnExecutions = async (args, opts) => {
			const start = performance.now();
			try {
				return await returnExecutions(args, opts);
			} finally {
				timings.returnExecutions.push(performance.now() - start);
			}
		};

		await ctx.conductor.ensureInstalled();
		const { partition } = one(
			await monitor<{ partition: string }[]>`
				select c.relname as partition
				from pg_class c
				where c.relispartition and c.relnamespace = 'pgconductor'::regnamespace
					and pg_get_expr(c.relpartbound, c.oid) = 'FOR VALUES IN (''default'')'
			`,
		);
		if (AUTOVACUUM === "off") {
			await monitor.unsafe(`alter table pgconductor.${partition} set (autovacuum_enabled = off)`);
		} else if (AUTOVACUUM !== "default") {
			// e.g. AUTOVACUUM="autovacuum_vacuum_scale_factor = 0.2, fillfactor = 100"
			await monitor.unsafe(`alter table pgconductor.${partition} set (${AUTOVACUUM})`);
		}
		const { reloptions } = one(
			await monitor<{ reloptions: string[] | null }[]>`
				select reloptions from pg_class where relname = ${partition}
			`,
		);
		console.log(
			`rate ${RATE}/s, ${PHASE_S}s phases, concurrency ${CONCURRENCY}, removeOnComplete ${REMOVE}`,
		);
		console.log(`partition ${partition} with (${(reloptions || []).join(", ")})\n`);

		const orchestrator = Orchestrator.create({
			conductor: ctx.conductor,
			tasks: [simple],
			defaultWorker: { concurrency: CONCURRENCY, pollIntervalMs: 100 },
			handleSignals: false,
		});
		await orchestrator.start();

		// Producer: one batch every 100ms
		let producing = true;
		const producer = (async () => {
			const perTick = Math.max(1, Math.round(RATE / 10));
			while (producing) {
				const started = performance.now();
				await ctx.conductor.invoke(
					{ name: "simple" },
					Array.from({ length: perTick }, () => ({ payload: {} })),
				);
				const elapsed = performance.now() - started;
				await new Promise((resolve) => setTimeout(resolve, Math.max(0, 100 - elapsed)));
			}
		})();

		const header = [
			"t(s)",
			"phase",
			"claim p50",
			"claim p95",
			"settle p95",
			"ready",
			"oldest",
			"live",
			"dead",
			"hot%",
			"vacuums",
			"size",
		];
		console.log(header.join("\t"));

		let releasePin = () => {};
		let pinned: Promise<unknown> = Promise.resolve();
		const startedAt = performance.now();
		const phases = PIN ? ["baseline", "pinned", "released"] : ["baseline"];
		for (const phase of phases) {
			if (phase === "pinned") {
				// Holds a snapshot like a long analytics query: vacuum cannot remove what it may see
				pinned = pinner.begin("isolation level repeatable read", async (tx) => {
					await tx`select count(*) from pgconductor._private_queues`;
					await new Promise<void>((resolve) => {
						releasePin = resolve;
					});
				});
			}
			if (phase === "released") {
				releasePin();
				await pinned;
			}
			for (let elapsed = 0; elapsed < PHASE_S; elapsed += SAMPLE_S) {
				await new Promise((resolve) => setTimeout(resolve, SAMPLE_S * 1000));
				const claims = timings.getExecutions.splice(0);
				const settles = timings.returnExecutions.splice(0);
				const stats = one(
					await monitor`
					select s.n_live_tup, s.n_dead_tup, s.n_tup_upd, s.n_tup_hot_upd, s.autovacuum_count,
						pg_size_pretty(pg_total_relation_size(s.relid)) as size
					from pg_stat_user_tables s
					where s.schemaname = 'pgconductor' and s.relname = ${partition}
				`,
				);
				const queue = one(
					await monitor`
					select ready, extract(epoch from oldest_ready_age) as oldest
					from pgconductor.queue_stats where queue = 'default'
				`,
				);
				const hot = Number(stats.n_tup_upd)
					? (100 * Number(stats.n_tup_hot_upd)) / Number(stats.n_tup_upd)
					: 0;
				console.log(
					[
						((performance.now() - startedAt) / 1000).toFixed(0),
						phase,
						percentile(claims, 50).toFixed(1),
						percentile(claims, 95).toFixed(1),
						percentile(settles, 95).toFixed(1),
						queue.ready,
						Number(queue.oldest || 0).toFixed(1),
						stats.n_live_tup,
						stats.n_dead_tup,
						hot.toFixed(0),
						stats.autovacuum_count,
						stats.size,
					].join("\t"),
				);
			}
		}

		producing = false;
		await producer;
		await orchestrator.stop();
	} finally {
		await pinner.end();
		await monitor.end();
		await BenchmarkDatabase.cleanup(ctx);
	}
}

main().catch((error) => {
	console.error(error);
	process.exit(1);
});
