import fs from "node:fs";
const qb = "packages/pgconductor-js/src/query-builder.ts",
	w = "packages/pgconductor-js/src/worker.ts";
const m1 = "migrations/0000000001_setup.sql",
	m2 = "migrations/0000000002_claim_fencing_and_notify_locks.sql";
const M = {
	"signal-count": [
		[
			qb,
			"c.execution_signal_count > coalesce((",
			"false and c.execution_signal_count > coalesce((",
		],
	],
	"retention-age": [
		[qb, "and e.completed_at < c.now_ts - t.remove_on_complete_days * interval '1 day'", ""],
	],
	projection: [[qb, "when subscription.payload_fields is null then", "when true then"]],
	"breaking-wait": [
		[
			"packages/pgconductor-js/src/schema-manager.ts",
			"if (remaining === 0)",
			"if (remaining >= 0)",
		],
	],
	"key-lock": [
		[m1, "'pgconductor.key:' || p_queue", "pg_catalog.gen_random_uuid()::text || p_queue"],
	],
	"payload-validation": [
		[w, 'if (event.name !== "pgconductor.invoke") return', "if (event.name) return"],
	],
	"telemetry-off": [
		[
			"packages/pgconductor-js/src/conductor.ts",
			"new Telemetry(options.telemetry !== false)",
			"new Telemetry(true)",
		],
	],
	"cancel-running-flag": [
		[
			m2,
			"      cancelled = true,\n      last_error = p_reason\n    where id = p_execution_id",
			"      last_error = p_reason\n    where id = p_execution_id",
		],
	],
	"cancel-reason": [
		[m2, "set cancelled = true, last_error = p_reason", "set cancelled = true, last_error = null"],
		[
			m2,
			"      cancelled = true,\n      last_error = p_reason",
			"      cancelled = true,\n      last_error = null",
		],
	],
	"child-failure": [
		[qb, "_private_fail_waiting_parents(c.children)", "_private_fail_waiting_parents('[]'::jsonb)"],
	],
	"result-waiters": [[qb, "select r.result_waiters,", "select null::jsonb as result_waiters,"]],
	"map-limit": [
		[
			"packages/pgconductor-js/src/lib/map-concurrent.ts",
			"active.size < limit",
			"active.size < limit + 1",
		],
	],
	"queue-capacity": [
		[
			"packages/pgconductor-js/src/lib/batching-async-queue.ts",
			"this.queue.length >= this.capacity && !this.closed",
			"false && !this.closed",
		],
	],
};
if (process.argv[2] === "list") {
	console.log(JSON.stringify(Object.keys(M)));
	process.exit();
}
for (const [f, a, b] of M[process.argv[2]]) {
	const s = fs.readFileSync(f, "utf8");
	if (!s.includes(a)) throw new Error(`no match in ${f}: ${a}`);
	fs.writeFileSync(f, s.replace(a, b));
}
