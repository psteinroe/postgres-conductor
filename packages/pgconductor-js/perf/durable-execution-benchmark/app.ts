// Postgres Conductor implementation of the durable execution benchmark's workloads
// (https://github.com/restatedev/durable-execution-benchmark, WORKLOAD.md). It serves the HTTP
// contract of the benchmark's DBOS app, so its load generator drives it with `--system dbos`.
//
// W1a/W1b  POST /w/seq/:n           n sequential ctx.step()s
// W2a/W2b  POST /w/seqRemote/:n     n sequential ctx.invokeAndWait()s of a one-step task on queue "branch"
// W3a      POST /w/fanout           8 ctx.step()s in parallel
// W3b      POST /w/fanoutLocal      8 parallel sequences of 3 ctx.step()s in one execution
// W4       POST /w/fanoutRemote     8 children of 3 steps on queue "branch", joined with ctx.waitForResult()
//
// The `idempotency-key` header is the execution's dedupe key. The HTTP handler waits for the result
// with conductor.waitForResult(), which polls.
import * as http from "node:http";
import { createSql } from "../../tests/fixtures/sql";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";

const env = (name: string, fallback: number) => Number(process.env[name] || fallback);
const DATABASE_URL =
	process.env.DATABASE_URL || "postgres://postgres:postgres@localhost:5432/bench";
const PORT = env("PORT", 3000);
const POOL_SIZE = env("POOL_SIZE", 20);
// The DBOS app polls queues and results every 100 ms
const POLL_MS = env("POLL_MS", 100);
const RESULT_POLL_MS = env("RESULT_POLL_MS", POLL_MS);
const CONCURRENCY = env("CONCURRENCY", 100);
const BATCH = env("BATCH", 0);
// Which queues this process runs: "default", "branch" or both
const ROLES = (process.env.ROLES || "default,branch").split(",");

const workerConfig = {
	concurrency: CONCURRENCY,
	pollIntervalMs: POLL_MS,
	...(BATCH ? { fetchBatchSize: BATCH, flushBatchSize: BATCH } : {}),
};

/** A step (WORKLOAD.md §2.2): in-process, no I/O, returns 128 bytes */
let stepExecutions = 0;
function step(i: number): string {
	stepExecutions++;
	const head = `step-${i}:`;
	return head + "x".repeat(128 - head.length);
}

const range = (n: number) => Array.from({ length: n }, (_, i) => i);

const one = z.object({ result: z.string() });
const eight = z.object({ result: z.array(z.string()) });
const definitions = [
	defineTask({ name: "seq", queue: "default", payload: z.object({ n: z.number() }), returns: one }),
	defineTask({
		name: "seqRemote",
		queue: "default",
		payload: z.object({ n: z.number() }),
		returns: one,
	}),
	defineTask({ name: "fanout", queue: "default", payload: z.object({}), returns: eight }),
	defineTask({ name: "fanoutLocal", queue: "default", payload: z.object({}), returns: eight }),
	defineTask({ name: "fanoutRemote", queue: "default", payload: z.object({}), returns: eight }),
	defineTask({
		name: "remoteStep",
		queue: "branch",
		payload: z.object({ i: z.number() }),
		returns: one,
	}),
	defineTask({
		name: "branch",
		queue: "branch",
		payload: z.object({ i: z.number() }),
		returns: one,
	}),
] as const;

const sql = createSql(DATABASE_URL, { max: POOL_SIZE });
const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema(definitions),
	context: {},
});

const seq = conductor.createTask({ name: "seq" }, { invocable: true }, async (event, ctx) => {
	let result = "";
	for (const i of range(event.payload.n)) result = await ctx.step(`s${i}`, async () => step(i));
	return { result };
});

const seqRemote = conductor.createTask(
	{ name: "seqRemote" },
	{ invocable: true },
	async (event, ctx) => {
		let result = "";
		for (const i of range(event.payload.n)) {
			const out = await ctx.invokeAndWait(`s${i}`, { name: "remoteStep", queue: "branch" }, { i });
			result = out.result;
		}
		return { result };
	},
);

const fanout = conductor.createTask(
	{ name: "fanout" },
	{ invocable: true },
	async (_event, ctx) => {
		const result = await Promise.all(range(8).map((i) => ctx.step(`s${i}`, async () => step(i))));
		return { result };
	},
);

const fanoutLocal = conductor.createTask(
	{ name: "fanoutLocal" },
	{ invocable: true },
	async (_event, ctx) => {
		const result = await Promise.all(
			range(8).map(async (b) => {
				let r = "";
				for (const i of range(3)) r = await ctx.step(`b${b}s${i}`, async () => step(b));
				return r;
			}),
		);
		return { result };
	},
);

const fanoutRemote = conductor.createTask(
	{ name: "fanoutRemote" },
	{ invocable: true },
	async (_event, ctx) => {
		const children = [];
		for (const i of range(8)) {
			children.push(await ctx.invoke(`c${i}`, { name: "branch", queue: "branch" }, { i }));
		}
		const result: string[] = [];
		for (const [i, child] of children.entries()) {
			const outcome = await ctx.waitForResult(
				`w${i}`,
				{ name: "branch", queue: "branch" },
				child.id,
			);
			if (outcome.status !== "completed") throw new Error(`branch ${i}: ${outcome.status}`);
			result.push(outcome.result.result);
		}
		return { result };
	},
);

const remoteStep = conductor.createTask(
	{ name: "remoteStep", queue: "branch" },
	{ invocable: true },
	async (event, ctx) => ({ result: await ctx.step("s", async () => step(event.payload.i)) }),
);

const branch = conductor.createTask(
	{ name: "branch", queue: "branch" },
	{ invocable: true },
	async (event, ctx) => {
		let result = "";
		for (const i of range(3)) result = await ctx.step(`s${i}`, async () => step(event.payload.i));
		return { result };
	},
);

type Route = { task: "seq" | "seqRemote" | "fanout" | "fanoutLocal" | "fanoutRemote"; n?: number };

function route(url: string): Route | null {
	const seqMatch = /^\/w\/(seq|seqRemote)\/(\d+)$/.exec(url);
	if (seqMatch && seqMatch[1] && seqMatch[2]) {
		return { task: seqMatch[1] === "seq" ? "seq" : "seqRemote", n: Number(seqMatch[2]) };
	}
	if (url === "/w/fanout") return { task: "fanout" };
	if (url === "/w/fanoutLocal") return { task: "fanoutLocal" };
	if (url === "/w/fanoutRemote") return { task: "fanoutRemote" };
	return null;
}

async function start(r: Route, key: string | undefined): Promise<string | null> {
	const options = { dedupe_key: key || null };
	switch (r.task) {
		case "seq":
			return conductor.invoke({ name: "seq" }, { n: r.n || 1 }, options);
		case "seqRemote":
			return conductor.invoke({ name: "seqRemote" }, { n: r.n || 1 }, options);
		case "fanout":
			return conductor.invoke({ name: "fanout" }, {}, options);
		case "fanoutLocal":
			return conductor.invoke({ name: "fanoutLocal" }, {}, options);
		case "fanoutRemote":
			return conductor.invoke({ name: "fanoutRemote" }, {}, options);
	}
}

const server = http.createServer((req, res) => {
	const reply = (status: number, body: unknown) => {
		res.writeHead(status, { "content-type": "application/json" });
		res.end(JSON.stringify(body));
	};
	if (req.method === "GET" && req.url === "/metrics") {
		res.writeHead(200, { "content-type": "text/plain" });
		res.end(`bench_step_executions_total ${stepExecutions}\n`);
		return;
	}
	const r = req.method === "POST" && req.url ? route(req.url) : null;
	if (!r) return reply(404, { error: "not found" });
	req.resume();
	const header = req.headers["idempotency-key"];
	const key = Array.isArray(header) ? header[0] : header;
	start(r, key)
		.then(async (id) => {
			if (!id) throw new Error("not started");
			const out = await conductor.waitForResult(id, { pollIntervalMs: RESULT_POLL_MS });
			reply(200, (out as { result: unknown }).result);
		})
		.catch((error: unknown) => reply(500, { error: String(error) }));
});

async function main() {
	await conductor.ensureInstalled();
	const workers = [];
	if (ROLES.includes("default")) {
		workers.push(
			conductor.createWorker({
				queue: "default",
				tasks: [seq, seqRemote, fanout, fanoutLocal, fanoutRemote],
				config: workerConfig,
			}),
		);
	}
	if (ROLES.includes("branch")) {
		workers.push(
			conductor.createWorker({
				queue: "branch",
				tasks: [remoteStep, branch],
				config: workerConfig,
			}),
		);
	}
	const orchestrator = Orchestrator.create({ conductor, workers });
	await orchestrator.start();
	server.listen(PORT, () => {
		console.log(`listening on ${PORT} (${JSON.stringify({ ROLES, POOL_SIZE, ...workerConfig })})`);
	});
	await orchestrator.stopped;
	server.close();
	await sql.end();
}

main().catch((error: unknown) => {
	console.error(error);
	process.exit(1);
});
