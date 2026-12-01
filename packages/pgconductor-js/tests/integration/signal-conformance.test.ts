// Trace conformance with formal/signals/SignalSettlement.tla: runs the real worker and settlement,
// records one observation per step of the model (its action and the variables the database
// shows: status, stored, delivered, count) and checks with everystate that the run is a behaviour
// of the model. The test drives each step itself (signals sent at chosen points, a handler that
// waits on gates, a hook around returnExecutions) and reads the variables after each step on a
// connection of its own, so observations are in commit order and product code is untouched.
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const FORMAL_DIR = join(__dirname, "../../../../formal/signals");
const EVERYSTATE = `everystate@${process.env.EVERYSTATE_VERSION || "0.4.6"}`;

const tasks = TaskSchemas.fromSchema([defineTask({ name: "session", payload: z.object({}) })]);

type Status = "pending" | "running" | "completed";
type ModelState = { status: Status; stored: string[]; delivered: string[]; count: number };
type Observation = { action?: string; params?: string[]; state: ModelState };

class Gates<K> {
	private readonly gates = new Map<K, Deferred<void>>();

	get(key: K): Deferred<void> {
		const existing = this.gates.get(key);
		if (existing) return existing;
		const gate = new Deferred<void>();
		this.gates.set(key, gate);
		return gate;
	}
}

class Recorder {
	readonly trace: Observation[] = [];
	executionId = "";
	// The claim token of the last recorded Claim. A row locked by a newer claim is still pending in
	// the model until that Claim is recorded.
	private claimToken: string | null = null;

	constructor(readonly observer: Sql) {}

	private async read(
		sql: Sql = this.observer,
	): Promise<ModelState & { claimToken: string | null }> {
		const [row] = await sql<
			{
				completed: boolean;
				locked: boolean;
				claim_token: string | null;
				signal_count: number;
				stored: string[];
				delivered: string[];
			}[]
		>`
			select e.completed_at is not null as completed, e.locked_by is not null as locked,
				e.claim_token, e.signal_count,
				coalesce((
					select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
					where s.execution_id = e.id
				), '{}') as stored,
				coalesce((
					select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
					where s.execution_id = e.id and s.delivered_at is not null
				), '{}') as delivered
			from pgconductor._private_executions e
			where e.id = ${this.executionId}::uuid
		`;
		if (!row) throw new Error(`execution ${this.executionId} not found`);
		const running = row.locked && row.claim_token === this.claimToken;
		return {
			status: row.completed ? "completed" : running ? "running" : "pending",
			stored: row.stored,
			delivered: row.delivered,
			count: row.signal_count,
			claimToken: row.claim_token,
		};
	}

	/** The model's variables, read through `sql` (a transaction sees its own writes) */
	async state(sql: Sql = this.observer): Promise<ModelState> {
		const { claimToken: _, ...state } = await this.read(sql);
		return state;
	}

	push(state: ModelState, action?: string, params?: string[]): void {
		this.trace.push({ ...(action ? { action } : {}), ...(params ? { params } : {}), state });
	}

	async record(action?: string, params?: string[]): Promise<void> {
		if (action === "Claim") this.claimToken = (await this.read()).claimToken;
		this.push(await this.state(), action, params);
	}

	claims(): number {
		return this.trace.filter((o) => o.action === "Claim").length;
	}
}

type Harness = {
	db: TestDatabase;
	recorder: Recorder;
	start: () => Promise<void>;
	/** conductor.signal(), recorded as Send */
	send: (id: string) => Promise<void>;
	/** Store a signal on the observer connection, recorded as Send */
	sendDirect: (id: string) => Promise<void>;
	/** Let the handler of a signal acknowledge it, recorded as Deliver */
	deliver: (id: string) => Promise<void>;
	/** Resolves once a handler for the signal started, so the worker read it */
	read: (id: string) => Promise<void>;
	/** Let the handler of an attempt return */
	release: (attempt: number) => void;
};

function conform(tracePath: string, config: string[] = []) {
	const args = [
		"-y",
		EVERYSTATE,
		"conform",
		"-trace",
		tracePath,
		...config,
		"SignalSettlement.tla",
	];
	return spawnSync("npx", args, { cwd: FORMAL_DIR, encoding: "utf8" });
}

function actions(trace: Observation[]): string[] {
	return trace.map((o) => (o.params ? `${o.action}(${o.params.join()})` : o.action || "Init"));
}

describe("SignalSettlement trace conformance", () => {
	let pool: TestDatabasePool;
	let traceDir: string;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
		// PGC_TRACE_DIR keeps the traces, e.g. to refresh formal/signals/traces
		traceDir = process.env.PGC_TRACE_DIR || mkdtempSync(join(tmpdir(), "pgc-conformance-"));
		mkdirSync(traceDir, { recursive: true });
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	// Runs the session task once to completion. `settle` wraps each settlement of the execution;
	// the handler of attempt n records Claim, registers a ping handler and waits for release(n).
	async function run(
		name: string,
		drive: (h: Harness) => Promise<void>,
		settle: (
			h: Harness,
			settlement: number,
			returnExecutions: () => Promise<void>,
		) => Promise<void>,
	) {
		const db = await pool.child();
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		const recorder = new Recorder(observer);
		const conductor = Conductor.create({ sql: db.sql, tasks, context: {} });

		const claimGates = new Gates<number>();
		const releases = new Gates<number>();
		const started = new Gates<string>();
		const allowed = new Gates<string>();
		let attempt = 0;

		const task = conductor.createTask({ name: "session" }, { invocable: true }, async (_e, ctx) => {
			const n = ++attempt;
			// Recorded after the previous settlement and before any handler acknowledges
			await claimGates.get(n).promise;
			await recorder.record("Claim");
			ctx.onSignal("ping", async (_payload, { id }) => {
				started.get(id).resolve();
				await allowed.get(id).promise;
			});
			await releases.get(n).promise;
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});

		const signal = async (id: string) => {
			const [row] = await observer<{ stored: boolean }[]>`
				select pgconductor.signal_execution(${recorder.executionId}::uuid, 'ping', ${id}, ${observer.json(id)}::jsonb) as stored
			`;
			if (!row?.stored) throw new Error(`signal ${id} was not stored`);
		};
		const harness: Harness = {
			db,
			recorder,
			start: () => orchestrator.start(),
			send: async (id) => {
				await conductor.signal(recorder.executionId, { name: "ping", id, payload: id });
				await recorder.record("Send", [id]);
			},
			sendDirect: async (id) => {
				await signal(id);
				await recorder.record("Send", [id]);
			},
			deliver: async (id) => {
				allowed.get(id).resolve();
				await waitForCondition(async () => (await recorder.state()).delivered.includes(id));
				await recorder.record("Deliver", [id]);
			},
			read: (id) => started.get(id).promise,
			release: (n) => releases.get(n).resolve(),
		};

		let settlements = 0;
		const returnExecutions = conductor.db.returnExecutions.bind(conductor.db);
		conductor.db.returnExecutions = async (args, opts) => {
			if (
				!args.results.some((r) => r.execution_id === recorder.executionId)
			) {
				return returnExecutions(args, opts);
			}
			const n = ++settlements;
			await settle(harness, n, () => returnExecutions(args, opts));
			claimGates.get(n + 1).resolve();
		};

		try {
			await conductor.ensureInstalled();
			const id = await conductor.invoke({ name: "session" }, {});
			if (!id) throw new Error("invoke returned no id");
			recorder.executionId = id;
			await recorder.record();
			claimGates.get(1).resolve();

			await drive(harness);
			await waitForCondition(async () => (await recorder.state()).status === "completed");
		} finally {
			await orchestrator.stop();
			await observer.end();
		}

		const tracePath = join(traceDir, `${name}.jsonl`);
		writeFileSync(tracePath, recorder.trace.map((o) => JSON.stringify(o)).join("\n") + "\n");
		return { tracePath, trace: recorder.trace };
	}

	// The race of SnapshotCount.cfg on the real code: settlement takes its snapshot, a sender
	// commits a signal, settlement locks the row and must re-queue instead of completing
	test("a signal committed while settlement waits for the row lock re-queues the execution", async () => {
		const { tracePath, trace } = await run(
			"settle-race",
			async (h) => {
				await h.send("s1");
				await h.start();
				await waitForCondition(() => h.recorder.claims() === 1);
				await h.deliver("s1");
				// s2 arrives while the attempt runs and the running poll reads it
				await h.send("s2");
				await h.read("s2");
				await h.recorder.record("Poll");
				await h.deliver("s2");
				h.release(1);
				// attempt 2 reads s3 when it is claimed
				await waitForCondition(() => h.recorder.claims() === 2);
				await h.deliver("s3");
				h.release(2);
			},
			async (h, n, returnExecutions) => {
				if (n > 1) {
					await h.recorder.record("BeginSettle");
					await returnExecutions();
					await h.recorder.record("Settle");
					return;
				}
				// A sender holds the row lock with s3 not yet committed. Settlement takes its snapshot
				// without s3 and waits for the lock; s3 commits before settlement reads the row.
				const sender = postgres(h.db.url, { max: 1, onnotice: () => {} });
				try {
					const locked = new Deferred<{ pid: number; state: ModelState }>();
					const commit = new Deferred<void>();
					const sending = sender.begin(async (tx) => {
						const [row] = await tx<{ pid: number }[]>`
							select pg_backend_pid() as pid,
								pgconductor.signal_execution(${h.recorder.executionId}::uuid, 'ping', 's3', '"s3"'::jsonb)
						`;
						// Settlement commits as soon as the sender does, so the state after Send is read
						// here: the sender's own write, while it holds the row lock settlement waits for
						locked.resolve({ pid: row?.pid || 0, state: await h.recorder.state(tx) });
						await commit.promise;
					});
					const { pid: senderPid, state: sent } = await locked.promise;
					const settling = returnExecutions();
					// Only settlement locks the row the sender holds (claims skip locked rows)
					await waitForCondition(async () => {
						const [row] = await h.recorder.observer<{ waiting: boolean }[]>`
							select exists (
								select 1 from pg_stat_activity
								where ${senderPid}::integer = any(pg_blocking_pids(pid))
							) as waiting
						`;
						return row?.waiting === true;
					});
					// s3 is not committed, so this reads the state settlement's snapshot has
					await h.recorder.record("BeginSettle");
					commit.resolve();
					await sending;
					h.recorder.push(sent, "Send", ["s3"]);
					await settling;
					await h.recorder.record("Settle");
				} finally {
					await sender.end();
				}
			},
		);

		expect(actions(trace)).toEqual([
			"Init",
			"Send(s1)",
			"Claim",
			"Deliver(s1)",
			"Send(s2)",
			"Poll",
			"Deliver(s2)",
			"BeginSettle",
			"Send(s3)",
			"Settle",
			"Claim",
			"Deliver(s3)",
			"BeginSettle",
			"Settle",
		]);
		expect(trace[9]?.state.status).toBe("pending");
		const result = conform(tracePath);
		expect(result.status, `${result.stdout}${result.stderr}`).toBe(0);
		// The run is no behaviour of the model that reads signal_count from the snapshot
		const mutation = conform(tracePath, ["-config", "SnapshotCount.cfg"]);
		expect(mutation.status, `${mutation.stdout}${mutation.stderr}`).toBe(20);
	}, 120000);

	test("a signal sent after the handler returned re-queues the execution", async () => {
		const { tracePath, trace } = await run(
			"send-after-return",
			async (h) => {
				await h.start();
				await waitForCondition(() => h.recorder.claims() === 1);
				await h.send("s1");
				await h.read("s1");
				await h.recorder.record("Poll");
				await h.deliver("s1");
				h.release(1);
				await waitForCondition(() => h.recorder.claims() === 2);
				await h.deliver("s2");
				h.release(2);
			},
			async (h, n, returnExecutions) => {
				// The handler returned and the inbox drained; s2 commits before settlement starts
				if (n === 1) await h.sendDirect("s2");
				await h.recorder.record("BeginSettle");
				await returnExecutions();
				await h.recorder.record("Settle");
			},
		);

		expect(actions(trace)).toEqual([
			"Init",
			"Claim",
			"Send(s1)",
			"Poll",
			"Deliver(s1)",
			"Send(s2)",
			"BeginSettle",
			"Settle",
			"Claim",
			"Deliver(s2)",
			"BeginSettle",
			"Settle",
		]);
		expect(trace[7]?.state.status).toBe("pending");
		const result = conform(tracePath);
		expect(result.status, `${result.stdout}${result.stderr}`).toBe(0);
	}, 120000);
});
