// formal/signals/SignalSettlement.tla against the real worker and settlement. One driver per
// action of the model forces that step on the code (tests/formal/control.ts): claims and running
// polls pass a valve one call at a time, the handler and its ctx.onSignal acknowledgements wait
// on gates, settlement waits until BeginSettle and Settle let it run, and a signal sent while
// settlement runs is stored by a sender holding the row lock settlement waits for. After each
// step the test reads the model's observed variables (status, stored, delivered, count) on a
// connection of its own, so observations are in commit order.
//
// Conformance tests force hand-picked step orders and check the recorded run with everystate
// conform; replay tests take the step orders from the model (a counterexample and -simulate
// behaviours) and compare the real state with the model's after every step.
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { TestDatabasePool } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";
import {
	Gates,
	holdRowLock,
	intercept,
	Valve,
	waitForBlockedOn,
	type OpenTransaction,
} from "../formal/control";
import {
	behaviorOf,
	counterexample,
	drive,
	replay,
	ReplayMismatch,
	simulate,
	stepLabel,
	stepsOf,
	type Driver,
	type Step,
} from "../formal/replay";
import { toJson } from "../formal/values";
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";

const MODEL = { model: "signals", spec: "SignalSettlement.tla" };
const MUTATION = { ...MODEL, config: "SnapshotCount.cfg" };

const tasks = TaskSchemas.fromSchema([defineTask({ name: "session", payload: z.object({}) })]);

type SignalState = {
	status: "pending" | "running" | "completed";
	stored: string[];
	delivered: string[];
	count: number;
};

type Harness = {
	drivers: Record<string, Driver<SignalState>>;
	observe: () => Promise<SignalState>;
	cleanup: () => Promise<void>;
};

async function readState(sql: Sql, executionId: string): Promise<SignalState> {
	const [row] = await sql<
		{
			completed: boolean;
			locked: boolean;
			signal_count: number;
			stored: string[];
			delivered: string[];
		}[]
	>`
		select e.completed_at is not null as completed, e.locked_by is not null as locked,
			e.signal_count,
			coalesce((
				select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
				where s.execution_id = e.id
			), '{}') as stored,
			coalesce((
				select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
				where s.execution_id = e.id and s.delivered_at is not null
			), '{}') as delivered
		from pgconductor._private_executions e
		where e.id = ${executionId}::uuid
	`;
	if (!row) throw new Error(`execution ${executionId} not found`);
	return {
		status: row.completed ? "completed" : row.locked ? "running" : "pending",
		stored: row.stored,
		delivered: row.delivered,
		count: row.signal_count,
	};
}

// SignalInbox runs handlers one at a time in seq (send) order, so the code takes only the
// behaviours of the model that deliver signals in the order they were sent
function deliversInSendOrder(steps: Step[]): boolean {
	const sent: string[] = [];
	const delivered = new Set<string>();
	for (const step of steps) {
		const param = step.params[0];
		const id = param ? String(toJson(param)) : "";
		if (step.action === "Send") sent.push(id);
		if (step.action !== "Deliver") continue;
		if (sent.slice(0, sent.indexOf(id)).some((s) => !delivered.has(s))) return false;
		delivered.add(id);
	}
	return true;
}

describe("SignalSettlement", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	// Invokes the session task and starts an orchestrator whose claims wait for the Claim driver.
	// Attempt n of the handler registers a ping handler and waits until BeginSettle releases it.
	async function setup(): Promise<Harness> {
		const db = await pool.child();
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		const conductor = Conductor.create({ sql: db.sql, tasks, context: {} });

		const started = new Gates<number>();
		const releases = new Gates<number>();
		const acks = new Gates<string>();
		let attempts = 0;
		const task = conductor.createTask({ name: "session" }, { invocable: true }, async (_e, ctx) => {
			const n = ++attempts;
			ctx.onSignal("ping", async (_payload, { id }) => {
				await acks.get(id).wait();
			});
			started.get(n).open();
			await releases.get(n).wait();
		});

		await conductor.ensureInstalled();
		const executionId = await conductor.invoke({ name: "session" }, {});
		if (!executionId) throw new Error("invoke returned no id");

		// Claims and running polls (one statement) pass one at a time
		const polls = new Valve();
		intercept(conductor.db, "getExecutions", { around: (_args, call) => polls.run(call) });

		// Settlement n waits for BeginSettle (requested) and runs when Settle lets it (allowed)
		const requested = new Gates<number>();
		const allowed = new Gates<number>();
		const running = new Map<number, Promise<void>>();
		intercept(conductor.db, "returnExecutions", {
			filter: ([args]) => args.results.some((r) => r.execution_id === executionId),
			around: async (_args, call, n) => {
				requested.get(n).open();
				await allowed.get(n).wait();
				const settling = call();
				running.set(n, settling);
				return settling;
			},
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});
		await orchestrator.start();

		let claims = 0;
		// A sender holding the row lock while settlement waits for it (BeginSettle before Send)
		let lock: OpenTransaction | null = null;
		const observe = () => readState(observer, executionId);

		const drivers: Record<string, Driver<SignalState>> = {
			// signal_execution(): a Send during settlement runs in the transaction holding the row lock
			// and is observed there, since settlement commits as soon as that transaction does
			Send: async ({ params: [id] }) => {
				if (typeof id !== "string") throw new Error("Send takes a signal id");
				if (lock) {
					return lock.run(async (tx) => {
						await tx`
							select pgconductor.signal_execution(${executionId}::uuid, 'ping', ${id}, ${tx.json(id)}::jsonb)
						`;
						return readState(tx, executionId);
					});
				}
				const stored = await conductor.signal(executionId, { name: "ping", id, payload: id });
				if (!stored) throw new Error(`signal ${id} was not stored`);
			},
			// the claim: let claims through until attempt n started, then wait for calls in flight
			Claim: async () => {
				const n = ++claims;
				polls.open();
				await started.get(n).wait();
				polls.close();
				await polls.whenIdle();
			},
			// one running poll
			Poll: async () => {
				const passed = polls.passed;
				polls.allow(1);
				await polls.whenPassed(passed + 1);
			},
			Deliver: async ({ params: [id] }) => {
				if (typeof id !== "string") throw new Error("Deliver takes a signal id");
				acks.get(id).open();
				await waitForCondition(async () => (await observe()).delivered.includes(id));
			},
			// the handler returns, the inbox drains and settlement starts. When a Send follows,
			// settlement runs now, takes its snapshot and waits for the row lock the sender holds.
			BeginSettle: async ({ next }) => {
				releases.get(claims).open();
				await requested.get(claims).wait();
				if (next?.action !== "Send") return;
				lock = await holdRowLock(db.url, "pgconductor._private_executions", { id: executionId });
				allowed.get(claims).open();
				await waitForBlockedOn(observer, lock.pid);
			},
			Settle: async () => {
				const holder = lock;
				lock = null;
				if (holder) await holder.commit();
				allowed.get(claims).open();
				await waitForCondition(() => running.has(claims));
				await running.get(claims);
			},
		};

		const cleanup = async () => {
			await lock?.rollback();
			polls.open();
			acks.openAll();
			releases.openAll();
			allowed.openAll();
			try {
				await orchestrator.stop();
			} finally {
				await observer.end();
			}
		};

		return { drivers, observe, cleanup };
	}

	async function run(
		steps: Step[],
		how: typeof replay | typeof drive = replay,
	): Promise<TraceRecorder<SignalState>> {
		const h = await setup();
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	describe("conformance", () => {
		// The race of SnapshotCount.cfg on the real code: settlement takes its snapshot, a sender
		// commits a signal, settlement locks the row and must re-queue instead of completing
		test("a signal committed while settlement waits for the row lock re-queues the execution", async () => {
			const actions = [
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
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.observations[9]?.state.status).toBe("pending");
			expect(trace.last()?.status).toBe("completed");
			expectConforms(conform({ ...MODEL, trace, name: "settle-race" }));
			// The run is no behaviour of the model that reads signal_count from the snapshot
			expectDoesNotConform(conform({ ...MUTATION, trace }));
		}, 120000);

		test("a signal the attempt never read re-queues the execution", async () => {
			const actions = [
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
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.observations[7]?.state.status).toBe("pending");
			expect(trace.last()?.status).toBe("completed");
			expectConforms(conform({ ...MODEL, trace, name: "unread-signal" }));
		}, 120000);
	});

	describe("replay", () => {
		// The counterexample of SnapshotCount.cfg, taken on the design the code has
		// (SignalSettlement.cfg) and continued until the execution completes: the real settlement
		// must end where that model does, re-queued, and the next attempt delivers the signal
		test("the snapshot-count counterexample re-queues on the real code and delivers the signal", async () => {
			const cex = counterexample(MUTATION);
			expect(cex.name).toBe("NoLostSignal");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				"Claim",
				"BeginSettle",
				"Send(s1)",
				"Settle",
			]);
			const steps = behaviorOf({
				...MODEL,
				actions: [...cex.steps, ...stepsOf(["Claim", "Deliver(s1)", "BeginSettle", "Settle"])],
			});

			const trace = await run(steps);

			expect(trace.observations[4]?.state).toMatchObject({ status: "pending", count: 1 });
			expect(trace.last()).toEqual({
				status: "completed",
				stored: ["s1"],
				delivered: ["s1"],
				count: 1,
			});
			expectConforms(conform({ ...MODEL, trace, name: "replay-snapshot-count" }));
			expectDoesNotConform(conform({ ...MUTATION, trace }));

			// Replayed against the mutation's own states, the real code differs at Settle
			const mismatch = await run(cex.steps).catch((error: unknown) => error);
			expect(mismatch).toBeInstanceOf(ReplayMismatch);
			expect(mismatch instanceof ReplayMismatch && mismatch.index).toBe(4);
			expect(mismatch instanceof ReplayMismatch && mismatch.differs).toEqual([
				{ variable: "status", expected: '"completed"', observed: "pending" },
			]);
		}, 120000);

		test("simulated behaviours replay on the real code", async () => {
			const behaviors = simulate({ ...MODEL, num: 40, depth: 24, seed: 3 })
				.filter(deliversInSendOrder)
				.slice(0, 5);
			// The seed gives sends during settlement and re-queued executions; another seed must too
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			expect(labels).toHaveLength(5);
			expect(labels.filter((l) => / BeginSettle Send\(/.test(l)).length).toBeGreaterThan(1);
			expect(labels.filter((l) => / Claim .* Claim /.test(l)).length).toBeGreaterThan(1);

			for (const [i, steps] of behaviors.entries()) {
				// replay() throws at the first variable that differs from the model's
				const trace = await run(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `replay-simulated-${i}` }));
			}
		}, 300000);
	});
});
