// formal/result-waits/ResultWaits.tla against the real code. The waiter W runs in a real
// orchestrator and calls ctx.waitForAny() over two awaited executions (branches b1 and b2, the
// model's 1 and 2). The awaited executions are driven like a worker would, through the real
// DatabaseClient: claims (getExecutions) and settlements (returnExecutions) under an orchestrator
// registered for each, cancel_execution(), invoke() superseding with their dedupe key, and stale
// recovery (_private_remove_orchestrators) for a crash.
//
// One driver per action forces that step (tests/formal/control.ts): W's claims pass a valve, its
// handler waits on a gate before it calls waitForAny(), and RaceLockAwaited holds W's row lock,
// so _private_register_event_race locks the awaited rows and then waits for W's; RaceBody
// releases it. A settlement whose snapshot the model takes before such a race (SettleSnapshot
// before RaceLockAwaited) runs in a transaction of the test's own while the race holds the
// awaited row, so its snapshot predates the race's commit and its lock follows it; it commits at
// SettleCommit. Other statements run at the step that commits them (SettleCommit, CancelBody,
// SupersedeCommit): their snapshot and lock steps change nothing the model observes, and the model
// lets nothing else take the row in between. Tick moves W's deadline (expires_at, and run_at of
// the suspended W) into the past instead of moving the clock. After each step the test reads the
// observed variables on a connection of its own, in one snapshot, so observations are in commit
// order.
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { QueryBuilder } from "../../src/query-builder";
import type { ExecutionResult } from "../../src/database-client";
import { TestDatabasePool } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";
import {
	Gates,
	holdRowLock,
	intercept,
	OpenTransaction,
	Valve,
	waitForBlockedOn,
	waitUntilBlocked,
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
	type ReplayStep,
	type Step,
} from "../formal/replay";
import { toJson, type TlaValue } from "../formal/values";
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";

const MODEL = { model: "result-waits", spec: "ResultWaits.tla" };
const SNAPSHOT = { ...MODEL, config: "SnapshotWaiters.cfg" };
const NO_EXPIRY = { ...MODEL, config: "NoExpiryCheck.cfg" };
const NO_CLEANUP = { ...MODEL, config: "NoCleanup.cfg" };

const AWAITED = [1, 2] as const;
type A = (typeof AWAITED)[number];
const NO_WINNER = 0;
const TIMED_OUT = 100;
const STEP_KEY = "race";
// a deadline no test reaches unless Tick moves it
const TIMEOUT_MS = 3_600_000;

const tasks = TaskSchemas.fromSchema([defineTask({ name: "waiter", payload: z.object({}) })]);

type WaitState = {
	aStatus: string[];
	attempts: number[];
	exhausted: boolean[];
	waiting: boolean[];
	sub: boolean[];
	step: string[];
	winner: number;
	wStatus: string;
	returned: number[];
};

type Harness = {
	drivers: Record<string, Driver<WaitState>>;
	observe: () => Promise<WaitState>;
	cleanup: () => Promise<void>;
	/** what the holdWaiter option saw: the awaited row while the settlement waited, W after */
	probes: { awaitedFreeWhileWaiting: boolean[]; waiterHeldByLock: boolean[] };
};

type SetupOptions = {
	/**
	 * A settlement whose snapshot shows the waiter in result_waiters starts at SettleSnapshot
	 * while the test holds W's row: _private_lock_notifying must wait for it without holding the
	 * awaited row. SettleLock releases W's row, and the settlement then holds both.
	 */
	holdWaiter?: boolean;
};

const queueOf = (a: A) => `awaited-${a}`;
const branchStep = (a: A) => `${STEP_KEY}:b${a}`;

function awaitedParam(value: unknown): A {
	if (value === 1 || value === 2) return value;
	throw new Error(`not an awaited execution: ${JSON.stringify(value)}`);
}

function winnerOf(key: string): number {
	if (key === "timeout") return TIMED_OUT;
	if (key === "b1") return 1;
	if (key === "b2") return 2;
	throw new Error(`unknown branch ${key}`);
}

type StepResult = {
	status?: string;
	key?: string;
	outcome?: { status?: string };
};

async function readState(
	sql: Sql,
	ids: Record<A, string>,
	waiterId: string,
	waiter: { done: boolean; returned: Set<number> },
): Promise<WaitState> {
	return sql.begin("isolation level repeatable read read only", async (tx) => {
		const awaited = await tx<
			{
				id: string;
				completed: boolean;
				failed: boolean;
				cancelled: boolean;
				locked: boolean;
				attempts: number;
				attempts_exhausted: boolean;
				result_waiters: { execution_id: string; step_key: string }[] | null;
			}[]
		>`
			select id, completed_at is not null as completed, failed_at is not null as failed,
				cancelled, locked_by is not null as locked, attempts, attempts_exhausted, result_waiters
			from pgconductor._private_executions
			where id = any(${[ids[1], ids[2]]}::uuid[])
		`;
		const [w] = await tx<{ locked: boolean; waiting_step_key: string | null }[]>`
			select locked_by is not null as locked, waiting_step_key
			from pgconductor._private_executions where id = ${waiterId}::uuid
		`;
		const steps = await tx<{ key: string; result: StepResult | null }[]>`
			select key, result from pgconductor._private_steps where execution_id = ${waiterId}::uuid
		`;
		const subs = await tx<{ step_key: string }[]>`
			select step_key from pgconductor._private_custom_event_subscriptions
			where execution_id = ${waiterId}::uuid and kind = 'execution_wait'
		`;
		if (!w) throw new Error("the waiter is gone");
		const rowOf = (a: A) => {
			const row = awaited.find((r) => r.id === ids[a]);
			if (!row) throw new Error(`awaited execution ${a} is gone`);
			return row;
		};
		const status = (a: A) => {
			const row = rowOf(a);
			if (row.completed) return "completed";
			if (row.failed) return row.cancelled ? "cancelled" : "failed";
			return row.locked ? "running" : "pending";
		};
		const stepOf = (a: A) => {
			const step = steps.find((s) => s.key === branchStep(a));
			if (!step) return "none";
			if (step.result?.status === "closed") return "closed";
			return step.result?.outcome?.status || `unexpected ${JSON.stringify(step.result)}`;
		};
		const race = steps.find((s) => s.key === STEP_KEY)?.result;
		return {
			aStatus: AWAITED.map(status),
			attempts: AWAITED.map((a) => rowOf(a).attempts),
			exhausted: AWAITED.map((a) => rowOf(a).attempts_exhausted),
			waiting: AWAITED.map((a) =>
				(rowOf(a).result_waiters || []).some(
					(r) => r.execution_id === waiterId && r.step_key === branchStep(a),
				),
			),
			sub: AWAITED.map((a) => subs.some((s) => s.step_key === branchStep(a))),
			step: AWAITED.map(stepOf),
			winner: race?.key ? winnerOf(race.key) : NO_WINNER,
			wStatus: w.locked
				? waiter.done
					? "done"
					: "running"
				: w.waiting_step_key === STEP_KEY
					? "suspended"
					: "ready",
			returned: [...waiter.returned].sort((x, y) => x - y),
		};
	});
}

function stateOf(step: Step | undefined, variable: string): TlaValue | undefined {
	return step?.state[variable];
}

function at(value: TlaValue | undefined, a: A): unknown {
	if (!value) return undefined;
	const json = toJson(value);
	if (Array.isArray(json)) return json[a - 1];
	if (json && typeof json === "object") return json[String(a)];
	return undefined;
}

// The settlement of `a` whose snapshot the model takes before the race at `index` locks the
// awaited rows, and whose lock follows the race's commit: the SettleCommit it ends with, or null
// when it never locks the row (superseded or crashed first).
function earlySettlement(
	steps: Step[],
	index: number,
	a: A,
): { commit: number; result: string } | null {
	for (let i = index + 1; i < steps.length; i++) {
		const step = steps[i];
		if (!step?.action) continue;
		const target = step.params[0] ? toJson(step.params[0]) : null;
		if (target !== a) continue;
		if (step.action === "CrashAwaited") return null;
		// steps without model states (drive) are taken to lock the row
		const settle = at(stateOf(step, "settle"), a);
		if (step.action === "SettleLock" && settle !== undefined && settle !== "locked") return null;
		if (step.action === "SettleCommit") {
			const result = step.params[1] ? toJson(step.params[1]) : null;
			return { commit: i, result: String(result) };
		}
	}
	return null;
}

describe("ResultWaits", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup(options: SetupOptions = {}): Promise<Harness> {
		const db = await pool.child();
		// several connections: the race waits on a lock while other steps run
		const sql = postgres(db.url, { max: 6, onnotice: () => {} });
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		const conductor = Conductor.create({ sql, tasks, context: {} });
		const client = conductor.db;
		await conductor.ensureInstalled();

		const ids: Record<A, string> = { 1: "", 2: "" };
		const orchestrators: Record<A, string> = { 1: "", 2: "" };
		const register = async (a: A) => {
			orchestrators[a] = crypto.randomUUID();
			await client.registerOrchestrator({
				orchestratorId: orchestrators[a],
				version: "test",
				migrationNumber: 1,
			});
		};
		for (const a of AWAITED) {
			await client.registerWorker({
				queueName: queueOf(a),
				taskSpecs: [{ key: "awaited", queue: queueOf(a), maxAttempts: 2 }],
				cronSchedules: [],
				eventSubscriptions: [],
			});
			const id = await client.invoke({
				task_key: "awaited",
				queue: queueOf(a),
				payload: {},
				dedupe_key: `a${a}`,
			});
			if (!id) throw new Error("invoke returned no id");
			ids[a] = id;
			await register(a);
		}

		const started = new Gates<number>();
		const proceed = new Gates<number>();
		const returnedIn = new Gates<number>();
		const finish = new Gates<number>();
		const waiter = { attempt: 0, done: false, returned: new Set<number>() };
		const task = conductor.createTask({ name: "waiter" }, { invocable: true }, async (_e, ctx) => {
			const n = ++waiter.attempt;
			waiter.done = false;
			started.get(n).open();
			await proceed.get(n).wait();
			const winner = await ctx.waitForAny(
				STEP_KEY,
				{ b1: { execution: ids[1] }, b2: { execution: ids[2] } },
				{ timeout: TIMEOUT_MS },
			);
			waiter.returned.add(winnerOf(winner.key));
			waiter.done = true;
			returnedIn.get(n).open();
			await finish.get(n).wait();
		});
		const waiterId = await conductor.invoke({ name: "waiter" }, {});
		if (!waiterId) throw new Error("invoke returned no id");

		// W's claims and running polls pass one at a time; the awaited queues are not intercepted
		const polls = new Valve();
		intercept(client, "getExecutions", {
			filter: ([args]) => args.queueName === "default",
			around: (_args, call) => polls.run(call),
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});
		await orchestrator.start();

		const claimWaiter = async () => {
			const n = waiter.attempt + 1;
			polls.open();
			await started.get(n).wait();
			polls.close();
			await polls.whenIdle();
		};
		// Init: W runs, before its handler calls waitForAny()
		await claimWaiter();

		const observe = () => readState(observer, ids, waiterId, waiter);

		const claims = new Map<A, { token: string; exhausted: boolean }>();
		const snapshots = new Set<A>();
		const early = new Map<A, { tx: OpenTransaction; statement: Promise<unknown> }>();
		let raceLock: OpenTransaction | null = null;
		let waiterLock: OpenTransaction | null = null;
		const probes: Harness["probes"] = { awaitedFreeWhileWaiting: [], waiterHeldByLock: [] };
		// whether another transaction can lock the row right now
		const lockable = (id: string) =>
			observer
				.begin(async (tx) => {
					await tx`select 1 from pgconductor._private_executions where id = ${id}::uuid for update nowait`;
				})
				.then(
					() => true,
					(error: unknown) => {
						if (error instanceof Error && "code" in error && error.code === "55P03") return false;
						throw error;
					},
				);

		// the awaited orchestrators heartbeat with every step, so stale recovery leaves them alone
		const heartbeat = () => sql`
			update pgconductor._private_orchestrators set last_heartbeat_at = clock_timestamp()
			where id = any(${[orchestrators[1], orchestrators[2]]}::uuid[])
		`;

		const settlement = (a: A, result: string): ExecutionResult => {
			const claim = claims.get(a);
			if (!claim) throw new Error(`awaited execution ${a} is not claimed`);
			const identity = { execution_id: ids[a], task_key: "awaited", claim_token: claim.token };
			if (claim.exhausted) {
				return { ...identity, status: "permanently_failed", error: "No attempt left" };
			}
			return result === "completed"
				? { ...identity, status: "completed", result: { awaited: a } }
				: { ...identity, status: "failed", error: "boom" };
		};

		// A settlement whose snapshot the model takes while, or before, a race holds the awaited row
		// and whose lock follows the race's commit (or, with holdWaiter, the test's hold on W's row):
		// the statement starts in a transaction of the test's own, takes its snapshot and waits for
		// the lock; SettleCommit commits it
		const startEarly = async (a: A, steps: Step[], index: number) => {
			const settles = earlySettlement(steps, index, a);
			if (!settles || early.has(a)) return;
			const tx = await OpenTransaction.open(db.url);
			const args = {
				orchestratorId: orchestrators[a],
				queueName: queueOf(a),
				results: [settlement(a, settles.result)],
			};
			const statement = tx.run(async (t) => {
				const query = new QueryBuilder(t).buildReturnExecutions(args);
				if (query) await query;
			});
			// surfaced at SettleLock or SettleCommit
			statement.catch(() => {});
			early.set(a, { tx, statement });
			await waitUntilBlocked(observer, tx.pid);
		};

		const drivers: Record<string, Driver<WaitState>> = {
			// buildGetExecutions on the awaited queue; a retried row's backoff has passed
			ClaimAwaited: async ({ params: [p] }) => {
				const a = awaitedParam(p);
				await heartbeat();
				await sql`
					update pgconductor._private_executions set run_at = clock_timestamp()
					where id = ${ids[a]}::uuid and is_available and run_at > clock_timestamp()
				`;
				const { executions } = await client.getExecutions({
					orchestratorId: orchestrators[a],
					queueName: queueOf(a),
					batchSize: 1,
					taskKeys: ["awaited"],
				});
				const [execution] = executions;
				if (!execution || execution.id !== ids[a]) throw new Error(`awaited ${a} not claimed`);
				claims.set(a, {
					token: execution.claim_token,
					exhausted: execution.attempts_exhausted === true,
				});
			},
			// a snapshot taken while the race holds the row: the statement starts now
			SettleSnapshot: async ({ params: [p], steps, index }) => {
				const a = awaitedParam(p);
				snapshots.add(a);
				if (raceLock) await startEarly(a, steps, index);
				else if (options.holdWaiter && (await observe()).waiting[a - 1]) {
					waiterLock = await holdRowLock(db.url, "pgconductor._private_executions", {
						id: waiterId,
					});
					await startEarly(a, steps, index);
					probes.awaitedFreeWhileWaiting.push(await lockable(ids[a]));
				}
			},
			// the lock of a settlement started early follows the race's commit: wait until its
			// statement ran; any other settlement runs at SettleCommit
			SettleLock: async ({ params: [p] }) => {
				const a = awaitedParam(p);
				snapshots.delete(a);
				const holder = waiterLock;
				waiterLock = null;
				if (holder) await holder.commit();
				await early.get(a)?.statement;
				if (holder) probes.waiterHeldByLock.push(!(await lockable(waiterId)));
			},
			SettleCommit: async ({ params: [p, r] }) => {
				const a = awaitedParam(p);
				const started = early.get(a);
				if (started) {
					early.delete(a);
					await started.statement;
					await started.tx.commit();
				} else {
					await heartbeat();
					await client.returnExecutions({
						orchestratorId: orchestrators[a],
						queueName: queueOf(a),
						results: [settlement(a, String(r))],
					});
				}
				claims.delete(a);
			},
			// the worker dies: its settlement rolls back and stale recovery releases the row
			CrashAwaited: async ({ params: [p] }) => {
				const a = awaitedParam(p);
				const started = early.get(a);
				early.delete(a);
				snapshots.delete(a);
				if (started) await started.tx.rollback();
				await sql`select pgconductor._private_remove_orchestrators(${orchestrators[a]}::uuid)`;
				claims.delete(a);
				await register(a);
			},
			CancelLock: async () => {},
			CancelBody: async ({ params: [p] }) => {
				await client.cancelExecution(ids[awaitedParam(p)]);
			},
			SupersedeSnapshot: async () => {},
			SupersedeLock: async () => {},
			SupersedeCommit: async ({ params: [p] }) => {
				const a = awaitedParam(p);
				await client.invoke({
					task_key: "awaited",
					queue: queueOf(a),
					payload: {},
					dedupe_key: `a${a}`,
				});
			},
			ClaimWaiter: claimWaiter,
			// the race locks the awaited rows and waits for W's row, which the test holds. A
			// settlement whose snapshot came first starts now and waits for the race's lock.
			RaceLockAwaited: async (step: ReplayStep) => {
				raceLock = await holdRowLock(db.url, "pgconductor._private_executions", { id: waiterId });
				proceed.get(waiter.attempt).open();
				await waitForBlockedOn(observer, raceLock.pid);
				for (const a of [...snapshots]) await startEarly(a, step.steps, step.index);
			},
			// the race goes on and commits: W returns or is suspended
			RaceBody: async () => {
				const lock = raceLock;
				raceLock = null;
				if (!lock) throw new Error("RaceBody without RaceLockAwaited");
				const n = waiter.attempt;
				await lock.commit();
				await waitForCondition(async () => {
					if (returnedIn.get(n).isOpen) return true;
					const [row] = await observer<{ suspended: boolean }[]>`
						select locked_by is null and waiting_step_key = ${STEP_KEY} as suspended
						from pgconductor._private_executions where id = ${waiterId}::uuid
					`;
					return row?.suspended === true;
				});
			},
			// time passes W's deadline: its subscriptions expire, and a suspended W is due
			Tick: async () => {
				await sql.begin(async (tx) => {
					await tx`
						update pgconductor._private_custom_event_subscriptions
						set expires_at = clock_timestamp() - interval '1 second'
						where execution_id = ${waiterId}::uuid and kind = 'execution_wait'
							and expires_at is not null
					`;
					await tx`
						update pgconductor._private_executions
						set run_at = clock_timestamp() - interval '1 second'
						where id = ${waiterId}::uuid and locked_by is null
							and waiting_step_key = ${STEP_KEY} and run_at < 'infinity'
					`;
				});
			},
		};

		const cleanup = async () => {
			for (const { tx } of early.values()) await tx.rollback();
			await raceLock?.rollback();
			await waiterLock?.rollback();
			polls.open();
			proceed.openAll();
			finish.openAll();
			try {
				await orchestrator.stop();
			} finally {
				await observer.end();
				await sql.end();
			}
		};

		return { drivers, observe, cleanup, probes };
	}

	async function run(
		steps: Step[],
		how: typeof replay | typeof drive = replay,
	): Promise<TraceRecorder<WaitState>> {
		const h = await setup();
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	describe("conformance", () => {
		// Settlement of b2 takes its snapshot before the race registers in result_waiters and
		// locks the row after the race committed: it reads the waiter from the locked row and
		// resolves it. Cancelling b1 then stores its outcome too, and the branch stored first wins.
		test("a settlement whose snapshot predates the race resolves it from the locked row", async () => {
			const actions = [
				"Init",
				"ClaimAwaited(2)",
				"SettleSnapshot(2)",
				"RaceLockAwaited",
				"RaceBody",
				"SettleLock(2)",
				'SettleCommit(2,"completed")',
				"CancelLock(1)",
				"CancelBody(1)",
				"ClaimWaiter",
				"RaceLockAwaited",
				"RaceBody",
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions.map((a) => a.replace(/"/g, "")));
			// the race committed, the settlement has not yet
			expect(trace.observations[4]?.state).toMatchObject({
				wStatus: "suspended",
				waiting: [true, true],
				step: ["none", "none"],
			});
			expect(trace.observations[6]?.state).toMatchObject({
				aStatus: ["pending", "completed"],
				step: ["none", "completed"],
				wStatus: "ready",
			});
			expect(trace.last()).toMatchObject({
				aStatus: ["cancelled", "completed"],
				step: ["cancelled", "completed"],
				winner: 2,
				wStatus: "done",
				returned: [2],
			});
			expectConforms(conform({ ...MODEL, trace, name: "result-waits-snapshot" }));
			// no behaviour of the model that reads result_waiters from the snapshot
			expectDoesNotConform(conform({ ...SNAPSHOT, trace }));
		}, 120000);

		// b1 is cancelled before the deadline, W is claimed after it: the outcome wins, not the
		// timeout. b2, still pending, loses its entry in result_waiters.
		test("an outcome stored before the deadline wins over the timeout", async () => {
			const actions = [
				"Init",
				"RaceLockAwaited",
				"RaceBody",
				"CancelLock(1)",
				"CancelBody(1)",
				"Tick",
				"ClaimWaiter",
				"RaceLockAwaited",
				"RaceBody",
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.last()).toMatchObject({
				aStatus: ["cancelled", "pending"],
				waiting: [true, false],
				sub: [false, false],
				step: ["cancelled", "closed"],
				winner: 1,
				returned: [1],
			});
			expectConforms(conform({ ...MODEL, trace, name: "result-waits-cancel-deadline" }));
			// a race that keeps its entries would leave b2's
			expectDoesNotConform(conform({ ...NO_CLEANUP, trace }));
		}, 120000);

		// _private_lock_notifying: a settlement whose snapshot shows the waiter locks the awaited
		// row and W's row at once. While the test holds W's row, the settlement waits without
		// holding the awaited row; once it has both, it resolves the wait at SettleCommit.
		test("a settlement locks the awaited row with its waiter at once", async () => {
			const actions = [
				"Init",
				"RaceLockAwaited",
				"RaceBody",
				"ClaimAwaited(1)",
				"SettleSnapshot(1)",
				"SettleLock(1)",
				'SettleCommit(1,"failed")',
				"ClaimAwaited(1)",
				"SettleSnapshot(1)",
				"SettleLock(1)",
				'SettleCommit(1,"completed")',
				"ClaimWaiter",
				"RaceLockAwaited",
				"RaceBody",
			];
			const h = await setup({ holdWaiter: true });
			let trace: TraceRecorder<WaitState>;
			try {
				trace = await drive(stepsOf(actions), h);
			} finally {
				await h.cleanup();
			}

			// both settlements had W in their snapshot: the first one retried, the second resolved
			expect(h.probes).toEqual({
				awaitedFreeWhileWaiting: [true, true],
				waiterHeldByLock: [true, true],
			});
			expect(trace.observations[6]?.state).toMatchObject({
				aStatus: ["pending", "pending"],
				attempts: [1, 0],
				step: ["none", "none"],
				wStatus: "suspended",
			});
			expect(trace.last()).toMatchObject({
				aStatus: ["completed", "pending"],
				attempts: [2, 0],
				step: ["completed", "closed"],
				winner: 1,
				returned: [1],
			});
			expectConforms(conform({ ...MODEL, trace, name: "result-waits-notifying" }));
		}, 120000);
	});

	describe("replay", () => {
		// The SnapshotWaiters counterexample taken on the design the code has: the real settlement
		// reads the waiter from the locked row and resolves it, so the race returns b1, not the
		// timeout
		test("the snapshot-waiters counterexample resolves the wait on the real code", async () => {
			const cex = counterexample(SNAPSHOT);
			expect(cex.name).toBe("TimeoutOnlyIfNoOutcome");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				"ClaimAwaited(1)",
				"SettleSnapshot(1)",
				"RaceLockAwaited",
				"RaceBody",
				"SettleLock(1)",
				'SettleCommit(1,"completed")',
				"Tick",
				"ClaimWaiter",
				"RaceLockAwaited",
				"RaceBody",
			]);
			const steps = behaviorOf({ ...MODEL, actions: cex.steps });

			const trace = await run(steps);

			expect(trace.observations[6]?.state).toMatchObject({ step: ["completed", "none"] });
			expect(trace.last()).toMatchObject({ winner: 1, returned: [1] });
			expectConforms(conform({ ...MODEL, trace, name: "replay-snapshot-waiters" }));
			expectDoesNotConform(conform({ ...SNAPSHOT, trace }));

			// Replayed against the mutation's own states, the real code differs at SettleCommit
			const mismatch = await run(cex.steps).catch((error: unknown) => error);
			expect(mismatch).toBeInstanceOf(ReplayMismatch);
			expect(mismatch instanceof ReplayMismatch && mismatch.index).toBe(6);
			expect(mismatch instanceof ReplayMismatch && mismatch.differs.map((d) => d.variable)).toEqual(
				["sub", "step", "wStatus"],
			);
		}, 120000);

		// NoExpiryCheck: a cancel that commits after the deadline stores nothing, so the race
		// times out (continued until it does)
		test("the no-expiry-check counterexample times out on the real code", async () => {
			const cex = counterexample(NO_EXPIRY);
			expect(cex.name).toBe("OutcomeBeforeDeadline");
			const steps = behaviorOf({
				...MODEL,
				actions: [...cex.steps, ...stepsOf(["ClaimWaiter", "RaceLockAwaited", "RaceBody"])],
			});

			const trace = await run(steps);

			expect(trace.last()).toMatchObject({
				aStatus: ["cancelled", "pending"],
				step: ["closed", "closed"],
				winner: TIMED_OUT,
				returned: [TIMED_OUT],
			});
			expectConforms(conform({ ...MODEL, trace, name: "replay-no-expiry" }));
			expectDoesNotConform(conform({ ...NO_EXPIRY, trace }));
		}, 120000);

		// NoCleanup: a race that wins at once removes its entry from the still pending b2
		test("the no-cleanup counterexample leaves no entry on the real code", async () => {
			const cex = counterexample(NO_CLEANUP);
			expect(cex.name).toBe("NoStaleWaiters");
			const steps = behaviorOf({ ...MODEL, actions: cex.steps });

			const trace = await run(steps);

			expect(trace.last()).toMatchObject({ waiting: [false, false], winner: 1 });
			expectConforms(conform({ ...MODEL, trace, name: "replay-no-cleanup" }));
		}, 120000);

		// Seeded -simulate behaviours the drivers can force (earlyStarts says which and why), with
		// at least one settlement whose snapshot precedes a race's commit and whose lock follows it
		test("simulated behaviours replay on the real code", async () => {
			const replayable = simulate({ ...MODEL, num: 400, depth: 30, seed: 7 }).filter(
				(steps) => earlyStarts(steps) !== null,
			);
			const early = replayable.filter((steps) => (earlyStarts(steps) || []).length > 0);
			const behaviors = [...replayable.slice(0, 4), ...early.slice(0, 2)];
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" ")).join("\n");
			expect(behaviors).toHaveLength(6);
			for (const action of ["CrashAwaited", "SupersedeCommit", "CancelBody", "Tick"]) {
				expect(labels).toContain(action);
			}

			for (const [i, steps] of behaviors.entries()) {
				// replay() throws at the first variable that differs from the model's
				const trace = await run(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `replay-simulated-${i}` }));
			}
		}, 600000);
	});
});

/**
 * The settlements a replay starts early (see startEarly), or null when the drivers cannot force
 * the behaviour:
 * - no CrashWaiter: W runs in a real worker, and killing it mid-attempt would end the test's
 *   orchestrator (stale recovery is replayed for the awaited executions, CrashAwaited). LoadStep
 *   follows only a CrashWaiter, so it is not replayed either;
 * - a settlement started early holds the awaited row and, once it resolved W, W's row in its
 *   open transaction until SettleCommit. Between the race's commit and that SettleCommit only
 *   steps that take neither row may come, and no Tick (the real statement checked the deadline
 *   when it ran). At most one runs at a time.
 */
function earlyStarts(steps: Step[]): A[] | null {
	const starts: A[] = [];
	const snapshots = new Set<A>();
	// the settlement started early (its SettleCommit, and the race body it waits for), and the
	// RaceBody of the race holding the awaited rows
	const now: { open: { a: A; commit: number; raceBody: number } | null; race: number | null } = {
		open: null,
		race: null,
	};
	const start = (a: A, i: number): boolean => {
		const settles = earlySettlement(steps, i, a);
		if (!settles) return true;
		if (now.open || now.race === null || now.race > settles.commit) return false;
		now.open = { a, commit: settles.commit, raceBody: now.race };
		starts.push(a);
		return true;
	};
	for (const [i, step] of steps.entries()) {
		if (!step.action) continue;
		const target = step.params[0] ? toJson(step.params[0]) : null;
		const a = target === 1 || target === 2 ? target : null;
		if (step.action === "CrashWaiter" || step.action === "LoadStep") return null;
		const open = now.open;
		if (open && i > open.raceBody && i < open.commit) {
			const allowed =
				(step.action === "SettleLock" && a === open.a) ||
				step.action === "SettleSnapshot" ||
				step.action === "ClaimAwaited" ||
				((step.action === "CancelLock" ||
					step.action === "SupersedeSnapshot" ||
					step.action === "SupersedeLock" ||
					step.action === "CrashAwaited") &&
					a !== open.a);
			if (!allowed) return null;
		}
		if (open && i === open.commit) now.open = null;
		if (step.action === "RaceBody") now.race = null;
		if (step.action === "SettleSnapshot" && a) {
			snapshots.add(a);
			if (now.race !== null && !start(a, i)) return null;
		}
		if ((step.action === "SettleLock" || step.action === "CrashAwaited") && a) snapshots.delete(a);
		if (step.action === "RaceLockAwaited") {
			const body = steps.findIndex((s, j) => j > i && s.action === "RaceBody");
			// a behaviour may end with the race waiting for W's row
			now.race = body < 0 ? steps.length : body;
			for (const s of snapshots) if (!start(s, i)) return null;
		}
	}
	return starts;
}
