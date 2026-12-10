// formal/claims/ClaimFencing.tla against two real orchestrators sharing one queue. One driver per
// action of the model forces that step on the code (tests/formal/control.ts):
// - claims: each worker's getExecutions call is held when it arrives (ClaimStart) and runs, on the
//   code's own DatabaseClient, only when ClaimCommit says; its response then reaches the worker,
//   is lost (the call rejects after the commit) or, after ClaimGiveUp (the call rejects before the
//   statement ran), goes nowhere: the statement commits late, as one still running in Postgres
//   after a connection error does
// - settlements: each returnExecutions call is held when it arrives (Finish, Resend) and runs when
//   Apply says, as often as Apply says; its response reaches the worker (ReceiveReply) or is lost
//   (LoseReply)
// - handlers wait on a gate per claim token until Finish; "retry" is ctx.sleep(0), which hangs up
//   and settles the execution as released, available at once
// - Crash stops serving one orchestrator's calls and handlers; statements it sent still run
// - RemoveBegin starts _private_remove_orchestrators() while the test holds the owner row
//   `for no key update` (claims' `for key share` still pass, the delete waits); DeleteOwner lets
//   the delete go and Release is its commit
// After each step the test reads status, locked_by and claim_token of the execution on a
// connection of its own; claim tokens become 1, 2, ... in the order the claims made them, as the
// model numbers them.
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import type { ClaimResult, DatabaseClient } from "../../src/database-client";
import { Deferred } from "../../src/lib/deferred";
import { Orchestrator } from "../../src/orchestrator";
import type { GetExecutionsArgs } from "../../src/query-builder";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";
import { Gates, intercept, OpenTransaction, waitForBlockedOn } from "../formal/control";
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
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";
import type { JsonValue } from "../formal/values";

const MODEL = { model: "claims", spec: "ClaimFencing.tla" };
const OLD_RELEASE = { ...MODEL, config: "NoGeneration.cfg" };
const SAME_SNAPSHOT = { ...MODEL, config: "SameSnapshot.cfg" };
const ORCHS = ["p1", "p2"] as const;
type Orch = (typeof ORCHS)[number];

const definition = defineTask({ name: "job", payload: z.object({}) });
const tasks = TaskSchemas.fromSchema([definition]);

type ClaimState = {
	status: { e1: string };
	lockedBy: { e1: string };
	token: { e1: number };
};

type Harness = {
	drivers: Record<string, Driver<ClaimState>>;
	observe: () => Promise<ClaimState>;
	cleanup: () => Promise<void>;
};

const EMPTY_CLAIM: ClaimResult = { executions: [], signals: [], cancelled: [], paused: [] };
const connectionError = () => new Error("Connection terminated unexpectedly");

function isObject(value: JsonValue | undefined): value is { [key: string]: JsonValue } {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function field(value: JsonValue | undefined, name: string): JsonValue | undefined {
	return isObject(value) ? value[name] : undefined;
}

function orch(value: JsonValue | undefined): Orch {
	const found = ORCHS.find((o) => o === value);
	if (!found) throw new Error(`not an orchestrator: ${JSON.stringify(value)}`);
	return found;
}

function int(value: JsonValue | undefined): number {
	if (typeof value !== "number") throw new Error(`not a number: ${JSON.stringify(value)}`);
	return value;
}

// A held claim statement in the model's state after ClaimStart(o): the last of srv[o]
function startedClaim(expected: Record<string, JsonValue>, o: Orch) {
	const statements = field(expected.srv, o);
	if (!Array.isArray(statements)) return null;
	const last = statements.at(-1);
	const held = field(last, "held");
	return {
		held: Array.isArray(held) ? held.map(String).sort() : [],
		full: field(last, "full") === true,
	};
}

type HeldClaim = { args: GetExecutionsArgs; reply: Deferred<ClaimResult> | null; live: boolean };
type Settle = DatabaseClient["returnExecutions"];
type HeldSettlement = { o: Orch; args: Parameters<Settle>; reply: Deferred<void> | null };

describe("ClaimFencing", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup(): Promise<Harness> {
		const db: TestDatabase = await pool.child();
		const sql = postgres(db.url, { max: 6, onnotice: () => {} });
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		const recoverer = postgres(db.url, { max: 1, onnotice: () => {} });

		// handlers and their outcomes by claim token
		const handlerGates = new Gates<number>();
		const outcomes = new Map<number, string>();
		// claim tokens of the attempts each worker is about to start, in order
		const starting: Record<Orch, number[]> = { p1: [], p2: [] };
		// claim calls that arrived and are not a statement of the model yet
		const arrivals: Record<Orch, HeldClaim[]> = { p1: [], p2: [] };
		// claim statements of the model (srv[o]), oldest first
		const statements: Record<Orch, HeldClaim[]> = { p1: [], p2: [] };
		// settlement calls by claim token: the latest call and whether the worker still waits on it
		const settlements = new Map<number, HeldSettlement>();
		const crashed = new Set<Orch>();
		const ids: Record<Orch, string> = { p1: "", p2: "" };
		const tokens = new Map<string, number>();
		let passthrough = false;

		const tokenOf = (uuid: string) => {
			let t = tokens.get(uuid);
			if (t === undefined) {
				t = tokens.size + 1;
				tokens.set(uuid, t);
			}
			return t;
		};

		const orchestrators = new Map<Orch, Orchestrator>();
		const realClaims = new Map<Orch, DatabaseClient["getExecutions"]>();
		const realSettles = new Map<Orch, Settle>();

		let executionId = "";
		for (const o of ORCHS) {
			const conductor = Conductor.create({ sql, tasks, context: {} });
			const task = conductor.createTask(
				{ name: "job", maxAttempts: 20 },
				{ invocable: true },
				async (_event, ctx) => {
					const t = starting[o].shift();
					if (t === undefined) throw new Error(`${o} started an attempt the test did not claim`);
					await handlerGates.get(t).wait();
					if (outcomes.get(t) === "retry") await ctx.sleep(`retry-${t}`, 0);
				},
			);
			if (o === "p1") {
				await conductor.ensureInstalled();
				const id = await conductor.invoke(definition, {});
				if (!id) throw new Error("invoke returned no id");
				executionId = id;
			}

			const db = conductor.db;
			const claim = db.getExecutions.bind(db);
			realClaims.set(o, claim);
			intercept(db, "getExecutions", {
				around: (args, call) => {
					if (passthrough) return call();
					const reply = new Deferred<ClaimResult>();
					arrivals[o].push({ args: args[0], reply, live: true });
					return reply.promise;
				},
			});
			const settle = db.returnExecutions.bind(db);
			realSettles.set(o, settle);
			intercept(db, "returnExecutions", {
				around: (args, call) => {
					const token = args[0].results[0]?.claim_token;
					if (passthrough || !token) return call();
					const reply = new Deferred<void>();
					settlements.set(tokenOf(token), { o, args, reply });
					return reply.promise;
				},
			});

			const orchestrator = Orchestrator.create({
				conductor,
				tasks: [task],
				defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 10, concurrency: 1 },
				// neither heartbeats nor stale recovery of their own during a test
				heartbeatIntervalMs: 60_000,
				staleAfterMs: 240_000,
				handleSignals: false,
			});
			orchestrators.set(o, orchestrator);
			await orchestrator.start();
			ids[o] = orchestrator.info.id;
		}

		const nameOf = (id: string | null) => {
			if (!id) return "None";
			return ORCHS.find((o) => ids[o] === id) || `unknown ${id}`;
		};

		const readState = async (on: Sql): Promise<ClaimState> => {
			const [row] = await on<
				{ completed: boolean; locked_by: string | null; claim_token: string | null }[]
			>`
				select completed_at is not null as completed, locked_by, claim_token
				from pgconductor._private_executions where id = ${executionId}::uuid
			`;
			if (!row) throw new Error("the execution is gone");
			return {
				status: { e1: row.completed ? "completed" : "pending" },
				lockedBy: { e1: nameOf(row.locked_by) },
				token: { e1: row.claim_token ? tokenOf(row.claim_token) : 0 },
			};
		};
		const observe = () => readState(observer);

		const settlementOf = (token: number) => {
			const held = settlements.get(token);
			if (!held) throw new Error(`no settlement of claim ${token} arrived`);
			return held;
		};

		let removal: { lock: OpenTransaction; done: Promise<unknown> } | null = null;

		const drivers: Record<string, Driver<ClaimState>> = {
			// The worker's next claim call arrives with the held list and free slot the model has.
			// A call that arrived earlier, before a step that changed them, is answered with nothing
			// and never runs: a claim that never reached Postgres is no step of the model.
			ClaimStart: async ({ params: [o], expected }) => {
				const who = orch(o);
				const want = startedClaim(expected, who);
				if (!want) throw new Error("ClaimStart needs the model's state");
				for (;;) {
					await waitForCondition(() => arrivals[who].length > 0, 15_000);
					const call = arrivals[who].shift();
					if (!call) continue;
					const held = call.args.held?.ids.map((id) => (id === executionId ? "e1" : id)) || [];
					if (
						JSON.stringify(held.sort()) === JSON.stringify(want.held) &&
						(call.args.batchSize === 0) === want.full
					) {
						statements[who].push(call);
						return;
					}
					call.reply?.resolve(EMPTY_CLAIM);
				}
			},
			ClaimCommit: async ({ params: [o, i, lost] }) => {
				const who = orch(o);
				const index = int(i) - 1;
				const [call] = statements[who].splice(index, 1);
				if (!call) throw new Error(`no claim statement ${index + 1} of ${who}`);
				const run = realClaims.get(who);
				if (!run) throw new Error("no claim method");
				const result = await run(call.args);
				const claimed = result.executions.map((execution) => tokenOf(execution.claim_token));
				if (!call.live || !call.reply || crashed.has(who)) return;
				if (lost === true) {
					call.reply.reject(connectionError());
					return;
				}
				// the worker starts the attempts of the claims it received
				starting[who].push(...claimed);
				call.reply.resolve(result);
			},
			// The worker's claim fails with a connection error; Postgres runs it later
			ClaimGiveUp: async ({ params: [o] }) => {
				const who = orch(o);
				for (const call of statements[who]) {
					if (call.live) call.reply?.reject(connectionError());
					call.live = false;
					call.reply = null;
				}
			},
			Finish: async ({ params: [t, out] }) => {
				const token = int(t);
				outcomes.set(token, String(out));
				settlements.delete(token);
				handlerGates.get(token).open();
				await waitForCondition(() => settlements.has(token), 15_000);
			},
			Resend: async ({ params: [t] }) => {
				const token = int(t);
				await waitForCondition(() => settlementOf(token).reply !== null, 15_000);
			},
			Apply: async ({ params: [kind, t] }) => {
				if (kind !== "settle") throw new Error("only settlements are replayed");
				const held = settlementOf(int(t));
				const run = realSettles.get(held.o);
				if (!run) throw new Error("no settle method");
				await run(...held.args);
			},
			ReceiveReply: async ({ params: [t] }) => {
				const held = settlementOf(int(t));
				if (crashed.has(held.o) || !held.reply) return;
				held.reply.resolve();
				held.reply = null;
			},
			// The worker settles the result again (settleEach): the call arrives and Resend takes it
			LoseReply: async ({ params: [t] }) => {
				const held = settlementOf(int(t));
				if (crashed.has(held.o) || !held.reply) return;
				held.reply.reject(connectionError());
				held.reply = null;
			},
			Crash: async ({ params: [o] }) => {
				const who = orch(o);
				crashed.add(who);
				for (const call of statements[who]) {
					call.live = false;
					call.reply = null;
				}
			},
			RemoveBegin: async ({ params: [o] }) => {
				const who = orch(o);
				const lock = await OpenTransaction.open(db.url);
				await lock.run(
					(tx) =>
						tx`select 1 from pgconductor._private_orchestrators where id = ${ids[who]}::uuid for no key update`,
				);
				const done =
					recoverer`select pgconductor._private_remove_orchestrators(p_id := ${ids[who]}::uuid)`.then(
						() => undefined,
					);
				removal = { lock, done };
				await waitForBlockedOn(observer, lock.pid);
			},
			// Nothing has committed yet: the state is read before the delete goes on
			DeleteOwner: async () => {
				const current = removal;
				if (!current) throw new Error("DeleteOwner before RemoveBegin");
				const before = await observe();
				await current.lock.commit();
				await current.done;
				return before;
			},
			Release: async () => {
				removal = null;
			},
		};

		const cleanup = async () => {
			passthrough = true;
			handlerGates.openAll();
			await removal?.lock.rollback();
			for (const o of ORCHS) {
				for (const call of [...arrivals[o], ...statements[o]])
					call.reply?.reject(connectionError());
			}
			for (const held of settlements.values()) held.reply?.reject(connectionError());
			try {
				await Promise.all([...orchestrators.values()].map((o) => o.stop()));
			} finally {
				await Promise.all([sql.end(), observer.end(), recoverer.end()]);
			}
		};

		return { drivers, observe, cleanup };
	}

	async function run(
		steps: Step[],
		how: typeof replay | typeof drive = replay,
	): Promise<TraceRecorder<ClaimState>> {
		const h = await setup();
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	// The attempt of claim t completes: its result is sent, runs and its response arrives
	const completes = (t: number) => [
		`Finish(${t}, "completed")`,
		`Apply("settle", ${t}, FALSE)`,
		`ReceiveReply(${t})`,
	];

	describe("conformance", () => {
		// The race of NoGeneration.cfg: p1 gives up on a claim that still runs, claims e1 again and
		// starts it; the first statement commits afterwards and must not release e1
		test("a claim statement that commits after its worker gave up on it keeps the newer claim", async () => {
			const actions = [
				"Init",
				"ClaimStart(p1)",
				"ClaimGiveUp(p1)",
				"ClaimStart(p1)",
				"ClaimCommit(p1, 2, FALSE)",
				"ClaimCommit(p1, 1, FALSE)",
				...completes(1),
			];
			const trace = await run(behaviorOf({ ...MODEL, actions: stepsOf(actions) }), drive);

			expect(trace.observations[5]?.state.lockedBy).toEqual({ e1: "p1" });
			expect(trace.last()?.status).toEqual({ e1: "completed" });
			expectConforms(conform({ ...MODEL, trace, name: "claims-late-claim" }));
			// Without the generation, the late statement releases e1 while its attempt runs
			expectDoesNotConform(conform({ ...OLD_RELEASE, trace }));
		}, 120000);

		// Recovery of p1, still alive, races its claim: the claim commits while the delete waits,
		// the release (a second statement) frees e1, p2 runs it, and p1's late settlement is fenced
		test("a stale orchestrator's claim during recovery is released and its late settlement fenced", async () => {
			const actions = [
				"Init",
				"ClaimStart(p1)",
				"RemoveBegin(p1)",
				"ClaimCommit(p1, 1, FALSE)",
				"DeleteOwner(p1)",
				"Release(p1)",
				"ClaimStart(p2)",
				"ClaimCommit(p2, 1, FALSE)",
				`Finish(1, "completed")`,
				`Apply("settle", 1, FALSE)`,
				...completes(2),
			];
			const trace = await run(behaviorOf({ ...MODEL, actions: stepsOf(actions) }), drive);

			expect(trace.observations[5]?.state.lockedBy).toEqual({ e1: "None" });
			expect(trace.observations[9]?.state).toEqual({
				status: { e1: "pending" },
				lockedBy: { e1: "p2" },
				token: { e1: 2 },
			});
			expect(trace.last()?.status).toEqual({ e1: "completed" });
			expectConforms(conform({ ...MODEL, trace, name: "claims-recovery" }));
			// Releasing from the delete's snapshot would leave e1 locked by the deleted p1
			expectDoesNotConform(conform({ ...SAME_SNAPSHOT, trace }));
		}, 120000);

		// A settlement that commits twice (the original and its retry): the late copy runs after
		// p1 claimed e1 again, and the claim token fences it
		test("a duplicate settlement does not touch the newer claim", async () => {
			const actions = [
				"Init",
				"ClaimStart(p1)",
				"ClaimCommit(p1, 1, FALSE)",
				`Finish(1, "retry")`,
				`Apply("settle", 1, TRUE)`,
				"ReceiveReply(1)",
				"ClaimStart(p1)",
				"ClaimCommit(p1, 1, FALSE)",
				`Apply("settle", 1, FALSE)`,
				"ReceiveReply(1)",
				...completes(2),
			];
			const trace = await run(behaviorOf({ ...MODEL, actions: stepsOf(actions) }), drive);

			expect(trace.observations[8]?.state).toEqual({
				status: { e1: "pending" },
				lockedBy: { e1: "p1" },
				token: { e1: 2 },
			});
			expect(trace.last()?.status).toEqual({ e1: "completed" });
			expectConforms(conform({ ...MODEL, trace, name: "claims-duplicate-settlement" }));
			expectDoesNotConform(conform({ ...MODEL, config: "NoClaimToken.cfg", trace }));
		}, 120000);
	});

	describe("replay", () => {
		// The counterexample of NoGeneration.cfg, taken on the design the code has and continued
		// until e1 completes: the real late claim must keep e1 locked by p1, as the model does
		test("the late-claim counterexample keeps the newer claim on the real code", async () => {
			const cex = counterexample(OLD_RELEASE);
			expect(cex.name).toBe("ClaimHeld");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				"ClaimStart(p1)",
				"ClaimGiveUp(p1)",
				"ClaimStart(p1)",
				"ClaimCommit(p1,2,FALSE)",
				"ClaimCommit(p1,1,FALSE)",
			]);
			const steps = behaviorOf({
				...MODEL,
				actions: [...cex.steps, ...stepsOf(completes(1))],
			});

			const trace = await run(steps);

			expect(trace.observations[5]?.state.lockedBy).toEqual({ e1: "p1" });
			expect(trace.last()?.status).toEqual({ e1: "completed" });
			expectConforms(conform({ ...MODEL, trace, name: "claims-replay-late-claim" }));
			expectDoesNotConform(conform({ ...OLD_RELEASE, trace }));

			// Replayed against the mutation's own states, the real code differs at the late commit
			const mismatch = await run(cex.steps).catch((error: unknown) => error);
			expect(mismatch).toBeInstanceOf(ReplayMismatch);
			expect(mismatch instanceof ReplayMismatch && mismatch.index).toBe(5);
			expect(mismatch instanceof ReplayMismatch && mismatch.differs).toEqual([
				{ variable: "lockedBy", expected: "(e1 :> None)", observed: { e1: "p1" } },
			]);
		}, 120000);

		// Behaviours the drivers cannot force are skipped:
		// - SaveStep and Apply of a step message: a step save that the fence rejects makes the real
		//   attempt hang up as suspended and drop its claim (ctx.step), a step the model leaves out
		// - DeleteOwner not followed at once by Release: _private_remove_orchestrators() runs the
		//   release right after the delete, in the same call, so nothing can commit in between
		function replayable(steps: Step[]): boolean {
			return steps.every((step, i) => {
				if (step.action === "SaveStep") return false;
				if (step.action === "Apply" && stepLabel(step).includes('"step"')) return false;
				if (step.action === "DeleteOwner") return steps[i + 1]?.action === "Release";
				return true;
			});
		}

		test("simulated behaviours replay on the real code", async () => {
			const behaviors = simulate({ ...MODEL, num: 200, depth: 18, seed: 7 })
				.filter(replayable)
				.slice(0, 4);
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			expect(labels).toHaveLength(4);
			// The seed gives late claims, a lost claim response, crashes and recoveries racing claims;
			// another seed must too
			expect(labels.some((l) => l.includes("ClaimGiveUp("))).toBe(true);
			expect(labels.some((l) => /ClaimCommit\(p\d,\d,TRUE\)/.test(l))).toBe(true);
			expect(labels.some((l) => l.includes("Crash("))).toBe(true);
			expect(
				labels.some((l) => / RemoveBegin\(p1\) .*ClaimCommit\(p1,.* DeleteOwner/.test(l)),
			).toBe(true);

			for (const [i, steps] of behaviors.entries()) {
				// replay() throws at the first variable that differs from the model's
				const trace = await run(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `claims-simulated-${i}` }));
			}
		}, 300000);
	});
});
