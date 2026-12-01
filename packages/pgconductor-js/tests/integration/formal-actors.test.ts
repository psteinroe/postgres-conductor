// formal/actors/ActorSignals.tla against the real worker, SignalInbox and settlement. One driver per
// action of the model forces that step on the code (tests/formal/control.ts):
// - time is the database's fake time (db.clock), one tick of the model being one hour
// - claims and running polls pass a valve one call at a time
// - the actor's body waits for the driver of Return, Complete or Fail to tell it how to end the
//   activation; each ctx.onSignal handler waits for Ack, CompleteInHandler or HandlerFails
// - settlement waits until SettleBegin and Settle let it run; a signal sent while settlement runs
//   is stored by a sender holding the row lock settlement waits for
// After each step the test reads the model's observed variables (now, ended, locked, idle, runAt,
// stored, delivered, deliverAt) on a connection of its own, so observations are in commit order.
//
// Some steps of the model cannot be forced on the code; `drivable` says which and why.
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TaskSchemas } from "../../src/schemas";
import { Deferred } from "../../src/lib/deferred";
import { PermanentError } from "../../src/permanent-error";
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
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";
import { toJson } from "../formal/values";

const MODEL = { model: "actors", spec: "ActorSignals.tla" };
const mutation = (name: string) => ({ ...MODEL, config: `${name}.cfg` });

const HOUR = 60 * 60 * 1000;
const T0 = new Date("2030-01-01T06:00:00Z");
// INF of the model (MaxTime + 1): run_at = 'infinity', or later than the last tick
const INF = 4;
// Delay of the model: "b" is sent with { at: T0 + 2 ticks }
const DELAYED_AT = new Date(T0.getTime() + 2 * HOUR);
const NAMES: Record<string, string> = { a: "n1", b: "n2" };

const tasks = TaskSchemas.fromSchema([defineTask({ name: "session", payload: z.object({}) })]);

type ActorState = {
	now: number;
	ended: string;
	locked: boolean;
	idle: boolean;
	runAt: number;
	stored: string[];
	delivered: string[];
	deliverAt: { a: number; b: number };
};

type Decision =
	| { kind: "return"; alarm: number }
	| { kind: "complete" }
	| { kind: "fail"; r: string };
type HandlerOutcome = "return" | "complete" | "retry" | "failed";

type Harness = {
	drivers: Record<string, Driver<ActorState>>;
	observe: () => Promise<ActorState>;
	cleanup: () => Promise<void>;
};

async function readState(sql: Sql, executionId: string, now: number): Promise<ActorState> {
	const [row] = await sql<
		{
			completed: boolean;
			failed: boolean;
			locked: boolean;
			idle: boolean;
			run_at: number;
			stored: string[];
			delivered: string[];
			deliver_at: Record<string, number>;
		}[]
	>`
		select e.completed_at is not null as completed, e.failed_at is not null as failed,
			e.locked_by is not null as locked,
			coalesce(e.waiting_step_key = 'pgconductor.idle', false) as idle,
			case when e.run_at = 'infinity' then ${INF}::int
				else least(${INF}::int,
					floor(extract(epoch from e.run_at - ${T0}::timestamptz) / 3600)::int) end as run_at,
			coalesce((
				select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
				where s.execution_id = e.id
			), '{}') as stored,
			coalesce((
				select array_agg(s.id order by s.id) from pgconductor._private_execution_signals s
				where s.execution_id = e.id and s.delivered_at is not null
			), '{}') as delivered,
			coalesce((
				select jsonb_object_agg(s.id, case when s.deliver_at is null then 0
					else floor(extract(epoch from s.deliver_at - ${T0}::timestamptz) / 3600)::int end)
				from pgconductor._private_execution_signals s
				where s.execution_id = e.id
			), '{}') as deliver_at
		from pgconductor._private_executions e
		where e.id = ${executionId}::uuid
	`;
	if (!row) throw new Error(`execution ${executionId} not found`);
	return {
		now,
		ended: row.completed ? "completed" : row.failed ? "failed" : "open",
		locked: row.locked,
		idle: row.idle,
		runAt: row.run_at,
		stored: row.stored,
		delivered: row.delivered,
		deliverAt: { a: row.deliver_at.a || 0, b: row.deliver_at.b || 0 },
	};
}

/**
 * Whether the code can be forced through the steps. Left out:
 * - a crash once the claim statement ran (the worker would have to die holding the row), and
 *   stale recovery (Release), which only follows such a crash
 * - any step between a claim's snapshot and its row lock: `for update skip locked` skips a row a
 *   sender holds instead of waiting for it, so the test cannot hold the claim in between
 * - anything but senders between settlement's snapshot and its row lock: fake time is a setting
 *   of the session the blocked statement runs on, so a Tick cannot move it meanwhile
 * - an activation that completes or throws while a signal it received waits for its handler:
 *   SignalInbox starts the handler as soon as the signal is queued and the previous handler
 *   returned, and the worker waits for a running handler before it reports the result, so the
 *   code delivers that signal where the model may leave it for the next attempt
 */
function drivable(steps: Step[]): boolean {
	for (const [i, step] of steps.entries()) {
		const previous = steps[i - 1];
		if (previous && (step.action === "Complete" || step.action === "Fail")) {
			const { handler, handled, inbox } = previous.state;
			const queued = inbox?.kind === "seq" ? inbox.elements.length : 0;
			const done = handled?.kind === "int" ? handled.value : 0;
			if (handler && toJson(handler) === "none" && done < queued) return false;
		}
		if (step.action === "Release") return false;
		if (step.action === "Crash" && previous?.action !== "ClaimBegin") return false;
		if (
			previous?.action === "ClaimBegin" &&
			step.action !== "ClaimLock" &&
			step.action !== "Crash"
		) {
			return false;
		}
		if (step.action === "SettleBegin") {
			const end = steps.findIndex((s, j) => j > i && s.action === "Settle");
			const between = steps.slice(i + 1, end < 0 ? undefined : end);
			if (between.some((s) => s.action !== "Send")) return false;
		}
	}
	return true;
}

/**
 * The same actions with every step a counterexample takes between a claim's snapshot and its
 * row lock moved after the lock: the code takes both in one go (see `drivable`)
 */
function claimAtOnce(steps: Step[]): Step[] {
	const out: Step[] = [];
	let held: Step[] | null = null;
	for (const step of steps) {
		if (held && step.action !== "ClaimLock" && step.action !== "Crash") {
			held.push(step);
			continue;
		}
		out.push(step);
		if (step.action === "ClaimBegin") {
			held = [];
		} else if (held) {
			out.push(...held);
			held = null;
		}
	}
	return out.map((s) => ({ ...s, state: {} }));
}

describe("ActorSignals", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	// Invokes the actor at T0 and starts an orchestrator whose claims wait for the ClaimLock driver
	async function setup(): Promise<Harness> {
		const db = await pool.child();
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		await db.clock.set(T0);
		const conductor = Conductor.create({ sql: db.sql, tasks, context: {}, clock: db.clock });

		let attempts = 0;
		const started = new Gates<number>();
		const decisions = new Map<number, Deferred<Decision>>();
		const decision = (n: number) => {
			const existing = decisions.get(n);
			if (existing) return existing;
			const created = new Deferred<Decision>();
			decisions.set(n, created);
			return created;
		};
		// handlers by `${attempt}:${id}`: started, and told how to end
		const handlerStarted = new Set<string>();
		const outcomes = new Map<string, Deferred<HandlerOutcome>>();
		const outcome = (key: string) => {
			const existing = outcomes.get(key);
			if (existing) return existing;
			const created = new Deferred<HandlerOutcome>();
			outcomes.set(key, created);
			return created;
		};
		let running: string | null = null;

		const task = conductor.createTask(
			{ name: "session", actor: true },
			{ invocable: true },
			async (_event, ctx) => {
				const n = ++attempts;
				for (const name of ["n1", "n2"]) {
					ctx.onSignal(name, async (_payload, { id }) => {
						const key = `${n}:${id}`;
						handlerStarted.add(key);
						running = id;
						const how = await outcome(key).promise;
						running = null;
						if (how === "complete") await ctx.complete();
						if (how === "retry") throw new Error(`handler of ${id} failed`);
						if (how === "failed") throw new PermanentError(`handler of ${id} failed`);
					});
				}
				started.get(n).open();
				const how = await decision(n).promise;
				if (how.kind === "complete") await ctx.complete();
				if (how.kind === "fail") {
					throw how.r === "retry" ? new Error("activation failed") : new PermanentError("failed");
				}
				if (how.kind === "return") {
					if (how.alarm !== INF) {
						ctx.setAlarm(new Date(db.clock.now().getTime() + how.alarm * HOUR));
					}
					await ctx.untilIdle(async () => {});
				}
			},
		);

		await conductor.ensureInstalled();
		const executionId = await conductor.invoke({ name: "session" }, {});
		if (!executionId) throw new Error("invoke returned no id");

		// Claims and running polls (one statement) pass one at a time
		const polls = new Valve();
		intercept(conductor.db, "getExecutions", { around: (_args, call) => polls.run(call) });

		// Settlement n is requested once the worker reports its result, and runs once allowed
		const requested = new Gates<number>();
		const allowed = new Gates<number>();
		const settling = new Map<number, Promise<void>>();
		intercept(conductor.db, "returnExecutions", {
			filter: ([args]) => args.results.some((r) => r.execution_id === executionId),
			around: async (_args, call, n) => {
				requested.get(n).open();
				await allowed.get(n).wait();
				const settled = call();
				settling.set(n, settled);
				return settled;
			},
		});

		const orchestrator = Orchestrator.create({
			conductor,
			tasks: [task],
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});
		await orchestrator.start();

		let now = 0;
		let claims = 0;
		let settles = 0;
		// A sender holding the row lock while settlement waits for it, and the fake time it uses
		let lock: { tx: OpenTransaction; offset: string } | null = null;
		const observe = () => readState(observer, executionId, now);
		// The worker reported the attempt's result, unless a handler still runs: then it reports
		// it once the handler returned (Ack)
		const reported = async () => {
			if (running === null) await requested.get(settles + 1).wait();
		};
		const runningKey = () => `${claims}:${running || ""}`;

		const drivers: Record<string, Driver<ActorState>> = {
			Tick: async () => {
				await db.clock.advance(HOUR);
				now++;
			},
			// signal_execution(); during settlement in the transaction holding the row lock, observed
			// there, since settlement commits as soon as that transaction does
			Send: async ({ params: [id] }) => {
				if (typeof id !== "string") throw new Error("Send takes a signal id");
				const name = NAMES[id] || "n1";
				const at = id === "b" ? DELAYED_AT : null;
				if (lock) {
					const { offset } = lock;
					return lock.tx.run(async (tx) => {
						await tx`select set_config('pgconductor.fake_offset', ${offset}, true)`;
						await tx`
							select pgconductor.signal_execution(
								${executionId}::uuid, ${name}, ${id}, ${tx.json(id)}::jsonb, ${at}::timestamptz
							)
						`;
						return readState(tx, executionId, now);
					});
				}
				const stored = await conductor.signal(
					executionId,
					{ name, id, payload: id },
					at ? { at } : {},
				);
				if (!stored) throw new Error(`signal ${id} was not stored`);
			},
			// The claim takes its snapshot and locks the row in one go (see drivable)
			ClaimBegin: async () => {},
			// A worker that died before it sent its claim
			Crash: async () => {},
			// Let claims through until attempt n started. A retry's backoff (15s) is shorter than a
			// tick: fake time moves past it within the tick.
			ClaimLock: async () => {
				const n = ++claims;
				const [row] = await observer<{ run_at: Date }[]>`
					select run_at from pgconductor._private_executions where id = ${executionId}::uuid
				`;
				const wait = (row?.run_at.getTime() || 0) - db.clock.now().getTime();
				if (wait > 0 && wait < 60_000) await db.clock.advance(wait + 1000);
				polls.open();
				await started.get(n).wait();
				polls.close();
				await polls.whenIdle();
			},
			// Two running polls: the first may have been sent before the step, the second is sent
			// after the first returned
			Poll: async () => {
				const passed = polls.passed;
				polls.allow(2);
				await polls.whenPassed(passed + 2);
			},
			// SignalInbox starts handlers by itself, in the order it received the signals
			StartHandler: async ({ params: [id] }) => {
				await waitForCondition(() => handlerStarted.has(`${claims}:${String(id)}`));
			},
			Skip: async () => {},
			Ack: async () => {
				const id = running;
				if (!id) throw new Error("no handler runs");
				outcome(`${claims}:${id}`).resolve("return");
				await waitForCondition(async () => (await observe()).delivered.includes(id));
				// a handler that ran on after the activation ended: the worker now reports the result
				if (decision(claims).isSettled) await requested.get(settles + 1).wait();
			},
			Return: async ({ params: [alarm] }) => {
				decision(claims).resolve({ kind: "return", alarm: Number(alarm) });
				await reported();
			},
			Complete: async () => {
				decision(claims).resolve({ kind: "complete" });
				await reported();
			},
			Fail: async ({ params: [r] }) => {
				decision(claims).resolve({ kind: "fail", r: String(r) });
				await reported();
			},
			CompleteInHandler: async () => {
				outcome(runningKey()).resolve("complete");
				await requested.get(settles + 1).wait();
			},
			HandlerFails: async ({ params: [r] }) => {
				outcome(runningKey()).resolve(r === "retry" ? "retry" : "failed");
				await requested.get(settles + 1).wait();
			},
			// Settlement starts. When senders follow, it runs now, takes its snapshot and waits for
			// the row lock they hold.
			SettleBegin: async ({ index, steps }) => {
				const n = ++settles;
				await requested.get(n).wait();
				const end = steps.findIndex((s, j) => j > index && s.action === "Settle");
				const between = steps.slice(index + 1, end < 0 ? undefined : end);
				if (!between.some((s) => s.action === "Send")) return;
				const [row] = await db.sql<{ offset: string }[]>`
					select current_setting('pgconductor.fake_offset', true) as offset
				`;
				const tx = await holdRowLock(db.url, "pgconductor._private_executions", {
					id: executionId,
				});
				lock = { tx, offset: row?.offset || "" };
				allowed.get(n).open();
				await waitForBlockedOn(observer, tx.pid);
			},
			Settle: async () => {
				const holder = lock;
				lock = null;
				if (holder) await holder.tx.commit();
				allowed.get(settles).open();
				await waitForCondition(() => settling.has(settles));
				await settling.get(settles);
			},
		};

		const cleanup = async () => {
			await lock?.tx.rollback();
			polls.open();
			for (const d of outcomes.values()) d.resolve("return");
			for (let n = 1; n <= attempts + 2; n++) decision(n).resolve({ kind: "return", alarm: INF });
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
	): Promise<TraceRecorder<ActorState>> {
		const h = await setup();
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	describe("conformance", () => {
		// The race of IdleSkipsRequeue.cfg: the activation returned, settlement took its snapshot, a
		// sender stores a signal under the row lock settlement waits for. The idle settlement must
		// re-queue, and the next activation delivers the signal.
		test("a signal stored while idle settlement waits for the row lock starts the next activation", async () => {
			const actions = [
				"Init",
				"ClaimBegin",
				"ClaimLock",
				`Return(${INF})`,
				"SettleBegin",
				"Send(a)",
				"Settle",
				"ClaimBegin",
				"ClaimLock",
				"StartHandler(a)",
				"Ack",
				`Return(${INF})`,
				"SettleBegin",
				"Settle",
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.observations[6]?.state).toMatchObject({ idle: false, locked: false, runAt: 0 });
			expect(trace.last()).toMatchObject({ idle: true, runAt: INF, delivered: ["a"] });
			expectConforms(conform({ ...MODEL, trace, name: "actors-idle-settle-race" }));
			expectDoesNotConform(conform({ ...mutation("IdleSkipsRequeue"), trace }));
		}, 120000);

		// DelayedBySeq.cfg: "b" is sent first with { at } (seq 1), "a" (seq 2) wakes the idle actor.
		// The claim reads only "a", so after_seq is 2; once "b" is due, the running poll must still
		// read it.
		test("a due delayed signal with a lower seq reaches the running activation", async () => {
			const actions = [
				"Init",
				"Tick",
				"ClaimBegin",
				"ClaimLock",
				`Return(${INF})`,
				"SettleBegin",
				"Settle",
				"Send(b)",
				"Send(a)",
				"ClaimBegin",
				"ClaimLock",
				"StartHandler(a)",
				"Ack",
				"Tick",
				"Poll",
				"StartHandler(b)",
				"Ack",
				`Return(${INF})`,
				"SettleBegin",
				"Settle",
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.observations[6]?.state).toMatchObject({ idle: true, runAt: INF });
			// the delayed signal moves the idle actor's run_at to its time; the immediate one wakes it
			expect(trace.observations[7]?.state).toMatchObject({ idle: true, runAt: 2 });
			expect(trace.observations[8]?.state).toMatchObject({ idle: false, runAt: 1 });
			expect(trace.last()).toMatchObject({ idle: true, delivered: ["a", "b"] });
			expectConforms(conform({ ...MODEL, trace, name: "actors-delayed-lower-seq" }));
			expectDoesNotConform(conform({ ...mutation("DelayedBySeq"), trace }));
		}, 120000);

		// FinalRequeued.cfg: ctx.complete() while a handler runs (it finishes and is acknowledged),
		// then a sender stores a delayed signal under the row lock settlement waits for. The
		// completion is final: nothing re-queues it.
		test("ctx.complete() is final although a signal arrives while it settles", async () => {
			const actions = [
				"Init",
				"ClaimBegin",
				"ClaimLock",
				"Send(a)",
				"Poll",
				"StartHandler(a)",
				"Complete",
				"Ack",
				"SettleBegin",
				"Send(b)",
				"Settle",
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.observations[9]?.state).toMatchObject({
				stored: ["a", "b"],
				deliverAt: { a: 0, b: 2 },
			});
			expect(trace.last()).toMatchObject({ ended: "completed", delivered: ["a"], locked: false });
			expectConforms(conform({ ...MODEL, trace, name: "actors-complete-final" }));
			expectDoesNotConform(conform({ ...mutation("FinalRequeued"), trace }));
		}, 120000);
	});

	describe("replay", () => {
		// Each mutation's counterexample, with its claims taken in one go (claimAtOnce), taken on
		// the design the code has and continued until the signal is delivered: the real code must
		// end where the model of its design does. Replayed against the mutation's own states, the
		// real code differs at the mutation's last step.
		const cases: { name: string; property: string; then: string[]; differs: boolean }[] = [
			{
				name: "IdleSkipsRequeue",
				property: "NoLostSignal",
				then: ["ClaimBegin", "ClaimLock", "StartHandler(a)", "Ack"],
				differs: true,
			},
			{
				name: "NoIdleWake",
				property: "NoLostSignal",
				then: ["ClaimBegin", "ClaimLock", "StartHandler(a)", "Ack"],
				differs: true,
			},
			// the mutation's poll reads nothing, which no observed variable shows: the trace differs
			// from the mutation only once the design's poll lets "b" be delivered
			{
				name: "DelayedBySeq",
				property: "NoLostSignal",
				then: ["Poll", "StartHandler(b)", "Ack"],
				differs: false,
			},
			{ name: "FinalRequeued", property: "CompleteIsFinal", then: [], differs: true },
		];

		for (const c of cases) {
			test(`the ${c.name} counterexample ends as the design does on the real code`, async () => {
				const cex = counterexample(mutation(c.name));
				// a liveness violation (exit 13) is named "liveness", an invariant (exit 12) by its name
				expect([cex.status, cex.name]).toEqual(
					c.property === "NoLostSignal" ? [13, "liveness"] : [12, c.property],
				);
				const actions = claimAtOnce(cex.steps);
				const steps = behaviorOf({ ...MODEL, actions: [...actions, ...stepsOf(c.then)] });

				const trace = await run(steps);

				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `actors-replay-${c.name}` }));
				expectDoesNotConform(conform({ ...mutation(c.name), trace }));
				const last = trace.last();
				if (c.property === "NoLostSignal") {
					expect(last?.delivered).toEqual(last?.stored);
				} else {
					expect(last?.ended).toBe("completed");
				}

				if (!c.differs) return;
				// these counterexamples take no step inside a claim, so their own states apply
				expect(actions.map(stepLabel)).toEqual(cex.steps.map(stepLabel));
				const mismatch = await run(cex.steps).catch((error: unknown) => error);
				expect(mismatch).toBeInstanceOf(ReplayMismatch);
				expect(mismatch instanceof ReplayMismatch && mismatch.index).toBe(cex.steps.length - 1);
			}, 180000);
		}

		// Seeded random behaviours of the design that the code can be forced through (drivable).
		// Most random behaviours end early in a failure or ctx.complete(); the ones replayed also
		// let an activation return and deliver a signal.
		const simulated = simulate({ ...MODEL, num: 3000, depth: 30, seed: 7 })
			.filter(drivable)
			.filter((steps) => {
				const actions = steps.map((s) => s.action);
				return actions.includes("Return") && actions.includes("Ack");
			})
			.slice(0, 6);

		test("the seed gives six drivable behaviours", () => {
			expect(simulated).toHaveLength(6);
		});

		for (const [i, steps] of simulated.entries()) {
			test(`simulated behaviour ${i} replays on the real code: ${steps.map(stepLabel).join(" ")}`, async () => {
				// replay() throws at the first variable that differs from the model's
				const trace = await run(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `actors-replay-simulated-${i}` }));
			}, 120000);
		}
	});
});
