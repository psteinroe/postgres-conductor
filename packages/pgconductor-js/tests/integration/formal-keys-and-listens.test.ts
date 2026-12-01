// formal/keys-and-listens against the real code: ExecutionKeys.tla (signal_with_start(),
// signal_execution_by_key(), settlement and cancel_execution() on one key), ExclusiveListens.tla
// (_private_set_listens() -> _private_put_listens() racing for exclusive names) and
// ListenDelivery.tla (the two statements of an event dispatch, buildDispatchCustomEvents and
// buildDeliverListens).
//
// Each model gets a harness with one driver per action. Senders and listen calls run in
// transactions of their own (tests/formal/control.ts, OpenTransaction), so the test decides when
// they commit; the observed variables are read on a connection of the test's own after each step
// committed. Conformance tests force hand-picked races and check the recording with everystate
// conform; replay tests take step orders from the models (mutations' counterexamples and
// -simulate behaviours) and compare the real state with the model's after every step.
import postgres, { type Sql } from "postgres";
import { z } from "zod";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import type { EventSubscriptionSpec } from "../../src/database-client";
import { compileEventFilter } from "../../src/event-trigger-validation";
import { QueryBuilder, type DispatchedEvent, type ListenSpec } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";
import { OpenTransaction, waitForBlockedOn } from "../formal/control";
import {
	behaviorOf,
	counterexample,
	drive,
	replay,
	simulate,
	stepLabel,
	stepsOf,
	type Driver,
	type ModelOptions,
	type ReplayStep,
	type Step,
} from "../formal/replay";
import { conform, expectConforms, expectDoesNotConform, TraceRecorder } from "../formal/trace";
import { toJson, type JsonValue } from "../formal/values";

const INTERNAL_QUEUE = "pgconductor.internal";
const DISPATCH_TASK = "pgconductor.event-dispatch";

type Harness<S extends Record<string, JsonValue>> = {
	drivers: Record<string, Driver<S>>;
	observe: () => Promise<S>;
	cleanup: () => Promise<void>;
};

function param(step: ReplayStep, i = 0): string {
	const value = step.params[i];
	if (typeof value !== "string") throw new Error(`${step.action} takes a name as parameter ${i}`);
	return value;
}

function field(state: Record<string, JsonValue>, variable: string, key: string): JsonValue {
	const value = state[variable];
	if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
	return value[key] === undefined ? null : value[key];
}

/** Whether the model can take these steps from its initial state */
function canTake(model: ModelOptions, actions: Pick<Step, "action" | "params">[]): boolean {
	try {
		behaviorOf({ ...model, actions });
		return true;
	} catch {
		return false;
	}
}

/**
 * Takes a mutation's steps, then `tail`, on the design the code has: a step the design cannot take
 * yet waits until it can (e.g. a call waiting for a lock the mutation does not take). Returns the
 * design's behaviour and the steps it never could take.
 */
function onDesign(
	model: ModelOptions,
	steps: Step[],
	tail: string[],
): { steps: Step[]; dropped: string[] } {
	const [init, ...rest] = steps;
	if (!init) throw new Error("no steps");
	const order: Step[] = [init];
	const waiting: Step[] = [];
	for (const step of [...rest, ...stepsOf(tail)]) {
		waiting.push(step);
		for (let i = 0; i < waiting.length; ) {
			const candidate = waiting[i];
			if (candidate && canTake(model, [...order, candidate])) {
				order.push(candidate);
				waiting.splice(i, 1);
				i = 0;
			} else i++;
		}
	}
	return { steps: behaviorOf({ ...model, actions: order }), dropped: waiting.map(stepLabel) };
}

async function blockedBy(sql: Sql, pid: number, blocker: number): Promise<boolean> {
	const [row] = await sql<{ blocked: boolean }[]>`
		select ${blocker}::integer = any(pg_blocking_pids(${pid}::integer)) as blocked
	`;
	return row?.blocked === true;
}

describe("formal keys-and-listens", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function database(): Promise<TestDatabase> {
		const db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
		return db;
	}

	async function run<S extends Record<string, JsonValue>>(
		harness: () => Promise<Harness<S>>,
		steps: Step[],
		how: typeof replay | typeof drive = replay,
	): Promise<TraceRecorder<S>> {
		const h = await harness();
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	// ---------------------------------------------------------------------------------------------
	// ExecutionKeys
	// ---------------------------------------------------------------------------------------------
	describe("ExecutionKeys", () => {
		const MODEL = { model: "keys-and-listens", spec: "ExecutionKeys.tla" };
		const NO_KEY_LOCK = { ...MODEL, config: "NoKeyLock.cfg" };
		const SENDERS = ["p1", "p2", "p3"];
		const EXECS = ["e1", "e2", "e3"];

		type KeysState = {
			status: Record<string, string>;
			signals: Record<string, string[]>;
			result: Record<string, string>;
			keyLock: string;
		};

		type Outcome = { outcome: "started" | "signalled" | "true" | "false" | "error"; id?: string };

		type Sender = { tx: OpenTransaction; op: string };

		type KeysHarness = Harness<KeysState> & {
			/** runs the sender's call in its transaction, without committing */
			call: (p: string) => Promise<Outcome>;
			open: (p: string, op: string) => Promise<OpenTransaction>;
			commit: (p: string, outcome: Outcome) => Promise<void>;
			bind: (e: string, p: string, id: string) => void;
			/** waits until the sender's call waits for the key lock */
			waitingForKey: (p: string) => Promise<void>;
		};

		async function keysHarness(): Promise<KeysHarness> {
			const db = await database();
			await db.client.registerWorker({
				queueName: "default",
				taskSpecs: [{ key: "session", queue: "default", maxAttempts: 3 }],
				cronSchedules: [],
				eventSubscriptions: [],
			});
			const observer = postgres(db.url, { max: 1, onnotice: () => {} });
			const orchestratorId = await db.registerOrchestrator();
			const senders = new Map<string, Sender>();
			const ids = new Map<string, string>();
			const inserting = new Map<string, string>();
			const result: Record<string, string> = Object.fromEntries(SENDERS.map((p) => [p, "none"]));

			const sender = (p: string): Sender => {
				const s = senders.get(p);
				if (!s) throw new Error(`sender ${p} has no call`);
				return s;
			};

			const open = async (p: string, op: string) => {
				const tx = await OpenTransaction.open(db.url);
				senders.set(p, { tx, op });
				return tx;
			};

			// signal_with_start() or signal_execution_by_key() in the sender's transaction
			const call = async (p: string): Promise<Outcome> => {
				const s = sender(p);
				try {
					if (s.op === "sws") {
						const [row] = await s.tx.run(
							(sql) => sql<{ id: string; started: boolean }[]>`
								select id, started from pgconductor.signal_with_start(
									p_task_key := 'session', p_queue := 'default', p_key := 'k',
									p_name := 'ping', p_id := ${p}
								)
							`,
						);
						if (!row) throw new Error("signal_with_start returned no row");
						return { outcome: row.started ? "started" : "signalled", id: row.id };
					}
					const [row] = await s.tx.run(
						(sql) => sql<{ stored: boolean }[]>`
							select pgconductor.signal_execution_by_key(
								'session', 'default', 'k', 'ping', ${p}
							) as stored
						`,
					);
					return { outcome: row?.stored ? "true" : "false" };
				} catch {
					// the transaction rolled back
					return { outcome: "error" };
				}
			};

			const commit = async (p: string, outcome: Outcome) => {
				if (outcome.outcome !== "error") await sender(p).tx.commit();
				for (const [e, by] of inserting) if (by === p) inserting.delete(e);
				result[p] = outcome.outcome;
			};

			const bind = (e: string, p: string, id: string) => {
				ids.set(e, id);
				inserting.set(e, p);
			};

			const observe = async (): Promise<KeysState> => {
				const rows = await observer<
					{ id: string; ended: boolean; cancelled: boolean; signals: string[] }[]
				>`
					select e.id, e.completed_at is not null or e.failed_at is not null as ended,
						e.cancelled,
						coalesce((
							select array_agg(s.id order by s.id)
							from pgconductor._private_execution_signals s where s.execution_id = e.id
						), '{}') as signals
					from pgconductor._private_executions e
					where e.task_key = 'session'
				`;
				const locks = await observer<{ pid: number }[]>`
					select pid from pg_locks
					where locktype = 'advisory' and granted
						and database = (select oid from pg_database where datname = current_database())
				`;
				const status: Record<string, string> = {};
				const signals: Record<string, string[]> = {};
				for (const e of EXECS) {
					const id = ids.get(e);
					const row = rows.find((r) => r.id === id);
					status[e] = !row
						? inserting.has(e)
							? "inserting"
							: "none"
						: row.cancelled
							? "cancelled"
							: row.ended
								? "ended"
								: "open";
					signals[e] = row ? row.signals : [];
				}
				const holder = locks[0]
					? [...senders].find(([, s]) => s.tx.pid === locks[0]?.pid)?.[0] || "unknown"
					: "none";
				return { status, signals, result: { ...result }, keyLock: holder };
			};

			const act = async (step: ReplayStep) => {
				const p = param(step);
				const outcome = await call(p);
				if (step.action === "Insert" && outcome.outcome === "started" && outcome.id) {
					// the model picks the id of the new execution; bind the real one to it
					const e = EXECS.find((x) => field(step.expected, "status", x) === "inserting");
					const name = e && !ids.has(e) ? e : EXECS.find((x) => !ids.has(x));
					if (!name) throw new Error("no execution id left");
					bind(name, p, outcome.id);
					return;
				}
				if (outcome.outcome === "started" && outcome.id) {
					const name = EXECS.find((x) => !ids.has(x));
					if (name) ids.set(name, outcome.id);
				}
				await commit(p, outcome);
			};

			const drivers: Record<string, Driver<KeysState>> = {
				Call: async (step) => {
					await open(param(step, 0), param(step, 1));
				},
				// _private_lock_key() in the sender's transaction; the call takes it again (an advisory
				// lock is re-entrant) when it runs at the sender's next step that writes
				LockKey: async (step) => {
					await sender(param(step)).tx.run(
						(sql) => sql`select pgconductor._private_lock_key('session', 'default', 'k')`,
					);
				},
				// The select and its row lock run inside the call at the step that writes (SignalHolder,
				// ReturnFalse, Insert). The key lock is held since LockKey, so no execution of the key
				// can start in between, and the row re-check makes the outcome the same whether a
				// settlement or cancellation came before the snapshot or after it
				Select: async () => {},
				LockRow: async () => {},
				SignalHolder: act,
				ReturnFalse: act,
				Insert: act,
				CommitInsert: async (step) => {
					await commit(param(step), { outcome: "started" });
				},
				// claim and complete through buildGetExecutions and buildReturnExecutions
				Settle: async (step) => {
					const id = ids.get(param(step));
					const { executions } = await db.client.getExecutions({
						orchestratorId,
						queueName: "default",
						batchSize: 1,
						taskKeys: ["session"],
					});
					const claimed = executions.find((e) => e.id === id);
					if (!claimed) throw new Error(`could not claim ${param(step)}`);
					await db.client.returnExecutions({
						orchestratorId,
						queueName: "default",
						results: [
							{
								execution_id: claimed.id,
								claim_token: claimed.claim_token,
								task_key: "session",
								status: "completed",
							},
						],
					});
				},
				Cancel: async (step) => {
					await observer`select pgconductor.cancel_execution(${ids.get(param(step)) || ""}::uuid)`;
				},
			};

			const waitingForKey = async (p: string) => {
				const { pid } = sender(p).tx;
				await waitForCondition(async () => {
					const [row] = await observer<{ waiting: boolean }[]>`
						select exists (
							select 1 from pg_locks
							where pid = ${pid}::integer and locktype = 'advisory' and not granted
						) as waiting
					`;
					return row?.waiting === true;
				});
			};

			const cleanup = async () => {
				for (const s of senders.values()) await s.tx.rollback().catch(() => {});
				await observer.end();
			};

			return { drivers, observe, cleanup, call, open, commit, bind, waitingForKey };
		}

		// The race the key lock decides: p1 starts the execution, p2's signal_with_start() waits for
		// the key lock, then finds and signals the execution p1 committed
		test("conformance: concurrent signal_with_start() waits for the key lock and signals", async () => {
			const h = await keysHarness();
			const trace = new TraceRecorder<Partial<KeysState>>();
			try {
				trace.push(await h.observe());
				await h.open("p1", "sws");
				trace.push(await h.observe(), "Call", ["p1", "sws"]);
				const first = await h.call("p1");
				expect(first.outcome).toBe("started");
				h.bind("e1", "p1", first.id || "");
				trace.push(await h.observe(), "Insert", ["p1"]);

				await h.open("p2", "sws");
				const second = h.call("p2");
				// p2's call waits for the key lock p1 holds
				await h.waitingForKey("p2");
				trace.push(await h.observe(), "Call", ["p2", "sws"]);

				await h.commit("p1", { outcome: "started" });
				// p2 takes the key lock as soon as p1 committed, so keyLock is left out here
				const { keyLock: _, ...committed } = await h.observe();
				trace.observations.push({ action: "CommitInsert", params: ["p1"], state: committed });

				const outcome = await second;
				expect(outcome.outcome).toBe("signalled");
				await h.commit("p2", outcome);
				trace.push(await h.observe(), "SignalHolder", ["p2"]);
			} finally {
				await h.cleanup();
			}

			expect(trace.last()).toMatchObject({
				status: { e1: "open", e2: "none", e3: "none" },
				signals: { e1: ["p1", "p2"] },
				result: { p1: "started", p2: "signalled" },
				keyLock: "none",
			});
			// hidden 3: the key lock, the select and its row lock run inside one call and cannot be
			// observed apart; LockKey, Select and LockRow of a sender are taken unlogged
			expectConforms(conform({ ...MODEL, trace, hidden: 3, name: "keys-concurrent-start" }));
			// the mutation never holds a key lock
			expectDoesNotConform(conform({ ...NO_KEY_LOCK, trace, hidden: 3 }));
		}, 60000);

		// A by-key signal racing an insert after settlement freed the key: it waits for the key
		// lock of the signal_with_start() that is starting the next execution and reaches it
		test("conformance: a by-key signal racing an insert reaches the new execution", async () => {
			const h = await keysHarness();
			const trace = new TraceRecorder<Partial<KeysState>>();
			try {
				trace.push(await h.observe());
				await h.drivers.Call?.(fakeStep("Call", ["p1", "sws"]));
				trace.push(await h.observe(), "Call", ["p1", "sws"]);
				const first = await h.call("p1");
				h.bind("e1", "p1", first.id || "");
				trace.push(await h.observe(), "Insert", ["p1"]);
				await h.commit("p1", first);
				trace.push(await h.observe(), "CommitInsert", ["p1"]);
				await h.drivers.Settle?.(fakeStep("Settle", ["e1"]));
				trace.push(await h.observe(), "Settle", ["e1"]);

				await h.open("p2", "sws");
				trace.push(await h.observe(), "Call", ["p2", "sws"]);
				const second = await h.call("p2");
				expect(second.outcome).toBe("started");
				h.bind("e2", "p2", second.id || "");
				trace.push(await h.observe(), "Insert", ["p2"]);

				await h.open("p3", "byKey");
				const byKey = h.call("p3");
				// signal_execution_by_key() waits for the key lock of the call inserting e2
				await h.waitingForKey("p3");
				trace.push(await h.observe(), "Call", ["p3", "byKey"]);

				await h.commit("p2", second);
				const { keyLock: _, ...committed } = await h.observe();
				trace.observations.push({ action: "CommitInsert", params: ["p2"], state: committed });
				const outcome = await byKey;
				expect(outcome.outcome).toBe("true");
				await h.commit("p3", outcome);
				trace.push(await h.observe(), "SignalHolder", ["p3"]);
				await h.drivers.Cancel?.(fakeStep("Cancel", ["e2"]));
				trace.push(await h.observe(), "Cancel", ["e2"]);
			} finally {
				await h.cleanup();
			}

			expect(trace.last()).toMatchObject({
				status: { e1: "ended", e2: "cancelled" },
				signals: { e1: ["p1"], e2: ["p2", "p3"] },
				result: { p1: "started", p2: "started", p3: "true" },
			});
			expectConforms(conform({ ...MODEL, trace, hidden: 3, name: "keys-by-key-race" }));
			expectDoesNotConform(conform({ ...NO_KEY_LOCK, trace, hidden: 3 }));
		}, 60000);

		// NoKeyLock.cfg's counterexample: two signal_with_start() calls select before either
		// commits and the second fails on the unique index. On the design p2 cannot take the key
		// lock until p1 committed; taken in that order, the real p2 signals the execution p1 started
		test("replay: the no-key-lock counterexample signals instead of failing", async () => {
			const cex = counterexample(NO_KEY_LOCK);
			expect(cex.name).toBe("NoStartError");
			expect(canTake(MODEL, cex.steps)).toBe(false);
			const { steps, dropped } = onDesign(MODEL, cex.steps, ["SignalHolder(p2)"]);
			// p2 finds the execution: it signals instead of inserting
			expect(dropped).toEqual(["Insert(p2)"]);

			const trace = await run(keysHarness, steps);
			expect(trace.last()).toMatchObject({
				result: { p1: "started", p2: "signalled" },
				signals: { e1: ["p1", "p2"] },
			});
			expectConforms(conform({ ...MODEL, trace, name: "keys-replay-no-key-lock" }));
		}, 60000);

		test("replay: simulated behaviours", async () => {
			const behaviors = simulate({
				...MODEL,
				config: "ExecutionKeys.cfg",
				num: 6,
				depth: 40,
				seed: 7,
			});
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			// the seed covers settlement and cancellation of a holder and by-key signals
			expect(labels.some((l) => /Settle\(e\d\)|Cancel\(e\d\)/.test(l))).toBe(true);
			expect(labels.some((l) => /"byKey"/.test(l))).toBe(true);
			for (const [i, steps] of behaviors.entries()) {
				const trace = await run(keysHarness, steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `keys-simulated-${i}` }));
			}
		}, 300000);
	});

	// ---------------------------------------------------------------------------------------------
	// ExclusiveListens
	// ---------------------------------------------------------------------------------------------
	describe("ExclusiveListens", () => {
		const MODEL = { model: "keys-and-listens", spec: "ExclusiveListens.tla" };
		const CALLER_ORDER = { ...MODEL, config: "CallerOrder.cfg" };
		const NO_RETRY = { ...MODEL, config: "NoRetryIfEnded.cfg" };
		const EXECS = ["x1", "x2"];
		const NAMES = ["n1", "n2"];
		// the order each execution passes its names in: x2's is not sorted, so the call sorts them
		const CALLER: Record<string, string[]> = { x1: ["n1", "n2"], x2: ["n2", "n1"] };

		type ListenState = {
			open: Record<string, boolean>;
			held: Record<string, string>;
			refusedOn: Record<string, string>;
		};

		type Call = {
			tx: OpenTransaction;
			settled: boolean;
			error: unknown;
			done: Promise<void>;
			next: number;
		};

		type ListenHarness = Harness<ListenState> & {
			call: (x: string, gated: boolean) => Promise<Call>;
			release: (x: string, n: string) => Promise<void>;
			commit: (x: string) => Promise<void>;
			end: (x: string) => Promise<void>;
			pid: (x: string) => number;
			observer: Sql;
		};

		const listenError = z.object({ listen: z.string() });

		async function listenHarness(): Promise<ListenHarness> {
			const db = await database();
			const conductor = Conductor.create({
				sql: db.sql,
				tasks: TaskSchemas.fromSchema([defineTask({ name: "chat", payload: z.object({}) })]),
				context: {},
			});
			await db.client.registerWorker({
				queueName: "default",
				taskSpecs: [{ key: "chat", queue: "default", maxAttempts: 3 }],
				cronSchedules: [],
				eventSubscriptions: [],
			});
			const ids: Record<string, string> = {};
			for (const x of EXECS) {
				const id = await conductor.invoke({ name: "chat" }, {});
				if (!id) throw new Error("invoke returned no id");
				ids[x] = id;
			}
			const orchestratorId = await db.registerOrchestrator();
			const { executions } = await db.client.getExecutions({
				orchestratorId,
				queueName: "default",
				batchSize: 2,
				taskKeys: ["chat"],
			});
			const tokens = Object.fromEntries(executions.map((e) => [e.id, e.claim_token]));

			const observer = postgres(db.url, { max: 1, onnotice: () => {} });
			// A gate before each listen insert: the insert of name n for execution x waits for an
			// advisory lock the test holds, so the test lets a call put its names one at a time.
			// Before-insert triggers run before the unique index's conflict check
			await observer.unsafe(`
				create function pgconductor._test_listen_gate() returns trigger language plpgsql as $$
				begin
					perform pg_advisory_lock(hashtext(new.execution_id::text || new.step_key));
					perform pg_advisory_unlock(hashtext(new.execution_id::text || new.step_key));
					return new;
				end;
				$$;
				create trigger _test_listen_gate before insert
					on pgconductor._private_custom_event_subscriptions
					for each row when (new.kind = 'execution_listen')
					execute function pgconductor._test_listen_gate();
			`);
			const control = postgres(db.url, { max: 1, onnotice: () => {} });
			const [controlRow] = await control<{ pid: number }[]>`select pg_backend_pid() as pid`;
			const controlPid = controlRow?.pid || 0;
			const closed = new Set<string>();
			const gateKey = (x: string, n: string) => `${ids[x] || ""}pgconductor.listen:${n}`;
			const close = async (x: string, n: string) => {
				if (closed.has(`${x}:${n}`)) return;
				await control`select pg_advisory_lock(hashtext(${gateKey(x, n)}))`;
				closed.add(`${x}:${n}`);
			};
			const open = async (x: string, n: string) => {
				if (!closed.delete(`${x}:${n}`)) return;
				await control`select pg_advisory_unlock(hashtext(${gateKey(x, n)}))`;
			};

			const calls = new Map<string, Call>();
			const refusedOn: Record<string, string> = { x1: "none", x2: "none" };
			const current = (x: string): Call => {
				const c = calls.get(x);
				if (!c) throw new Error(`${x} has no call`);
				return c;
			};
			// the call settled, or waits at a gate
			const paused = async (x: string) => {
				const c = current(x);
				await waitForCondition(
					async () => c.settled || (await blockedBy(observer, c.tx.pid, controlPid)),
				);
			};

			const listens = (x: string): ListenSpec[] =>
				(CALLER[x] || []).map((name) => ({
					name,
					event_key: "chat.message",
					required_field_count: 0,
					terms: [],
					exclusive: true,
				}));

			// _private_set_listens() in a transaction of the execution's own, not committed
			const call = async (x: string, gated: boolean): Promise<Call> => {
				for (const n of NAMES) {
					if (gated) await close(x, n);
					else await open(x, n);
				}
				refusedOn[x] = "none";
				const tx = await OpenTransaction.open(db.url);
				const c: Call = { tx, settled: false, error: null, done: Promise.resolve(), next: 0 };
				c.done = tx
					.run(
						(sql) => sql`
							select pgconductor._private_set_listens(
								${ids[x] || ""}::uuid, 'default', ${orchestratorId}::uuid,
								${tokens[ids[x] || ""] || ""}::uuid, ${sql.json(listens(x))}::jsonb, '{}'::text[]
							)
						`,
					)
					.then(
						() => {
							c.settled = true;
						},
						(error: unknown) => {
							c.settled = true;
							c.error = error;
							if (error instanceof postgres.PostgresError && error.code === "PGC02") {
								refusedOn[x] = listenError.parse(JSON.parse(error.detail || "{}")).listen;
							}
						},
					);
				calls.set(x, c);
				if (gated) await paused(x);
				return c;
			};

			const release = async (x: string, n: string) => {
				await open(x, n);
				await paused(x);
			};

			const commit = async (x: string) => {
				const c = current(x);
				await c.done;
				if (c.error) throw c.error;
				await c.tx.commit();
			};

			const end = async (x: string) => {
				await observer`select pgconductor.cancel_execution(${ids[x] || ""}::uuid)`;
			};

			const observe = async (): Promise<ListenState> => {
				const states = await observer<{ id: string; ended: boolean }[]>`
					select id, cancelled or completed_at is not null or failed_at is not null as ended
					from pgconductor._private_executions where task_key = 'chat'
				`;
				const rows = await observer<{ execution_id: string; name: string }[]>`
					select execution_id, substr(step_key, length('pgconductor.listen:') + 1) as name
					from pgconductor._private_custom_event_subscriptions
					where kind = 'execution_listen' and exclusive
				`;
				const nameOf = (id: string) => EXECS.find((x) => ids[x] === id) || "unknown";
				return {
					open: Object.fromEntries(
						EXECS.map((x) => [x, !states.find((s) => s.id === ids[x])?.ended]),
					),
					held: Object.fromEntries(
						NAMES.map((n) => {
							const row = rows.find((r) => r.name === n);
							return [n, row ? nameOf(row.execution_id) : "none"];
						}),
					),
					refusedOn: { ...refusedOn },
				};
			};

			const sorted = [...NAMES].sort();
			const drivers: Record<string, Driver<ListenState>> = {
				Call: async (step) => {
					await call(param(step), true);
				},
				// lets the call put its next name, unless the model's insert finds the name held: then
				// the call raises in the same statement, which Holder lets happen
				Insert: async (step) => {
					const x = param(step);
					if (field(step.expected, "pc", x) === "holder") return;
					const c = current(x);
					await release(x, sorted[c.next] || "");
					c.next++;
				},
				Holder: async (step) => {
					const x = param(step);
					await release(x, sorted[current(x).next] || "");
					await current(x).done;
				},
				Commit: async (step) => {
					await commit(param(step));
				},
				End: async (step) => {
					await end(param(step));
				},
				Finished: async () => {},
			};

			const cleanup = async () => {
				for (const c of calls.values()) await c.tx.rollback().catch(() => {});
				await control.end();
				await observer.end();
			};

			return {
				drivers,
				observe,
				cleanup,
				call,
				release,
				commit,
				end,
				pid: (x) => current(x).tx.pid,
				observer,
			};
		}

		// x1 puts n1 and pauses before n2. x2 passes its names as [n2, n1]; the call sorts them, so
		// it waits on x1's uncommitted n1 and is refused at n1 once x1 commits. In caller order x2
		// would try n2 first and could be refused only at n2
		test("conformance: two calls race for the same names in name order", async () => {
			const h = await listenHarness();
			const trace = new TraceRecorder<Partial<ListenState>>();
			try {
				trace.push(await h.observe());
				await h.call("x1", true);
				trace.push(await h.observe(), "Call", ["x1"]);
				await h.release("x1", "n1");
				trace.push(await h.observe(), "Insert", ["x1"]);

				const x2 = await h.call("x2", false);
				await waitForBlockedOn(h.observer, h.pid("x1"));
				expect(x2.settled).toBe(false);
				trace.push(await h.observe(), "Call", ["x2"]);

				await h.release("x1", "n2");
				trace.push(await h.observe(), "Insert", ["x1"]);
				await h.commit("x1");
				// x2's waiting insert goes on as soon as x1 committed and may already have been refused,
				// so its refusal is left out here
				const { refusedOn: _, ...committed } = await h.observe();
				trace.push(committed, "Commit", ["x1"]);
				await x2.done;
				trace.push(await h.observe(), "Holder", ["x2"]);
			} finally {
				await h.cleanup();
			}

			expect(trace.last()).toEqual({
				open: { x1: true, x2: true },
				held: { n1: "x1", n2: "x1" },
				refusedOn: { x1: "none", x2: "n1" },
			});
			// hidden 1: x2's insert of n1, which waited for x1, is taken right before its holder check
			expectConforms(conform({ ...MODEL, trace, hidden: 1, name: "listens-race" }));
			expectDoesNotConform(conform({ ...CALLER_ORDER, trace, hidden: 1 }));
		}, 60000);

		test("conformance: a name passes to another execution once its holder ended", async () => {
			const h = await listenHarness();
			const trace = new TraceRecorder<ListenState>();
			try {
				trace.push(await h.observe());
				for (const x of ["x1", "x2", "x2"]) {
					if (x === "x2" && trace.count("End") === 0) {
						await h.end("x1");
						trace.push(await h.observe(), "End", ["x1"]);
					}
					await h.call(x, false);
					trace.push(await h.observe(), "Call", [x]);
					await h.commit(x);
					trace.push(await h.observe(), "Commit", [x]);
				}
			} finally {
				await h.cleanup();
			}
			expect(trace.last()).toEqual({
				open: { x1: false, x2: true },
				held: { n1: "x2", n2: "x2" },
				refusedOn: { x1: "none", x2: "none" },
			});
			// hidden 2: a call that is not paused puts both names before it is observed
			expectConforms(conform({ ...MODEL, trace, hidden: 2, name: "listens-handover" }));
		}, 60000);

		// CallerOrder.cfg's deadlock: x1 holds n1 and waits for n2, x2 holds n2 and waits for n1.
		// On the design x2's first name is n1 as well, so it waits for x1 (its Insert is taken once
		// x1 committed) and is refused
		test("replay: the caller-order deadlock is a refusal on the real code", async () => {
			const cex = counterexample(CALLER_ORDER);
			expect(cex.status).toBe(11);
			const { steps, dropped } = onDesign(MODEL, cex.steps, [
				'Insert("x1")',
				'Commit("x1")',
				'Holder("x2")',
			]);
			expect(dropped).toEqual([]);
			const trace = await run(listenHarness, steps);
			expect(trace.last()).toEqual({
				open: { x1: true, x2: true },
				held: { n1: "x1", n2: "x1" },
				refusedOn: { x1: "none", x2: "n1" },
			});
			expectConforms(conform({ ...MODEL, trace, name: "listens-replay-caller-order" }));
		}, 60000);

		// NoRetryIfEnded.cfg's counterexample needs the holder to end between the call's empty
		// insert and its holder select, two statements of one plpgsql loop with no point to pause
		// in between (a before-insert trigger runs before the conflict check). The design's
		// behaviour for those steps retries the insert; only the model can show it
		test("replay: the no-retry counterexample retries on the design", () => {
			const cex = counterexample(NO_RETRY);
			expect(cex.name).toBe("CallerHoldsNames");
			// up to the holder check that finds the holder ended, then the design's own steps
			const holder = cex.steps.findIndex((s) => s.action === "Holder");
			expect(holder).toBeGreaterThan(0);
			const steps = behaviorOf({
				...MODEL,
				actions: [
					...cex.steps.slice(0, holder + 1),
					...stepsOf(['Insert("x2")', 'Insert("x2")', 'Commit("x2")']),
				],
			});
			expect(toJsonState(steps[holder] || { action: null, params: [], state: {} }).pc).toEqual({
				x1: "ok",
				x2: "insert",
			});
			expect(toJsonState(steps.at(-1) || { action: null, params: [], state: {} })).toMatchObject({
				open: { x1: false, x2: true },
				held: { n1: "x2", n2: "x2" },
				pc: { x2: "ok" },
			});
		}, 60000);

		// The code takes a model step "Insert(x) finds the name held" and its holder check in one
		// statement, so only behaviours where Holder(x) follows right away, and refuses, are forced
		function forceable(steps: Step[]): boolean {
			return steps.every((step, i) => {
				if (step.action !== "Insert") return true;
				const x = toJson(step.params[0] || { kind: "string", value: "" });
				if (typeof x !== "string" || field(toJsonState(step), "pc", x) !== "holder") return true;
				const next = steps[i + 1];
				return (
					next?.action === "Holder" &&
					toJson(next.params[0] || { kind: "string", value: "" }) === x &&
					field(toJsonState(next), "pc", x) === "refused"
				);
			});
		}

		test("replay: simulated behaviours", async () => {
			const all = simulate({ ...MODEL, num: 200, depth: 24, seed: 11 }).filter(forceable);
			const refused = (steps: Step[]) => steps.some((s) => s.action === "Holder");
			// three with a refusal, three without
			const behaviors = [
				...all.filter(refused).slice(0, 3),
				...all.filter((s) => !refused(s)).slice(0, 3),
			];
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			expect(behaviors).toHaveLength(6);
			expect(labels.some((l) => l.includes("End"))).toBe(true);
			for (const [i, steps] of behaviors.entries()) {
				const trace = await run(listenHarness, steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `listens-simulated-${i}` }));
			}
		}, 300000);
	});

	// ---------------------------------------------------------------------------------------------
	// ListenDelivery
	// ---------------------------------------------------------------------------------------------
	describe("ListenDelivery", () => {
		const MODEL = { model: "keys-and-listens", spec: "ListenDelivery.tla" };
		const NO_DEFER = { ...MODEL, config: "NoDeferToDelivery.cfg" };
		const NO_STEP = { ...MODEL, config: "NoListenedStep.cfg" };
		const IGNORE_UNLISTENED = { ...MODEL, config: "IgnoreUnlistened.cfg" };
		const LISTENERS = ["x1", "x2"];

		type DeliveryState = {
			open: Record<string, boolean>;
			listening: Record<string, boolean>;
			signalled: string[];
			triggered: boolean;
			listened: boolean;
		};

		async function deliveryHarness(): Promise<Harness<DeliveryState>> {
			const db = await database();
			const conductor = Conductor.create({
				sql: db.sql,
				tasks: TaskSchemas.fromSchema([
					defineTask({ name: "thread", payload: z.object({}) }),
					defineTask({ name: "route", payload: z.object({}) }),
				]),
				context: {},
			});
			const trigger: EventSubscriptionSpec = {
				task_key: "route",
				event_key: "chat.message",
				payload_fields: null,
				unlistened: true,
				...compileEventFilter("chat.message", {}, [
					{ name: "chat.message", payload: undefined, filterable: [] },
				]),
			};
			await db.client.registerWorker({
				queueName: "default",
				taskSpecs: [
					{ key: "thread", queue: "default", maxAttempts: 3 },
					{ key: "route", queue: "default", maxAttempts: 3 },
				],
				cronSchedules: [],
				eventSubscriptions: [trigger],
			});
			const ids: Record<string, string> = {};
			for (const x of LISTENERS) {
				const id = await conductor.invoke({ name: "thread" }, {});
				if (!id) throw new Error("invoke returned no id");
				ids[x] = id;
			}
			const listeners = await db.registerOrchestrator();
			const { executions } = await db.client.getExecutions({
				orchestratorId: listeners,
				queueName: "default",
				batchSize: 2,
				taskKeys: ["thread"],
			});
			const tokens = Object.fromEntries(executions.map((e) => [e.id, e.claim_token]));
			const dispatcher = await db.registerOrchestrator();
			const builder = new QueryBuilder(db.sql);
			const observer = postgres(db.url, { max: 1, onnotice: () => {} });

			let eventId = "";
			let claimToken = "";
			let dispatched: DispatchedEvent | undefined;

			const claim = async () => {
				const { executions: claimed } = await db.client.getExecutions({
					orchestratorId: dispatcher,
					queueName: INTERNAL_QUEUE,
					batchSize: 10,
					taskKeys: [DISPATCH_TASK],
				});
				const event = claimed.find((e) => e.id === eventId);
				if (!event) throw new Error("could not claim the event");
				claimToken = event.claim_token;
			};
			const settle = async (status: "completed" | "released") => {
				await db.client.returnExecutions({
					orchestratorId: dispatcher,
					queueName: INTERNAL_QUEUE,
					results: [
						status === "completed"
							? { execution_id: eventId, claim_token: claimToken, task_key: DISPATCH_TASK, status }
							: {
									execution_id: eventId,
									claim_token: claimToken,
									task_key: DISPATCH_TASK,
									status,
									reschedule_in_ms: 0,
								},
					],
				});
			};
			// the second statement, as dispatchCustomEvents runs it: only when listens matched
			const deliver = async () => {
				if (dispatched && dispatched.listens.length > 0)
					await builder.buildDeliverListens(dispatched.listens, dispatched.unlistened);
			};

			const observe = async (): Promise<DeliveryState> => {
				const rows = await observer<
					{ id: string; ended: boolean; listening: boolean; signalled: boolean }[]
				>`
					select e.id, e.cancelled or e.completed_at is not null or e.failed_at is not null as ended,
						exists (
							select 1 from pgconductor._private_custom_event_subscriptions s
							where s.execution_id = e.id and s.kind = 'execution_listen'
						) as listening,
						exists (
							select 1 from pgconductor._private_execution_signals s
							where s.execution_id = e.id and s.id = ${eventId}
						) as signalled
					from pgconductor._private_executions e where e.task_key = 'thread'
				`;
				const [flags] = await observer<{ triggered: boolean; listened: boolean }[]>`
					select
						exists (select 1 from pgconductor._private_executions where task_key = 'route')
							as triggered,
						exists (
							select 1 from pgconductor._private_steps
							where key = 'pgconductor.listened' and execution_id::text = ${eventId}
						) as listened
				`;
				const row = (x: string) => rows.find((r) => r.id === ids[x]);
				return {
					open: Object.fromEntries(LISTENERS.map((x) => [x, !row(x)?.ended])),
					listening: Object.fromEntries(LISTENERS.map((x) => [x, row(x)?.listening === true])),
					signalled: LISTENERS.filter((x) => row(x)?.signalled),
					triggered: flags?.triggered === true,
					listened: flags?.listened === true,
				};
			};

			const drivers: Record<string, Driver<DeliveryState>> = {
				// ctx.listen() through _private_set_listens()
				Listen: async (step) => {
					const x = param(step);
					const id = ids[x] || "";
					await db.client.setListens({
						executionId: id,
						queue: "default",
						orchestratorId: listeners,
						claimToken: tokens[id] || "",
						listens: [
							{
								name: "chat",
								event_key: "chat.message",
								required_field_count: 0,
								terms: [],
								exclusive: false,
							},
						],
						unlisten: [],
					});
				},
				End: async (step) => {
					await observer`select pgconductor.cancel_execution(${ids[param(step)] || ""}::uuid)`;
				},
				Emit: async () => {
					eventId = await db.client.emitEvent({ eventKey: "chat.message", payload: {} });
					await claim();
				},
				Dispatch: async () => {
					const [event] = await builder.buildDispatchCustomEvents({
						eventIds: [eventId],
						orchestratorId: dispatcher,
					});
					dispatched = event;
				},
				DeliverListens: deliver,
				Settle: async () => {
					await settle("completed");
				},
				// the dispatch execution is released (a crash or a lost response) and claimed again
				Retry: async () => {
					await settle("released");
					await claim();
				},
				// query() runs the second statement again after a lost response
				RetryDeliver: deliver,
				Done: async () => {},
			};

			const cleanup = async () => {
				await observer.end();
			};

			return { drivers, observe, cleanup };
		}

		test("conformance: a listener that ends between the dispatch statements", async () => {
			const actions = [
				"Init",
				'Listen("x1")',
				"Emit",
				"Dispatch",
				'End("x1")',
				"DeliverListens",
				"Settle",
			];
			const trace = await run(deliveryHarness, stepsOf(actions), drive);
			expect(trace.last()).toMatchObject({ signalled: [], triggered: true, listened: false });
			expectConforms(conform({ ...MODEL, trace, name: "delivery-listener-ends" }));
			// before the fix, the event reached no one
			expectDoesNotConform(conform({ ...NO_DEFER, trace }));
		}, 60000);

		test("conformance: a retry after delivery does not reach the trigger", async () => {
			const actions = [
				"Init",
				'Listen("x1")',
				"Emit",
				"Dispatch",
				"DeliverListens",
				'End("x1")',
				"Retry",
				"Dispatch",
				"DeliverListens",
				"Settle",
			];
			const trace = await run(deliveryHarness, stepsOf(actions), drive);
			expect(trace.last()).toMatchObject({ signalled: ["x1"], triggered: false, listened: true });
			expectConforms(conform({ ...MODEL, trace, name: "delivery-retry" }));
			expectDoesNotConform(conform({ ...NO_STEP, trace }));
		}, 60000);

		for (const [name, mutation, expected] of [
			["NoDeferToDelivery", NO_DEFER, { signalled: [], triggered: true }],
			["NoListenedStep", NO_STEP, { triggered: false }],
			["IgnoreUnlistened", IGNORE_UNLISTENED, { triggered: false }],
		] as const) {
			test(`replay: the ${name} counterexample on the real code`, async () => {
				const cex = counterexample(mutation);
				const steps = behaviorOf({ ...MODEL, actions: cex.steps });
				const trace = await run(deliveryHarness, steps);
				expect(trace.last()).toMatchObject(expected);
				expectConforms(conform({ ...MODEL, trace, name: `delivery-replay-${name}` }));
				expectDoesNotConform(conform({ ...mutation, trace }));
			}, 60000);
		}

		test("replay: simulated behaviours", async () => {
			const behaviors = simulate({ ...MODEL, num: 6, depth: 16, seed: 5 });
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			expect(labels.some((l) => l.includes("Retry"))).toBe(true);
			expect(labels.some((l) => /Dispatch .*End/.test(l))).toBe(true);
			for (const [i, steps] of behaviors.entries()) {
				const trace = await run(deliveryHarness, steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `delivery-simulated-${i}` }));
			}
		}, 300000);
	});
});

function toJsonState(step: Step): Record<string, JsonValue> {
	return Object.fromEntries(Object.entries(step.state).map(([k, v]) => [k, toJson(v)]));
}

function fakeStep(action: string, params: JsonValue[]): ReplayStep {
	return { index: 0, action, params, expected: {}, next: undefined, steps: [] };
}
