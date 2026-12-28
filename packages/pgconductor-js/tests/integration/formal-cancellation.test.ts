// formal/cancellation/Cancellation.tla against the real cancellation, settlement and invoke
// statements. Each model transaction (settle_<row>, cancel_<row>) is an open transaction on a
// connection of its own: its Start action runs the real statement (buildReturnExecutions or
// cancel_execution()) in it, which runs until it is done or waits for a row lock, and its Commit
// action commits it, so a statement can finish without committing, as the model's separate
// Commit step allows. Claim and Invoke are the real claim and startExecution.
//
// The model splits a statement into many steps (FRead, FLock, SLock, ...) the code takes inside
// one statement, out of sight. The code takes them eagerly: a statement runs until it waits for a
// lock or is done. So the tests replay eager behaviours: eagerBehavior() asks everystate for the
// model's behaviour where, after each event, every transaction that can move runs until it waits
// or is done. The step where the model's transaction starts to wait, and the step where its
// statement is done, are compared with the real system (who holds and waits for which row, from
// pgrowlocks and pg_locks; statuses); the steps inside a statement are not.
//
// Observations are in commit order: statuses are read on the test's own connection, and only
// for rows no open transaction holds (their committed version is what the model has); lock
// holders and waits are read while every transaction is waiting or done.
import postgres, { type Sql } from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import type { ExecutionResult } from "../../src/database-client";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { install } from "../fixtures/sessions";
import { waitForCondition } from "../test-utils";
import { OpenTransaction } from "../formal/control";
import {
	conform,
	everystate,
	expectConforms,
	expectDoesNotConform,
	traceDirectory,
	TraceRecorder,
	type Observation,
} from "../formal/trace";
import {
	counterexample,
	replay,
	simulate,
	stepLabel,
	stepsOf,
	type Driver,
	type ReplayStep,
	type Step,
} from "../formal/replay";
import { parseTla, toJson, type JsonValue } from "../formal/values";

const MODEL = { model: "cancellation", spec: "Cancellation.tla" };

type Json = { [key: string]: JsonValue };

function obj(value: JsonValue | undefined): Json {
	if (value && typeof value === "object" && !Array.isArray(value)) return value;
	throw new Error(`expected an object, got ${JSON.stringify(value)}`);
}

function str(value: JsonValue | undefined): string {
	if (typeof value === "string") return value;
	throw new Error(`expected a string, got ${JSON.stringify(value)}`);
}

// ---------------------------------------------------------------------------------------------
// The model's side: eager behaviours

// the action a transaction takes next, by its program counter
const PC_ACTION: Record<string, string> = {
	f_read: "FRead",
	f_lock: "FLock",
	f_wait: "FWait",
	f_check: "FCheck",
	f_notify: "FNotify",
	cascade: "Cascade",
	s_lock: "SLock",
	s_locks: "SLocks",
	s_write: "SWrite",
	s_notify: "SNotify",
	cl_lockp: "ClLockP",
	r_lock1: "RLock1",
	r_lock2: "RLock2",
};
const STATEMENT_ACTIONS = Object.values(PC_ACTION);

/** A transaction that can take a step: in a statement and not waiting for a held row */
function runnable(state: Record<string, JsonValue>): string | null {
	const pc = obj(state.pc);
	const want = obj(state.want);
	const owner = obj(state.owner);
	for (const [t, at] of Object.entries(pc)) {
		if (!(str(at) in PC_ACTION)) continue;
		const row = str(want[t]);
		if (row === "none" || owner[row] === "none" || owner[row] === t) return t;
	}
	return null;
}

function stateOf(step: Step): Record<string, JsonValue> {
	return Object.fromEntries(Object.entries(step.state).map(([k, v]) => [k, toJson(v)]));
}

/** An event the test schedules: a worker step, a statement starting, a commit */
type Event = { label: string; state?: Json };

let behaviorCount = 0;

/** The model's behaviour for the observations, every one naming its action */
function behaviorFor(config: string, observations: Observation[]): Step[] {
	const recorder = new TraceRecorder();
	recorder.observations.push(...observations);
	const path = recorder.write(
		`${traceDirectory()}/cancellation-behavior-${process.pid}-${++behaviorCount}.jsonl`,
	);
	const run = everystate(MODEL.model, [
		"conform",
		"-trace",
		path,
		"-config",
		config,
		"-behavior",
		"-json",
		MODEL.spec,
	]);
	const line = run.stdout.trim().split("\n").at(-1) || "{}";
	const json: { behavior?: { action: string | null; state: Record<string, string> }[] } =
		JSON.parse(line);
	if (run.status !== 0 || !json.behavior) {
		throw new Error(`${config} cannot take these steps (exit ${run.status}):\n${run.stdout}`);
	}
	return json.behavior.map((entry, i) => {
		const params = observations[i]?.params;
		return {
			action: entry.action,
			params: Array.isArray(params) ? params.map((p) => parseTla(JSON.stringify(p))) : [],
			state: Object.fromEntries(Object.entries(entry.state).map(([k, v]) => [k, parseTla(v)])),
		};
	});
}

/**
 * The eager behaviour of a configuration for the events: after each event, the transaction that
 * can move takes its steps until it waits or its statement is done. With `finish`, open
 * transactions whose statements are done commit, in order, until none is open.
 */
function eagerBehavior(config: string, events: Event[], finish: boolean): Step[] {
	const observations: Observation[] = [{ state: {} }];
	let steps = behaviorFor(config, observations);
	const settle = () => {
		for (;;) {
			const state = stateOf(steps[steps.length - 1] || { action: null, params: [], state: {} });
			const t = runnable(state);
			if (!t) return state;
			observations.push({ action: PC_ACTION[str(obj(state.pc)[t])], params: [t], state: {} });
			steps = behaviorFor(config, observations);
		}
	};
	for (const event of events) {
		const [step] = stepsOf([event.label]);
		if (!step?.action) throw new Error(`not an action: ${event.label}`);
		observations.push({
			action: step.action,
			params: step.params.map(toJson),
			state: event.state || {},
		});
		steps = behaviorFor(config, observations);
		settle();
	}
	while (finish) {
		const state = settle();
		const done = Object.entries(obj(state.pc)).find(([, at]) => at === "commit");
		if (!done) break;
		observations.push({ action: "Commit", params: [done[0]], state: {} });
		steps = behaviorFor(config, observations);
	}
	return steps;
}

/** The outcome a StartSettle event reports, as a constraint on the model's state */
function outcome(row: string, result: "complete" | "fail" | "release"): Json {
	return { outc: { [`settle_${row}`]: { [row]: result, "...": 0 }, "...": 0 } };
}

/**
 * The events of a behaviour that the test schedules (worker steps, statements starting, commits),
 * or null when it takes one the harness has no driver for: a batch (the harness claims each row
 * with its own orchestrator), clearWaitingState and _private_register_event_race (no execution
 * of the harness configurations waits with a timeout or races)
 */
function eventsOf(steps: Step[]): Event[] | null {
	const events: Event[] = [];
	for (const step of steps) {
		if (!step.action || STATEMENT_ACTIONS.includes(step.action)) continue;
		if (["StartBatch", "StartClear", "StartRace", "Terminated"].includes(step.action)) {
			return step.action === "Terminated" ? events : null;
		}
		const label = stepLabel(step);
		if (step.action === "StartSettle") {
			const row = str(toJson(step.params[0] || { kind: "string", value: "" }));
			const outc = obj(obj(stateOf(step).outc)[`settle_${row}`]);
			const result = str(outc[row]);
			if (result !== "complete" && result !== "fail" && result !== "release") return null;
			events.push({ label, state: outcome(row, result) });
		} else {
			events.push({ label });
		}
	}
	return events;
}

// ---------------------------------------------------------------------------------------------
// The code's side

type Row = {
	task: string;
	parent?: string;
	link?: boolean;
	waitOn?: string;
	key?: string;
	onSettled?: string;
	late?: boolean;
};

type Setup = { config: string; rows: Record<string, Row> };

// w, which p waits on with a timeout in other configurations, is absent in these
const ABSENT: Row = { task: "racer", late: true };

// h -> g -> p -> c1: the rows of each configuration, with the tasks claims pick them by
const ON_SETTLED: Setup = {
	config: "OnSettledParent.cfg",
	rows: {
		g: { task: "parent", waitOn: "p" },
		p: { task: "child", parent: "g", key: "kp" },
		c1: { task: "linked", parent: "p", link: true, onSettled: "p" },
		w: ABSENT,
	},
};
const ANCESTOR: Setup = {
	config: "AncestorNotify.cfg",
	rows: {
		h: { task: "parent", key: "kh" },
		g: { task: "linked", parent: "h", link: true, waitOn: "p", onSettled: "h" },
		p: { task: "child", parent: "g" },
		c1: { task: "grandchild", parent: "p", link: true },
		w: ABSENT,
	},
};
const CASCADE: Setup = {
	config: "Cancellation.cfg",
	rows: {
		g: { task: "parent", waitOn: "p" },
		p: { task: "child", parent: "g" },
		c1: { task: "linked", parent: "p", link: true },
		c2: { task: "grandchild", parent: "p", link: true, late: true },
		w: ABSENT,
	},
};

// the model's transactions (Txs)
const TXS = [
	"settle_g",
	"settle_p",
	"settle_w",
	"settle_c1",
	"settle_c2",
	"settle_h",
	"batch",
	"cancel_p",
	"cancel_g",
	"cancel_c1",
	"cancel_h",
	"clear",
	"race",
];

// ids in the order of the model's OrderSeq, so arrays sorted by id lock in the model's order
const ORDER = ["c1", "c2", "w", "p", "g", "h"];
const idOf = (row: string) =>
	`00000000-0000-4000-8000-${String(ORDER.indexOf(row) + 1).padStart(12, "0")}`;

type Open = { tx: OpenTransaction; statement: Promise<unknown>; done: boolean; error: unknown };

class Harness {
	readonly ids = new Map<string, string>();
	private readonly orchestrators = new Map<string, string>();
	private readonly tokens = new Map<string, string>();
	private readonly open = new Map<string, Open>();
	private partition = "";

	private constructor(
		readonly setup: Setup,
		private readonly db: TestDatabase,
		private readonly observer: Sql,
	) {}

	static async create(pool: TestDatabasePool, setup: Setup): Promise<Harness> {
		const db = await pool.child();
		await install(db);
		await db.sql`create extension if not exists pgrowlocks`;
		const observer = postgres(db.url, { max: 1, onnotice: () => {} });
		const harness = new Harness(setup, db, observer);
		await harness.insert();
		return harness;
	}

	private async insert() {
		const sql = this.db.sql;
		for (const [name, row] of Object.entries(this.setup.rows)) {
			if (row.late) continue;
			const id = idOf(name);
			this.ids.set(name, id);
			const target = row.onSettled ? this.setup.rows[row.onSettled] : undefined;
			const onSettled = target
				? { signal: { task_key: target.task, queue: "default", key: target.key || "" } }
				: null;
			await sql`
				insert into pgconductor._private_executions (
					id, task_key, queue, run_at, parent_execution_id, cancel_with_parent,
					waiting_on_execution_id, waiting_step_key, key, on_settled
				) values (
					${id}::uuid, ${row.task}, 'default',
					case when ${row.waitOn || null}::text is null then pgconductor._private_current_time()
						else 'infinity'::timestamptz end,
					${row.parent ? idOf(row.parent) : null}::uuid, ${row.link || false},
					${row.waitOn ? idOf(row.waitOn) : null}::uuid,
					${row.waitOn ? `wait-${row.waitOn}` : null}, ${row.key || null},
					${onSettled ? sql.json(onSettled) : null}::jsonb
				)
			`;
		}
		const [partition] = await sql<{ rel: string }[]>`
			select tableoid::regclass::text as rel from pgconductor._private_executions limit 1
		`;
		this.partition = partition?.rel || "";
	}

	private rowOf(name: string): Row {
		const row = this.setup.rows[name];
		if (!row) throw new Error(`no row ${name}`);
		return row;
	}

	private id(name: string): string {
		const id = this.ids.get(name);
		if (!id) throw new Error(`row ${name} does not exist`);
		return id;
	}

	/** Committed statuses of the rows, in the model's terms */
	async statuses(): Promise<Record<string, string>> {
		const rows = await this.observer<
			{ id: string; completed: boolean; failed: boolean; locked: boolean }[]
		>`
			select id, completed_at is not null as completed, failed_at is not null as failed,
				locked_by is not null as locked
			from pgconductor._private_executions
		`;
		const byId = new Map(rows.map((r) => [r.id, r]));
		return Object.fromEntries(
			Object.keys(this.setup.rows).map((name) => {
				const id = this.ids.get(name);
				const row = id ? byId.get(id) : undefined;
				const status = !row
					? "absent"
					: row.completed
						? "completed"
						: row.failed
							? "failed"
							: row.locked
								? "running"
								: "pending";
				return [name, status];
			}),
		);
	}

	/**
	 * Which open transaction holds each row, and the row each one waits for. pgrowlocks lists the
	 * locked rows, but not always their backend: a lock taken in a subtransaction (the
	 * begin ... exception blocks of _private_lock_executions) has the subtransaction's id, which
	 * no lock view maps to a backend once it committed into its parent. So each transaction whose
	 * statement is done tests the locked rows itself (`for update nowait` in a savepoint, which
	 * succeeds only on a row it holds), and the rows none of them holds belong to the one
	 * transaction still in its statement.
	 */
	async locks(): Promise<{ owner: Json; want: Json }> {
		const names = new Map([...this.ids].map(([name, id]) => [id, name]));
		const byPid = new Map([...this.open].map(([t, o]) => [o.tx.pid, t]));
		const locked = await this.observer<{ id: string }[]>`
			select e.id
			from pgrowlocks(${this.partition}) r
			join pgconductor._private_executions e
				on e.tableoid = ${this.partition}::regclass and e.ctid = r.locked_row
		`;
		const held: { id: string; t: string }[] = [];
		const busy = [...this.open].filter(([, o]) => !o.done).map(([t]) => t);
		for (const [t, entry] of this.open) {
			if (!entry.done) continue;
			const mine = await entry.tx.run(async (sql) => {
				const ids: string[] = [];
				for (const { id } of locked) {
					const own = await sql
						.savepoint(
							(sp) => sp`
							select 1 from pgconductor._private_executions where id = ${id}::uuid
							for update nowait
						`,
						)
						.then(
							() => true,
							() => false,
						);
					if (own) ids.push(id);
				}
				return ids;
			});
			for (const id of mine) held.push({ id, t });
		}
		for (const { id } of locked) {
			if (held.some((h) => h.id === id)) continue;
			if (busy.length !== 1) throw new Error(`no transaction to hold ${names.get(id) || id}`);
			held.push({ id, t: busy[0] || "" });
		}
		const waits = await this.observer<{ pid: number; id: string }[]>`
			select l.pid, e.id
			from pg_locks l
			join pgconductor._private_executions e
				on e.tableoid = l.relation and e.ctid = format('(%s,%s)', l.page, l.tuple)::tid
			-- clones of one template have the same table oids, so a lock may be another database's
			where l.database = (select oid from pg_database where datname = current_database())
				and l.locktype = 'tuple' and cardinality(pg_blocking_pids(l.pid)) > 0
		`;
		const owner: Json = Object.fromEntries(Object.keys(this.setup.rows).map((n) => [n, "none"]));
		for (const row of held) {
			const name = names.get(row.id);
			if (name) owner[name] = row.t;
		}
		const want: Json = { "...": 0 };
		for (const t of this.open.keys()) want[t] = "none";
		for (const row of waits) {
			const t = byPid.get(row.pid);
			const name = names.get(row.id);
			if (t && name) want[t] = name;
		}
		return { owner, want };
	}

	/** The model's transactions the test has not opened are idle */
	idle(): Json {
		const pc: Json = { "...": 0 };
		for (const t of TXS) if (!this.open.has(t)) pc[t] = "idle";
		return pc;
	}

	/**
	 * Statuses of the rows no transaction holds in the model, whose committed version it has, and
	 * the transactions not open
	 */
	async committed(expected: Json): Promise<Json> {
		const owner = obj(expected.owner);
		const statuses = await this.statuses();
		const status: Json = { "...": 0 };
		for (const [name, value] of Object.entries(statuses)) {
			if (owner[name] === "none") status[name] = value;
		}
		return { status, pc: this.idle() };
	}

	async initial(): Promise<Json> {
		const { owner } = await this.locks();
		return { status: await this.statuses(), owner, pc: this.idle() };
	}

	private async statement(t: string, run: (sql: Sql) => PromiseLike<unknown>) {
		const tx = await OpenTransaction.open(this.db.url);
		const entry: Open = { tx, statement: Promise.resolve(), done: false, error: null };
		entry.statement = tx
			.run((sql) => Promise.resolve(run(sql)))
			.then(
				() => {
					entry.done = true;
				},
				(error: unknown) => {
					entry.done = true;
					entry.error = error;
				},
			);
		this.open.set(t, entry);
	}

	private async finished(t: string) {
		const entry = this.open.get(t);
		if (!entry) throw new Error(`${t} is not open`);
		await waitForCondition(() => entry.done, 10_000);
		if (entry.error) throw entry.error;
		return entry;
	}

	private async blocked(t: string) {
		const entry = this.open.get(t);
		if (!entry) throw new Error(`${t} is not open`);
		await waitForCondition(async () => {
			if (entry.done) throw new Error(`${t} finished, but the model waits: ${String(entry.error)}`);
			const [row] = await this.observer<{ blocked: boolean }[]>`
				select cardinality(pg_blocking_pids(${entry.tx.pid}::int)) > 0 as blocked
			`;
			return row?.blocked === true;
		}, 10_000);
	}

	readonly drivers: Record<string, Driver<Json>> = {
		// buildGetExecutions, by an orchestrator of the row's own
		Claim: async ({ params: [name], expected }) => {
			const row = this.rowOf(str(name));
			const orchestratorId = await this.db.registerOrchestrator();
			const { executions } = await this.db.client.getExecutions({
				orchestratorId,
				queueName: "default",
				batchSize: 1,
				taskKeys: [row.task],
			});
			const claimed = executions[0];
			if (!claimed || claimed.id !== this.id(str(name))) throw new Error(`claimed no ${name}`);
			this.orchestrators.set(str(name), orchestratorId);
			this.tokens.set(str(name), claimed.claim_token);
			return this.committed(expected);
		},
		// ctx.invoke(..., { cancelWithParent: true }) of p: startExecution
		Invoke: async ({ params: [name], expected }) => {
			const row = this.rowOf(str(name));
			const parent = row.parent || "";
			const started = await this.db.client.startExecution({
				executionId: this.id(parent),
				queue: "default",
				orchestratorId: this.orchestrators.get(parent) || "",
				claimToken: this.tokens.get(parent) || "",
				key: `invoke-${str(name)}`,
				spec: { task_key: row.task, queue: "default", dedupe_key: `invoke-${str(name)}` },
				cancelWithParent: true,
			});
			if (!started) throw new Error(`${parent} could not start ${name}`);
			this.ids.set(str(name), started.id);
			return this.committed(expected);
		},
		// buildReturnExecutions with the outcome the model chose
		StartSettle: async ({ params: [name], expected }) => {
			const row = str(name);
			const t = `settle_${row}`;
			const result = str(obj(obj(expected.outc)[t])[row]);
			const orchestratorId = this.orchestrators.get(row) || "";
			const base = {
				execution_id: this.id(row),
				task_key: this.rowOf(row).task,
				claim_token: this.tokens.get(row) || "",
			};
			const results: ExecutionResult[] =
				result === "complete"
					? [{ ...base, status: "completed", result: { ok: true } }]
					: result === "release"
						? [{ ...base, status: "released", reschedule_in_ms: 0 }]
						: [{ ...base, status: "permanently_failed", error: `${row} failed` }];
			await this.statement(t, (sql) => {
				const query = new QueryBuilder(sql).buildReturnExecutions({
					orchestratorId,
					queueName: "default",
					results,
				});
				return query || Promise.resolve();
			});
			return { pc: this.idle() };
		},
		StartCancel: async ({ params: [name] }) => {
			const id = this.id(str(name));
			await this.statement(
				`cancel_${str(name)}`,
				(sql) => sql`select pgconductor.cancel_execution(${id}::uuid)`,
			);
			return { pc: this.idle() };
		},
		Commit: async ({ params: [t], expected }) => {
			const entry = await this.finished(str(t));
			await entry.tx.commit();
			this.open.delete(str(t));
			return this.committed(expected);
		},
	};

	/**
	 * A step inside a statement: compared where the model's transaction starts to wait (the real
	 * one must wait for the same row) and where its statement is done (it must hold the same rows)
	 */
	private readonly inside: Driver<Json> = async (step: ReplayStep) => {
		const t = str(step.params[0]);
		const pc = str(obj(step.expected.pc)[t]);
		const want = str(obj(step.expected.want)[t]);
		const before = step.steps[step.index - 1];
		const wanted = before ? str(obj(stateOf(before).want)[t]) : "none";
		if (pc === "commit") {
			await this.finished(t);
			const { owner } = await this.locks();
			const committed = await this.committed(step.expected);
			const done: Json = {
				status: obj(committed.status),
				pc: { ...this.idle(), [t]: "commit" },
				want: { [t]: "none", "...": 0 },
				owner,
			};
			return done;
		}
		if (want !== "none" && wanted === "none") {
			await this.blocked(t);
			const { owner, want: waits } = await this.locks();
			const waiting: Json = { owner, want: waits, pc: this.idle() };
			return waiting;
		}
		const nothing: Json = {};
		return nothing;
	};

	allDrivers(): Record<string, Driver<Json>> {
		return {
			...this.drivers,
			...Object.fromEntries(STATEMENT_ACTIONS.map((a) => [a, this.inside])),
		};
	}

	async cleanup() {
		for (const entry of this.open.values()) await entry.tx.rollback().catch(() => {});
		this.open.clear();
		await this.observer.end();
	}
}

/**
 * The trace without the steps inside statements, for checking against a configuration whose
 * statements take other steps (a mutation) with `hidden`: the events keep their actions, the
 * observations where a statement waits or is done keep only their states, and the steps inside
 * statements with nothing observed are left out
 */
function macroTrace(trace: TraceRecorder<Json>): Observation<Json>[] {
	return trace.observations.flatMap((o, i) => {
		if (i === 0) return [{ state: o.state }];
		if (o.action && !STATEMENT_ACTIONS.includes(o.action)) return [o];
		return Object.keys(o.state).length > 0 ? [{ state: o.state }] : [];
	});
}

/**
 * Hidden steps for checking macroTrace() against a mutation: the most steps the design the code
 * has took between two kept observations, and `slack` more, since the mutation's statements take
 * a few other steps. More would only let the search run into everystate's state limit.
 */
function hiddenFor(trace: TraceRecorder<Json>, slack: number): number {
	let gap = 0;
	let most = 0;
	for (const [i, o] of trace.observations.entries()) {
		const kept =
			i === 0 ||
			(o.action && !STATEMENT_ACTIONS.includes(o.action)) ||
			Object.keys(o.state).length > 0;
		if (kept) {
			most = Math.max(most, gap);
			gap = 0;
		} else {
			gap++;
		}
	}
	return most + slack;
}

describe("Cancellation", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function run(setup: Setup, steps: Step[]): Promise<TraceRecorder<Json>> {
		const h = await Harness.create(pool, setup);
		try {
			return await replay(steps, {
				drivers: h.allDrivers(),
				observe: () => h.initial(),
			});
		} finally {
			await h.cleanup();
		}
	}

	function endState(steps: Step[]): Json {
		return stateOf(steps[steps.length - 1] || { action: null, params: [], state: {} });
	}

	describe("conformance", () => {
		// The interleaving of the first deadlock, resolved: p's failure holds p, g and (its
		// cascade) c1; c1's settlement waits for c1 without holding anything, since it locks c1
		// together with p, the execution its onSettled signal names
		test("a parent's cascade and its child's settlement notifying it", async () => {
			const steps = eagerBehavior(
				ON_SETTLED.config,
				[
					{ label: "Claim(p)" },
					{ label: "Claim(c1)" },
					{ label: "StartSettle(p)", state: outcome("p", "fail") },
					{ label: "StartSettle(c1)", state: outcome("c1", "complete") },
				],
				true,
			);
			const trace = await run(ON_SETTLED, steps);

			expect(trace.last()).toMatchObject({
				status: { g: "failed", p: "failed", c1: "failed", "...": 0 },
			});
			expectConforms(
				conform({ ...MODEL, config: ON_SETTLED.config, trace, name: "cascade-vs-settle" }),
			);
		}, 120000);

		// cancel_execution(c1) of a running c1 only flags it, but locks p with it, the execution
		// c1's onSettled names: no behaviour of NotifyAfterLock.cfg, where it locks c1 alone. p's
		// failure then waits for p and cascades once the cancel commits.
		test("cancel_execution of a child locks the parent it notifies", async () => {
			const steps = eagerBehavior(
				ON_SETTLED.config,
				[
					{ label: "Claim(p)" },
					{ label: "Claim(c1)" },
					{ label: "StartCancel(c1)" },
					{ label: "StartSettle(p)", state: outcome("p", "fail") },
					{ label: "Commit(cancel_c1)" },
					{ label: "StartSettle(c1)", state: outcome("c1", "complete") },
				],
				true,
			);
			const trace = await run(ON_SETTLED, steps);

			const held = trace.observations.find((o) => obj(o.state.pc || {})["cancel_c1"] === "commit");
			expect(held?.state.owner).toMatchObject({ c1: "cancel_c1", p: "cancel_c1" });
			expect(trace.last()).toMatchObject({ status: { p: "failed", c1: "failed", "...": 0 } });
			expectConforms(conform({ ...MODEL, config: ON_SETTLED.config, trace, name: "cancel-child" }));
			const hidden = hiddenFor(trace, 4);
			const macro = macroTrace(trace);
			expectConforms(conform({ ...MODEL, config: ON_SETTLED.config, trace: macro, hidden }));
			expectDoesNotConform(
				conform({ ...MODEL, config: "NotifyAfterLock.cfg", trace: macro, hidden }),
			);
		}, 120000);

		// p's failure fails g, which notifies h. A cancel of h holds h: p's settlement waits for h
		// holding nothing (it locks p, g and h at once), not p and g as in AncestorsAfterLock.cfg.
		// Once the cancel committed, h is flagged and gets no signal, and p's failure goes on.
		test("a failure waits for the ancestor's notified execution without holding the ancestor", async () => {
			const steps = eagerBehavior(
				ANCESTOR.config,
				[
					{ label: "Claim(h)" },
					{ label: "Claim(p)" },
					{ label: "StartCancel(h)" },
					{ label: "StartSettle(p)", state: outcome("p", "fail") },
					{ label: "Commit(cancel_h)" },
				],
				true,
			);
			const trace = await run(ANCESTOR, steps);

			const waiting = trace.observations.find((o) => obj(o.state.want || {})["settle_p"] === "h");
			expect(waiting?.state.owner).toMatchObject({ h: "cancel_h", p: "none", g: "none" });
			expect(trace.last()).toMatchObject({
				status: { h: "running", g: "failed", p: "failed", c1: "failed", "...": 0 },
			});
			expectConforms(conform({ ...MODEL, config: ANCESTOR.config, trace, name: "ancestor" }));
			const hidden = hiddenFor(trace, 4);
			const macro = macroTrace(trace);
			expectConforms(conform({ ...MODEL, config: ANCESTOR.config, trace: macro, hidden }));
			expectDoesNotConform(
				conform({ ...MODEL, config: "AncestorsAfterLock.cfg", trace: macro, hidden }),
			);
		}, 120000);

		// cancel_execution(g) waits for c1, which c1's settlement holds; meanwhile p (running)
		// starts c2 with cancelWithParent. The cancel reads its graph again once locked, so it
		// cancels c2 too; c1, completed in the meantime, stays completed. StaleSnapshot.cfg, which
		// cascades over the children of its first read, leaves c2 open.
		test("a cancel cascades over a child started while it waited for a lock", async () => {
			const steps = eagerBehavior(
				CASCADE.config,
				[
					{ label: "Claim(p)" },
					{ label: "Claim(c1)" },
					{ label: "StartSettle(c1)", state: outcome("c1", "complete") },
					{ label: "StartCancel(g)" },
					{ label: "Invoke(c2)" },
					{ label: "Commit(settle_c1)" },
					{ label: "Commit(cancel_g)" },
					{ label: "StartSettle(p)", state: outcome("p", "complete") },
				],
				true,
			);
			const trace = await run(CASCADE, steps);

			expect(trace.last()).toMatchObject({
				status: { g: "failed", p: "failed", c1: "completed", c2: "failed", "...": 0 },
			});
			expectConforms(conform({ ...MODEL, config: CASCADE.config, trace, name: "late-child" }));
			// StaleSnapshot.cfg takes the same steps, so the trace is checked with its actions: its
			// cascade cancels c1 (the first read) where the code's cancels c2
			expectDoesNotConform(conform({ ...MODEL, config: "StaleSnapshot.cfg", trace }));
		}, 120000);
	});

	describe("replay", () => {
		// A mutation's counterexample deadlocks: its events (claims, statements starting) taken
		// eagerly on the design the code has, then committed, end with every execution ended, on
		// the model and on the real code
		for (const [mutation, setup] of [
			["NotifyAfterLock.cfg", ON_SETTLED],
			["AncestorsAfterLock.cfg", ANCESTOR],
		] as const) {
			test(`the counterexample of ${mutation} runs to the end on the real code`, async () => {
				const cex = counterexample({ ...MODEL, config: mutation });
				expect(cex.name).toBe("NoWaitCycle");
				const events = eventsOf(cex.steps);
				if (!events) throw new Error("the counterexample takes a step the harness cannot");
				const steps = eagerBehavior(setup.config, events, true);
				const end = endState(steps);
				expect(Object.values(obj(end.pc)).every((pc) => pc === "idle")).toBe(true);

				const trace = await run(setup, steps);

				expect(trace.last()?.status).toEqual({ ...obj(end.status), "...": 0 });
				expectConforms(
					conform({ ...MODEL, config: setup.config, trace, name: `replay-${mutation}` }),
				);
			}, 180000);
		}

		// Simulated behaviours, their events re-taken eagerly (eagerBehavior) and replayed until two
		// per configuration did. Skipped, and counted in the report the assertion prints:
		// - unsupported: a batch (the harness claims each row with its own orchestrator), or no
		//   event at all (eventsOf)
		// - notEager: an event the code cannot be forced into once statements run eagerly, mostly a
		//   commit of a statement that, run eagerly, waits for a lock, or a claim or invoke of a row
		//   a statement holds. The simulator interleaves statement steps freely; the code does not.
		// With these seeds, 1 of 8 behaviours of OnSettledParent.cfg, 2 of 7 of AncestorNotify.cfg
		// and 1 of 24 of Cancellation.cfg replay; the conformance tests cover the rest by hand.
		test("simulated behaviours replay on the real code", async () => {
			const report: Record<string, { replayed: string[]; unsupported: number; notEager: number }> =
				{};
			for (const [setup, seed, num] of [
				[ON_SETTLED, 7, 8],
				[ANCESTOR, 11, 8],
				[CASCADE, 5, 24],
			] as const) {
				const entry = { replayed: [] as string[], unsupported: 0, notEager: 0 };
				report[setup.config] = entry;
				const behaviors = simulate({ ...MODEL, config: setup.config, num, depth: 60, seed });
				for (const behavior of behaviors) {
					if (entry.replayed.length === 2) break;
					const events = eventsOf(behavior);
					if (!events || events.length === 0) {
						entry.unsupported++;
						continue;
					}
					let steps: Step[];
					try {
						steps = eagerBehavior(setup.config, events, true);
					} catch {
						entry.notEager++;
						continue;
					}
					const trace = await run(setup, steps);
					expect(trace.last()?.status).toEqual({ ...obj(endState(steps).status), "...": 0 });
					expectConforms(conform({ ...MODEL, config: setup.config, trace }));
					entry.replayed.push(events.map((e) => e.label).join(" "));
				}
			}
			// each configuration replays some of its simulated behaviours with a statement waiting
			for (const [config, entry] of Object.entries(report)) {
				expect(entry.replayed.length, `${config}: ${JSON.stringify(entry)}`).toBeGreaterThan(0);
			}
		}, 600000);
	});
});
