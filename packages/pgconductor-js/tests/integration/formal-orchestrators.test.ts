// formal/orchestrators against the real code: BreakingMigration.tla against SchemaManager and the
// orchestrator statements, StaleRecovery.tla against Orchestrator.runHeartbeats under fake time.
//
// BreakingMigration: the migrator is the real SchemaManager.ensureLatest() applying a breaking
// migration the test adds to its store; its statements wait on gates (sweep, count, apply) and the
// migration's own SQL waits on an advisory lock the test holds, so the test can stop it between the
// share lock and the commit. Older orchestrators run the statements an older Orchestrator runs
// (ensureLatest, registerOrchestrator, orchestratorHeartbeat, getExecutions, orchestratorShutdown)
// on their own connection, and the test plays their control flow (stop on a shutdown reason).
//
// StaleRecovery: real Orchestrators with fake timers. A model tick is TICK ms of fake time; the
// test moves every orchestrator row's last_heartbeat_at back by TICK on each tick, and half a tick
// forward when a heartbeat commits, so the database's real ages fall in the model's whole ticks
// (`age` is observed from them). Heartbeats and recoveries wait on gates: sent, committed or
// failed (the test's outage), replied.
//
// Observations are read after each step on a connection of the test's own.
import { connect } from "../fixtures/sql";
import { afterAll, beforeAll, describe, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient } from "../../src/database-client";
import { Deferred } from "../../src/lib/deferred";
import type { Logger } from "../../src/lib/logger";
import { MigrationStore, type Migration } from "../../src/migration-store";
import { Orchestrator } from "../../src/orchestrator";
import { SchemaManager } from "../../src/schema-manager";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";
import { Gate, intercept, OpenTransaction } from "../formal/control";
import {
	behaviorOf,
	counterexample,
	drive,
	replay,
	simulate,
	stepLabel,
	stepsOf,
	type Driver,
	type ReplayStep,
	type Step,
} from "../formal/replay";
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";
import { toJson, type JsonValue, type TlaValue } from "../formal/values";

const silent: Logger = { info: () => {}, warn: () => {}, error: () => {}, debug: () => {} };

// Waits with setImmediate and real elapsed time, so it works under fake timers
async function pollUntil(condition: () => boolean | Promise<boolean>, timeoutMs = 20_000) {
	const start = performance.now();
	while (!(await condition())) {
		if (performance.now() - start > timeoutMs) throw new Error("condition was not met in time");
		await new Promise((resolve) => setImmediate(resolve));
	}
}

// A step the code must finish without fake time moving: fails instead of hanging when it does not
async function within<T>(promise: Promise<T>, what: string, timeoutMs = 20_000): Promise<T> {
	const state = { done: false };
	const finished = promise.finally(() => {
		state.done = true;
	});
	finished.catch(() => {});
	await pollUntil(() => state.done, timeoutMs).catch(() => {
		throw new Error(`${what} did not finish`);
	});
	return finished;
}

// Lets the code run what it can without moving fake time
async function settle(): Promise<void> {
	for (let i = 0; i < 20; i++) {
		vi.advanceTimersByTime(0);
		await new Promise((resolve) => setImmediate(resolve));
	}
}

function paramName(params: JsonValue[]): string {
	const [name] = params;
	if (typeof name !== "string") throw new Error("the action takes an orchestrator name");
	return name;
}

/** A driver call outside replay()/drive(), for hand-made steps */
function stepCall(label: string): ReplayStep {
	const [step] = stepsOf([label]);
	if (!step?.action) throw new Error(`no action in ${label}`);
	return {
		index: 0,
		action: step.action,
		params: step.params.map(toJson),
		expected: {},
		next: undefined,
		steps: [],
	};
}

/** The value of a TLA+ function at a model value, e.g. cur[a] */
function at(value: TlaValue | undefined, key: string): TlaValue | undefined {
	if (!value || value.kind !== "function") return undefined;
	return value.entries.find(([k]) => k.kind === "model" && k.name === key)?.[1];
}

let pool: TestDatabasePool;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
	await pool?.destroy();
});

// ---------------------------------------------------------------------------------------------
// BreakingMigration.tla

const BREAKING = { model: "orchestrators", spec: "BreakingMigration.tla" };
const NO_SHARE_LOCK = { ...BREAKING, config: "NoShareLock.cfg" };
const OLD = ["o1", "o2"];
// the migration's SQL waits for this advisory lock, which the test holds until Commit
const MIGRATION_LOCK = 717171;

type MigrationState = {
	phase: Record<string, JsonValue>;
	row: Record<string, JsonValue>;
	shut: Record<string, JsonValue>;
	regReply: Record<string, JsonValue>;
	deadRows: number;
	mphase: string;
	/** left out where only the code's own transaction could read it */
	locked?: boolean;
	migrated: boolean;
	lateClaim: boolean;
};

type Pending<T> = { gate: Gate; result: Deferred<T> };

type Older = { id: string | null; phase: string; regReply: boolean };

type MigrationHarness = {
	drivers: Record<string, Driver<MigrationState>>;
	observe: () => Promise<MigrationState>;
	cleanup: () => Promise<void>;
	/** registers o while the migration holds the share lock, and returns once it waits for it */
	registerBlocked: (name: string) => Promise<{ registered: Promise<void> }>;
};

async function migrationHarness(): Promise<MigrationHarness> {
	const db = await pool.child();
	const olderSql = connect(db.url, { max: 3 });
	const migratorSql = connect(db.url, { max: 2 });
	const observer = connect(db.url, { max: 1 });
	const older = new DatabaseClient({ pool: olderSql.pool, logger: silent });
	const migrator = new DatabaseClient({ pool: migratorSql.pool, logger: silent });

	const signal = new AbortController().signal;
	await new SchemaManager(older, { logger: silent }).ensureLatest(signal);
	const latest = new MigrationStore().getLatestMigrationNumber();
	const breaking: Migration = {
		version: latest + 1,
		name: "breaking",
		sql: `select pg_advisory_xact_lock(${MIGRATION_LOCK})`,
		breaking: true,
	};

	const work = defineTask({ name: "work" });
	const conductor = Conductor.create({
		pool: olderSql.pool,
		tasks: TaskSchemas.fromSchema([work]),
		context: {},
		logger: silent,
	});
	await older.registerWorker({
		queueName: "default",
		taskSpecs: [{ key: "work", queue: "default", maxAttempts: 3 }],
		cronSchedules: [],
		eventSubscriptions: [],
	});

	const olders = new Map<string, Older>(
		OLD.map((o) => [o, { id: null, phase: "down", regReply: false }]),
	);
	const olderOf = (name: string): Older => {
		const o = olders.get(name);
		if (!o) throw new Error(`no older orchestrator ${name}`);
		return o;
	};
	let lateClaim = false;
	let mphase = "sweep";
	let outcome: "migrate" | "busy" | null = null;

	const register = async (o: Older) => {
		if (!o.id) throw new Error("no incarnation");
		const { shutdown_reason } = await older.registerOrchestrator({
			orchestratorId: o.id,
			version: "old",
			migrationNumber: latest,
		});
		o.regReply = shutdown_reason !== null;
		o.phase = "registered";
	};

	// Every older orchestrator is registered and running
	for (const name of OLD) {
		const o = olderOf(name);
		o.id = crypto.randomUUID();
		await register(o);
		o.phase = "running";
	}

	const migrationLock = await OpenTransaction.open(db.url);
	await migrationLock.run((tx) => tx`select pg_advisory_xact_lock(${MIGRATION_LOCK})`);

	// The migrator's statements wait for the driver of their step
	const sweeps: Pending<void>[] = [];
	const counts: Pending<number>[] = [];
	const applies: Pending<"applied" | "busy">[] = [];
	const gated = async <T>(queue: Pending<T>[], call: () => Promise<T>): Promise<T> => {
		const p: Pending<T> = { gate: new Gate(), result: new Deferred<T>() };
		p.result.promise.catch(() => {});
		queue.push(p);
		await p.gate.wait();
		try {
			const result = await call();
			p.result.resolve(result);
			return result;
		} catch (error) {
			p.result.reject(error);
			throw error;
		}
	};
	intercept(migrator, "sweepOrchestrators", { around: (_a, call) => gated(sweeps, call) });
	intercept(migrator, "countActiveOrchestratorsBelow", {
		around: (_a, call) => gated(counts, call),
	});
	intercept(migrator, "applyMigration", { around: (_a, call) => gated(applies, call) });

	// connections open on timers: open them all before time is faked
	await Promise.all([
		observer`select 1`,
		migratorSql`select pg_sleep(0.05)`,
		migratorSql`select pg_sleep(0.05)`,
		olderSql`select pg_sleep(0.05)`,
		olderSql`select pg_sleep(0.05)`,
		olderSql`select pg_sleep(0.05)`,
	]);
	// the migrator waits POLL_INTERVAL_MS (plus jitter) between polls: fake timers skip it
	vi.useFakeTimers();
	const manager = new SchemaManager(migrator, { logger: silent });
	const store: unknown = Reflect.get(manager, "migrationStore");
	if (!(store instanceof MigrationStore)) throw new Error("no migration store");
	const getMigration = store.getMigration.bind(store);
	Reflect.set(store, "getMigration", (version: number) =>
		version === breaking.version ? breaking : getMigration(version),
	);
	const migrating = manager.ensureLatest(signal);
	migrating.catch(() => {});

	const next = async <T>(queue: Pending<T>[]): Promise<Pending<T>> => {
		await pollUntil(() => {
			if (queue.some((p) => !p.gate.isOpen)) return true;
			vi.advanceTimersByTime(500);
			return false;
		});
		const p = queue.find((q) => !q.gate.isOpen);
		if (!p) throw new Error("no pending call");
		return p;
	};

	const migratedNow = async (): Promise<boolean> => {
		const [row] = await observer<{ migrated: boolean }[]>`
			select exists (
				select 1 from pgconductor.schema_migrations where version = ${breaking.version}::integer
			) as migrated
		`;
		return row?.migrated === true;
	};

	const observe = async (): Promise<MigrationState> => {
		const rows = await observer<{ id: string; shut: boolean }[]>`
			select id, shutdown_reason is not null as shut from pgconductor._private_orchestrators
		`;
		const [lock] = await observer<{ locked: boolean }[]>`
			select exists (
				select 1 from pg_locks
				-- clones of one template have the same table oids, so a lock may be another database's
				where database = (select oid from pg_database where datname = current_database())
					and relation = 'pgconductor._private_orchestrators'::regclass
					and mode = 'ShareLock' and granted
			) as locked
		`;
		const present = new Map(rows.map((r) => [r.id, r.shut]));
		const live = OLD.filter((name) => {
			const id = olderOf(name).id;
			return id !== null && present.has(id);
		});
		const shut: Record<string, JsonValue> = { "...": true };
		for (const name of live) shut[name] = present.get(olderOf(name).id || "") === true;
		return {
			phase: Object.fromEntries(OLD.map((name) => [name, olderOf(name).phase])),
			row: Object.fromEntries(OLD.map((name) => [name, live.includes(name)])),
			shut,
			regReply: Object.fromEntries(OLD.map((name) => [name, olderOf(name).regReply])),
			deadRows: rows.length - live.length,
			mphase,
			locked: lock?.locked === true,
			migrated: await migratedNow(),
			lateClaim,
		};
	};

	// _private_remove_orchestrators(p_max_age) for one row: the test ages it, recovery deletes it
	const recover = async (id: string) => {
		await observer`
			update pgconductor._private_orchestrators
			set last_heartbeat_at = clock_timestamp() - interval '1 hour'
			where id = ${id}::uuid
		`;
		await older.recoverStaleOrchestrators({ maxAge: "30 minutes" });
	};

	const commit = async () => {
		await migrationLock.commit();
		const p = applies.at(-1);
		if (!p || (await p.result.promise) !== "applied") throw new Error("migration not applied");
		await migrating;
		mphase = "done";
	};

	const drivers: Record<string, Driver<MigrationState>> = {
		Sweep: async () => {
			const p = await next(sweeps);
			p.gate.open();
			await p.result.promise;
			mphase = "count";
		},
		Count: async () => {
			const p = await next(counts);
			p.gate.open();
			mphase = (await p.result.promise) > 0 ? "sweep" : "lock";
		},
		// applyMigration up to the check: it either waits in the migration's SQL for the test's
		// advisory lock (the check passed) or returns busy. Only the share lock of the first is
		// observable; the state between the lock and the check is inside its transaction
		LockShare: async () => {
			const p = await next(applies);
			p.gate.open();
			let returned = false;
			const settled = () => {
				returned = true;
			};
			p.result.promise.then(settled, settled);
			await pollUntil(async () => {
				if (returned) return true;
				const [row] = await observer<{ waiting: boolean }[]>`
					select exists (
						select 1 from pg_stat_activity
						where ${migrationLock.pid}::integer = any(pg_blocking_pids(pid))
					) as waiting
				`;
				return row?.waiting === true;
			});
			outcome = returned ? "busy" : "migrate";
			mphase = "check";
			if (returned && (await p.result.promise) !== "busy") throw new Error("applied unexpectedly");
			if (outcome === "migrate") return;
			// the busy transaction took the lock and rolled back before anyone could read it
			const { phase, row, shut, regReply, deadRows, migrated, lateClaim } = await observe();
			return { phase, row, shut, regReply, deadRows, mphase, migrated, lateClaim };
		},
		Check: async () => {
			mphase = outcome === "migrate" ? "migrate" : "sweep";
		},
		Commit: commit,
		// a restarted process: a new incarnation runs ensureLatest() of the older version
		Start: async ({ params }) => {
			const o = olderOf(paramName(params));
			const { shouldShutdown } = await new SchemaManager(older, { logger: silent }).ensureLatest(
				signal,
			);
			o.id = crypto.randomUUID();
			o.phase = shouldShutdown ? "down" : "starting";
		},
		Register: async ({ params }) => {
			await register(olderOf(paramName(params)));
		},
		// a shutdown reason throws before any worker starts
		RegisterReply: async ({ params }) => {
			const o = olderOf(paramName(params));
			o.phase = o.regReply ? "cleanup" : "running";
		},
		// the response was lost; the retry is a later Register with the same id
		LoseRegisterReply: async ({ params }) => {
			olderOf(paramName(params)).phase = "starting";
		},
		Claim: async ({ params }) => {
			const o = olderOf(paramName(params));
			await conductor.invoke({ name: "work" }, {});
			const { executions } = await older.getExecutions({
				orchestratorId: o.id || "",
				queueName: "default",
				batchSize: 1,
				taskKeys: ["work"],
			});
			if (executions.length !== 1) throw new Error(`${paramName(params)} claimed nothing`);
			lateClaim = lateClaim || (await migratedNow());
		},
		// a heartbeat that finds no row or reports a shutdown reason aborts
		Heartbeat: async ({ params }) => {
			const o = olderOf(paramName(params));
			const beat = await older.orchestratorHeartbeat({ orchestratorId: o.id || "" });
			if (beat && !beat.shutdown_reason)
				throw new Error("the heartbeat reported no reason to stop");
			o.phase = "draining";
		},
		StopWorkers: async ({ params }) => {
			olderOf(paramName(params)).phase = "cleanup";
		},
		Cleanup: async ({ params }) => {
			const o = olderOf(paramName(params));
			await older.orchestratorShutdown({ orchestratorId: o.id || "" });
			o.phase = "down";
		},
		// the process dies: its row, if any, belongs to no running incarnation any more
		Crash: async ({ params }) => {
			const o = olderOf(paramName(params));
			o.phase = "down";
			o.id = null;
		},
		RecoverDead: async () => {
			const current = new Set(OLD.map((name) => olderOf(name).id));
			const rows = await observer<{ id: string }[]>`
				select id from pgconductor._private_orchestrators order by id
			`;
			const dead = rows.find((r) => !current.has(r.id));
			if (!dead) throw new Error("no dead row");
			await recover(dead.id);
		},
		RecoverLive: async ({ params }) => {
			const id = olderOf(paramName(params)).id;
			if (!id) throw new Error("no row");
			await recover(id);
		},
	};

	const registerBlocked = async (name: string): Promise<{ registered: Promise<void> }> => {
		const registering = register(olderOf(name));
		registering.catch(() => {});
		await pollUntil(async () => {
			const [row] = await observer<{ blocked: boolean }[]>`
				select exists (
					select 1 from pg_stat_activity
					where datname = current_database() and wait_event_type = 'Lock'
						and query like '%insert into pgconductor._private_orchestrators%'
				) as blocked
			`;
			return row?.blocked === true;
		});
		return { registered: registering };
	};

	const cleanup = async () => {
		await migrationLock.rollback().catch(() => {});
		vi.useRealTimers();
		await Promise.all([olderSql.end(), migratorSql.end(), observer.end()]);
	};

	return { drivers, observe, cleanup, registerBlocked };
}

async function runMigration(
	steps: Step[],
	how: typeof replay | typeof drive = replay,
): Promise<TraceRecorder<MigrationState>> {
	const h = await migrationHarness();
	try {
		return await how(steps, h);
	} finally {
		await h.cleanup();
	}
}

describe("BreakingMigration", () => {
	describe("conformance", () => {
		// An older orchestrator crashes and is restarted by its platform while the migration waits:
		// a later sweep signals it, it stops, and only then does the migration commit
		test("an older orchestrator restarted during the wait is signalled and the migration waits for it", async () => {
			const actions = [
				"Init",
				"Sweep",
				"Count",
				"Crash(o1)",
				"RecoverDead",
				"Start(o1)",
				"Register(o1)",
				"RegisterReply(o1)",
				"Heartbeat(o2)",
				"StopWorkers(o2)",
				"Cleanup(o2)",
				"Claim(o1)",
				"Sweep",
				"Count",
				"Heartbeat(o1)",
				"StopWorkers(o1)",
				"Cleanup(o1)",
				"Sweep",
				"Count",
				"LockShare",
				"Check",
				"Commit",
				"Start(o2)",
			];
			const trace = await runMigration(stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.observations[7]?.state.phase.o1).toBe("running");
			expect(trace.last()).toMatchObject({
				migrated: true,
				lateClaim: false,
				phase: { o1: "down", o2: "down" },
			});
			expectConforms(conform({ ...BREAKING, trace, name: "migration-restart" }));
			// the migration holds the share lock, which NoShareLock.cfg never takes
			expectDoesNotConform(conform({ ...NO_SHARE_LOCK, trace }));
		}, 120000);

		// A restarted older orchestrator registers while the migration holds the share lock: its
		// insert waits for the commit, then reads the new migration and reports
		// newer_migration_detected
		test("an older orchestrator registering while the migration holds the share lock stops", async () => {
			const h = await migrationHarness();
			try {
				const prefix = [
					"Init",
					"Sweep",
					"Count",
					"Heartbeat(o1)",
					"StopWorkers(o1)",
					"Cleanup(o1)",
					"Heartbeat(o2)",
					"StopWorkers(o2)",
					"Cleanup(o2)",
					"Sweep",
					"Count",
					"LockShare",
					"Check",
					"Start(o1)",
				];
				const trace = await drive(stepsOf(prefix), h);
				expect(trace.last()).toMatchObject({ locked: true, mphase: "migrate" });

				const { registered } = await h.registerBlocked("o1");
				await h.drivers.Commit?.(stepCall("Commit"));
				await registered;
				// Commit and Register(o1) are read after both: the insert commits right after the
				// migration, and Register changes none of the variables Commit's observation holds
				const after = await h.observe();
				const { migrated, locked, mphase, deadRows, lateClaim } = after;
				trace.push(
					{
						migrated,
						locked,
						mphase,
						deadRows,
						lateClaim,
						phase: { "...": true },
						row: { "...": true },
						shut: { "...": true },
						regReply: { "...": true },
					},
					"Commit",
				);
				trace.push(after, "Register", ["o1"]);
				for (const label of ["RegisterReply(o1)", "Cleanup(o1)"]) {
					const call = stepCall(label);
					await h.drivers[call.action]?.(call);
					trace.push(await h.observe(), call.action, call.params);
				}

				expect(after.regReply.o1).toBe(true);
				expect(trace.last()).toMatchObject({
					migrated: true,
					phase: { o1: "down" },
					row: { o1: false },
				});
				expectConforms(conform({ ...BREAKING, trace, name: "migration-register-blocked" }));
				expectDoesNotConform(conform({ ...NO_SHARE_LOCK, trace }));
			} finally {
				await h.cleanup();
			}
		}, 120000);
	});

	describe("replay", () => {
		// NoShareLock.cfg's counterexample, taken on the design the code has: the share lock makes
		// Register(o1) wait for the commit, so in BreakingMigration.cfg it comes after Commit and
		// reports newer_migration_detected
		test("the no-share-lock counterexample ends with the older orchestrator stopping", async () => {
			const cex = counterexample(NO_SHARE_LOCK);
			const labels = cex.steps.map(stepLabel);
			expect(labels).toEqual([
				"Init",
				"Sweep",
				"Crash(o1)",
				"RecoverDead",
				"Start(o1)",
				"RecoverLive(o2)",
				"Count",
				"LockShare",
				"Check",
				"Register(o1)",
				"Commit",
				"RegisterReply(o1)",
			]);
			const reordered = [
				...labels.slice(0, 9),
				"Commit",
				"Register(o1)",
				"RegisterReply(o1)",
				"Cleanup(o1)",
				"Heartbeat(o2)",
			];
			const steps = behaviorOf({ ...BREAKING, actions: stepsOf(reordered) });

			const trace = await runMigration(steps);

			expect(trace.observations[10]?.state.regReply.o1).toBe(true);
			expect(trace.last()).toMatchObject({
				migrated: true,
				lateClaim: false,
				phase: { o1: "down", o2: "draining" },
			});
			expectConforms(conform({ ...BREAKING, trace, name: "replay-no-share-lock" }));
		}, 120000);

		test("simulated behaviours replay on the real code", async () => {
			const behaviors = simulate({ ...BREAKING, num: 4, depth: 30, seed: 11 });
			const labels = behaviors.map((steps) => steps.map(stepLabel).join(" "));
			expect(labels.some((l) => l.includes("Commit"))).toBe(true);
			expect(labels.some((l) => l.includes("Start("))).toBe(true);

			for (const [i, steps] of behaviors.entries()) {
				const trace = await runMigration(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...BREAKING, trace, name: `replay-migration-${i}` }));
			}
		}, 300000);
	});
});

// ---------------------------------------------------------------------------------------------
// StaleRecovery.tla

const STALE = { model: "orchestrators", spec: "StaleRecovery.tla" };
const CYCLE_DEFAULT = { ...STALE, config: "CycleDefault.cfg" };
// One model tick of fake time. Real time passes while the test runs; it must stay under half a
// tick between two writes of a row, which a long tick makes sure of
const TICK = 600_000;

type StaleState = {
	st: Record<string, JsonValue>;
	row: Record<string, JsonValue>;
	age: Record<string, JsonValue>;
};

type Beat = {
	send: Gate;
	commit: Gate;
	reply: Gate;
	phase: "called" | "sent" | "committed" | "failed";
	fail: boolean;
	done: Deferred<void>;
};

type Recovery = { gate: Gate; done: Deferred<boolean> };

type Node = {
	name: string;
	orchestrator: Orchestrator;
	client: DatabaseClient;
	started: boolean;
	crashed: boolean;
	recovered: boolean;
	beat: Beat | null;
	recovery: Recovery | null;
};

type StaleHarness = {
	drivers: Record<string, Driver<StaleState>>;
	observe: () => Promise<StaleState>;
	cleanup: () => Promise<void>;
};

type Nodes = { names: string[]; running: string[]; staleTicks: number };

async function staleHarness(options: Nodes): Promise<StaleHarness> {
	const db = await pool.child();
	// no lifetime timers: fake time moves hours, and a connection that ends reopens on a fake timer
	const sql = connect(db.url, { max: 2 });
	const observer = connect(db.url, { max: 1 });
	await observer`select 1`;
	const definition = defineTask({ name: "idle" });
	const conductor = Conductor.create({
		pool: sql.pool,
		tasks: TaskSchemas.fromSchema([definition]),
		context: {},
		logger: silent,
	});
	await conductor.ensureInstalled();
	const task = conductor.createTask(definition, { invocable: true }, async () => {});

	let dbUp = true;
	let finishing = false;
	const halfTick = TICK / 2;

	// a commit happens in the middle of its tick: the row is moved half a tick forward
	const centre = (id: string) => observer`
		update pgconductor._private_orchestrators
		set last_heartbeat_at = last_heartbeat_at + ${halfTick}::float8 * interval '1 millisecond'
		where id = ${id}::uuid
	`;

	const nodes = new Map<string, Node>();
	for (const name of options.names) {
		const client = new DatabaseClient({ pool: sql.pool, logger: silent });
		const node: Node = {
			name,
			orchestrator: Orchestrator.create({
				conductor,
				tasks: [task],
				heartbeatIntervalMs: TICK,
				staleAfterMs: options.staleTicks * TICK,
				handleSignals: false,
				defaultWorker: { pollIntervalMs: TICK },
			}),
			client,
			started: false,
			crashed: false,
			recovered: false,
			beat: null,
			recovery: null,
		};
		nodes.set(name, node);

		intercept(client, "registerOrchestrator", {
			after: async ([args]) => {
				await centre(args.orchestratorId);
			},
		});
		intercept(client, "orchestratorHeartbeat", {
			around: async ([args], call) => {
				if (finishing) throw new Error("the test finished");
				const beat: Beat = {
					send: new Gate(),
					commit: new Gate(),
					reply: new Gate(),
					phase: "called",
					fail: false,
					done: new Deferred<void>(),
				};
				node.beat = beat;
				await beat.send.wait();
				if (finishing || node.crashed) throw new Error("the test finished");
				beat.phase = "sent";
				await beat.commit.wait();
				if (finishing) throw new Error("the test finished");
				if (beat.fail) {
					beat.phase = "failed";
					beat.done.resolve();
					await beat.reply.wait();
					node.beat = null;
					throw new Error("connection refused (the test's outage)");
				}
				const result = await call();
				if (result) await centre(args.orchestratorId);
				beat.phase = "committed";
				beat.done.resolve();
				await beat.reply.wait();
				if (finishing) throw new Error("the test finished");
				node.beat = null;
				node.recovered = !result;
				return result;
			},
		});
		intercept(client, "recoverStaleOrchestrators", {
			around: async (_args, call) => {
				const recovery: Recovery = { gate: new Gate(), done: new Deferred<boolean>() };
				node.recovery = recovery;
				await recovery.gate.wait();
				try {
					if (finishing) throw new Error("the test finished");
					if (!dbUp) throw new Error("connection refused (the test's outage)");
					await call();
					recovery.done.resolve(true);
				} catch (error) {
					recovery.done.resolve(false);
					throw error;
				} finally {
					node.recovery = null;
				}
			},
		});
	}
	// A heartbeat the test holds back for a third of the stale age is sent again on a connection of its
	// own. The model has one statement per heartbeat, so that one never gets through
	const spare = new DatabaseClient({ pool: sql.pool, logger: silent });
	intercept(spare, "orchestratorHeartbeat", {
		around: async () => {
			throw new Error("the test answers only the first heartbeat");
		},
	});
	const nodeOf = (name: string): Node => {
		const node = nodes.get(name);
		if (!node) throw new Error(`no orchestrator ${name}`);
		return node;
	};

	// both connections open before time is faked
	await Promise.all([sql`select pg_sleep(0.05)`, sql`select pg_sleep(0.05)`]);
	vi.useFakeTimers();

	const start = async (node: Node) => {
		// heartbeats run on the client the test intercepts
		conductor.db.withOwnConnection = () => node.client;
		let done = false;
		const starting = node.orchestrator.start();
		const finished = () => {
			done = true;
		};
		starting.then(finished, finished);
		await pollUntil(() => {
			vi.advanceTimersByTime(0);
			return done;
		});
		await within(starting, `starting ${node.name}`);
		conductor.db.withOwnConnection = () => spare;
		node.started = true;
	};
	for (const name of options.running) await start(nodeOf(name));

	const observe = async (): Promise<StaleState> => {
		const rows = await observer<{ id: string; age_ms: number }[]>`
			select id, extract(epoch from clock_timestamp() - last_heartbeat_at)::float8 * 1000 as age_ms
			from pgconductor._private_orchestrators
		`;
		const ages = new Map(rows.map((r) => [r.id, r.age_ms]));
		const st: Record<string, JsonValue> = {};
		const row: Record<string, JsonValue> = {};
		const age: Record<string, JsonValue> = { "...": true };
		for (const node of nodes.values()) {
			const ms = ages.get(node.orchestrator.info.id);
			row[node.name] = ms !== undefined;
			if (ms !== undefined) {
				age[node.name] = Math.min(Math.floor((ms + halfTick) / TICK), options.staleTicks + 1);
			}
			st[node.name] = !node.started
				? "idle"
				: node.crashed
					? "crashed"
					: node.recovered
						? "stopped"
						: node.recovery
							? "rec"
							: node.beat && node.beat.phase !== "called"
								? "hb"
								: "wait";
		}
		return { st, row, age };
	};

	const beatOf = (node: Node): Beat => {
		if (!node.beat) throw new Error(`${node.name} has no heartbeat in flight`);
		return node.beat;
	};

	const recover = async (node: Node, expected: boolean) => {
		await pollUntil(() => node.recovery !== null);
		const recovery = node.recovery;
		if (!recovery) throw new Error("no recovery");
		recovery.gate.open();
		const succeeded = await within(recovery.done.promise, `${node.name}'s recovery`);
		if (succeeded !== expected) {
			throw new Error(`${node.name}'s recovery ${succeeded ? "succeeded" : "failed"}`);
		}
		await settle();
	};

	const drivers: Record<string, Driver<StaleState>> = {
		// fake time and the database's ages move one tick
		Tick: async () => {
			await observer`
				update pgconductor._private_orchestrators
				set last_heartbeat_at = last_heartbeat_at - ${TICK}::float8 * interval '1 millisecond'
			`;
			vi.advanceTimersByTime(TICK);
			await settle();
		},
		Register: async ({ params }) => {
			await start(nodeOf(paramName(params)));
		},
		SendHeartbeat: async ({ params }) => {
			const node = nodeOf(paramName(params));
			await pollUntil(() => node.beat?.phase === "called");
			beatOf(node).send.open();
			await pollUntil(() => node.beat?.phase === "sent");
		},
		CommitHeartbeat: async ({ params }) => {
			const beat = beatOf(nodeOf(paramName(params)));
			beat.commit.open();
			await within(beat.done.promise, "the heartbeat");
		},
		FailHeartbeat: async ({ params }) => {
			const beat = beatOf(nodeOf(paramName(params)));
			beat.fail = true;
			beat.commit.open();
			await within(beat.done.promise, "the heartbeat");
		},
		CancelHeartbeat: async () => {
			throw new Error("the heartbeat deadline is real time and cannot be forced here");
		},
		HeartbeatReply: async ({ params }) => {
			const node = nodeOf(paramName(params));
			beatOf(node).reply.open();
			await pollUntil(() => node.beat === null || node.beat.phase === "called");
			await settle();
		},
		Recover: async ({ params }) => recover(nodeOf(paramName(params)), true),
		FailRecover: async ({ params }) => recover(nodeOf(paramName(params)), false),
		Crash: async ({ params }) => {
			nodeOf(paramName(params)).crashed = true;
		},
		DbDown: async () => {
			dbUp = false;
		},
		DbUp: async () => {
			dbUp = true;
		},
	};

	const cleanup = async () => {
		finishing = true;
		for (const node of nodes.values()) {
			node.beat?.send.open();
			node.beat?.commit.open();
			node.beat?.reply.open();
			node.recovery?.gate.open();
		}
		try {
			for (const node of nodes.values()) {
				if (node.started) await node.orchestrator.stop();
			}
		} finally {
			vi.useRealTimers();
			await Promise.all([sql.end(), observer.end()]);
		}
	};

	return { drivers, observe, cleanup };
}

const MAIN_NODES: Nodes = { names: ["a", "b", "c"], running: ["a", "b"], staleTicks: 6 };
const PAIR_NODES: Nodes = { names: ["a", "c"], running: ["a"], staleTicks: 6 };

async function runStale(
	nodes: Nodes,
	steps: Step[],
	how: typeof replay | typeof drive = replay,
): Promise<TraceRecorder<StaleState>> {
	const h = await staleHarness(nodes);
	try {
		return await how(steps, h);
	} finally {
		await h.cleanup();
	}
}

/** One heartbeat answered in the same tick */
function beat(o: string): string[] {
	return [`SendHeartbeat(${o})`, `CommitHeartbeat(${o})`, `HeartbeatReply(${o})`];
}

// Behaviours the code can be forced into. The heartbeat's deadline (staleAfterMs) and the
// recovery's (what is left of a third of the stale age after its heartbeat was sent) are real
// timers, which fake time does not reach: no heartbeat is cancelled, no recovery fails while the
// database is up, and a recovery whose heartbeat replied a third of the stale age after it was sent
// is already past its deadline, so it cannot succeed
function forcible(steps: Step[], cycleLimit: number): boolean {
	const recFrom = new Map<string, number>();
	return steps.every((step, i) => {
		const before = steps[i - 1]?.state;
		const [param] = step.params;
		const name = param?.kind === "model" ? param.name : "";
		if (step.action === "CancelHeartbeat") return false;
		const up = before?.dbUp;
		if (step.action === "FailRecover" && up?.kind === "bool" && up.value) return false;
		const st = at(step.state.st, name);
		const cur = at(step.state.cur, name);
		if (step.action === "HeartbeatReply" && st?.kind === "string" && st.value === "rec") {
			recFrom.set(name, cur?.kind === "int" ? cur.value : 0);
		}
		if (step.action === "Recover") return (recFrom.get(name) || 0) < cycleLimit;
		return true;
	});
}

describe("StaleRecovery", () => {
	describe("conformance", () => {
		// b crashes; c registers just before an outage that only a's heartbeat hits, so c never
		// fails, and when c has been live for the stale age it recovers b and leaves a alone
		test("an outage only one orchestrator hits: the other recovers the crashed one, not it", async () => {
			const tick = (os: string[]) => ["Tick", ...os.flatMap(beat)];
			const actions = [
				"Init",
				"Crash(b)",
				...tick(["a"]),
				"Register(c)",
				"Tick",
				"SendHeartbeat(a)",
				"DbDown",
				"FailHeartbeat(a)",
				"DbUp",
				"HeartbeatReply(a)",
				...beat("c"),
				...Array.from({ length: 4 }, () => tick(["a", "c"])).flat(),
				// c has been live for the stale age: it recovers b (7 ticks old), not a
				...tick(["a"]),
				...beat("c"),
				"Recover(c)",
			];
			const trace = await runStale(MAIN_NODES, stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.last()).toMatchObject({
				st: { a: "wait", b: "crashed", c: "wait" },
				row: { a: true, b: false, c: true },
			});
			expectConforms(conform({ ...STALE, trace, name: "stale-outage" }));
			// with the earlier rule and least ratio, c recovers at its first heartbeats
			expectDoesNotConform(conform({ ...STALE, config: "MinStaleAfter.cfg", trace }));
		}, 180000);

		// two heartbeats that each take a tick (no longer than the interval) make a cycle of three
		// ticks, longer than a third of the stale age: the orchestrator waits the stale age again,
		// where the earlier rule goes on recovering
		test("a slow cycle restarts the stale age", async () => {
			const tick = ["Tick", ...beat("a")];
			const slow = ["Tick", "SendHeartbeat(a)", "CommitHeartbeat(a)", "Tick", "HeartbeatReply(a)"];
			const actions = [
				"Init",
				...Array.from({ length: 6 }, () => tick).flat(),
				"Recover(a)",
				// a cycle of two ticks: still live for the stale age
				...slow,
				"Recover(a)",
				// from the send before to this reply: three ticks
				...slow,
			];
			const trace = await runStale(PAIR_NODES, stepsOf(actions), drive);

			expect(trace.actions()).toEqual(actions);
			expect(trace.observations[24]?.state.st.a).toBe("rec");
			expect(trace.observations[30]?.state.st.a).toBe("rec");
			expect(trace.last()?.st.a).toBe("wait");
			expectConforms(conform({ ...CYCLE_DEFAULT, trace, name: "stale-slow-cycle" }));
			expectDoesNotConform(conform({ ...STALE, config: "SlowRoundTrips.cfg", trace }));
		}, 180000);
	});

	describe("replay", () => {
		// MinStaleAfter.cfg's counterexample on the design the code has: c's last heartbeat leaves
		// it waiting (it has not been live for the stale age), and a's next heartbeat commits
		test("the least-ratio counterexample leaves the live orchestrator its row", async () => {
			const cex = counterexample({ ...STALE, config: "MinStaleAfter.cfg" });
			expect(cex.name).toBe("HealthyKeepsRow");
			const labels = cex.steps.map(stepLabel);
			expect(labels.at(-1)).toBe("Recover(c)");
			const steps = behaviorOf({
				...STALE,
				actions: stepsOf([...labels.slice(0, -1), ...beat("a")]),
			});

			const trace = await runStale(MAIN_NODES, steps);

			expect(trace.last()).toMatchObject({ st: { a: "wait", c: "wait" }, row: { a: true } });
			expectConforms(conform({ ...STALE, trace, name: "replay-min-stale-after" }));
		}, 180000);

		// SlowRoundTrips.cfg's counterexample on CycleDefault.cfg: c's slow cycle restarts its stale
		// age, so its last reply leaves it waiting and a's next heartbeat commits
		test("the slow-round-trips counterexample leaves the live orchestrator its row", async () => {
			const cex = counterexample({ ...STALE, config: "SlowRoundTrips.cfg" });
			expect(cex.name).toBe("HealthyKeepsRow");
			const labels = cex.steps.map(stepLabel);
			expect(labels.at(-1)).toBe("Recover(c)");
			const steps = behaviorOf({
				...CYCLE_DEFAULT,
				actions: stepsOf([...labels.slice(0, -1), ...beat("a")]),
			});

			const trace = await runStale(PAIR_NODES, steps);

			expect(trace.last()).toMatchObject({ st: { a: "wait", c: "wait" }, row: { a: true } });
			expectConforms(conform({ ...CYCLE_DEFAULT, trace, name: "replay-slow-round-trips" }));
		}, 180000);

		test("simulated behaviours replay on the real code", async () => {
			const main = simulate({ ...STALE, num: 30, depth: 40, seed: 5 })
				.filter((steps) => forcible(steps, 2))
				.slice(0, 2);
			const pair = simulate({ ...CYCLE_DEFAULT, num: 30, depth: 40, seed: 5 })
				.filter((steps) => forcible(steps, 2))
				.slice(0, 2);
			expect(main).toHaveLength(2);
			expect(pair).toHaveLength(2);

			for (const [i, steps] of main.entries()) {
				const trace = await runStale(MAIN_NODES, steps);
				expectConforms(conform({ ...STALE, trace, name: `replay-stale-main-${i}` }));
			}
			for (const [i, steps] of pair.entries()) {
				const trace = await runStale(PAIR_NODES, steps);
				expectConforms(conform({ ...CYCLE_DEFAULT, trace, name: `replay-stale-pair-${i}` }));
			}
		}, 600000);
	});
});
