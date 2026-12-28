// formal/cron/CronChain.tla against the real SQL of cron schedules. One driver per action of the
// model forces that step: claims (buildGetExecutions), settlement (buildReturnExecutions),
// _private_schedule_next_occurrence(), stale recovery (_private_remove_orchestrators()) and the
// removers (_private_unschedule(), _private_schedule(), _private_register_worker()) run as the
// worker and ctx.schedule() run them, at the DatabaseClient level, with fake time (db.clock).
//
// A remover is one statement, so the model's steps inside it (Lock, DeleteSnap, DeleteApply,
// CancelSnap, CancelApply, ReplaceInsert) are forced with row locks: the test holds the row the
// delete or cancel_execution() will wait for, takes the model's interleaved steps on that row
// inside the transaction holding the lock, and commits it to let the remover go on. The remover's
// writes are invisible until it commits, while the model shows them at once, so the steps inside
// it are observed as {} and the steps interleaved with it as { now, step, cancelled } (read inside
// the lock's transaction, so in commit order); every other step is observed in full on a
// connection of the test's own. No observation uses hidden steps or stuttering.
import { createSql, type Sql } from "../fixtures/sql";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { DatabaseClient, type ClaimResult, type ExecutionResult } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { QueryBuilder, type GetExecutionsArgs } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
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
	type Step,
} from "../formal/replay";
import { conform, expectConforms, expectDoesNotConform, type TraceRecorder } from "../formal/trace";
import { toJson, type JsonValue, type TlaValue } from "../formal/values";

const MODEL = { model: "cron", spec: "CronChain.tla" };
const REMOVAL_GAP = { ...MODEL, config: "RemovalGap.cfg" };
const CLOCK_RACE_REPLACE = { ...MODEL, config: "ClockRaceReplace.cfg" };
const CLOCK_RACE_REGISTER = { ...MODEL, config: "ClockRaceRegister.cfg" };

// Slot k is due at BASE + k minutes; the clock reads slot `now` at BASE + now minutes + 1s
const BASE = Date.parse("2024-01-01T12:00:00Z");
const SLOTS = [1, 2, 3, 4];
const OLD_CRON = "* * * * *";
const NEW_CRON = "*/1 * * * *";
const TASK = "report";
const QUEUE = "default";
const TASK_SPECS = [{ key: TASK, queue: QUEUE, maxAttempts: 10 }];

const slotTime = (slot: number) => new Date(BASE + slot * 60_000);
const slotSeconds = (slot: number) => (BASE + slot * 60_000) / 1000;

type State = Record<string, JsonValue>;
type Kind = "unschedule" | "register" | "replace";

// The remover's steps: observed as {} (its writes are invisible until it commits)
const REMOVER = new Set(["Lock", "DeleteSnap", "DeleteApply", "CancelSnap"]);
// The steps that commit a remover: observed in full once it returned
const COMMITS = new Set(["CancelApply", "ReplaceInsert"]);

function str(value: JsonValue | undefined): string {
	if (typeof value !== "string") throw new Error(`expected a string, got ${JSON.stringify(value)}`);
	return value;
}

function num(value: JsonValue | undefined): number {
	if (typeof value !== "number") throw new Error(`expected a number, got ${JSON.stringify(value)}`);
	return value;
}

function kindOf(steps: Step[]): Kind {
	const start = steps.find((s) => s.action === "Start");
	const param = start?.params[0];
	const kind = param ? toJson(param) : "unschedule";
	if (kind !== "unschedule" && kind !== "register" && kind !== "replace") {
		throw new Error(`unknown removal kind ${JSON.stringify(kind)}`);
	}
	return kind;
}

type Row = {
	slot: number;
	id: string;
	available: boolean;
	locked: boolean;
	completed: boolean;
	failed: boolean;
	cancelled: boolean;
	cron: string;
	step: boolean;
};

async function readRows(sql: Sql): Promise<Row[]> {
	const rows = await sql<
		{
			seconds: string;
			id: string;
			available: boolean;
			locked: boolean;
			completed: boolean;
			failed: boolean;
			cancelled: boolean;
			cron: string;
			step: boolean;
		}[]
	>`
		select split_part(e.dedupe_key, '::', 3) as seconds, e.id, e.is_available as available,
			e.locked_by is not null as locked, e.completed_at is not null as completed,
			e.failed_at is not null as failed, e.cancelled, e.cron_expression as cron,
			exists (
				select 1 from pgconductor._private_steps s
				where s.execution_id = e.id and s.key = 'pgconductor.next-occurrence'
			) as step
		from pgconductor._private_executions e
		where e.task_key = ${TASK}
	`;
	return rows.map((r) => ({
		...r,
		slot: (Number(r.seconds) * 1000 - BASE) / 60_000,
	}));
}

function stateOf(rows: Row[], now: number): State {
	const bySlot = (slot: number) => rows.find((r) => r.slot === slot);
	return {
		now,
		st: SLOTS.map((slot) => {
			const row = bySlot(slot);
			if (!row) return "none";
			if (row.completed) return "done";
			if (row.failed) return "failed";
			return row.locked ? "running" : "pending";
		}),
		def: SLOTS.map((slot) => (bySlot(slot)?.cron === NEW_CRON ? "new" : "old")),
		step: SLOTS.map((slot) => bySlot(slot)?.step === true),
		cancelled: SLOTS.map((slot) => bySlot(slot)?.cancelled === true),
	};
}

// What can be read while a remover runs: its deletes and upserts are not visible yet
function interleavedState(state: State): State {
	const { now, step, cancelled } = state;
	if (now === undefined || step === undefined || cancelled === undefined) {
		throw new Error("incomplete state");
	}
	return { now, step, cancelled };
}

type Harness = {
	drivers: Record<string, Driver<State>>;
	observe: () => Promise<State>;
	cleanup: () => Promise<void>;
};

// The window of a remover in which the steps interleaved with it run: the transaction holding
// the row the delete (DeleteSnap..DeleteApply) or cancel_execution() (CancelSnap..CancelApply)
// waits for
type Window = { phase: "delete" | "cancel"; tx: OpenTransaction; rowId: string; open: boolean };

function windowsOf(steps: Step[], from: number): { delete: boolean; cancel: boolean } {
	const at = (action: string) => steps.findIndex((s, i) => i > from && s.action === action);
	const foreign = (a: number, b: number) =>
		a >= 0 && b > a && steps.slice(a + 1, b).some((s) => s.action && !REMOVER.has(s.action));
	return {
		delete: foreign(at("DeleteSnap"), at("DeleteApply")),
		cancel: foreign(at("CancelSnap"), at("CancelApply")),
	};
}

describe("CronChain", () => {
	let pool: TestDatabasePool;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup(kind: Kind): Promise<Harness> {
		const db: TestDatabase = await pool.child();
		await db.clock.set(new Date(BASE + 1000));
		await Conductor.create({ pool: db.pool, context: {} }).ensureInstalled();
		const observer = createSql(db.url, { max: 1 });
		const removerSql = createSql(db.url, { max: 1 });
		const remover = new DatabaseClient({ pool: removerSql.pool, logger: new DefaultLogger() });
		const workers: Record<string, string> = {
			w1: await db.registerOrchestrator(),
			w2: await db.registerOrchestrator(),
		};
		const prefix = kind === "register" ? "scheduled::every-minute" : "dynamic::nightly";
		const spec = (slot: number, cron: string) => ({
			task_key: TASK,
			queue: QUEUE,
			payload: {},
			run_at: slotTime(slot),
			dedupe_key: `${prefix}::${slotSeconds(slot)}`,
			cron_expression: cron,
		});

		// Init: the first occurrence, inserted by registration or ctx.schedule()
		if (kind === "register") {
			const taken = await db.client.registerWorker({
				queueName: QUEUE,
				taskSpecs: TASK_SPECS,
				cronSchedules: [spec(1, OLD_CRON)],
				eventSubscriptions: [],
			});
			expect(taken).toEqual([]);
		} else {
			await db.client.registerWorker({
				queueName: QUEUE,
				taskSpecs: TASK_SPECS,
				cronSchedules: [],
				eventSubscriptions: [],
			});
			const placed = await db.client.scheduleCronExecution({
				spec: { ...spec(1, OLD_CRON), payload: {} },
				scheduleName: "nightly",
			});
			expect(placed).toBe(true);
		}

		const now = () => Math.floor((db.clock.now().getTime() - BASE) / 60_000);
		const observe = async () => stateOf(await readRows(observer), now());
		const held: Record<string, { id: string; token: string } | null> = { w1: null, w2: null };
		const crashed = new Set<string>();
		let nslot = 0;
		let call: Promise<void> | null = null;
		let holds: Window[] = [];

		const openWindow = () => holds.find((w) => w.open);
		// The fake time of the main connection, for statements run in a lock's transaction
		const withClock = async <T>(tx: Sql, fn: () => Promise<T>): Promise<T> => {
			const [row] = await db.sql<{ offset: string | null }[]>`
				select current_setting('pgconductor.fake_offset', true) as offset
			`;
			await tx`select set_config('pgconductor.fake_offset', ${row?.offset || ""}, true)`;
			return fn();
		};
		// A step interleaved with the remover is observed inside the lock's transaction
		const interleaved = async (): Promise<State | void> => {
			const window = openWindow();
			if (!window) return;
			return window.tx.run(async (tx) => interleavedState(stateOf(await readRows(tx), now())));
		};
		const rowAt = async (slot: number) => {
			const row = (await readRows(observer)).find((r) => r.slot === slot);
			if (!row) throw new Error(`no occurrence at slot ${slot}`);
			return row;
		};
		const isOld = (row: Row) =>
			kind === "unschedule" || (kind === "register" && row.cron !== NEW_CRON && row.slot !== nslot);
		const lockRow = async (id: string) => {
			const tx = await OpenTransaction.open(db.url);
			await tx.run(
				(sql) => sql`select 1 from pgconductor._private_executions where id = ${id} for update`,
			);
			return tx;
		};

		const startRemover = (): Promise<void> => {
			if (kind === "unschedule") {
				return remover.unscheduleCronExecution({
					taskKey: TASK,
					queue: QUEUE,
					scheduleName: "nightly",
				});
			}
			if (kind === "replace") {
				return remover
					.scheduleCronExecution({ spec: spec(nslot, NEW_CRON), scheduleName: "nightly" })
					.then((placed) => {
						if (!placed) throw new Error(`slot ${nslot} was taken`);
					});
			}
			return remover
				.registerWorker({
					queueName: QUEUE,
					taskSpecs: TASK_SPECS,
					cronSchedules: [spec(nslot, NEW_CRON)],
					eventSubscriptions: [],
				})
				.then((taken) => {
					if (taken.length > 0) throw new Error(`slots ${taken.join(", ")} were taken`);
				});
		};

		const settle = async (worker: string, result: ExecutionResult) => {
			const args = { orchestratorId: workers[worker] || "", queueName: QUEUE, results: [result] };
			const window = openWindow();
			if (!window) return db.client.returnExecutions(args);
			await window.tx.run((tx) =>
				withClock(tx, async () => {
					const settlement = new QueryBuilder().buildReturnExecutions(args);
					if (settlement) await tx.run(settlement);
				}),
			);
		};

		const drivers: Record<string, Driver<State>> = {
			Tick: async () => {
				await db.clock.advance(60_000);
				return interleaved();
			},
			// buildGetExecutions with batch size 1. The other occurrences are locked by the test while
			// it claims, so it takes the one the model names; the row a remover waits for is claimed
			// inside the transaction holding it
			Claim: async ({ params: [w, s] }) => {
				const worker = str(w);
				const target = await rowAt(num(s));
				const window = openWindow();
				const inWindow = window && window.rowId === target.id;
				const others = await OpenTransaction.open(db.url);
				let result: ClaimResult | undefined;
				try {
					await others.run(
						(sql) => sql`
							select 1 from pgconductor._private_executions
							where task_key = ${TASK} and id <> ${target.id}
							for update skip locked
						`,
					);
					const args: GetExecutionsArgs = {
						orchestratorId: workers[worker] || "",
						queueName: QUEUE,
						batchSize: 1,
						taskKeys: [TASK],
					};
					result =
						window && inWindow
							? await window.tx.run((tx) =>
									withClock(tx, async () => {
										const [claimed] = await tx.run(new QueryBuilder().buildGetExecutions(args));
										return claimed;
									}),
								)
							: await db.client.getExecutions(args);
				} finally {
					await others.rollback();
				}
				const claimed = result?.executions[0];
				if (!claimed || claimed.id !== target.id) {
					throw new Error(`${worker} claimed ${claimed?.id}, not slot ${num(s)}`);
				}
				held[worker] = { id: claimed.id, token: claimed.claim_token };
				return interleaved();
			},
			// worker.ts scheduleNextExecution: the next slot after the clock
			ScheduleNext: async ({ params: [w] }) => {
				const worker = str(w);
				const claim = held[worker];
				if (!claim) throw new Error(`${worker} holds no occurrence`);
				if (openWindow()) throw new Error("ScheduleNext waits for the remover's queue row lock");
				const next = Math.floor((db.clock.now().getTime() - BASE) / 60_000) + 1;
				await db.client.scheduleNextCronExecution({
					executionId: claim.id,
					queue: QUEUE,
					orchestratorId: workers[worker] || "",
					claimToken: claim.token,
					runAt: slotTime(next),
					dedupeKey: `${prefix}::${slotSeconds(next)}`,
				});
			},
			// the same call committing with its response lost: the retry runs it again
			ScheduleNextLost: async (step) => drivers.ScheduleNext?.(step),
			Settle: async ({ params: [w, o] }) => {
				const worker = str(w);
				const claim = held[worker];
				if (!claim) throw new Error(`${worker} holds no occurrence`);
				held[worker] = null;
				const identity = { execution_id: claim.id, task_key: TASK, claim_token: claim.token };
				const outcome = str(o);
				await settle(
					worker,
					outcome === "completed"
						? { ...identity, status: "completed", result: {} }
						: outcome === "failed"
							? { ...identity, status: "permanently_failed", error: "handler failed" }
							: { ...identity, status: "released", reschedule_in_ms: 0 },
				);
				return interleaved();
			},
			// the orchestrator dies: it takes no more steps
			Crash: async ({ params: [w] }) => {
				crashed.add(str(w));
				return interleaved();
			},
			// stale recovery removes the dead orchestrator and releases its rows
			Recover: async () => {
				const window = openWindow();
				for (const worker of crashed) {
					const id = workers[worker] || "";
					if (window) {
						await window.tx.run(
							(tx) => tx`select pgconductor._private_remove_orchestrators(p_id := ${id}::uuid)`,
						);
					} else {
						await db.sql`select pgconductor._private_remove_orchestrators(p_id := ${id}::uuid)`;
					}
				}
				return interleaved();
			},
			// the caller computes the first slot: the next one after the clock (replays may name it)
			Start: async ({ expected }) => {
				nslot = kind === "unschedule" ? 0 : now() + 1;
				if (typeof expected.nslot === "number" && expected.nslot !== nslot) {
					throw new Error(`the code computes slot ${nslot}, the model ${expected.nslot}`);
				}
			},
			// registration returns the taken slot, _private_schedule() false, and nothing changed;
			// the caller retries with the next slot
			RetrySlot: async () => {
				if (kind === "replace") {
					const placed = await remover.scheduleCronExecution({
						spec: spec(nslot, NEW_CRON),
						scheduleName: "nightly",
					});
					if (placed) throw new Error(`slot ${nslot} was not taken`);
				} else {
					const taken = await remover.registerWorker({
						queueName: QUEUE,
						taskSpecs: TASK_SPECS,
						cronSchedules: [spec(nslot, NEW_CRON)],
						eventSubscriptions: [],
					});
					if (taken.length === 0) throw new Error(`slot ${nslot} was not taken`);
				}
				nslot += 1;
			},
			// The remover's statement starts. Rows it will wait for are locked first when the steps
			// interleave with it.
			Lock: async ({ index, steps }) => {
				const windows = windowsOf(steps, index);
				const rows = (await readRows(observer)).filter(
					(r) => isOld(r) && !r.completed && !r.failed,
				);
				const neverRan = rows.filter((r) => r.available && !r.step);
				holds = [];
				if (windows.delete) {
					const [row] = neverRan;
					if (neverRan.length !== 1 || !row) throw new Error("the delete waits for one row");
					holds.push({ phase: "delete", tx: await lockRow(row.id), rowId: row.id, open: false });
				}
				if (windows.cancel) {
					const ran = rows.filter((r) => !(r.available && !r.step));
					const [row] = ran;
					if (ran.length !== 1 || !row) throw new Error("cancel_execution() waits for one row");
					holds.push({ phase: "cancel", tx: await lockRow(row.id), rowId: row.id, open: false });
				}
				call = startRemover();
				call.catch(() => {});
				return {};
			},
			DeleteSnap: async () => {
				const hold = holds.find((h) => h.phase === "delete");
				if (hold) {
					await waitForBlockedOn(observer, hold.tx.pid);
					hold.open = true;
				}
				return {};
			},
			DeleteApply: async () => {
				const hold = holds.find((h) => h.phase === "delete");
				if (hold) {
					hold.open = false;
					await hold.tx.commit();
				}
				return {};
			},
			CancelSnap: async () => {
				const hold = holds.find((h) => h.phase === "cancel");
				if (hold) {
					await waitForBlockedOn(observer, hold.tx.pid);
					hold.open = true;
				}
				return {};
			},
			CancelApply: async () => {
				const hold = holds.find((h) => h.phase === "cancel");
				if (hold) {
					hold.open = false;
					await hold.tx.commit();
				}
				await call;
				call = null;
			},
			ReplaceInsert: async () => {
				await call;
				call = null;
			},
		};

		const cleanup = async () => {
			for (const hold of holds) await hold.tx.rollback().catch(() => {});
			await call?.catch(() => {});
			await observer.end();
			await removerSql.end();
			await db.destroy();
		};

		return { drivers, observe, cleanup };
	}

	async function run(steps: Step[], how: typeof replay | typeof drive = replay) {
		const h = await setup(kindOf(steps));
		try {
			return await how(steps, h);
		} finally {
			await h.cleanup();
		}
	}

	const full = (trace: TraceRecorder<State>, i: number) => trace.observations[i]?.state;

	describe("conformance", () => {
		test("unschedule while the occurrence is claimed: the occurrence is flagged and fails", async () => {
			const actions = [
				"Init",
				"Tick",
				'Start("unschedule")',
				"Lock",
				"DeleteSnap",
				"Claim(w1,1)",
				"DeleteApply",
				"CancelSnap",
				"CancelApply",
				"ScheduleNext(w1)",
				'Settle(w1,"completed")',
			];
			const trace = await run(stepsOf(actions), drive);

			expect(full(trace, 8)).toMatchObject({ st: ["running", "none", "none", "none"] });
			expect(full(trace, 8)?.cancelled).toEqual([true, false, false, false]);
			expect(trace.last()).toMatchObject({ st: ["failed", "none", "none", "none"] });
			expectConforms(conform({ ...MODEL, trace, name: "cron-unschedule-claim" }));
			expectDoesNotConform(conform({ ...REMOVAL_GAP, trace }));
		}, 60000);

		test("unschedule while the occurrence is released: cancel_execution() fails it", async () => {
			const actions = [
				"Init",
				"Tick",
				"Claim(w1,1)",
				'Start("unschedule")',
				"Lock",
				"DeleteSnap",
				"DeleteApply",
				"CancelSnap",
				"Crash(w1)",
				"Recover",
				"CancelApply",
			];
			const trace = await run(stepsOf(actions), drive);

			// the old code left it pending and not cancelled, so its next claim continued the schedule
			expect(trace.last()).toMatchObject({ st: ["failed", "none", "none", "none"] });
			expectConforms(conform({ ...MODEL, trace, name: "cron-unschedule-release" }));
			expectDoesNotConform(conform({ ...REMOVAL_GAP, trace }));
		}, 60000);

		test("ctx.schedule() whose slot was claimed meanwhile takes the next slot", async () => {
			const actions = [
				"Init",
				'Start("replace")',
				"Tick",
				"Claim(w1,1)",
				"RetrySlot",
				"Lock",
				"DeleteSnap",
				"DeleteApply",
				"ReplaceInsert",
				"ScheduleNext(w1)",
				'Settle(w1,"completed")',
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.last()).toMatchObject({
				st: ["done", "pending", "none", "none"],
				def: ["old", "new", "old", "old"],
			});
			expectConforms(conform({ ...MODEL, trace, name: "cron-replace-claimed" }));
			expectDoesNotConform(conform({ ...CLOCK_RACE_REPLACE, trace }));
		}, 60000);

		test("registration with a changed cron while the occurrence runs takes the next slot", async () => {
			const actions = [
				"Init",
				'Start("register")',
				"Tick",
				"Claim(w1,1)",
				"ScheduleNext(w1)",
				"RetrySlot",
				"Lock",
				"DeleteSnap",
				"DeleteApply",
				"CancelSnap",
				"CancelApply",
				'Settle(w1,"completed")',
			];
			const trace = await run(stepsOf(actions), drive);

			expect(trace.last()).toMatchObject({
				st: ["failed", "pending", "none", "none"],
				def: ["old", "new", "old", "old"],
			});
			expectConforms(conform({ ...MODEL, trace, name: "cron-register-running" }));
			expectDoesNotConform(conform({ ...CLOCK_RACE_REGISTER, trace }));
		}, 60000);
	});

	describe("replay", () => {
		// Each mutation's counterexample, re-run on the design the code has. Where the fixed design
		// cannot take a step of it, the step moves to where the code puts it (said per test).
		async function replayFixed(actions: Step[]) {
			const steps = behaviorOf({ ...MODEL, actions });
			const trace = await run(steps);
			expectConforms(conform({ ...MODEL, trace }));
			return { steps, trace };
		}

		test("RemovalGap: the released occurrence fails instead of continuing the schedule", async () => {
			const cex = counterexample(REMOVAL_GAP);
			expect(cex.name).toBe("OldCancelled");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				"Tick",
				'Start("unschedule")',
				"Lock",
				"DeleteSnap",
				"Claim(w1,1)",
				"DeleteApply",
				"CancelSnap",
				"CancelApply",
				"FlagSnap",
				"Crash(w1)",
				"Recover",
				"FlagApply",
			]);
			// The fixed design has no flag statement: the release happens while cancel_execution()
			// waits for the row. The drivers cannot hold the same row for the delete and then for
			// cancel_execution() (the remover takes it in between), so the claim the delete skips
			// happens before the removal starts, which leaves the delete the same rows
			const { steps, trace } = await replayFixed(
				stepsOf([
					"Init",
					"Tick",
					"Claim(w1,1)",
					'Start("unschedule")',
					"Lock",
					"DeleteSnap",
					"DeleteApply",
					"CancelSnap",
					"Crash(w1)",
					"Recover",
					"CancelApply",
				]).slice(1),
			);
			expect(toJson(steps.at(-1)?.state.st as TlaValue)).toEqual([
				"failed",
				"none",
				"none",
				"none",
			]);
			expect(trace.last()).toMatchObject({ st: ["failed", "none", "none", "none"] });
		}, 60000);

		test("ClockRaceReplace: the claim waits for the replacement and runs the new definition", async () => {
			const cex = counterexample(CLOCK_RACE_REPLACE);
			expect(cex.name).toBe("ChainIntact");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				'Start("replace")',
				"Tick",
				"Lock",
				"DeleteSnap",
				"DeleteApply",
				"Claim(w1,1)",
				"ReplaceInsert",
			]);
			// _private_schedule() locks the occurrence, so a claim during it skips the row and claims
			// it once the replacement committed
			const { trace } = await replayFixed(
				stepsOf([
					"Init",
					'Start("replace")',
					"Tick",
					"Lock",
					"DeleteSnap",
					"DeleteApply",
					"ReplaceInsert",
					"Claim(w1,1)",
					"ScheduleNext(w1)",
				]).slice(1),
			);
			expect(trace.last()).toMatchObject({
				st: ["running", "pending", "none", "none"],
				def: ["new", "new", "old", "old"],
			});
		}, 60000);

		test("ClockRaceRegister: registration retries with the next slot and the chain goes on", async () => {
			const cex = counterexample(CLOCK_RACE_REGISTER);
			expect(cex.name).toBe("ChainIntact");
			expect(cex.steps.map(stepLabel)).toEqual([
				"Init",
				'Start("register")',
				"Tick",
				"Claim(w1,1)",
				"ScheduleNext(w1)",
				"Lock",
				"DeleteSnap",
				"DeleteApply",
				"CancelSnap",
				"CancelApply",
				'Settle(w1,"failed")',
			]);
			// The fixed design cannot take Lock with the slot taken: RetrySlot comes first
			const actions = cex.steps.slice(1).map(({ action, params }) => ({ action, params }));
			const lock = actions.findIndex((s) => s.action === "Lock");
			actions.splice(lock, 0, ...stepsOf(["RetrySlot"]));
			const { trace } = await replayFixed(actions.map((a) => ({ ...a, state: {} })));
			expect(trace.last()).toMatchObject({
				st: ["failed", "pending", "none", "none"],
				def: ["old", "new", "old", "old"],
			});
		}, 60000);

		// Behaviours the drivers cannot force on the code are skipped:
		// - a removal computing a slot later than the next one: the code computes the next slot
		// - steps interleaved with a remover outside the waits the test can create (it only pauses
		//   the delete and cancel_execution() on a row it holds), in both waits, or for a
		//   replacement (_private_schedule() locks every live occurrence first, so it never waits
		//   in the middle)
		// - a wait on several rows (the order the remover visits them in is not the model's)
		function forcible(steps: Step[]): boolean {
			const kind = kindOf(steps);
			const value = (step: Step | undefined, name: string) => {
				const v = step?.state[name];
				return v ? toJson(v) : null;
			};
			for (const [i, step] of steps.entries()) {
				if (step.action === "Start" && kind !== "unschedule") {
					if (value(step, "nslot") !== num(value(step, "now")) + 1) return false;
				}
				if (step.action !== "Lock") continue;
				const end = steps.findIndex((s, j) => j > i && s.action && COMMITS.has(s.action));
				const commit = end < 0 ? steps.length : end;
				const between = steps.slice(i + 1, commit);
				const foreign = between.filter((s) => s.action && !REMOVER.has(s.action));
				if (foreign.length === 0) continue;
				if (kind === "replace") return false;
				const windows = windowsOf(steps, i);
				if (windows.delete && windows.cancel) return false;
				const window = windows.delete
					? ["DeleteSnap", "DeleteApply"]
					: ["CancelSnap", "CancelApply"];
				const a = steps.findIndex((s, j) => j > i && s.action === window[0]);
				const b = steps.findIndex((s, j) => j > i && s.action === window[1]);
				if (foreign.some((s) => !(steps.indexOf(s) > a && steps.indexOf(s) < b))) return false;
				const before = steps[i - 1];
				const st = value(before, "st");
				const def = value(before, "def");
				const ran = value(before, "step");
				const nslot = num(value(steps[i], "nslot"));
				if (!Array.isArray(st) || !Array.isArray(def) || !Array.isArray(ran)) return false;
				const old = SLOTS.filter(
					(slot) =>
						def[slot - 1] === "old" &&
						(st[slot - 1] === "pending" || st[slot - 1] === "running") &&
						!(kind === "register" && slot === nslot),
				);
				const neverRan = old.filter((slot) => st[slot - 1] === "pending" && ran[slot - 1] !== true);
				const waitedFor = windows.delete
					? neverRan
					: old.filter((slot) => !neverRan.includes(slot));
				if (waitedFor.length !== 1) return false;
			}
			return true;
		}

		test("simulated behaviours replay on the real code", async () => {
			const behaviors = simulate({ ...MODEL, num: 1000, depth: 24, seed: 7 })
				.filter((steps) => steps.length > 12)
				.filter(forcible);
			// steps taken while the remover waits for a row the test holds
			const interleaving = (steps: Step[]) => {
				const lock = steps.findIndex((s) => s.action === "Lock");
				const w = lock < 0 ? { delete: false, cancel: false } : windowsOf(steps, lock);
				return w.delete || w.cancel;
			};
			const picked = [
				...behaviors.filter((s) => kindOf(s) === "unschedule").slice(0, 2),
				...behaviors.filter((s) => kindOf(s) === "register").slice(0, 2),
				...behaviors.filter((s) => kindOf(s) === "replace").slice(0, 2),
				...behaviors.filter(interleaving).slice(0, 3),
			];
			expect(picked.length).toBe(9);

			for (const [i, steps] of picked.entries()) {
				// replay() throws at the first variable that differs from the model's
				const trace = await run(steps);
				expect(trace.observations).toHaveLength(steps.length);
				expectConforms(conform({ ...MODEL, trace, name: `cron-simulated-${i}` }));
			}
		}, 600000);
	});
});
