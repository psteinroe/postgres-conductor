import type { Sql } from "postgres";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import type { ExecutionResult } from "../../src/database-client";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

// Settlement has two forms, which differ in how they find the settled rows (`byId`). Both settle the
// same random states here, each in a transaction that is rolled back, and must leave every table
// the same.

const SEEDS = 60;
const EXECUTIONS = 30;
const OWNER = "00000000-0000-7000-8000-00000000000a";
const OTHER_OWNER = "00000000-0000-7000-8000-00000000000b";
const NOW = "2026-01-01T00:00:00Z";
const TASKS = ["kept", "removed", "dead", "dead-removed", "once", "no-row"];

let pool: TestDatabasePool;
let db: TestDatabase;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
	db = await pool.child();
	await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
	// One instant, so that times do not depend on when a statement ran
	await db.sql.unsafe(`
		create or replace function pgconductor._private_current_time() returns timestamptz
		language sql volatile as $$ select '${NOW}'::timestamptz $$
	`);
	await db.sql`insert into pgconductor._private_queues (name) values ('default'), ('other') on conflict do nothing`;
	await db.sql`
		insert into pgconductor._private_tasks
			(key, queue, max_attempts, remove_on_complete_days, remove_on_fail_days, dead_letter_queue, dead_letter_task_key)
		values
			('kept', 'default', 3, null, null, null, null),
			('removed', 'default', 2, 0, 0, null, null),
			('dead', 'default', 2, 7, 7, 'other', 'letters'),
			('dead-removed', 'default', 1, 0, 0, 'other', null),
			('once', 'default', 1, null, null, null, null),
			('parent', 'default', 3, null, null, 'other', 'letters'),
			('parent', 'other', 3, null, 0, null, null),
			('actor', 'default', 3, null, null, null, null),
			('actor', 'other', 3, null, null, null, null)
	`;
}, 60_000);

afterAll(async () => {
	await pool?.destroy();
});

// mulberry32
function random(seed: number) {
	let a = seed;
	const next = () => {
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
	return {
		chance: (p: number) => next() < p,
		int: (n: number) => Math.floor(next() * n),
		pick: <T>(items: readonly T[]): T => {
			for (const item of items.slice(Math.floor(next() * items.length))) return item;
			throw new Error("nothing to pick");
		},
	};
}

type Row = Record<string, string | number | boolean | null | object>;

function generate(seed: number) {
	const r = random(seed);
	let ids = 0;
	const uuid = () => `00000000-0000-7000-9000-${String(++ids).padStart(12, "0")}`;
	const executions: Row[] = [];
	const subscriptions: Row[] = [];
	const signals: Row[] = [];
	const results: ExecutionResult[] = [];

	const execution = (row: Row): Row & { id: string } => {
		const full = { id: uuid(), queue: "default", payload: { n: ids }, run_at: NOW, ...row };
		executions.push(full);
		return full;
	};
	const running = (owner: string) => ({
		locked_by: owner,
		locked_at: NOW,
		claim_token: uuid(),
		attempts: 1 + r.int(3),
	});
	const wait = (id: string, queue: string, fields: Row) =>
		subscriptions.push({
			id: uuid(),
			task_key: "parent",
			queue,
			required_field_count: 0,
			kind: "execution_wait",
			execution_id: id,
			...fields,
		});
	const actors = [0, 1, 2].map((n) => {
		const queue = r.pick(["default", "other"]);
		execution({
			task_key: "actor",
			queue,
			key: `actor-${n}`,
			run_at: "infinity",
			waiting_step_key: "pgconductor.idle",
		});
		return { task_key: "actor", queue, key: `actor-${n}` };
	});
	actors.push({ task_key: "actor", queue: "default", key: "nobody" });

	const claimed: (Row & { id: string })[] = [];
	for (let n = 0; n < EXECUTIONS; n++) {
		const row = execution({
			task_key: r.pick(TASKS),
			...running(OWNER),
			group: r.pick([null, "g"]),
			trace_context: r.pick([null, { traceparent: "t" }]),
			metadata: r.pick([null, { tenant: n }]),
		});
		claimed.push(row);
		if (r.chance(0.15)) Object.assign(row, { cancelled: true, last_error: r.pick([null, "stop"]) });

		const queue = r.pick(["default", "other"]);
		const relation = r.int(6);
		if (relation === 0) {
			// Awaited by a parent, which may be awaited itself
			const parent = execution({
				task_key: "parent",
				queue,
				attempts: 1,
				run_at: "infinity",
				waiting_on_execution_id: row.id,
				waiting_step_key: "child",
			});
			row.parent_execution_id = parent.id;
			if (r.chance(0.5)) {
				const grandparent = execution({
					task_key: "parent",
					attempts: 1,
					run_at: "infinity",
					waiting_on_execution_id: parent.id,
					waiting_step_key: "child",
				});
				parent.parent_execution_id = grandparent.id;
			}
		} else if (relation === 1) {
			// Its parent waits no more: an orphan, unless it is linked
			const parent = r.pick([...claimed, execution({ task_key: "parent", queue })]);
			if (parent !== row) row.parent_execution_id = parent.id;
			row.cancel_with_parent = parent !== row && r.chance(0.5);
		} else if (relation === 2) {
			for (let c = r.int(3); c >= 0; c--) {
				execution({
					task_key: "kept",
					queue: r.pick(["default", "other"]),
					parent_execution_id: row.id,
					cancel_with_parent: true,
					...(r.chance(0.3) ? running(OTHER_OWNER) : {}),
				});
			}
		}
		if (r.chance(0.25)) {
			const waiter = execution({
				task_key: "parent",
				queue,
				run_at: "infinity",
				waiting_step_key: "race",
			});
			wait(waiter.id, queue, { step_key: "outcome", awaited_execution_id: row.id });
			row.result_waiters = [{ execution_id: waiter.id, queue, step_key: "outcome" }];
		}
		if (r.chance(0.25)) row.on_settled = { signal: r.pick(actors) };
		if (r.chance(0.2)) {
			subscriptions.push({
				id: uuid(),
				event_key: "event",
				task_key: row.task_key || "",
				queue: "default",
				required_field_count: 0,
				kind: "execution_listen",
				execution_id: row.id,
				step_key: "pgconductor.listen:event",
			});
		}
		if (r.chance(0.35)) {
			const count = 1 + r.int(3);
			row.signal_count = count;
			for (let s = 0; s < count; s++) {
				signals.push({
					execution_id: row.id,
					queue: "default",
					id: `signal-${s}`,
					name: r.pick(["heard", "unheard"]),
					payload: { s },
					deliver_at: r.pick([null, null, "2025-12-31T00:00:00Z", "2026-01-02T00:00:00Z"]),
					delivered_at: r.pick([null, NOW]),
				});
			}
		}

		const base = {
			execution_id: row.id,
			task_key: String(row.task_key),
			claim_token: String(row.claim_token),
		};
		const heard = { signal_names: r.pick([undefined, ["heard"]]) };
		const result = r.pick<() => ExecutionResult>([
			() => ({ ...base, status: "completed", result: { n }, ...heard, final: r.chance(0.2) }),
			() => ({ ...base, status: "completed", result: undefined, ...heard }),
			() => ({ ...base, status: "failed", error: `boom ${n}` }),
			() => ({ ...base, status: "permanently_failed", error: `boom ${n}` }),
			() => ({
				...base,
				status: "released",
				reschedule_in_ms: r.pick([undefined, 5_000, "infinity" as const]),
				step_key: r.pick([undefined, "slept"]),
			}),
			() => ({
				...base,
				status: "idle",
				reschedule_in_ms: r.pick([60_000, "infinity" as const]),
				...heard,
			}),
			() => ({
				...base,
				status: "invoke_child",
				timeout_ms: r.pick([60_000, "infinity" as const]),
				step_key: "child",
				child_task_name: "kept",
				child_task_queue: r.pick(["default", "other"]),
				child_payload: { n },
			}),
		])();

		// Claims that are over: released, claimed again, or taken by another orchestrator
		const lost = r.int(16);
		if (lost === 0) Object.assign(row, { locked_by: null, locked_at: null });
		if (lost === 1) row.claim_token = uuid();
		if (lost === 2) row.locked_by = OTHER_OWNER;
		if (lost === 3) result.task_key = "another-task";
		// Held, but not in this batch
		if (r.chance(0.1)) continue;
		results.push(result);
		if (r.chance(0.08)) results.push({ ...result });
	}
	return { executions, subscriptions, signals, results };
}

type State = ReturnType<typeof generate>;

async function insert(sql: Sql, table: string, rows: Row[]) {
	const columns = [...new Set(rows.flatMap((row) => Object.keys(row)))];
	if (columns.length === 0) return;
	// Only the columns a row sets, so that defaults apply to the rest
	for (const row of rows) {
		const set = columns.filter((column) => row[column] !== undefined);
		await sql`
			insert into pgconductor.${sql(table)} (${sql(set)})
			select ${sql(set)}
			from jsonb_populate_record(null::pgconductor.${sql(table)}, ${JSON.stringify(row)}::text::jsonb)
		`;
	}
}

/** Every table after settling, with the ids settlement drew replaced by what they were drawn for */
async function settled(state: State, byId: boolean) {
	const undo = new Error("rollback");
	let after: Record<string, string[]> = {};
	const run = db.sql.begin(async (tx) => {
		await insert(tx, "_private_executions", state.executions);
		await insert(tx, "_private_custom_event_subscriptions", state.subscriptions);
		await insert(tx, "_private_execution_signals", state.signals);
		await new QueryBuilder(tx).buildReturnExecutions({
			orchestratorId: OWNER,
			queueName: "default",
			results: state.results,
			byId,
		});

		const seeded = state.executions.map((row) => String(row.id));
		const created = await tx<{ id: string; label: string }[]>`
			select id, coalesce('dead letter of ' || (dead_letter ->> 'sourceExecutionId'),
				'child of ' || parent_execution_id, 'unknown') as label
			from pgconductor._private_executions where not (id = any(${seeded}::uuid[]))
		`;
		const tables = await tx<{ name: string }[]>`
			select c.relname as name from pg_class c
			where c.relnamespace = 'pgconductor'::regnamespace and c.relkind in ('r', 'p') and not c.relispartition
			order by c.relname
		`;
		after = {};
		for (const { name } of tables) {
			const rows = await tx<{ row: string }[]>`
				select (to_jsonb(t) - 'seq')::text as row from pgconductor.${tx(name)} t
			`;
			after[name] = rows
				.map(({ row }) => created.reduce((text, { id, label }) => text.replaceAll(id, label), row))
				.sort();
		}
		throw undo;
	});
	await run.catch((error) => {
		if (error !== undo) throw error;
	});
	return after;
}

test(`both forms of settlement leave the same state (${SEEDS} random states)`, async () => {
	const seen = {
		completed: 0,
		failed: 0,
		held: 0,
		idle: 0,
		letters: 0,
		children: 0,
		steps: 0,
		signals: 0,
	};
	for (let seed = 1; seed <= SEEDS; seed++) {
		const state = generate(seed);
		const byLock = await settled(state, false);
		const byId = await settled(state, true);
		expect(byId, `seed ${seed}`).toEqual(byLock);

		// What the states cover
		const executions = byLock._private_executions || [];
		const count = (part: RegExp) => executions.filter((row) => part.test(row)).length;
		seen.completed += count(/"completed_at": "/);
		seen.failed += count(/"failed_at": "/);
		seen.held += count(new RegExp(`"locked_by": "${OWNER}"`));
		seen.idle += count(/"waiting_step_key": "pgconductor.idle"/);
		seen.letters += count(/"id": "dead letter of/);
		seen.children += count(/"id": "child of/);
		seen.steps += (byLock._private_steps || []).length;
		seen.signals += (byLock._private_execution_signals || []).filter((row) =>
			row.includes("pgconductor.settled"),
		).length;
	}
	for (const [what, times] of Object.entries(seen)) expect(times, what).toBeGreaterThan(SEEDS / 4);
}, 120_000);
