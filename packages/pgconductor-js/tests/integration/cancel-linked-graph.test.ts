import type { Sql } from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { MigrationStore } from "../../src/migration-store";
import { insertExecution, install } from "../fixtures/sessions";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

// mulberry32: the same graphs on every run
function random(seed: number) {
	let a = seed;
	return () => {
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

type Node = {
	id: string;
	parent: Node | null;
	link: "linked" | "awaited" | "independent";
	state: "pending" | "running" | "flagged" | "completed" | "failed";
	waitsOn: Node | null;
	taskKey: string;
	queue: string;
	key: string | null;
	resultOf: Node | null;
	settles: Node | null;
};

const idOf = (graph: number, node: number) =>
	`00000000-0000-4000-8000-${String(graph * 1000 + node).padStart(12, "0")}`;

function randomGraph(graph: number): Node[] {
	const next = random(graph);
	const pick = <T>(items: T[]): T => {
		const item = items[Math.floor(next() * items.length)];
		if (item === undefined) throw new Error("nothing to pick from");
		return item;
	};
	const nodes: Node[] = [];
	const size = 2 + Math.floor(next() * 14);
	for (let i = 0; i < size; i++) {
		const parent = i === 0 ? null : pick(nodes);
		// an execution waits on at most one child, which it started without cancelWithParent
		const canWait = parent && !parent.waitsOn && parent.state === "pending";
		const link = pick(
			canWait
				? (["linked", "linked", "awaited", "awaited", "independent"] as const).slice()
				: (["linked", "linked", "linked", "independent"] as const).slice(),
		);
		const node: Node = {
			id: idOf(graph, i),
			parent,
			link,
			state: pick(
				link === "awaited"
					? ["pending", "pending", "running", "flagged"]
					: ["pending", "pending", "pending", "running", "flagged", "completed", "failed"],
			),
			waitsOn: null,
			taskKey: pick(["kept", "kept", "removed", "no-row"]),
			queue: pick(["default", "other"]),
			key: next() < 0.4 ? `key-${graph}-${i}` : null,
			resultOf: null,
			settles: null,
		};
		if (parent && link === "awaited") parent.waitsOn = node;
		nodes.push(node);
	}
	const keyed = nodes.filter((n) => n.key);
	for (const node of nodes) {
		if (keyed.length > 0 && next() < 0.4) node.settles = pick(keyed);
		if (!node.waitsOn && next() < 0.3) {
			const awaited = pick(nodes);
			if (awaited !== node) node.resultOf = awaited;
		}
	}
	return nodes;
}

async function insertGraph(sql: Sql, nodes: Node[]) {
	const rows = nodes.map((n) => {
		const running = n.state === "running" || n.state === "flagged";
		return {
			id: n.id,
			task_key: n.taskKey,
			queue: n.queue,
			parent: n.parent?.id || null,
			linked: n.link === "linked",
			waiting_on: n.waitsOn?.id || null,
			step: n.waitsOn ? "wait-child" : n.resultOf ? "wait-result" : null,
			running,
			flagged: n.state === "flagged",
			completed: n.state === "completed",
			failed: n.state === "failed",
			key: n.key,
			on_settled: n.settles
				? { signal: { task_key: n.settles.taskKey, queue: n.settles.queue, key: n.settles.key } }
				: null,
			waiters: nodes
				.filter((w) => w.resultOf === n)
				.map((w) => ({ execution_id: w.id, queue: w.queue, step_key: "wait-result" })),
		};
	});
	await sql`
		insert into pgconductor._private_executions (
			id, task_key, queue, parent_execution_id, cancel_with_parent, waiting_on_execution_id,
			waiting_step_key, locked_by, locked_at, cancelled, completed_at, failed_at, key, on_settled,
			result_waiters, run_at
		)
		select r.id, r.task_key, r.queue, r.parent, r.linked, r.waiting_on, r.step,
			case when r.running then ${idOf(0, 1)}::uuid end, case when r.running then now() end,
			r.flagged, case when r.completed then now() end, case when r.failed then now() end, r.key,
			r.on_settled, case when jsonb_array_length(r.waiters) > 0 then r.waiters end, 'infinity'
		from jsonb_to_recordset(${sql.json(rows)}::jsonb) as r(
			id uuid, task_key text, queue text, parent uuid, linked boolean, waiting_on uuid, step text,
			running boolean, flagged boolean, completed boolean, failed boolean, key text,
			on_settled jsonb, waiters jsonb
		)
	`;
	// every execution waits for a result or an event
	const waits = nodes.map((n) => ({
		id: n.id,
		task_key: n.taskKey,
		queue: n.queue,
		awaited: n.resultOf?.id || null,
	}));
	await sql`
		insert into pgconductor._private_custom_event_subscriptions (
			id, kind, queue, task_key, execution_id, step_key, event_key, awaited_execution_id,
			required_field_count
		)
		select gen_random_uuid(), 'execution_wait', w.queue, w.task_key, w.id,
			case when w.awaited is null then 'wait-event' else 'wait-result' end,
			case when w.awaited is null then 'some.event' end, w.awaited, 0
		from jsonb_to_recordset(${sql.json(waits)}::jsonb)
			as w(id uuid, task_key text, queue text, awaited uuid)
	`;
}

// Everything a cancel leaves behind. An execution the same cancel ends or flags may or may not
// have been told about another one that ended with it, so steps and signals count for the others.
async function endState(sql: Sql) {
	const executions = await sql`
		select id, completed_at is not null as completed, failed_at is not null as failed, cancelled,
			last_error, waiting_on_execution_id, locked_by,
			case when failed_at is null and not cancelled then waiting_step_key end as waiting_step_key,
			case when failed_at is null and not cancelled then run_at = 'infinity' end as suspended,
			case when failed_at is null and not cancelled then signal_count end as signal_count
		from pgconductor._private_executions order by id
	`;
	const steps = await sql`
		select s.execution_id, s.key, s.result from pgconductor._private_steps s
		join pgconductor._private_executions e on e.id = s.execution_id
		where e.failed_at is null and not e.cancelled order by 1, 2
	`;
	const signals = await sql`
		select s.execution_id, s.id, s.name, s.payload from pgconductor._private_execution_signals s
		join pgconductor._private_executions e on e.id = s.execution_id
		where e.failed_at is null and not e.cancelled order by 1, 2
	`;
	const subscriptions = await sql`
		select execution_id, step_key from pgconductor._private_custom_event_subscriptions order by 1, 2
	`;
	return {
		executions: [...executions],
		steps: [...steps],
		signals: [...signals],
		subscriptions: [...subscriptions],
	};
}

describe("cancelling a graph of linked children", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await Promise.all(databases.map((db) => db.destroy()));
		await pool?.destroy();
	});

	// Migration 4 replaced one cancel_execution() call per linked child with one for the graph
	test("ends random graphs as one call per child did", async () => {
		const store = new MigrationStore();
		const at = async (latest: number) => {
			const db = await pool.child();
			databases.push(db);
			const client = new DatabaseClient({ sql: db.sql, logger: new DefaultLogger() });
			for (let version = 0; version <= latest; version++) {
				const migration = store.getMigration(version);
				if (migration) await client.applyMigration(migration);
			}
			await db.sql`
				insert into pgconductor._private_queues (name) values ('default'), ('other')
				on conflict do nothing
			`;
			await db.sql`
				insert into pgconductor._private_tasks (key, queue, remove_on_fail_days)
				values ('kept', 'default', null), ('kept', 'other', 7),
					('removed', 'default', 0), ('removed', 'other', 0)
			`;
			return db;
		};
		const perChild = await at(3);
		const atOnce = await at(4);

		let notified = 0;
		for (let graph = 1; graph <= 150; graph++) {
			const nodes = randomGraph(graph);
			const target = nodes[graph % Math.min(nodes.length, 4)] || nodes[0];
			const run = async (db: TestDatabase) => {
				await db.sql`delete from pgconductor._private_executions`;
				await db.sql`delete from pgconductor._private_custom_event_subscriptions`;
				await insertGraph(db.sql, nodes);
				if (graph % 3 === 0) {
					// the cascade of a settlement that failed the target and its parent
					const parents = [target, target?.parent].flatMap((n) => (n ? [n.id] : []));
					await db.sql`
						update pgconductor._private_executions set failed_at = now(), locked_by = null
						where id = any(${parents}::uuid[])
					`;
					const ended = parents.map((id, i) => ({ execution_id: id, reason: `failed ${i}` }));
					await db.sql`select pgconductor._private_cancel_linked_children(${db.sql.json(ended)}::jsonb)`;
					return { cancelled: null, ...(await endState(db.sql)) };
				}
				const [row] = await db.sql`
					select pgconductor.cancel_execution(${target?.id || null}::uuid, 'stop') as cancelled
				`;
				return { cancelled: row?.cancelled, ...(await endState(db.sql)) };
			};
			const [expected, actual] = await Promise.all([run(perChild), run(atOnce)]);
			expect(actual, `graph ${graph}`).toEqual(expected);
			notified += actual.steps.length + actual.signals.length;
		}
		// the graphs reach result waits and onSettled targets outside of what is cancelled
		expect(notified).toBeGreaterThan(10);
	}, 60000);

	test("a chain of linked children deeper than the stack allows calls ends", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		await db.sql`
			insert into pgconductor._private_executions (id, task_key, queue, parent_execution_id, cancel_with_parent)
			select ('00000000-0000-4000-8000-' || lpad(n::text, 12, '0'))::uuid, 'linked', 'default',
				case when n > 0 then ('00000000-0000-4000-8000-' || lpad((n - 1)::text, 12, '0'))::uuid end,
				n > 0
			from generate_series(0, 1500) n
		`;

		await db.sql`select pgconductor.cancel_execution(${idOf(0, 0)}::uuid, 'stop')`;

		const [ended] = await db.sql`
			select count(*)::int as count from pgconductor._private_executions
			where failed_at is not null and cancelled and last_error = 'stop'
		`;
		expect(ended?.count).toBe(1501);
	}, 30000);

	// _private_cancel_linked_children takes 100 children at a time
	test("a settlement cancels more linked children than one batch, in every state", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const orchestratorId = await db.registerOrchestrator();
		const claimToken = crypto.randomUUID();
		const parent = await insertExecution(db.sql, {
			task_key: "parent",
			locked_by: orchestratorId,
			claim_token: claimToken,
		});
		await db.sql`
			insert into pgconductor._private_executions (
				task_key, queue, parent_execution_id, cancel_with_parent, locked_by, completed_at
			)
			select 'linked', 'default', ${parent}::uuid, true,
				case when n % 3 = 1 then ${orchestratorId}::uuid end, case when n % 3 = 2 then now() end
			from generate_series(1, 450) n
		`;

		await db.client.returnExecutions({
			orchestratorId,
			queueName: "default",
			results: [
				{
					execution_id: parent,
					task_key: "parent",
					claim_token: claimToken,
					status: "permanently_failed",
					error: "parent failed",
				},
			],
		});

		const states = await db.sql`
			select locked_by is not null as running, completed_at is not null as completed,
				failed_at is not null as failed, cancelled, last_error, count(*)::int as count
			from pgconductor._private_executions where parent_execution_id = ${parent}::uuid
			group by 1, 2, 3, 4, 5 order by 1, 2
		`;
		const cancelled = { cancelled: true, last_error: "parent failed", count: 150 };
		expect([...states]).toEqual([
			{ running: false, completed: false, failed: true, ...cancelled },
			{
				running: false,
				completed: true,
				failed: false,
				cancelled: false,
				last_error: null,
				count: 150,
			},
			{ running: true, completed: false, failed: false, ...cancelled },
		]);
	}, 30000);
});
