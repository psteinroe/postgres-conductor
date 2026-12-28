import postgres, { type Sql } from "postgres";
import { afterAll, beforeAll, describe, expect, test } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { MigrationStore } from "../../src/migration-store";
import { QueryBuilder } from "../../src/query-builder";
import {
	ending,
	getExecution,
	insertExecution,
	install,
	openSession,
	outcome,
	settle,
	waitUntilBlocked,
	type Session,
} from "../fixtures/sessions";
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
	listens: boolean;
};

const ORCHESTRATOR = "00000000-0000-4000-9000-000000000001";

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
		// half of the children have the first execution as their parent, so sets of siblings are common
		const parent = i === 0 ? null : (next() < 0.5 && nodes[0]) || pick(nodes);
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
			taskKey: pick(["kept", "kept", "removed", "dead-lettered", "no-row"]),
			queue: pick(["default", "other"]),
			key: next() < 0.4 ? `key-${graph}-${i}` : null,
			resultOf: null,
			settles: null,
			listens: next() < 0.3,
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
			case when r.running then ${ORCHESTRATOR}::uuid end, case when r.running then now() end,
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
	const listens = waits.filter((_, i) => nodes[i]?.listens);
	await sql`
		insert into pgconductor._private_custom_event_subscriptions (
			id, kind, queue, task_key, execution_id, step_key, event_key, required_field_count, exclusive
		)
		select gen_random_uuid(), 'execution_listen', w.queue, w.task_key, w.id,
			'pgconductor.listen:' || w.id, 'some.event', 0, true
		from jsonb_to_recordset(${sql.json(listens)}::jsonb) as w(id uuid, task_key text, queue text)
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
		from pgconductor._private_executions where dead_letter is null order by id
	`;
	const deadLetters = await sql`
		select task_key, queue, payload, dead_letter - 'failedAt' as dead_letter
		from pgconductor._private_executions where dead_letter is not null
		order by dead_letter->>'sourceExecutionId'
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
		deadLetters: [...deadLetters],
		steps: [...steps],
		signals: [...signals],
		subscriptions: [...subscriptions],
	};
}

describe("cancelling linked children (Postgres integration)", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];
	const sessions: Session[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterAll(async () => {
		await Promise.allSettled(sessions.map((s) => s.end()));
		await Promise.all(databases.map((db) => db.destroy()));
		await pool?.destroy();
	});

	// Migrations 8 and 9 end simple children as sets, level by level, instead of one
	// cancel_execution() call for each
	test("ends random graphs as one call per child did", async () => {
		const store = new MigrationStore();
		const at = async (latest: number) => {
			const db = await pool.child({ installed: false });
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
				insert into pgconductor._private_tasks (
					key, queue, remove_on_fail_days, dead_letter_queue, dead_letter_task_key
				)
				values ('kept', 'default', null, null, null), ('kept', 'other', 7, null, null),
					('removed', 'default', 0, null, null), ('removed', 'other', 0, null, null),
					('dead-lettered', 'default', null, 'other', 'failures'),
					('dead-lettered', 'other', 0, 'default', 'failures')
			`;
			return db;
		};
		const perChild = await at(7);
		const atOnce = await at(9);

		let notified = 0;
		let deadLettered = 0;
		for (let graph = 1; graph <= 400; graph++) {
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
				if (graph % 3 === 1 && target) {
					// the settlement of the target, which fails for good
					const claimToken = idOf(graph, 999);
					await db.sql`
						update pgconductor._private_executions
						set locked_by = ${ORCHESTRATOR}::uuid, claim_token = ${claimToken}::uuid, attempts = 1,
							completed_at = null, failed_at = null, cancelled = false
						where id = ${target.id}::uuid
					`;
					await new QueryBuilder(db.sql).buildReturnExecutions({
						orchestratorId: ORCHESTRATOR,
						queueName: target.queue,
						results: [
							{
								execution_id: target.id,
								task_key: target.taskKey,
								claim_token: claimToken,
								status: "permanently_failed",
								error: "target failed",
							},
						],
					});
					return { cancelled: null, ...(await endState(db.sql)) };
				}
				const [row] = await db.sql`
					select pgconductor.cancel_execution(${target?.id || null}::uuid, 'stop') as cancelled
				`;
				return { cancelled: row?.cancelled, ...(await endState(db.sql)) };
			};
			// cancel_execution() can fail on a graph where a removed execution waits for the result of
			// another one it cancels; then both fail
			const result = (db: TestDatabase) =>
				run(db).catch((error: Error) => ({
					error: error.message,
					steps: [],
					signals: [],
					deadLetters: [],
				}));
			const [expected, actual] = await Promise.all([result(perChild), result(atOnce)]);
			expect(actual, `graph ${graph}`).toEqual(expected);
			notified += actual.steps.length + actual.signals.length;
			deadLettered += actual.deadLetters.length;
		}
		// the graphs reach result waits and onSettled targets outside of what is cancelled
		expect(notified).toBeGreaterThan(10);
		expect(deadLettered).toBeGreaterThan(10);
	}, 120000);

	test("a chain of linked children deeper than the stack allows calls ends", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		await db.sql`
			insert into pgconductor._private_executions (id, task_key, queue, parent_execution_id, cancel_with_parent)
			select ('00000000-0000-4000-8000-' || lpad(n::text, 12, '0'))::uuid, 'linked', 'default',
				case when n > 0 then ('00000000-0000-4000-8000-' || lpad((n - 1)::text, 12, '0'))::uuid end,
				n > 0
			from generate_series(0, 1000) n
		`;

		await db.sql`select pgconductor.cancel_execution(${idOf(0, 0)}::uuid, 'stop')`;

		const [ended] = await db.sql`
			select count(*)::int as count from pgconductor._private_executions
			where failed_at is not null and cancelled and last_error = 'stop'
		`;
		expect(ended?.count).toBe(1001);
	}, 60000);

	test("a running child in a tree is flagged and its own linked children are left to its settlement", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const orchestratorId = await db.registerOrchestrator();
		const linked = (parent: string, running = false) =>
			insertExecution(db.sql, {
				task_key: "linked",
				parent_execution_id: parent,
				cancel_with_parent: true,
				...(running ? { locked_by: orchestratorId, claim_token: ORCHESTRATOR } : {}),
			});
		const P = await insertExecution(db.sql, { task_key: "parent" });
		const pending = await linked(P);
		const running = await linked(P, true);
		const underPending = await linked(pending);
		const underRunning = await linked(running);

		await db.sql`select pgconductor.cancel_execution(${P}::uuid)`;
		expect(await ending(db.sql, underPending)).toEqual({ failed: true, cancelled: true });
		expect(await ending(db.sql, running)).toEqual({ failed: false, cancelled: true });
		expect(await ending(db.sql, underRunning)).toEqual({ failed: false, cancelled: false });

		await settle(db.sql, orchestratorId, [
			{
				execution_id: running,
				task_key: "linked",
				claim_token: ORCHESTRATOR,
				status: "completed",
				result: {},
			},
		]);
		expect(await ending(db.sql, underRunning)).toEqual({ failed: true, cancelled: true });
	}, 30000);

	test("a settlement cancels many linked children in every state", async () => {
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

	// P has 20 simple linked children beside L, which suspends (or is suspended) on another execution
	async function siblings(db: TestDatabase, parent: string) {
		await db.sql`
			insert into pgconductor._private_executions (task_key, queue, parent_execution_id, cancel_with_parent)
			select 'linked', 'default', ${parent}::uuid, true from generate_series(1, 20)
		`;
	}
	async function expectSiblingsCancelled(db: TestDatabase, parent: string, except: string) {
		const open = await db.sql`
			select id from pgconductor._private_executions
			where parent_execution_id = ${parent}::uuid and id <> ${except}::uuid
				and not (failed_at is not null and cancelled and last_error = 'parent failed')
		`;
		expect([...open]).toEqual([]);
	}
	async function sessionsOf(db: TestDatabase): Promise<[Session, Session]> {
		const pair: [Session, Session] = [await openSession(db), await openSession(db)];
		sessions.push(...pair);
		return pair;
	}
	const failed = (id: string, claimToken: string) => ({
		execution_id: id,
		task_key: "parent",
		claim_token: claimToken,
		status: "permanently_failed" as const,
		error: "parent failed",
	});

	test("a child that starts a grandchild while the cascade waits for it is cancelled with it", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const [a, b] = await sessionsOf(db);
		const [orchA, orchB] = [crypto.randomUUID(), crypto.randomUUID()];
		const token = crypto.randomUUID();
		const P = await insertExecution(db.sql, {
			task_key: "parent",
			locked_by: orchB,
			claim_token: token,
		});
		const L = await insertExecution(db.sql, {
			task_key: "linked",
			parent_execution_id: P,
			cancel_with_parent: true,
			locked_by: orchA,
			claim_token: token,
		});
		await siblings(db, P);

		// L suspends on a new child G in a transaction that stays open
		await a.sql`begin`;
		await settle(a.sql, orchA, [
			{
				execution_id: L,
				task_key: "linked",
				claim_token: token,
				status: "invoke_child",
				timeout_ms: "infinity",
				step_key: "invoke-g",
				child_task_name: "grandchild",
				child_task_queue: "default",
				child_payload: null,
			},
		]);
		const [G] = await a.sql<{ id: string }[]>`
			select id from pgconductor._private_executions where parent_execution_id = ${L}::uuid
		`;
		const failP = outcome(settle(b.sql, orchB, [failed(P, token)]));
		await waitUntilBlocked(db.sql, b, a);
		await a.sql`commit`;

		expect(await failP).toBe("ok");
		await expectSiblingsCancelled(db, P, L);
		expect(await ending(db.sql, L)).toEqual({ failed: true, cancelled: true });
		expect(await ending(db.sql, G?.id || "")).toEqual({ failed: true, cancelled: true });
	}, 30000);

	// C's settlement holds C and then locks L to wake it. The cascade waits for C to cancel L, so
	// it must not keep the lock on L it took with the siblings.
	test("a cascade waits for the execution a child waits on without holding the child", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const [a, b] = await sessionsOf(db);
		const [orchA, orchB] = [crypto.randomUUID(), crypto.randomUUID()];
		const token = crypto.randomUUID();
		const P = await insertExecution(db.sql, {
			task_key: "parent",
			locked_by: orchB,
			claim_token: token,
		});
		const L = crypto.randomUUID();
		const C = await insertExecution(db.sql, {
			task_key: "child",
			parent_execution_id: L,
			locked_by: orchA,
			claim_token: token,
		});
		await insertExecution(db.sql, {
			id: L,
			task_key: "linked",
			parent_execution_id: P,
			cancel_with_parent: true,
			waiting_on_execution_id: C,
			waiting_step_key: "wait-c",
			suspended: true,
		});
		await siblings(db, P);

		await a.sql`begin`;
		await a.sql`select 1 from pgconductor._private_executions where id = ${C}::uuid for update`;
		const failP = outcome(settle(b.sql, orchB, [failed(P, token)]));
		await waitUntilBlocked(db.sql, b, a);
		const settleC = await outcome(
			settle(a.sql, orchA, [
				{
					execution_id: C,
					task_key: "child",
					claim_token: token,
					status: "completed",
					result: { ok: true },
				},
			]),
		);
		await a.sql.unsafe(settleC === "ok" ? "commit" : "rollback");

		expect({ settleC, failP: await failP }).toEqual({ settleC: "ok", failP: "ok" });
		await expectSiblingsCancelled(db, P, L);
		expect(await ending(db.sql, L)).toEqual({ failed: true, cancelled: true });
		expect((await getExecution(db.sql, C))?.completed_at).not.toBeNull();
	}, 30000);

	// The promises of formal/cancellation, under claims, settlements, signals, cancels and new
	// children that run while parents fail. A settlement carries one result: two that settle the
	// children of each other's failing parents can deadlock, whichever way a cascade cancels.
	test("concurrent claims, settlements, signals and starts leave no child behind", async () => {
		const db = await pool.child();
		databases.push(db);
		await install(db);
		const orchestratorId = await db.registerOrchestrator();
		const clients = Array.from({ length: 6 }, () =>
			postgres(db.url, { max: 1, onnotice: () => {} }),
		);
		const next = random(42);
		const chance = (p: number) => next() < p;
		const errors: string[] = [];
		const counts = { claimed: 0, started: 0, signalled: 0, failed: 0, completed: 0 };
		try {
			for (let round = 0; round < 12; round++) {
				await db.sql`delete from pgconductor._private_executions`;
				// 3 running parents, each with 40 linked children: half claimable, some suspended on a child
				// of their own, some notifying their parent
				await db.sql`
					insert into pgconductor._private_executions (id, task_key, queue, key, locked_by, locked_at, claim_token, attempts)
					select ('00000000-0000-4000-8000-' || lpad(p::text, 12, '0'))::uuid, 'parent', 'default',
						'parent-' || p, ${orchestratorId}::uuid, now(), ${ORCHESTRATOR}::uuid, 1
					from generate_series(1, 3) p
				`;
				await db.sql`
					insert into pgconductor._private_executions (
						id, task_key, queue, parent_execution_id, cancel_with_parent, run_at, on_settled,
						waiting_on_execution_id, waiting_step_key
					)
					select ('00000000-0000-4000-8000-' || lpad((p * 1000 + c)::text, 12, '0'))::uuid, 'linked',
						'default', ('00000000-0000-4000-8000-' || lpad(p::text, 12, '0'))::uuid, true,
						case when c % 2 = 0 then now() else 'infinity' end,
						case when c % 10 = 0 then jsonb_build_object('signal', jsonb_build_object(
							'task_key', 'parent', 'queue', 'default', 'key', 'parent-' || p)) end,
						case when c % 10 = 1
							then ('00000000-0000-4000-8000-' || lpad((p * 1000 + 500 + c)::text, 12, '0'))::uuid end,
						case when c % 2 = 1 then 'wait' end
					from generate_series(1, 3) p, generate_series(1, 40) c
				`;
				await db.sql`
					insert into pgconductor._private_executions (id, task_key, queue, parent_execution_id)
					select ('00000000-0000-4000-8000-' || lpad((p * 1000 + 500 + c)::text, 12, '0'))::uuid,
						'child', 'default', ('00000000-0000-4000-8000-' || lpad((p * 1000 + c)::text, 12, '0'))::uuid
					from generate_series(1, 3) p, generate_series(1, 40, 10) c
				`;
				const parents = [1, 2, 3].map((p) => idOf(0, p));
				const completed = new Set<string>();

				await Promise.all(
					clients.map(async (sql, worker) => {
						const client = new DatabaseClient({ sql, logger: new DefaultLogger() });
						const attempt = async <T>(statement: PromiseLike<T> | null) => {
							try {
								return await statement;
							} catch (error) {
								errors.push(String(error));
								return null;
							}
						};
						const finish = (
							execution: { id: string; task_key: string; claim_token: string },
							fails: boolean,
						) =>
							attempt(
								new QueryBuilder(sql).buildReturnExecutions({
									orchestratorId,
									queueName: "default",
									results: [
										{
											execution_id: execution.id,
											task_key: execution.task_key,
											claim_token: execution.claim_token,
											...(fails
												? { status: "permanently_failed" as const, error: "failed" }
												: { status: "completed" as const, result: {} }),
										},
									],
								}),
							);
						for (let i = 0; i < 25; i++) {
							const parent = parents[worker];
							if (parent && i === 3 + worker * 4) {
								if (worker === 2)
									await attempt(sql`select pgconductor.cancel_execution(${parent}::uuid)`);
								await finish({ id: parent, task_key: "parent", claim_token: ORCHESTRATOR }, true);
								counts.failed++;
								continue;
							}
							const child = idOf(
								0,
								(1 + Math.floor(next() * 3)) * 1000 + 1 + Math.floor(next() * 40),
							);
							if (chance(0.25)) {
								const id = crypto.randomUUID();
								await attempt(
									sql`select pgconductor.signal_execution(${child}::uuid, 'poke', ${id})`,
								);
								counts.signalled++;
								continue;
							}
							if (chance(0.1)) {
								await attempt(sql`select pgconductor.cancel_execution(${child}::uuid)`);
								continue;
							}
							const claims = await attempt(
								client.getExecutions({
									orchestratorId,
									queueName: "default",
									batchSize: 1 + Math.floor(next() * 3),
									taskKeys: ["linked", "child", "grandchild"],
								}),
							);
							for (const execution of claims?.executions || []) {
								counts.claimed++;
								if (chance(0.5)) {
									const started = await attempt(
										client.startExecution({
											executionId: execution.id,
											queue: "default",
											orchestratorId,
											claimToken: execution.claim_token,
											key: "start",
											spec: {
												task_key: "grandchild",
												queue: "default",
												dedupe_key: `start-${execution.id}`,
											},
											cancelWithParent: true,
										}),
									);
									if (started) counts.started++;
								}
								// the rest keeps running
								if (chance(0.6)) await finish(execution, chance(0.3));
							}
							const done = await attempt(
								sql<{ id: string }[]>`
									select id from pgconductor._private_executions where completed_at is not null
								`,
							);
							for (const { id } of done || []) completed.add(id);
						}
					}),
				);
				counts.completed += completed.size;

				expect(errors).toEqual([]);
				// a child is ended, or flagged while it runs, once its parent failed, and no execution
				// waits on one that failed
				const left = await db.sql`
					select e.id, e.task_key from pgconductor._private_executions e
					join pgconductor._private_executions other
						on other.failed_at is not null
						and ((other.id = e.parent_execution_id and e.cancel_with_parent)
							or other.id = e.waiting_on_execution_id)
					where e.completed_at is null and e.failed_at is null and not e.cancelled
				`;
				expect([...left]).toEqual([]);
				// a completed execution stays completed, and an ended one is not claimed
				const [state] = await db.sql`
					select
						count(*) filter (
							where completed_at is null and id = any(${[...completed]}::uuid[])
						)::int as reopened,
						count(*) filter (
							where locked_by is not null and (completed_at is not null or failed_at is not null)
						)::int as claimed,
						count(*) filter (where completed_at is not null and failed_at is not null)::int as twice
					from pgconductor._private_executions
				`;
				expect(state).toEqual({ reopened: 0, claimed: 0, twice: 0 });
			}
		} finally {
			await Promise.all(clients.map((sql) => sql.end({ timeout: 1 })));
		}
		for (const count of Object.values(counts)) expect(count).toBeGreaterThan(10);
	}, 120000);
});
