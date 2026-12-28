import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { incompressible } from "../test-utils";

const INTERNAL_QUEUE = "pgconductor.internal";
const DISPATCH_TASK = "pgconductor.event-dispatch";

type PlanNode = {
	"Actual Loops": number;
	"Rows Removed by Join Filter"?: number;
	Plans?: PlanNode[];
};

// Rows the joins of a plan compared and discarded
function discardedByJoins(node: PlanNode): number {
	const own = (node["Rows Removed by Join Filter"] || 0) * node["Actual Loops"];
	return (node.Plans || []).reduce((sum, child) => sum + discardedByJoins(child), own);
}

describe("one event for many waits", () => {
	let pool: TestDatabasePool;
	let db: TestDatabase;
	let orchestratorId: string;

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	beforeEach(async () => {
		db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [{ key: "waiter", queue: "default" }],
			cronSchedules: [],
			eventSubscriptions: [],
		});
		orchestratorId = await db.registerOrchestrator();
	});

	// Claimed executions, in the order they were started
	async function claimWaiters(count: number) {
		await db.client.invokeBatch(
			Array.from({ length: count }, () => ({ task_key: "waiter", queue: "default" })),
		);
		const { executions } = await db.client.getExecutions({
			orchestratorId,
			queueName: "default",
			batchSize: count,
			taskKeys: ["waiter"],
		});
		expect(executions).toHaveLength(count);
		return executions;
	}

	type Waiter = Awaited<ReturnType<typeof claimWaiters>>[number];

	async function waitFor(
		waiter: Waiter,
		eventKey: string,
		{ stepKey = eventKey, suspend = true, timeoutMs = null as number | null } = {},
	): Promise<void> {
		await db.client.registerEventWait({
			executionId: waiter.id,
			queue: "default",
			taskKey: "waiter",
			eventKey,
			stepKey,
			requiredFieldCount: 0,
			terms: [],
			timeoutMs,
			orchestratorId,
			suspend,
			claimToken: waiter.claim_token,
		});
	}

	// Emits the events in order and claims their dispatches
	async function emit(events: { eventKey: string; payload: Record<string, string> }[]) {
		const eventIds: string[] = [];
		for (const event of events) eventIds.push(await db.client.emitEvent(event));
		const { executions } = await db.client.getExecutions({
			orchestratorId,
			queueName: INTERNAL_QUEUE,
			batchSize: events.length,
			taskKeys: [DISPATCH_TASK],
		});
		expect(executions).toHaveLength(events.length);
		return eventIds;
	}

	async function outcome(waiter: Waiter) {
		const steps = await db.sql<{ key: string; payload: Record<string, string> }[]>`
			select key, result -> 'event' -> 'payload' as payload
			from pgconductor._private_steps
			where execution_id = ${waiter.id}::uuid
			order by key
		`;
		const [execution] = await db.sql<{ waiting_step_key: string | null; claimed: boolean }[]>`
			select waiting_step_key, locked_by is not null as claimed
			from pgconductor._private_executions
			where id = ${waiter.id}::uuid
		`;
		const waits = await db.sql<{ step_key: string }[]>`
			select step_key from pgconductor._private_custom_event_subscriptions
			where execution_id = ${waiter.id}::uuid
			order by step_key
		`;
		return {
			steps: Object.fromEntries(steps.map((step) => [step.key, step.payload])),
			waitingAt: execution?.waiting_step_key,
			claimed: execution?.claimed,
			waits: waits.map((wait) => wait.step_key),
		};
	}

	test.each(["force_custom_plan", "force_generic_plan"])(
		"compares each wait a constant number of times (%s)",
		async (mode) => {
			const count = 200;
			for (const waiter of await claimWaiters(count)) await waitFor(waiter, "shared");
			const eventIds = await emit([{ eventKey: "shared", payload: { id: "1" } }]);
			await db.sql`analyze`;
			await db.sql`select set_config('plan_cache_mode', ${mode}, false)`;

			const [row] = await db.sql<{ "QUERY PLAN": { Plan: PlanNode }[] }[]>`
				explain (analyze, format json)
				${new QueryBuilder(db.sql).buildDispatchCustomEvents({ eventIds, orchestratorId })}
			`;

			const plan = row?.["QUERY PLAN"][0]?.Plan;
			if (!plan) throw new Error("expected a plan");
			// a nested loop over the event's waits discards count * (count - 1) rows
			expect(discardedByJoins(plan)).toBeLessThan(count * 10);
			const [woken] = await db.sql<{ count: number }[]>`
				select count(*)::int as count
				from pgconductor._private_executions execution
				join pgconductor._private_steps step on step.execution_id = execution.id
				where execution.queue = 'default' and execution.waiting_step_key is null
			`;
			expect(woken?.count).toBe(count);
		},
	);

	test("a batch resolves every wait with its own event and wakes only suspended executions", async () => {
		const [both, sameEvent, running, expired, other] = await claimWaiters(5);
		if (!both || !sameEvent || !running || !expired || !other) throw new Error("expected claims");
		// waits for two events of the batch, suspended at the second
		await waitFor(both, "a", { suspend: false });
		await waitFor(both, "b");
		// two waits for the same event
		await waitFor(sameEvent, "a", { stepKey: "a1", suspend: false });
		await waitFor(sameEvent, "a", { stepKey: "a2" });
		// subscribed, still running
		await waitFor(running, "a", { suspend: false });
		await waitFor(expired, "a", { timeoutMs: 60_000 });
		await db.sql`
			update pgconductor._private_custom_event_subscriptions
			set expires_at = created_at
			where execution_id = ${expired.id}::uuid
		`;
		await waitFor(other, "c");
		const large = incompressible(20_000);
		const eventIds = await emit([
			{ eventKey: "a", payload: { id: "first", large } },
			{ eventKey: "a", payload: { id: "second" } },
			{ eventKey: "b", payload: { id: "third" } },
		]);

		expect((await db.client.dispatchCustomEvents({ eventIds, orchestratorId })).toSorted()).toEqual(
			eventIds.toSorted(),
		);

		const first = { id: "first", large };
		expect(await outcome(both)).toEqual({
			steps: { a: first, b: { id: "third" } },
			waitingAt: null,
			claimed: false,
			waits: [],
		});
		expect(await outcome(sameEvent)).toEqual({
			steps: { a1: first, a2: first },
			waitingAt: null,
			claimed: false,
			waits: [],
		});
		expect(await outcome(running)).toEqual({
			steps: { a: first },
			waitingAt: null,
			claimed: true,
			waits: [],
		});
		expect(await outcome(expired)).toEqual({
			steps: {},
			waitingAt: "a",
			claimed: false,
			waits: ["a"],
		});
		expect(await outcome(other)).toEqual({
			steps: {},
			waitingAt: "c",
			claimed: false,
			waits: ["c"],
		});
	});
});
