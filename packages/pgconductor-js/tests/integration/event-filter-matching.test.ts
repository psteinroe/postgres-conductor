import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, test, vi } from "vitest";
import postgres from "postgres";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineEvent } from "../../src/event-definition";
import { compileEventTriggers, type EventFilter } from "../../src/event-trigger-validation";
import { QueryBuilder } from "../../src/query-builder";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";

type Scalar = string | number | boolean | null;
type Payload = Record<string, Scalar>;
type Predicate = EventFilter[string][number];

const FIELDS = ["tenant", "region", "status", "orderId", "amount", "paid"];
const ORDER_PLACED = defineEvent({
	name: "order.placed",
	payload: z.object({
		tenant: z.string().nullable(),
		region: z.string().nullable(),
		status: z.string().nullable(),
		orderId: z.number(),
		amount: z.number(),
		paid: z.boolean().nullable(),
	}),
	filterable: ["tenant", "region", "status", "orderId", "amount", "paid"],
});

type PlanNode = {
	"Relation Name"?: string;
	"Actual Rows": number;
	"Actual Loops": number;
	Plans?: PlanNode[];
};

// Filter terms a plan reads
function termsRead(node: PlanNode): number {
	const own =
		node["Relation Name"] === "_private_event_filter_terms"
			? node["Actual Rows"] * node["Actual Loops"]
			: 0;
	return (node.Plans || []).reduce((sum, child) => sum + termsRead(child), own);
}

// What a filter means, without SQL
function matchesPredicate(value: Scalar | undefined, predicate: Predicate): boolean {
	if (predicate === null || typeof predicate !== "object") return value === predicate;
	if ("exists" in predicate) return (value !== undefined) === predicate.exists;
	if (value === undefined) return false;
	if ("anything-but" in predicate) return value !== predicate["anything-but"];
	if ("prefix" in predicate) {
		return typeof value === "string" && value.startsWith(predicate.prefix);
	}
	return typeof value === "number" && value >= predicate.numeric[1];
}

function matches(payload: Payload, filter: EventFilter): boolean {
	return Object.entries(filter).every(([field, predicates]) =>
		predicates.some((predicate) => matchesPredicate(payload[field], predicate)),
	);
}

// A seeded generator, so that a failure can be repeated
function random(seed: number) {
	let state = seed;
	const next = () => {
		state = (state * 1664525 + 1013904223) >>> 0;
		return state / 2 ** 32;
	};
	return { chance: (p: number) => next() < p, int: (n: number) => Math.floor(next() * n) };
}

type Random = ReturnType<typeof random>;

// Most values of a field are the same one, except for the order id
function randomValue({ chance, int }: Random, field: string): Scalar {
	if (field === "orderId") return int(40);
	if (field === "amount") return chance(0.8) ? 10 : int(300);
	if (field === "paid") return chance(0.8) ? true : chance(0.5) ? false : null;
	return chance(0.8) ? "v0" : chance(0.2) ? null : `v${int(20)}`;
}

function randomPredicates(rng: Random, field: string, patterns: number): Predicate[] {
	if (!rng.chance(patterns)) {
		return Array.from({ length: rng.chance(0.2) ? 3 : 1 }, () => randomValue(rng, field));
	}
	const alternatives: Predicate[][] = [
		[{ prefix: "v1" }],
		[{ exists: rng.chance(0.5) }],
		[{ "anything-but": randomValue(rng, field) }],
		[{ numeric: [">=", rng.int(300)] }],
		[randomValue(rng, field), { prefix: "v1" }],
		[randomValue(rng, field), { exists: false }],
	];
	return alternatives[rng.int(alternatives.length)] || [];
}

function randomFilter(rng: Random, fieldCount: number, patterns: number): EventFilter {
	const fields = new Set<string>();
	if (rng.chance(0.9)) fields.add("orderId");
	if (fieldCount > 1 && rng.chance(0.7)) fields.add("tenant");
	while (fields.size < fieldCount) fields.add(FIELDS[rng.int(FIELDS.length)] || "tenant");
	return Object.fromEntries(
		[...fields].map((field) => [field, randomPredicates(rng, field, patterns)]),
	);
}

describe("matching events to filters", () => {
	let pool: TestDatabasePool;
	let db: TestDatabase;
	let orchestratorId: string;

	afterEach(() => {
		vi.restoreAllMocks();
	});

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60_000);

	afterAll(async () => {
		await pool?.destroy();
	});

	beforeEach(async () => {
		db = await pool.child();
		await Conductor.create({ sql: db.sql, context: {} }).ensureInstalled();
		orchestratorId = await db.registerOrchestrator();
	});

	// One task per filter, named after the filter's index
	async function subscribe(filters: EventFilter[]): Promise<void> {
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: filters.map((_, index) => ({ key: `${index}`, queue: "default" })),
			cronSchedules: [],
			eventSubscriptions: filters.flatMap((filter, index) =>
				compileEventTriggers([{ event: ORDER_PLACED.name, filter }], [ORDER_PLACED]).map(
					(trigger) => ({ ...trigger, task_key: `${index}`, queue: "default" }),
				),
			),
		});
		// on tables never vacuumed the planner may sort all of a few matches instead
		await db.sql`vacuum analyze`;
	}

	async function emit(payloads: Payload[]): Promise<string[]> {
		const eventIds: string[] = [];
		for (const payload of payloads) {
			eventIds.push(await db.client.emitEvent({ eventKey: ORDER_PLACED.name, payload }));
		}
		const { executions } = await db.client.getExecutions({
			orchestratorId,
			queueName: "pgconductor.internal",
			batchSize: payloads.length,
			taskKeys: ["pgconductor.event-dispatch"],
		});
		expect(executions).toHaveLength(payloads.length);
		return eventIds;
	}

	async function deliveries(): Promise<string[]> {
		const rows = await db.sql<{ delivery: string }[]>`
			select parent_execution_id || ' ' || task_key as delivery
			from pgconductor._private_executions where queue = 'default'
		`;
		return rows.map((row) => row.delivery).toSorted();
	}

	function expectedDeliveries(eventIds: string[], payloads: Payload[], filters: EventFilter[]) {
		return payloads
			.flatMap((payload, event) =>
				filters.flatMap((filter, index) =>
					matches(payload, filter) ? [`${eventIds[event]} ${index}`] : [],
				),
			)
			.toSorted();
	}

	// `count` filters of one tenant, for one order each
	function tenantFilters(count: number): EventFilter[] {
		return Array.from({ length: count }, (_, index) => ({ tenant: ["v0"], orderId: [index] }));
	}

	describe.each(["force_custom_plan", "force_generic_plan"])(
		"skipping crowded fields, %s",
		(mode) => {
			async function dispatch(eventIds: string[]): Promise<void> {
				await db.sql`select set_config('plan_cache_mode', ${mode}, false)`;
				await new QueryBuilder(db.sql).buildDispatchCustomEvents(
					{ eventIds, orchestratorId },
					true,
				);
			}

			test("does not read every filter that shares one field with the event", async () => {
				const count = 1_000;
				await subscribe([...tenantFilters(count), { region: ["eu"] }, { tenant: ["v0"] }]);
				const eventIds = await emit([{ tenant: "v0", orderId: 7 }]);
				await db.sql`select set_config('plan_cache_mode', ${mode}, false)`;

				const [row] = await db.sql<{ "QUERY PLAN": { Plan: PlanNode }[] }[]>`
				explain (analyze, format json)
				${new QueryBuilder(db.sql).buildDispatchCustomEvents({ eventIds, orchestratorId }, true)}
			`;

				const plan = row?.["QUERY PLAN"][0]?.Plan;
				if (!plan) throw new Error("expected a plan");
				expect(termsRead(plan)).toBeLessThan(count / 2);
				expect(await deliveries()).toEqual([`${eventIds[0]} 1001`, `${eventIds[0]} 7`]);
			});

			// few and many filters that crowded fields alone satisfy, few and many other operators
			test.each([
				{ seed: 1, fieldCount: 2, patterns: 0 },
				{ seed: 2, fieldCount: 3, patterns: 0.03 },
				{ seed: 3, fieldCount: 3, patterns: 0.4 },
				{ seed: 4, fieldCount: 1, patterns: 0.1 },
			])("delivers exactly the matching events: %o", async ({ seed, fieldCount, patterns }) => {
				const rng = random(seed);
				const filters = Array.from({ length: 600 }, (_, index) =>
					// some require no field, or fewer than the others
					index % 100 === 0
						? {}
						: randomFilter(rng, index % 20 === 1 ? 1 : fieldCount + rng.int(2), patterns),
				);
				const payloads = Array.from({ length: 20 }, () =>
					Object.fromEntries(
						FIELDS.filter(() => rng.chance(0.7)).map((field) => [field, randomValue(rng, field)]),
					),
				);
				await subscribe(filters);
				const eventIds = await emit(payloads);

				await dispatch(eventIds);

				const expected = expectedDeliveries(eventIds, payloads, filters);
				expect(expected.length).toBeGreaterThan(0);
				expect(await deliveries()).toEqual(expected);
			});

			// around the limit from which a field is crowded, and from which too many filters need
			// checking for it to be skipped
			test.each([
				{ sharing: 99, narrow: 3 },
				{ sharing: 100, narrow: 3 },
				{ sharing: 101, narrow: 3 },
				{ sharing: 101, narrow: 99 },
				{ sharing: 101, narrow: 100 },
				{ sharing: 101, narrow: 101 },
			])("delivers exactly the matching events at the limits: %o", async ({ sharing, narrow }) => {
				const filters: EventFilter[] = [
					...tenantFilters(sharing),
					// satisfied by the crowded field alone, or requiring no more fields than that
					...Array.from(
						{ length: narrow },
						(_, index): EventFilter =>
							index % 2 ? { orderId: [index] } : { region: ["v0", `v${index}`] },
					),
					{},
					{ tenant: ["v1", null], orderId: [1] },
					{ tenant: [{ prefix: "v" }], orderId: [1] },
					{ tenant: [{ "anything-but": "v1" }], orderId: [1, 1, 2] },
					{ tenant: [{ exists: true }], amount: [{ numeric: [">=", 10] }] },
					{ tenant: [{ exists: false }], amount: [{ numeric: [">=", 10] }] },
					{ tenant: ["v1", { prefix: "v0" }], amount: [{ exists: false }] },
				];
				const payloads: Payload[] = [
					{ tenant: "v0", orderId: 1 },
					{ tenant: "v0", orderId: 1, region: "v0", amount: 10 },
					{ tenant: "v0", orderId: 100, region: null },
					{ tenant: "v0" },
					{ tenant: "v1", orderId: 1 },
					{ tenant: null, orderId: 1, amount: 9 },
					{ orderId: 1, amount: 11 },
					{},
				];
				await subscribe(filters);
				const eventIds = await emit(payloads);

				await dispatch(eventIds);

				expect(await deliveries()).toEqual(expectedDeliveries(eventIds, payloads, filters));
			});
		},
	);

	test.each([false, true])(
		"filters added or removed while a dispatch runs count as when it started (skip crowded: %s)",
		async (skipCrowded) => {
			await subscribe(tenantFilters(150));
			const [eventId = ""] = await emit([{ tenant: "v0", orderId: 1 }]);
			const other = postgres(db.url, { max: 2 });
			try {
				let dispatching: Promise<unknown> = Promise.resolve();
				await other.begin(async (blocker) => {
					await blocker`
						select 1 from pgconductor._private_executions
						where id = ${eventId}::uuid and queue = 'pgconductor.internal' for update
					`;
					dispatching = new QueryBuilder(db.sql)
						.buildDispatchCustomEvents({ eventIds: [eventId], orchestratorId }, skipCrowded)
						.execute();
					// the dispatch waits for the event's row with its snapshot taken
					await vi.waitFor(async () => {
						const [row] = await other<{ waiting: number }[]>`
							select count(*)::int as waiting from pg_stat_activity
							where datname = current_database() and wait_event_type = 'Lock'
						`;
						expect(row?.waiting).toBe(1);
					}, 10_000);
					await other`
						with added as (
							insert into pgconductor._private_custom_event_subscriptions
								(event_key, task_key, queue, required_field_count)
							values (${ORDER_PLACED.name}, '2', 'default', 1)
							returning id
						), removed as (
							delete from pgconductor._private_custom_event_subscriptions where task_key = '1'
						)
						select 1 from added
					`;
				});
				await dispatching;
			} finally {
				await other.end();
			}

			expect(await deliveries()).toEqual([`${eventId} 1`]);
		},
	);

	describe("choosing the statement", () => {
		const eventKeys = [ORDER_PLACED.name];

		// Every dispatch seems to take `ms`
		function dispatchesTake(ms: number): void {
			let now = 0;
			vi.spyOn(performance, "now").mockImplementation(() => (now += ms));
		}

		async function dispatchTwice(): Promise<{ skipped: boolean[]; checks: number }> {
			const build = vi.spyOn(QueryBuilder.prototype, "buildDispatchCustomEvents");
			const check = vi.spyOn(QueryBuilder.prototype, "buildFindCrowdedEvents");
			for (const orderId of [1, 2]) {
				const eventIds = await emit([{ tenant: "v0", orderId }]);
				await db.client.dispatchCustomEvents({ eventIds, orchestratorId, eventKeys });
			}
			expect((await deliveries()).map((delivery) => delivery.split(" ")[1])).toEqual(["1", "2"]);
			return {
				skipped: build.mock.calls.map((call) => !!call[1]),
				checks: check.mock.calls.length,
			};
		}

		test("dispatches that are not slow run the plain statement and no check", async () => {
			dispatchesTake(1);
			await subscribe(tenantFilters(1_000));
			expect(await dispatchTwice()).toEqual({ skipped: [false, false], checks: 0 });
		});

		test("a slow dispatch of an event with a crowded field skips it from then on", async () => {
			dispatchesTake(200);
			await subscribe(tenantFilters(1_000));
			expect(await dispatchTwice()).toEqual({ skipped: [false, true], checks: 1 });
		});

		test("a slow dispatch without a field that enough filters share changes nothing", async () => {
			dispatchesTake(200);
			await subscribe(tenantFilters(999));
			expect(await dispatchTwice()).toEqual({ skipped: [false, false], checks: 1 });
		});

		test("many filters by other operators or by the crowded field alone change nothing", async () => {
			const listeners = async (extra: EventFilter) => {
				await subscribe([...tenantFilters(1_000), ...Array.from({ length: 100 }, () => extra)]);
				return new QueryBuilder(db.sql).buildFindCrowdedEvents({
					event: ORDER_PLACED.name,
					payload: { tenant: "v0", orderId: 1 },
				});
			};
			expect(await listeners({ status: ["v1"], paid: [true] })).toHaveLength(1);
			expect(await listeners({ status: ["v1"] })).toEqual([]);
			expect(await listeners({ status: [{ prefix: "x" }], paid: [true] })).toEqual([]);
			expect(await listeners({ amount: [{ numeric: [">=", 1] }], paid: [true] })).toEqual([]);
			expect(await listeners({ status: [{ exists: true }], paid: [true] })).toEqual([]);
			expect(await listeners({ status: [{ exists: false }], paid: [true] })).toEqual([]);
			expect(await listeners({ status: [{ "anything-but": "x" }], paid: [true] })).toEqual([]);
		});

		test("a failing check does not fail the dispatch", async () => {
			dispatchesTake(200);
			await subscribe(tenantFilters(10));
			vi.spyOn(QueryBuilder.prototype, "buildFindCrowdedEvents").mockImplementation(() => {
				throw new Error("no answer");
			});
			const eventIds = await emit([{ tenant: "v0", orderId: 1 }]);
			expect(await db.client.dispatchCustomEvents({ eventIds, orchestratorId, eventKeys })).toEqual(
				eventIds,
			);
		});
	});
});
