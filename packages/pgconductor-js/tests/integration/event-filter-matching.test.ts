import { afterAll, beforeAll, beforeEach, describe, expect, test } from "vitest";
import postgres from "postgres";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineEvent } from "../../src/event-definition";
import {
	compileEventTriggers,
	compileListens,
	type EventFilter,
} from "../../src/event-trigger-validation";
import { MigrationStore } from "../../src/migration-store";
import { QueryBuilder } from "../../src/query-builder";
import { SchemaManager } from "../../src/schema-manager";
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

	// A task with a trigger per filter of `triggers`, and an execution with a listen per filter of
	// `listens`, both named after the filter's index
	async function subscribe(triggers: EventFilter[], listens: EventFilter[]): Promise<void> {
		await db.client.registerWorker({
			queueName: "default",
			taskSpecs: [
				{ key: "listener", queue: "default" },
				...triggers.map((_, index) => ({ key: `${index}`, queue: "default" })),
			],
			cronSchedules: [],
			eventSubscriptions: triggers.flatMap((filter, index) =>
				compileEventTriggers([{ event: ORDER_PLACED.name, filter }], [ORDER_PLACED]).map(
					(trigger) => ({ ...trigger, task_key: `${index}`, queue: "default" }),
				),
			),
		});
		await db.client.invoke({ task_key: "listener", queue: "default" });
		const { executions } = await db.client.getExecutions({
			orchestratorId,
			queueName: "default",
			batchSize: 1,
			taskKeys: ["listener"],
		});
		const [listener] = executions;
		if (!listener) throw new Error("expected a claim");
		await db.client.setListens({
			executionId: listener.id,
			queue: "default",
			orchestratorId,
			claimToken: listener.claim_token,
			listens: compileListens(
				Object.fromEntries(
					listens.map((filter, index) => [`${index}`, { event: ORDER_PLACED, filter }]),
				),
				[ORDER_PLACED],
			),
			unlisten: [],
		});
		await db.sql`analyze`;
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

	describe.each(["force_custom_plan", "force_generic_plan"])("%s", (mode) => {
		test("does not read every filter that shares a field with the event", async () => {
			// with fewer, the planner may read and sort all of them to count up to 100
			const count = 5_000;
			await subscribe(
				[],
				Array.from({ length: count }, (_, index) => ({
					tenant: ["v0"],
					paid: [true],
					orderId: [index],
				})),
			);
			const eventIds = await emit([{ tenant: "v0", paid: true, orderId: 7 }]);
			await db.sql`select set_config('plan_cache_mode', ${mode}, false)`;

			const [row] = await db.sql<{ "QUERY PLAN": { Plan: PlanNode }[] }[]>`
				explain (analyze, format json)
				${new QueryBuilder(db.sql).buildDispatchCustomEvents({ eventIds, orchestratorId })}
			`;

			const plan = row?.["QUERY PLAN"][0]?.Plan;
			if (!plan) throw new Error("expected a plan");
			expect(termsRead(plan)).toBeLessThan(count / 2);
		});

		// filters of one and of several fields, few and many other operators than equality
		test.each([
			{ seed: 1, fieldCount: 2, patterns: 0 },
			{ seed: 2, fieldCount: 3, patterns: 0.03 },
			{ seed: 3, fieldCount: 3, patterns: 0.4 },
			{ seed: 4, fieldCount: 1, patterns: 0.1 },
		])("finds exactly the filters that match: %o", async ({ seed, fieldCount, patterns }) => {
			const rng = random(seed);
			const filters = Array.from({ length: 500 }, (_, index) =>
				index % 100 === 0
					? {}
					: randomFilter(rng, index % 10 === 1 ? 1 : fieldCount + rng.int(3), patterns),
			);
			const payloads = Array.from({ length: 20 }, () =>
				Object.fromEntries(
					FIELDS.filter(() => rng.chance(0.7)).map((field) => [field, randomValue(rng, field)]),
				),
			);
			await subscribe(filters, filters);
			const eventIds = await emit(payloads);
			await db.sql`select set_config('plan_cache_mode', ${mode}, false)`;

			const events = await new QueryBuilder(db.sql).buildDispatchCustomEvents({
				eventIds,
				orchestratorId,
			});

			const expected = payloads
				.flatMap((payload, event) =>
					filters.flatMap((filter, index) =>
						matches(payload, filter) ? [`${eventIds[event]} ${index}`] : [],
					),
				)
				.toSorted();
			expect(expected.length).toBeGreaterThan(0);
			const listened = events.flatMap((event) =>
				event.listens.flatMap((delivery) =>
					delivery.listens.map((name) => `${event.event_id} ${name}`),
				),
			);
			expect(listened.toSorted()).toEqual(expected);
			const triggered = await db.sql<{ delivery: string }[]>`
				select parent_execution_id || ' ' || task_key as delivery
				from pgconductor._private_executions
				where queue = 'default' and parent_execution_id is not null
			`;
			expect(triggered.map((row) => row.delivery).toSorted()).toEqual(expected);
		});
	});

	test("the migration gives up on a held lock, and filters from before it still match", async () => {
		const migration = 11;
		db = await pool.child({ installed: false });
		const store = new MigrationStore();
		const migrate = async (version: number) => {
			const found = store.getMigration(version);
			if (!found) throw new Error(`no migration ${version}`);
			return db.client.applyMigration(found);
		};
		for (let version = 0; version < migration; version++) await migrate(version);
		orchestratorId = await db.registerOrchestrator();
		await subscribe(
			[],
			[
				{ tenant: ["v0"], orderId: [1] },
				{ tenant: ["v0"], orderId: [2] },
			],
		);

		const other = postgres(db.url, { max: 1 });
		await other.begin(async (tx) => {
			await tx`select 1 from pgconductor._private_event_filter_terms`;
			expect(await migrate(migration)).toBe("busy");
		});
		await other.end();
		expect(await migrate(migration)).toBe("applied");
		await new SchemaManager(db.client).ensureLatest(new AbortController().signal);

		const eventIds = await emit([{ tenant: "v0", orderId: 1 }]);
		const [event] = await new QueryBuilder(db.sql).buildDispatchCustomEvents({
			eventIds,
			orchestratorId,
		});
		expect(event?.listens.map((delivery) => delivery.listens)).toEqual([["0"]]);
	}, 30_000);
});
