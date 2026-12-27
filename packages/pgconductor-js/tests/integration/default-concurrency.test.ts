import postgres from "postgres";
import { afterAll, beforeAll, expect, test } from "vitest";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { Orchestrator } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";

let pool: TestDatabasePool;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
	await pool?.destroy();
});

// Handlers that hold every connection while ctx.step() waits for one hang for good
test("the default concurrency leaves connections for steps inside a handler's transaction", async () => {
	const db = await pool.child();
	const sql = postgres(db.url);
	const conductor = Conductor.create({
		sql,
		tasks: [defineTask({ name: "transaction" })],
		context: {},
	});
	let active = 0;
	let peak = 0;
	let finished = 0;
	const task = conductor.createTask(
		{ name: "transaction" },
		{ invocable: true },
		async (_event, ctx) => {
			await sql.begin(async (tx) => {
				peak = Math.max(peak, ++active);
				await tx`select pg_sleep(0.2)`;
				await ctx.step("inside", () => 1);
				active--;
			});
			finished++;
		},
	);
	const orchestrator = Orchestrator.create({ conductor, tasks: [task] });

	try {
		await conductor.ensureInstalled();
		await conductor.invoke(
			{ name: "transaction" },
			Array.from({ length: 24 }, () => ({ payload: {} })),
		);
		await orchestrator.drain();
		expect(finished).toBe(24);
		expect(peak).toBe(8);
	} finally {
		// Ends connections a hung handler still holds
		await sql.end({ timeout: 0 });
	}
});

test("on a single connection the default runs one execution at a time, in order", async () => {
	const db = await pool.child();
	const conductor = Conductor.create({
		sql: db.sql,
		tasks: [defineTask({ name: "ordered", payload: z.object({ i: z.number() }) })],
		context: {},
	});
	const events: string[] = [];
	const task = conductor.createTask({ name: "ordered" }, { invocable: true }, async (event) => {
		events.push(`start ${event.payload.i}`);
		await new Promise((resolve) => setTimeout(resolve, 5));
		events.push(`end ${event.payload.i}`);
	});

	await conductor.ensureInstalled();
	const order = [0, 1, 2, 3, 4];
	await conductor.invoke(
		{ name: "ordered" },
		order.map((i) => ({ payload: { i } })),
	);
	await Orchestrator.create({ conductor, tasks: [task] }).drain();

	expect(events).toEqual(order.flatMap((i) => [`start ${i}`, `end ${i}`]));
});
