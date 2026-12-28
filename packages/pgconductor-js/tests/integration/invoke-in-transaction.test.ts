import type { Pool, PoolClient } from "pg";
import { z } from "zod";
import { afterAll, beforeAll, expect, test } from "vitest";
import { Conductor } from "../../src/conductor";
import { defineEvent } from "../../src/event-definition";
import { defineTask } from "../../src/task-definition";
import { TestDatabasePool } from "../fixtures/test-database";

let pool: TestDatabasePool;

beforeAll(async () => {
	pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
	await pool?.destroy();
});

const sendReceipt = defineTask({
	name: "send-receipt",
	payload: z.object({ orderId: z.number() }),
});
const session = defineTask({
	name: "session",
	signals: { paid: z.object({ orderId: z.number() }) },
});
const orderPaid = defineEvent({ name: "order.paid", payload: z.object({ orderId: z.number() }) });

const conductorOn = (connection: { pool: Pool } | { client: PoolClient }) =>
	Conductor.create({
		...connection,
		tasks: [sendReceipt, session],
		events: [orderPaid],
		context: {},
	});

// The pool has one connection, so a call that left the transaction would wait for it forever
test("a conductor on a transaction's client invokes, emits and signals as part of it", async () => {
	const db = await pool.child();
	await conductorOn({ pool: db.pool }).ensureInstalled();
	await db.sql`create table orders (id int primary key)`;

	const pay = (orderId: number, fail: boolean) =>
		db.sql.begin(async (tx) => {
			await tx`insert into orders (id) values (${orderId})`;
			const conductor = conductorOn({ client: tx.client });
			await conductor.invoke({ name: "send-receipt" }, { orderId });
			await conductor.emit("order.paid", { orderId });
			await conductor.signalWithStart({
				task: "session",
				key: "customer-1",
				signal: { name: "paid", id: `paid-${orderId}`, payload: { orderId } },
			});
			if (fail) throw new Error("payment declined");
		});

	const stored = async () => ({
		orders: (await db.sql<{ id: number }[]>`select id from orders order by id`).map((o) => o.id),
		executions: (
			await db.sql<{ task_key: string }[]>`
				select task_key from pgconductor._private_executions order by task_key
			`
		).map((e) => e.task_key),
		signals: (
			await db.sql<{ id: string }[]>`
				select id from pgconductor._private_execution_signals order by id
			`
		).map((s) => s.id),
	});

	// Nothing of a rolled back transaction is left
	await expect(pay(1, true)).rejects.toThrow("payment declined");
	expect(await stored()).toEqual({ orders: [], executions: [], signals: [] });

	await pay(2, false);
	const committed = {
		orders: [2],
		executions: ["pgconductor.event-dispatch", "send-receipt", "session"],
		signals: ["paid-2"],
	};
	expect(await stored()).toEqual(committed);

	// Nor is a signal to an execution that was already open
	await expect(pay(3, true)).rejects.toThrow("payment declined");
	expect(await stored()).toEqual(committed);
});
