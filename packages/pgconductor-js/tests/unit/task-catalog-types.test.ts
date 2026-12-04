import { describe, expect, test } from "vitest";
import { expectTypeOf } from "expect-type";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineTask } from "../../src/task-definition";

const mockSql = Object.assign((() => Promise.resolve([])) as any, {
	json: (val: any) => val,
	unsafe: () => Promise.resolve([]),
});

const send = defineTask({
	name: "send",
	payload: z.object({ to: z.string() }),
});
const counter = defineTask({
	name: "counter",
	state: z.object({ count: z.number() }),
});

/** The definitions as the array itself, as `events` takes them. */
const direct = Conductor.create({ sql: mockSql, tasks: [send, counter], context: {} });

describe("tasks takes the definitions as an array, as events does", () => {
	test("payloads and state are typed by the array's definitions", () => {
		if (false) {
			void direct.invoke({ name: "send" }, { to: "a" });
			// @ts-expect-error: `to` is required
			void direct.invoke({ name: "send" }, {});
			// @ts-expect-error: no task of that name
			void direct.invoke({ name: "nope" }, {});
			direct.createTask({ name: "send" }, { invocable: true }, async (event, ctx) => {
				expectTypeOf(event.payload.to).toEqualTypeOf<string>();
				await ctx.invoke("count", { name: "counter" }, {});
			});
			direct.createTask({ name: "counter" }, { invocable: true }, async (_event, ctx) => {
				// @ts-expect-error: the state's count is a number
				await ctx.setState({ count: "5" });
			});
		}
	});

	test("an invoke whose payload does not match the array's schema throws before anything is stored", async () => {
		await expect(
			// @ts-expect-error: `to` must be a string
			direct.invoke({ name: "send" }, { to: 1 }),
		).rejects.toThrow('Invalid payload for task "send": to:');
	});
});
