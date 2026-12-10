import { describe, expect, test } from "vitest";
import { expectTypeOf } from "expect-type";
import type { Sql } from "postgres";
import { z } from "zod";
import { Conductor } from "../../src/conductor";
import { defineTask } from "../../src/task-definition";
import {
	WorkflowEntrypoint,
	workflow,
	workflowBinding,
	type InstanceStatus,
	type WorkflowEvent,
	type WorkflowStep,
} from "../../src/workflows";

const definition = defineTask({
	name: "wf",
	payload: z.object({ a: z.string() }),
	returns: z.object({ n: z.number() }),
});

function conductor() {
	return Conductor.create({ sql: {} as Sql, tasks: [definition], context: {} });
}

describe("workflow types", () => {
	test("a workflow class must take the task's payload and return its result", () => {
		const c = conductor();
		class Right extends WorkflowEntrypoint<undefined, { a: string }, { n: number }> {
			async run(event: WorkflowEvent<{ a: string }>, step: WorkflowStep) {
				const length = await step.do("length", () => event.payload.a.length);
				return { n: length };
			}
		}
		class WrongOutput extends WorkflowEntrypoint<undefined, { a: string }, { n: string }> {
			async run() {
				return { n: "x" };
			}
		}
		class WrongParams extends WorkflowEntrypoint<undefined, { b: number }, { n: number }> {
			async run() {
				return { n: 1 };
			}
		}

		c.createTask({ name: "wf" }, { invocable: true }, workflow(Right));
		// @ts-expect-error the task returns { n: number }
		c.createTask({ name: "wf" }, { invocable: true }, workflow(WrongOutput));
		// @ts-expect-error the task's payload is { a: string }
		c.createTask({ name: "wf" }, { invocable: true }, workflow(WrongParams));
		expect(true).toBe(true);
	});

	test("env is required when the class needs one", () => {
		const c = conductor();
		class NeedsEnv extends WorkflowEntrypoint<{ key: string }, { a: string }, { n: number }> {
			async run() {
				return { n: this.env.key.length };
			}
		}
		c.createTask({ name: "wf" }, { invocable: true }, workflow(NeedsEnv, { key: "k" }));
		// @ts-expect-error env is missing
		c.createTask({ name: "wf" }, { invocable: true }, workflow(NeedsEnv));
		expect(true).toBe(true);
	});

	test("a binding types params and output by the task", () => {
		const binding = workflowBinding(conductor(), { name: "wf" });
		expectTypeOf(binding.create)
			.parameter(0)
			.toEqualTypeOf<{ id?: string; params?: { a: string } } | undefined>();
		expectTypeOf<ReturnType<Awaited<ReturnType<typeof binding.get>>["status"]>>().toEqualTypeOf<
			Promise<InstanceStatus<{ n: number }>>
		>();
	});
});
