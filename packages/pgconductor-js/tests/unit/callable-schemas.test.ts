import { expect, test } from "vitest";
import { z } from "zod";
import {
	checkPayload,
	defineTask,
	parseSignalPayload,
	validateState,
} from "../../src/task-definition";

// A Standard Schema may be a function, as ArkType's types are
function callable<T extends z.ZodObject>(schema: T) {
	return Object.assign(() => {}, { "~standard": schema["~standard"] });
}

const schema = callable(z.object({ n: z.number() }));
const definition = defineTask({
	name: "task",
	payload: schema,
	state: schema,
	signals: { set: schema },
});

test("schemas that are functions validate like objects", async () => {
	const task = { name: "task", queue: "default" };
	await expect(checkPayload([definition], task, { n: "no" })).rejects.toThrow("Invalid payload");
	await expect(checkPayload([definition], task, { n: 1 })).resolves.not.toThrow();
	await expect(validateState([definition], task, { n: "no" })).rejects.toThrow("Invalid state");
	await expect(parseSignalPayload(definition.signals, "task", "set", { n: "no" })).resolves.toEqual(
		{
			error: expect.stringContaining("Invalid payload of signal"),
		},
	);
});
