import { expect, test } from "vitest";
import { Task } from "../../src/task";

// Dedupe keys are {scheduled|dynamic}::{name}::{timestamp}
test("a cron trigger name cannot contain '::'", () => {
	const create = (name: string) =>
		new Task(
			{ name: "report" },
			[{ invocable: true }, { cron: "0 9 * * *", name }],
			async () => {},
		);
	expect(() => create("reports::daily")).toThrow("cron trigger name cannot contain '::'");
	expect(() => create("reports:daily")).not.toThrow();
});
