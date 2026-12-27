import postgres from "postgres";
import { expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import { Orchestrator, type OrchestratorOptions } from "../../src/orchestrator";
import { defineTask } from "../../src/task-definition";

// postgres.js connects with the first query, so no database is needed
function defaultWorkerConcurrency(
	sql: postgres.Sql,
	custom: (number | undefined)[] = [],
	defaultWorker?: OrchestratorOptions["defaultWorker"],
) {
	const queues = custom.map((concurrency, i) => ({ name: `custom-${i}`, concurrency }));
	const conductor = Conductor.create({
		sql,
		tasks: [defineTask({ name: "task" })],
		context: {},
	});
	const task = conductor.createTask({ name: "task" }, { invocable: true }, async () => {});
	const workers = queues.map(({ name, concurrency }) =>
		conductor.createWorker({ queue: name, tasks: [], config: concurrency ? { concurrency } : {} }),
	);
	const buildWorker = vi.spyOn(conductor, "buildWorker");
	Orchestrator.create({ conductor, tasks: [task], workers, defaultWorker });
	const worker = buildWorker.mock.results[0];
	return worker?.type === "return" ? worker.value.concurrency : undefined;
}

test.each([
	[1, 1],
	[2, 1],
	[3, 1],
	[4, 2],
	[5, 3],
	[10, 8],
	[12, 10],
	[50, 10],
])("on a pool of %i the default worker runs %i at once", (max, expected) => {
	expect(defaultWorkerConcurrency(postgres({ max }))).toBe(expected);
});

test("the default counts the slots of the orchestrator's other workers", () => {
	expect(defaultWorkerConcurrency(postgres({ max: 10 }), [5])).toBe(3);
	expect(defaultWorkerConcurrency(postgres({ max: 10 }), [undefined, undefined])).toBe(6);
	expect(defaultWorkerConcurrency(postgres({ max: 10 }), [20])).toBe(1);
});

test("max in the connection string is a string, with which postgres.js opens one connection", () => {
	expect(defaultWorkerConcurrency(postgres("postgres://localhost/db?max=20"))).toBe(1);
});

test("a configured concurrency is kept, whatever the pool", () => {
	expect(defaultWorkerConcurrency(postgres({ max: 5 }), [], { concurrency: 20 })).toBe(20);
	expect(defaultWorkerConcurrency(postgres({ max: 10 }), [], { concurrency: 1 })).toBe(1);
	expect(defaultWorkerConcurrency(postgres({ max: 10 }), [], { pollIntervalMs: 100 })).toBe(8);
});
