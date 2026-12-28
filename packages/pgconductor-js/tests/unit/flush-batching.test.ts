import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import type { Execution } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import { waitFor } from "../../src/lib/wait-for";
import type { GetExecutionsArgs } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { Worker, type WorkerConfig } from "../../src/worker";
import { MockDatabaseClient } from "../mocks/database-client.mock";

let worker: Worker | undefined;

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(async () => {
	const stopped = worker?.stop();
	await vi.advanceTimersByTimeAsync(5_000);
	await stopped;
	vi.useRealTimers();
});

/**
 * Runs a worker whose claims always come back full, with one slot unless configured, for `forMs`.
 * Returns when each settlement was sent and how many results it carried.
 */
async function settlements(
	handlerMs: number,
	forMs: number,
	config: Partial<WorkerConfig> = {},
): Promise<{ at: number; results: number }[]> {
	const start = Date.now();
	const sent: { at: number; results: number }[] = [];
	let claimed = 0;
	const db = new MockDatabaseClient({
		getExecutions: async ({ batchSize }: GetExecutionsArgs) => ({
			executions: Array.from({ length: batchSize }, () => {
				const id = `execution-${++claimed}`;
				return {
					id,
					claim_token: id,
					task_key: "work",
					queue: "default",
					payload: {},
					signals: [],
					listens: [],
					waiting_on_execution_id: null,
					waiting_step_key: null,
					locked_by: "orchestrator",
					cancelled: false,
					last_error: null,
					created_at: "2030-01-01T00:00:00Z",
				};
			}) as Execution[],
			signals: [],
			cancelled: [],
		}),
		returnExecutions: async ({ results }) => {
			sent.push({ at: Date.now() - start, results: results.length });
		},
	});
	const conductor = Conductor.create({
		connectionString: "postgres://unused",
		tasks: TaskSchemas.fromSchema([defineTask({ name: "work" })]),
		context: {},
	});
	const task = conductor.createTask({ name: "work" }, { invocable: true }, async () => {
		await waitFor(handlerMs);
	});
	worker = new Worker("default", [task], db as never, new DefaultLogger(), config);
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(forMs);
	return [...sent];
}

test("with a backlog, the result of a slow handler does not wait for flushIntervalMs", async () => {
	expect(await settlements(1_500, 5_000)).toEqual([
		{ at: 1_700, results: 1 },
		{ at: 3_200, results: 1 },
		{ at: 4_700, results: 1 },
	]);
});

test("with a backlog, results that keep arriving still fill whole batches", async () => {
	expect(await settlements(100, 3_500)).toEqual([
		{ at: 1_000, results: 10 },
		{ at: 2_000, results: 10 },
		{ at: 3_000, results: 10 },
	]);
});

test("results that keep arriving wait no longer than flushIntervalMs after the first", async () => {
	const sent = await settlements(150, 3_000, { flushIntervalMs: 1_000, flushBatchSize: 100 });
	expect(sent.map(({ at }) => at)).toEqual([1_150, 2_200]);
});

test.each([
	["shorter", 50, 1_050],
	["longer", 20_000, 3_000],
])("a %s flushIntervalMs keeps its effect", async (_name, flushIntervalMs, firstAt) => {
	const [first] = await settlements(1_000, 5_000, { flushIntervalMs, flushBatchSize: 3 });
	expect(first?.at).toBe(firstAt);
});
