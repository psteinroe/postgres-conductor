import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { Conductor, type WaitForResultOptions } from "../../src/conductor";
import type { GetExecutionArgs } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";

const executionId = "0190a0a0-0000-7000-8000-000000000000";

describe("conductor.waitForResult polling", () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	// Waits for an execution that ends after `doneMs` and records when each read happened
	function wait(doneMs: number, options?: WaitForResultOptions) {
		const conductor = Conductor.create({
			connectionString: "postgres://localhost:1/unused",
			tasks: TaskSchemas.fromSchema([defineTask({ name: "work", queue: "jobs" })]),
			context: {},
		});
		const start = Date.now();
		const reads: number[] = [];
		const lookups: GetExecutionArgs[] = [];
		vi.spyOn(conductor.db, "getExecutionResult").mockImplementation(async (args) => {
			reads.push(Date.now() - start);
			lookups.push(args);
			const done = Date.now() - start >= doneMs;
			return {
				taskKey: "work",
				queue: "jobs",
				status: done ? "completed" : "running",
				result: done ? "ok" : null,
				error: null,
			};
		});
		return { result: conductor.waitForResult(executionId, options), reads, lookups };
	}

	test("by default the delay grows from 20 ms with the time waited, up to 1 s", async () => {
		const { result, reads } = wait(20_000);
		await vi.advanceTimersByTimeAsync(21_000);
		expect(await result).toBe("ok");

		const delays = reads.slice(1).map((at, i) => at - (reads[i] || 0));
		expect(delays[0]).toBe(20);
		for (const [i, delay] of delays.entries()) {
			expect(delay).toBeLessThanOrEqual(Math.min(30 + (reads[i] || 0) / 4, 1000));
		}
		expect(delays.at(-1)).toBe(1000);
		expect(reads.filter((at) => at < 1000).length).toBeLessThanOrEqual(12);
	});

	test("an explicit pollIntervalMs stays fixed", async () => {
		const { result, reads } = wait(1000, { pollIntervalMs: 250 });
		await vi.advanceTimersByTimeAsync(1000);
		expect(await result).toBe("ok");
		expect(reads).toEqual([0, 250, 500, 750, 1000]);
	});

	test("without a task, reads after the first look only in the execution's queue", async () => {
		const { result, lookups } = wait(40);
		await vi.advanceTimersByTimeAsync(1000);
		await result;
		const task = { key: "work", queue: "jobs" };
		expect(lookups).toEqual([
			{ executionId, task: undefined },
			{ executionId, task },
			{ executionId, task },
		]);
	});

	test("an abort ends the wait at once and leaves no timer", async () => {
		const controller = new AbortController();
		const { result, reads } = wait(Infinity, { signal: controller.signal });
		const rejected = expect(result).rejects.toThrow("stopped waiting");
		await vi.advanceTimersByTimeAsync(10_000);
		const before = reads.length;
		controller.abort(new Error("stopped waiting"));
		await rejected;
		expect(reads).toHaveLength(before);
		expect(vi.getTimerCount()).toBe(0);
	});
});
