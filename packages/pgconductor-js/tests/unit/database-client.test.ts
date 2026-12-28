import { afterEach, test, expect, describe, vi } from "vitest";
import { DatabaseClient } from "../../src/database-client";
import type { Sql } from "postgres";

// Helper to create a mock Sql instance with proper postgres.js interface
function createMockSql(handler: () => Promise<any[]> | any[]): Sql & { json: (val: any) => any } {
	const wrappedHandler = () => {
		try {
			const result = handler();
			// Ensure result is a promise
			return result instanceof Promise ? result : Promise.resolve(result);
		} catch (err) {
			// Convert synchronous errors to promise rejections
			return Promise.reject(err);
		}
	};

	const sqlFn = function (strings: TemplateStringsArray, ...values: any[]) {
		return wrappedHandler();
	} as any;

	sqlFn.unsafe = wrappedHandler;
	sqlFn.json = (val: any) => val; // Pass through for mock

	return sqlFn as Sql & { json: (val: any) => any };
}

// A statement that can run again without a second effect, so it takes a signal
const start = {
	executionId: "execution-id",
	queue: "default",
	orchestratorId: "orchestrator-id",
	claimToken: "claim-token",
	key: "start",
	spec: { task_key: "test-task", queue: "default", payload: {}, dedupe_key: "dedupe-key" },
	cancelWithParent: false,
};

describe("DatabaseClient retry behavior", () => {
	test("retries on retryable errors when signal provided", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			if (attemptCount < 3) {
				const err = new Error("Connection reset") as Error & { code?: string };
				err.code = "ECONNRESET";
				throw err;
			}
			return Promise.resolve([{ id: "test-id" }]);
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		const signal = new AbortController().signal;
		const result = await db.startExecution(start, { signal });

		expect(result).toEqual({ id: "test-id", started: false });
		expect(attemptCount).toBe(3);
	}, 10000);

	test("keeps retrying every few seconds however long an outage lasts", async () => {
		vi.useFakeTimers();
		const random = vi.spyOn(Math, "random").mockReturnValue(1);
		try {
			const attempts: number[] = [];
			const db = new DatabaseClient({
				sql: createMockSql(() => {
					attempts.push(Date.now());
					throw Object.assign(new Error("Connection refused"), { code: "ECONNREFUSED" });
				}),
				logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
			});
			const controller = new AbortController();
			const result = db.startExecution(start, { signal: controller.signal }).catch(() => {});
			await vi.advanceTimersByTimeAsync(10 * 60_000);
			controller.abort();
			await result;

			const waits = attempts.slice(1).map((at, i) => at - (attempts[i] || 0));
			// The first retries come fast, the later ones at most 5 s apart plus jitter
			expect(waits[0]).toBe(150);
			expect(Math.max(...waits)).toBe(7_500);
		} finally {
			random.mockRestore();
			vi.useRealTimers();
		}
	});

	test("fails fast on retryable errors when no signal provided", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			const err = new Error("Connection reset") as Error & { code?: string };
			err.code = "ECONNRESET";
			throw err;
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		try {
			await db.invoke({
				task_key: "test-task",
				queue: "default",
				payload: {},
			});
			expect.unreachable("Should have thrown");
		} catch (err) {
			expect((err as Error).message).toBe("Connection reset");
			expect(attemptCount).toBe(1);
		}
	});

	test("respects abort signal during retries", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			const err = new Error("Deadlock detected") as Error & { code?: string };
			err.code = "40P01";
			throw err;
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		const controller = new AbortController();

		// Abort during the first backoff
		setTimeout(() => controller.abort(), 20);

		try {
			await db.startExecution(start, { signal: controller.signal });
			expect.unreachable("Should have thrown");
		} catch (err) {
			expect((err as Error).message).toBe("Deadlock detected");
			expect(attemptCount).toBe(1);
		}
	});

	test("fails immediately on non-retryable errors with signal", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			const err = new Error("Syntax error") as Error & { code?: string };
			err.code = "42601";
			throw err;
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		const signal = new AbortController().signal;

		try {
			await db.startExecution(start, { signal });
			expect.unreachable("Should have thrown");
		} catch (err) {
			expect((err as Error).message).toBe("Syntax error");
			expect(attemptCount).toBe(1);
		}
	});

	test("fails immediately on non-retryable errors without signal", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			const err = new Error("Syntax error") as Error & { code?: string };
			err.code = "42601";
			throw err;
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		try {
			await db.invoke({
				task_key: "test-task",
				queue: "default",
				payload: {},
			});
			expect.unreachable("Should have thrown");
		} catch (err) {
			expect((err as Error).message).toBe("Syntax error");
			expect(attemptCount).toBe(1);
		}
	});

	test("succeeds immediately when no errors", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			return Promise.resolve([{ id: "success-id" }]);
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		// Test with signal
		const resultWithSignal = await db.startExecution(start, {
			signal: new AbortController().signal,
		});
		expect(resultWithSignal).toEqual({ id: "success-id", started: false });
		expect(attemptCount).toBe(1);

		// Reset counter
		attemptCount = 0;

		// Test without signal
		const resultWithoutSignal = await db.invoke({
			task_key: "test-task",
			queue: "default",
			payload: {},
		});
		expect(resultWithoutSignal).toBe("success-id");
		expect(attemptCount).toBe(1);
	});

	test("retries on serialization failure", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			if (attemptCount < 2) {
				const err = new Error("Serialization failure") as Error & {
					code?: string;
				};
				err.code = "40001";
				throw err;
			}
			return Promise.resolve([{ id: "success-after-retry" }]);
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		const signal = new AbortController().signal;
		const result = await db.startExecution(start, { signal });

		expect(result).toEqual({ id: "success-after-retry", started: false });
		expect(attemptCount).toBe(2);
	}, 10000);

	test("retries a statement a cancel meant for an earlier one hit", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			if (attemptCount < 2) {
				const err = new Error("canceling statement due to user request") as Error & {
					code?: string;
				};
				err.code = "57014";
				throw err;
			}
			return Promise.resolve([{ id: "success-after-cancel" }]);
		});
		const db = new DatabaseClient({
			sql: mockSql,
			logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
		});

		const result = await db.startExecution(start, { signal: new AbortController().signal });

		expect(result).toEqual({ id: "success-after-cancel", started: false });
		expect(attemptCount).toBe(2);
	}, 10000);

	test("does not retry a statement its own deadline cancelled", async () => {
		const deadline = new AbortController();
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			deadline.abort(new Error("deadline"));
			const err = new Error("canceling statement due to user request") as Error & {
				code?: string;
			};
			err.code = "57014";
			return Promise.reject(err);
		});
		const db = new DatabaseClient({
			sql: mockSql,
			logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
		});

		await expect(
			db.startExecution(start, { signal: new AbortController().signal, deadline: deadline.signal }),
		).rejects.toThrow();
		expect(attemptCount).toBe(1);
	});

	test.each([
		{ endsAfterMs: 5, cancels: 0 },
		{ endsAfterMs: 60_000, cancels: 1 },
	])(
		"a timed-out result read that takes $endsAfterMs ms is cancelled $cancels times",
		async ({ endsAfterMs, cancels }) => {
			vi.useFakeTimers();
			try {
				const cancel = vi.fn();
				const mockSql = createMockSql(() =>
					Object.assign(new Promise<object[]>((resolve) => setTimeout(resolve, endsAfterMs, [])), {
						cancel,
					}),
				);
				const db = new DatabaseClient({
					sql: mockSql,
					logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
				});
				const deadline = new AbortController();
				const read = db.getExecutionResult(
					{ executionId: crypto.randomUUID() },
					{ signal: deadline.signal },
				);
				deadline.abort(new Error("deadline"));

				await expect(read).rejects.toThrow("deadline");
				expect(cancel).not.toHaveBeenCalled();
				await vi.advanceTimersByTimeAsync(2000);
				expect(cancel).toHaveBeenCalledTimes(cancels);
			} finally {
				vi.useRealTimers();
			}
		},
	);

	test("retries on lock not available", async () => {
		let attemptCount = 0;
		const mockSql = createMockSql(() => {
			attemptCount++;
			if (attemptCount < 2) {
				const err = new Error("Lock not available") as Error & { code?: string };
				err.code = "55P03";
				throw err;
			}
			return Promise.resolve([{ id: "success-after-lock" }]);
		});

		const db = new DatabaseClient({
			sql: mockSql,
			logger: {
				info: vi.fn(),
				warn: vi.fn(),
				error: vi.fn(),
				debug: vi.fn(),
			},
		});

		const signal = new AbortController().signal;
		const result = await db.startExecution(start, { signal });

		expect(result).toEqual({ id: "success-after-lock", started: false });
		expect(attemptCount).toBe(2);
	}, 10000);
});

describe("DatabaseClient pool size", () => {
	afterEach(() => {
		vi.unstubAllEnvs();
	});

	function optionsOf(query: string, pgmax?: string) {
		vi.stubEnv("PGMAX", pgmax);
		const db = new DatabaseClient({
			connectionString: `postgres://user:secret@first:5433,second:5434/app${query}`,
			logger: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
		});
		return db["sql"].options;
	}

	test.each([
		{ query: "?max=5", pgmax: undefined, max: 5 },
		{ query: "", pgmax: "5", max: 5 },
		{ query: "?max=5", pgmax: "7", max: 5 },
		{ query: "", pgmax: undefined, max: 10 },
	])("'$query' with PGMAX=$pgmax gives $max connections", ({ query, pgmax, max }) => {
		expect(optionsOf(query, pgmax).max).toBe(max);
	});

	// postgres.js opens Array(max).length connections; none would hang every query
	test.each(["?max=0", "?max=", "?max=abc"])("'%s' gives one connection", (query) => {
		expect(Array(optionsOf(query).max)).toHaveLength(1);
	});

	test("keeps the other options of the URL", () => {
		expect(
			optionsOf("?max=5&prepare=false&idle_timeout=20&application_name=app&sslmode=require"),
		).toMatchObject({
			host: ["first", "second"],
			port: [5433, 5434],
			database: "app",
			user: "user",
			pass: "secret",
			max: 5,
			prepare: false,
			idle_timeout: 20,
			ssl: "require",
			connection: { application_name: "app" },
		});
	});
});
