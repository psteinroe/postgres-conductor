import { afterEach, beforeEach, expect, test, vi } from "vitest";
import type { ClaimResult, Execution } from "../../../src/database-client";
import { StatisticsRefresher } from "../../../src/lib/statistics-refresher";

const PARTITION = "pgconductor.executions_default";
const BATCH = 10;

// Runs until the test ends it or the deadline aborts, like DatabaseClient.query()
let end: { resolve: () => void; reject: (reason: unknown) => void };
const analyzePartition = vi.fn(
	(_partition: string, options?: { deadline?: AbortSignal }) =>
		new Promise<void>((resolve, reject) => {
			end = { resolve, reject };
			options?.deadline?.addEventListener("abort", () => reject(options.deadline?.reason));
		}),
);
let abort: AbortController;
let refresher: StatisticsRefresher;

beforeEach(() => {
	vi.useFakeTimers();
	analyzePartition.mockClear();
	abort = new AbortController();
	refresher = new StatisticsRefresher({ analyzePartition }, abort.signal);
});

afterEach(() => {
	vi.useRealTimers();
});

const execution: Execution = {
	id: "execution",
	claim_token: "token",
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

function claim(reason: "grown" | "sparse" | null, claimed = BATCH, batchSize = BATCH) {
	const result: ClaimResult = {
		executions: Array.from({ length: claimed }, () => execution),
		signals: [],
		cancelled: [],
		stale_statistics: reason && { partition: PARTITION, reason },
	};
	refresher.afterClaim(result, batchSize);
	return analyzePartition.mock.calls.length;
}

async function finishRefresh() {
	end.resolve();
	await refresher.finished();
	await vi.advanceTimersByTimeAsync(1000);
}

test("refreshes a partition that grew, whatever the claim found", async () => {
	expect(claim(null)).toBe(0);
	expect(claim("grown", 0, 0)).toBe(1);
	expect(analyzePartition).toHaveBeenCalledWith(PARTITION, { deadline: abort.signal });
	await finishRefresh();
	expect(claim("grown", 0)).toBe(2);
});

test("runs one refresh at a time and waits a second after it", async () => {
	claim("grown");
	await vi.advanceTimersByTimeAsync(5000);
	expect(claim("grown")).toBe(1);

	end.resolve();
	await refresher.finished();
	await vi.advanceTimersByTimeAsync(999);
	expect(claim("grown")).toBe(1);
	await vi.advanceTimersByTimeAsync(1);
	expect(claim("grown")).toBe(2);
});

test("repeats a refresh once when a full claim finds the partition sparse", async () => {
	expect(claim("sparse")).toBe(0);
	claim("grown");
	await finishRefresh();

	expect(claim("sparse", BATCH - 1)).toBe(1);
	// A poll of running executions claims nothing, so it is not full
	expect(claim("sparse", 0, 0)).toBe(1);
	expect(claim("sparse")).toBe(2);
	await finishRefresh();
	expect(claim("sparse")).toBe(2);

	expect(claim("grown")).toBe(3);
	await finishRefresh();
	expect(claim("sparse")).toBe(4);
});

test("a failed refresh does not reject and is tried again", async () => {
	claim("grown");
	end.reject(new Error("canceling statement due to statement timeout"));
	await expect(refresher.finished()).resolves.toBeUndefined();
	await vi.advanceTimersByTimeAsync(1000);
	expect(claim("grown")).toBe(2);
});

test("finished() waits for the running refresh, which stopping ends", async () => {
	await refresher.finished();
	claim("grown");
	let finished = false;
	const waiting = refresher.finished().then(() => {
		finished = true;
	});
	await vi.advanceTimersByTimeAsync(5000);
	expect(finished).toBe(false);
	abort.abort();
	await waiting;
	expect(finished).toBe(true);
});
