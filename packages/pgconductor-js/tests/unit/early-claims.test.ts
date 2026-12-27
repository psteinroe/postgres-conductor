import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import type { ClaimResult, Execution, ReadyWork } from "../../src/database-client";
import { DefaultLogger } from "../../src/lib/logger";
import type { GetExecutionsArgs } from "../../src/query-builder";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { Worker, type WorkerConfig } from "../../src/worker";
import { MockDatabaseClient } from "../mocks/database-client.mock";

const POLL = 1_000;
const WAKE = 100;

const workers: Worker[] = [];

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(async () => {
	const stopped = Promise.all(workers.splice(0).map((worker) => worker.stop()));
	await vi.advanceTimersByTimeAsync(POLL);
	await stopped;
	vi.useRealTimers();
});

type Claim = (args: GetExecutionsArgs) => Promise<Partial<ClaimResult>>;

/** A worker on a mock database; `claims` holds when each claim was sent, from the start of the test */
async function setup(
	config: Partial<WorkerConfig> = { wakeIntervalMs: WAKE },
	task: { groupConcurrency?: number; window?: [string, string] } = {},
) {
	const listeners = new Set<(ready?: ReadyWork[]) => void>();
	const start = Date.now();
	const claims: number[] = [];
	const args: GetExecutionsArgs[] = [];
	const next: Claim[] = [];
	const db = new MockDatabaseClient({
		onWork: (listener) => {
			listeners.add(listener);
			return () => listeners.delete(listener);
		},
		getExecutions: async (claim) => {
			claims.push(Date.now() - start);
			args.push(claim);
			return { executions: [], signals: [], cancelled: [], ...(await next.shift()?.(claim)) };
		},
	});
	const conductor = Conductor.create({
		connectionString: "postgres://unused",
		tasks: TaskSchemas.fromSchema([defineTask({ name: "work" })]),
		context: {},
	});
	const work = conductor.createTask({ name: "work", ...task }, { invocable: true }, async () => {});
	const worker = new Worker("default", [work], db as never, new DefaultLogger(), {
		pollIntervalMs: POLL,
		concurrency: 5,
		...config,
	});
	workers.push(worker);
	return {
		worker,
		claims,
		args,
		next,
		ready: (...work: ReadyWork[]) => {
			for (const listener of listeners) listener(work);
		},
	};
}

const claimOne: Claim = async () => ({
	executions: [
		{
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
		},
	] as Execution[],
});

const now = { queue: "default", inMs: 0 };

test("without wakeIntervalMs, ready work never ends the wait", async () => {
	const { worker, claims, next, ready } = await setup({});
	next.push(claimOne);
	await worker.start("orchestrator");
	for (let elapsed = 0; elapsed < 3_500; elapsed += 100) {
		ready(now, { inMs: 0 }, { queue: "default", inMs: 50 });
		await vi.advanceTimersByTimeAsync(100);
	}
	// The claim that found work is followed by another at once, for the free slots
	expect(claims).toEqual([0, 0, 1_000, 2_000, 3_000]);
});

test("ready work ends the wait of its queue's worker, or of every worker if its queue is unknown", async () => {
	const { worker, claims, ready } = await setup();
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(200);
	ready({ queue: "other", inMs: 0 });
	await vi.advanceTimersByTimeAsync(100);
	expect(claims).toEqual([0]);
	ready(now);
	await vi.advanceTimersByTimeAsync(100);
	expect(claims).toEqual([0, 300]);
	ready({ inMs: 0 });
	await vi.advanceTimersByTimeAsync(1_100);
	expect(claims).toEqual([0, 300, 400, 1_400]);
});

test("work that gets ready while a claim is in flight is not lost", async () => {
	const { worker, claims, next, ready } = await setup();
	next.push(async () => {
		ready(now);
		return {};
	});
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(500);
	expect(claims).toEqual([0, 0]);
});

test("work due later is claimed when due, whatever is claimed before", async () => {
	const { worker, claims, ready } = await setup();
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(1);
	ready({ queue: "default", inMs: 2_499 }, { queue: "default", inMs: 299 });
	await vi.advanceTimersByTimeAsync(3_000);
	expect(claims).toEqual([0, 300, 1_300, 2_300, 2_500]);
});

test("a steady stream of work costs one early claim per interval after the first ten", async () => {
	const { worker, claims, ready } = await setup();
	await worker.start("orchestrator");
	for (let elapsed = 0; elapsed < 10_000; elapsed += 10) {
		ready(now);
		await vi.advanceTimersByTimeAsync(10);
	}
	expect(claims.filter((at) => at < 100)).toHaveLength(1 + 10);
	expect(claims.length).toBeGreaterThan(100);
	expect(claims.length).toBeLessThanOrEqual(1 + 10 + 10_000 / WAKE);
});

test("ready work does not hurry the retry of a failed claim", async () => {
	const { worker, claims, next, ready } = await setup();
	const fail: Claim = async () => {
		throw new Error("connection lost");
	};
	next.push(fail, fail);
	await worker.start("orchestrator");
	for (let elapsed = 0; elapsed < 3_900; elapsed += 100) {
		ready(now);
		await vi.advanceTimersByTimeAsync(100);
	}
	expect(claims).toEqual([0, 2_000]);
});

test("a claim that left slots free is followed by the next poll, not by an empty claim", async () => {
	const { worker, claims, next } = await setup();
	next.push(claimOne);
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(1_500);
	expect(claims).toEqual([0, 1_000]);
});

test("with group limits a short claim is followed by another one at once", async () => {
	const { worker, claims, next } = await setup({ wakeIntervalMs: WAKE }, { groupConcurrency: 1 });
	next.push(claimOne);
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(500);
	expect(claims).toEqual([0, 0]);
});

test("an early claim leaves out tasks outside their window", async () => {
	vi.setSystemTime(new Date("2030-01-01T12:00:00Z"));
	const { worker, claims, args, ready } = await setup(
		{ wakeIntervalMs: WAKE },
		{ window: ["13:00", "14:00"] },
	);
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(200);
	ready(now);
	await vi.advanceTimersByTimeAsync(0);
	expect(claims).toEqual([0, 200]);
	expect(args.every(({ taskKeys }) => !taskKeys.includes("work"))).toBe(true);
});

test("stop ends the wait at once, with work due later", async () => {
	const { worker, ready, claims } = await setup();
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(100);
	ready({ queue: "default", inMs: 500 });
	const before = Date.now();
	await worker.stop();
	expect(Date.now() - before).toBe(0);
	await vi.advanceTimersByTimeAsync(2_000);
	expect(claims).toEqual([0]);
});

test("a drain claims again at once after a short claim, and ends", async () => {
	const { worker, claims, next } = await setup();
	next.push(claimOne);
	const drained = worker.drain("orchestrator");
	await vi.advanceTimersByTimeAsync(0);
	await drained;
	expect(claims.every((at) => at === 0)).toBe(true);
});

test.each([{}, { wakeIntervalMs: WAKE }])(
	"polls go on when the system clock jumps back, with %o",
	async (config) => {
		const { worker, args } = await setup(config);
		await worker.start("orchestrator");
		await vi.advanceTimersByTimeAsync(500);
		vi.setSystemTime(Date.now() - 3_600_000);
		await vi.advanceTimersByTimeAsync(2_000);
		expect(args).toHaveLength(3);
	},
);
