import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Conductor } from "../../src/conductor";
import type { ClaimResult, Execution } from "../../src/database-client";
import { defineEvent } from "../../src/event-definition";
import { DefaultLogger } from "../../src/lib/logger";
import { waitFor } from "../../src/lib/wait-for";
import { Orchestrator } from "../../src/orchestrator";
import type { GetExecutionsArgs } from "../../src/query-builder";
import { EventSchemas, TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { Worker, type WorkerConfig } from "../../src/worker";
import { MockDatabaseClient } from "../mocks/database-client.mock";

const BASE = 1_000;
const IDLE = 5_000;
// Fake time in which a worker with both options polls 31 times (0s to 30s), then waits long
const QUIET = 30_500;

const workers: Worker[] = [];

beforeEach(() => {
	vi.useFakeTimers();
});

afterEach(async () => {
	const stopped = Promise.all(workers.splice(0).map((worker) => worker.stop()));
	await vi.advanceTimersByTimeAsync(BASE);
	await stopped;
	vi.useRealTimers();
});

type Claim = (args: GetExecutionsArgs) => Promise<Partial<ClaimResult>>;

function setup(config: Partial<WorkerConfig>, { runsForMs = 0 } = {}) {
	const listeners = new Set<() => void>();
	const polls: number[] = [];
	const lookups: (number | undefined)[] = [];
	const next: Claim[] = [];
	const db = new MockDatabaseClient({
		onWork: (listener) => {
			listeners.add(listener);
			return () => listeners.delete(listener);
		},
		getExecutions: async (args) => {
			polls.push(Date.now());
			lookups.push(args.dueWithinMs);
			const claimed = await next.shift()?.(args);
			return {
				executions: [],
				signals: [],
				cancelled: [],
				due_in_ms: args.dueWithinMs,
				...claimed,
			};
		},
	});
	const conductor = Conductor.create({
		connectionString: "postgres://unused",
		tasks: TaskSchemas.fromSchema([defineTask({ name: "work" })]),
		context: {},
	});
	const task = conductor.createTask({ name: "work" }, { invocable: true }, async () => {
		await waitFor(runsForMs);
	});
	const worker = new Worker("default", [task], db as never, new DefaultLogger(), config);
	workers.push(worker);
	return {
		worker,
		lookups,
		listeners,
		next,
		nudge: () => {
			for (const listener of listeners) listener();
		},
		/** Times between the polls since the last call, the first counted from the last poll before */
		gaps: () => {
			const gaps = polls.slice(1).map((at, i) => at - (polls[i] || 0));
			polls.splice(0, polls.length - 1);
			return gaps;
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

const times = (count: number, ms: number) => Array.from({ length: count }, () => ms);

test("polls every idlePollIntervalMs after 30s without work, and only then looks for the next due row", async () => {
	const { worker, gaps, lookups } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: IDLE });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(60_000);
	expect(gaps()).toEqual([...times(30, BASE), ...times(6, IDLE)]);
	expect(lookups).toEqual([...times(30, 0).map(() => undefined), ...times(7, IDLE)]);
});

test.each([
	["unset", undefined],
	["below pollIntervalMs", 10],
])("keeps pollIntervalMs with idlePollIntervalMs %s", async (_name, idlePollIntervalMs) => {
	const { worker, gaps, lookups } = setup({ pollIntervalMs: BASE, idlePollIntervalMs });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(60_000);
	expect(gaps()).toEqual(times(60, BASE));
	expect(new Set(lookups)).toEqual(new Set([undefined]));
});

test("a nudge ends a long wait and starts 30s at the base interval", async () => {
	const { worker, gaps, nudge } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: IDLE });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET);
	gaps();
	// 500ms after the last poll: not before the base interval has passed
	nudge();
	await vi.advanceTimersByTimeAsync(BASE);
	expect(gaps()).toEqual([BASE]);

	await vi.advanceTimersByTimeAsync(QUIET + IDLE);
	expect(gaps().at(-1)).toBe(IDLE);
	await vi.advanceTimersByTimeAsync(2_000);
	const before = gaps().length;
	nudge();
	await vi.advanceTimersByTimeAsync(0);
	expect(gaps().length + before).toBe(1);
	await vi.advanceTimersByTimeAsync(29_000);
	expect(gaps()).toEqual(times(29, BASE));
});

test("a nudge during a claim is not lost", async () => {
	const { worker, gaps, next, nudge } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: IDLE });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET);
	gaps();
	next.push(async () => {
		nudge();
		return {};
	});
	await vi.advanceTimersByTimeAsync(IDLE + BASE);
	expect(gaps()).toEqual([IDLE, BASE]);
});

test("a busy neighbour does not raise the poll rate above the base interval", async () => {
	const { worker, gaps, nudge } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: IDLE });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET);
	gaps();
	for (let elapsed = 0; elapsed < 10_000; elapsed += 100) {
		nudge();
		await vi.advanceTimersByTimeAsync(100);
	}
	expect(gaps()).toEqual(times(10, BASE));
});

test("work and the executions held keep the base interval, and end the quiet", async () => {
	const { worker, gaps, next } = setup(
		{ pollIntervalMs: BASE, idlePollIntervalMs: IDLE, concurrency: 2, flushIntervalMs: 1 },
		{ runsForMs: 40_000 },
	);
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET);
	gaps();
	next.push(claimOne);
	await vi.advanceTimersByTimeAsync(IDLE + 39_000);
	// The claim that found work is followed by another at once, for the free slot
	expect(gaps()).toEqual([IDLE, 0, ...times(39, BASE)]);
});

test("a failed claim is followed by claims at the base interval", async () => {
	const { worker, gaps, next } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: IDLE });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET);
	gaps();
	next.push(async () => {
		throw new Error("connection lost");
	});
	await vi.advanceTimersByTimeAsync(IDLE + 2_000 + 3 * BASE);
	expect(gaps()).toEqual([IDLE, 2_000, BASE, BASE, BASE]);
});

test("stop during a long wait returns at once and removes the listener", async () => {
	const { worker, listeners } = setup({ pollIntervalMs: BASE, idlePollIntervalMs: 60_000 });
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(QUIET + BASE);
	expect(listeners.size).toBe(1);
	const before = Date.now();
	await worker.stop();
	expect(Date.now() - before).toBe(0);
	expect(listeners.size).toBe(0);
});

test("a drain polls at the base interval however long it runs", async () => {
	const { worker, gaps, next, lookups } = setup(
		{ pollIntervalMs: BASE, idlePollIntervalMs: IDLE, concurrency: 2, flushIntervalMs: 1 },
		{ runsForMs: 40_500 },
	);
	next.push(claimOne);
	const drained = worker.drain("orchestrator");
	await vi.advanceTimersByTimeAsync(41_000);
	await drained;
	expect(gaps()).toEqual([0, ...times(40, BASE), 500]);
	expect(new Set(lookups)).toEqual(new Set([undefined]));
});

test.each([
	{ defaultWorker: undefined, inherited: {} },
	{
		defaultWorker: { concurrency: 7, idlePollIntervalMs: IDLE, flushIntervalMs: undefined },
		inherited: { idlePollIntervalMs: IDLE },
	},
	{
		defaultWorker: { pollIntervalMs: 50, idlePollIntervalMs: IDLE, flushIntervalMs: 20 },
		inherited: { pollIntervalMs: 50, idlePollIntervalMs: IDLE, flushIntervalMs: 20 },
	},
	{ defaultWorker: { wakeIntervalMs: 0 }, inherited: { wakeIntervalMs: 0 } },
])("the dispatch worker inherits only what $defaultWorker sets", ({ defaultWorker, inherited }) => {
	const conductor = Conductor.create({
		connectionString: "postgres://unused",
		events: EventSchemas.fromSchema([defineEvent({ name: "happened" })]),
		context: {},
	});
	const buildWorker = vi.spyOn(conductor, "buildWorker");
	Orchestrator.create({ conductor, defaultWorker });
	expect(buildWorker.mock.lastCall?.[2]).toStrictEqual({
		concurrency: 1,
		fetchBatchSize: 10,
		flushBatchSize: 10,
		...inherited,
	});
});
