import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { ClaimResult, Execution } from "../../src/database-client";
import { Conductor } from "../../src/conductor";
import { DefaultLogger } from "../../src/lib/logger";
import { LimitWakes } from "../../src/lib/limit-wakes";
import { waitFor } from "../../src/lib/wait-for";
import { TaskSchemas } from "../../src/schemas";
import { defineTask } from "../../src/task-definition";
import { Worker } from "../../src/worker";
import { MockDatabaseClient } from "../mocks/database-client.mock";

const POLL = 1_000;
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

type Limits = { name: string; concurrency?: number; groupConcurrency?: number };
type Row = { id: string; task: string; group?: string; dueAt: number; state: string };

// A worker over an in-memory queue that applies the limits as the claim statement does
function setup(tasks: Limits[], { concurrency = 10, runsForMs = 20, latencyMs = 1 } = {}) {
	const rows: Row[] = [];
	const log: string[] = [];
	const start = Date.now();
	const others = new Map<string, number>();
	const active = (task: string, group?: string) =>
		rows.filter(
			(r) => r.state === "claimed" && r.task === task && (group === undefined || r.group === group),
		).length + (group === undefined ? others.get(task) || 0 : 0);
	const db = new MockDatabaseClient({
		getExecutions: async ({ batchSize, taskKeys }): Promise<ClaimResult> => {
			const claimed: Execution[] = [];
			for (const row of rows) {
				const limits = tasks.find((task) => task.name === row.task);
				if (claimed.length >= batchSize) break;
				if (row.state !== "ready" || row.dueAt > Date.now() || !taskKeys.includes(row.task))
					continue;
				if (limits?.concurrency && active(row.task) >= limits.concurrency) continue;
				if (
					limits?.groupConcurrency &&
					row.group &&
					active(row.task, row.group) >= limits.groupConcurrency
				)
					continue;
				row.state = "claimed";
				claimed.push({
					id: row.id,
					claim_token: `${row.id}-token`,
					task_key: row.task,
					queue: "default",
					group: row.group,
					payload: {},
					signals: [],
					listens: [],
					waiting_on_execution_id: null,
					waiting_step_key: null,
					locked_by: "orchestrator",
					cancelled: false,
					last_error: null,
					created_at: "2030-01-01T00:00:00Z",
				} as Execution);
			}
			log.push(`${Date.now() - start} claim ${batchSize} -> ${claimed.length}`);
			await waitFor(latencyMs);
			return { executions: claimed, signals: [], cancelled: [] };
		},
		returnExecutions: async ({ results }) => {
			await waitFor(latencyMs);
			for (const { execution_id } of results) {
				const row = rows.find(({ id }) => id === execution_id);
				if (row) row.state = "done";
			}
			log.push(`${Date.now() - start} settle ${results.length}`);
		},
	});
	const conductor = Conductor.create({
		connectionString: "postgres://unused",
		tasks: TaskSchemas.fromSchema(tasks.map(({ name }) => defineTask({ name }))),
		context: {},
	});
	const worker = new Worker(
		"default",
		tasks.map((task) =>
			conductor.createTask(task, { invocable: true }, async () => {
				await waitFor(runsForMs);
			}),
		),
		db as never,
		new DefaultLogger(),
		{ concurrency, pollIntervalMs: POLL },
	);
	workers.push(worker);
	const add = (task: string, count: number, { group, dueAt = 0 }: Partial<Row> = {}) => {
		for (let i = 0; i < count; i++) {
			rows.push({ id: `e${rows.length}`, task, group, dueAt: start + dueAt, state: "ready" });
		}
	};
	return {
		worker,
		log,
		add,
		others,
		done: () => rows.filter((row) => row.state === "done").length,
		claims: () =>
			log
				.map((entry) => entry.split(" "))
				.filter(([, kind]) => kind === "claim")
				.map(([at, , , , found]) => ({ at: Number(at), found: Number(found) })),
	};
}

test("a worker without a limited task sends the statements it always sent, at the same times", async () => {
	const { worker, log, add } = setup([{ name: "a" }, { name: "b" }], { concurrency: 2 });
	add("a", 3);
	add("b", 1, { dueAt: 1_500 });
	const waits = vi.spyOn(LimitWakes.prototype, "wait");
	await worker.start("orchestrator");
	await vi.advanceTimersByTimeAsync(3_500);
	expect(log).toEqual([
		"0 claim 2 -> 2",
		"21 claim 1 -> 1",
		"22 claim 1 -> 0",
		"24 settle 2",
		"43 settle 1",
		"1023 claim 2 -> 0",
		"2024 claim 2 -> 1",
		"2025 claim 1 -> 0",
		"2046 settle 1",
		"3026 claim 2 -> 0",
	]);
	expect(waits).not.toHaveBeenCalled();
});

describe("with a backlog", () => {
	test.each<[string, Limits[], number]>([
		["one limited task", [{ name: "a", concurrency: 1 }], 1],
		["beside an unlimited task", [{ name: "a", concurrency: 1 }, { name: "u" }], 1],
		["a limit above 1", [{ name: "a", concurrency: 3 }], 3],
	])("keeps the slots busy: %s", async (_name, tasks, limit) => {
		const { worker, add, done } = setup(tasks);
		add("a", 200);
		await worker.start("orchestrator");
		await vi.advanceTimersByTimeAsync(2_000);
		// 20ms of work and a few round trips each; polling alone would do 2 or 3 per slot
		expect(done()).toBeGreaterThan(50 * limit);
	});

	test("keeps the slots of several limited tasks and groups busy", async () => {
		const { worker, add, done } = setup([
			{ name: "a", concurrency: 1 },
			{ name: "b", concurrency: 2 },
			{ name: "g", groupConcurrency: 1 },
		]);
		add("a", 100);
		add("b", 100);
		add("g", 100, { group: "x" });
		add("g", 100, { group: "y" });
		await worker.start("orchestrator");
		await vi.advanceTimersByTimeAsync(4_000);
		expect(done()).toBeGreaterThan(300);
	});

	test("keeps going when other processes hold most of the limit", async () => {
		const { worker, add, done, others } = setup([{ name: "a", concurrency: 10 }]);
		others.set("a", 9);
		add("a", 200);
		await worker.start("orchestrator");
		await vi.advanceTimersByTimeAsync(2_000);
		expect(done()).toBeGreaterThan(50);
	});
});

describe("without a backlog", () => {
	const intervals = 20;

	test.each<[string, Limits, number]>([
		["a limit with room", { name: "a", concurrency: 10 }, 5],
		["a limit it fills", { name: "a", concurrency: 1 }, 1],
		["group limits", { name: "a", groupConcurrency: 1 }, 5],
	])(
		"spends at most one early claim per poll interval on nothing: %s",
		async (_name, limits, perInterval) => {
			const { worker, add, done, claims } = setup([limits, { name: "u" }]);
			for (let i = 0; i < intervals * perInterval; i++) {
				add("a", 1, { dueAt: (i * POLL) / perInterval, group: `g${i}` });
			}
			await worker.start("orchestrator");
			await vi.advanceTimersByTimeAsync((intervals + 2) * POLL);
			expect(done()).toBe(intervals * perInterval);
			// Early: sent before the poll that would follow a claim that found nothing
			const early = claims().filter(({ at }, i, all) => {
				const previous = all[i - 1];
				return previous && previous.found === 0 && at - previous.at < POLL;
			});
			const found = early.filter((claim) => claim.found > 0).length;
			// One that finds an execution that just became due may be followed by one more
			expect(early.length - found).toBeLessThanOrEqual(intervals + 2 + found);
		},
	);
});

describe("LimitWakes", () => {
	const never = new AbortController().signal;
	const exec = (id: string, group?: string) => ({ id, task_key: "a", group });
	const create = (task: Limits) => {
		const limits = LimitWakes.create([task], POLL);
		if (!limits) throw new Error("the task has a limit");
		return limits;
	};
	// Whether a wait that starts now ends before the poll
	const wakes = async (limits: LimitWakes, during: () => void = () => {}) => {
		const from = Date.now();
		const waited = limits.wait(POLL, never).then(() => Date.now() - from < POLL);
		during();
		await vi.advanceTimersByTimeAsync(POLL);
		return waited;
	};

	test("is null without a limit", () => {
		expect(LimitWakes.create([{ name: "a" }], POLL)).toBeNull();
	});

	test("a slot freed while a claim that found nothing ran ends the wait at once", async () => {
		const limits = create({ name: "a", concurrency: 1 });
		limits.claimed([exec("1")]);
		limits.claiming();
		limits.settled("1");
		limits.claimed([]);
		expect(await wakes(limits)).toBe(true);
	});

	test("a slot freed and refilled while a claim ran does not", async () => {
		const limits = create({ name: "a", concurrency: 1 });
		limits.claimed([exec("1")]);
		limits.claiming();
		limits.settled("1");
		limits.claimed([exec("2")]);
		expect(await wakes(limits)).toBe(false);
	});

	test("a limit without a backlog does not stop one with a backlog", async () => {
		const limits = create({ name: "a", groupConcurrency: 1 });
		limits.claimed([exec("x1", "x"), exec("y1", "y")]);
		expect(await wakes(limits, () => limits.settled("x1"))).toBe(true);
		limits.claiming();
		limits.claimed([exec("x2", "x")]);
		// y has none left, which spends the shared try
		const waited = limits.wait(POLL, never);
		limits.settled("y1");
		await waited;
		limits.claiming();
		limits.claimed([]);
		expect(await wakes(limits, () => limits.settled("x2"))).toBe(true);
	});

	test("a failed claim loses no freed slot", async () => {
		const limits = create({ name: "a", concurrency: 1 });
		limits.claimed([exec("1")]);
		expect(await wakes(limits, () => limits.settled("1"))).toBe(true);
		limits.claiming();
		// The claim failed, so the next one is sent without a result of this one
		limits.claiming();
		limits.claimed([exec("2")]);
		expect(await wakes(limits, () => limits.settled("2"))).toBe(true);
	});

	test("an execution claimed again before its settlement's reply counts once", () => {
		const limits = create({ name: "a", concurrency: 2 });
		limits.claimed([exec("1")]);
		limits.claimed([exec("1")]);
		expect(limits.allFull(["a"])).toBe(false);
		limits.claimed([exec("2")]);
		expect(limits.allFull(["a"])).toBe(true);
		expect(limits.allFull(["a", "unlimited"])).toBe(false);
		expect(limits.allFull([])).toBe(false);
	});

	test("stopping ends the wait", async () => {
		const limits = create({ name: "a", concurrency: 1 });
		const stop = new AbortController();
		const from = Date.now();
		const waited = limits.wait(POLL, stop.signal);
		stop.abort();
		await waited;
		expect(Date.now()).toBe(from);
	});
});
