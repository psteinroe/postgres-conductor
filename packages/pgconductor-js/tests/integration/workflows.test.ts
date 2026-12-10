import { z } from "zod";
import { test, expect, describe, beforeAll, afterAll, afterEach } from "vitest";
import { Conductor, Orchestrator, defineTask } from "pgconductor-js";
import {
	NonRetryableError,
	WorkflowEntrypoint,
	parseWorkflowDuration,
	workflow,
	workflowBinding,
	type WorkflowEvent,
	type WorkflowStep,
} from "pgconductor-js/workflows";
import { TestDatabasePool, type TestDatabase } from "../fixtures/test-database";
import { waitForCondition } from "../test-utils";

const onboardingDefinition = defineTask({
	name: "onboarding",
	payload: z.object({ email: z.string() }),
	returns: z.object({ welcomed: z.string(), approvedBy: z.string() }),
});
const flakyDefinition = defineTask({
	name: "flaky",
	payload: z.object({}),
	returns: z.object({ caught: z.string() }),
});

type Env = { calls: string[] };

type OnboardingOutput = { welcomed: string; approvedBy: string };

class Onboarding extends WorkflowEntrypoint<Env, { email: string }, OnboardingOutput> {
	async run(event: WorkflowEvent<{ email: string }>, step: WorkflowStep) {
		const welcomed = await step.do("welcome", async () => {
			this.env.calls.push(`welcome:${event.payload.email}`);
			return `welcomed ${event.instanceId}`;
		});
		await step.sleep("pause", "1 millisecond");
		const approval = await step.waitForEvent<{ by: string }>("approval", {
			type: "approved",
			timeout: "1 hour",
		});
		return { welcomed, approvedBy: approval.payload.by };
	}
}

class Flaky extends WorkflowEntrypoint<Env, {}, { caught: string }> {
	async run(_event: WorkflowEvent<{}>, step: WorkflowStep) {
		await step.do("retried", { retries: { limit: 2, delay: 0 } }, async () => {
			this.env.calls.push("retried");
			if (this.env.calls.filter((c) => c === "retried").length < 3) {
				throw new Error("flaky");
			}
			return null;
		});
		try {
			await step.do("refused", async () => {
				this.env.calls.push("refused");
				throw new NonRetryableError("no");
			});
		} catch (err) {
			return { caught: `${(err as Error).name}: ${(err as Error).message}` };
		}
		return { caught: "nothing" };
	}
}

describe("Workflows", () => {
	let pool: TestDatabasePool;
	const databases: TestDatabase[] = [];
	const orchestrators: Orchestrator[] = [];

	beforeAll(async () => {
		pool = await TestDatabasePool.create();
	}, 60000);

	afterEach(async () => {
		await Promise.allSettled(orchestrators.map((o) => o.stop()));
		orchestrators.length = 0;
		await Promise.all(databases.map((db) => db.destroy()));
		databases.length = 0;
	});

	afterAll(async () => {
		await pool?.destroy();
	});

	async function setup() {
		const db = await pool.child();
		databases.push(db);
		const env: Env = { calls: [] };
		const conductor = Conductor.create({
			sql: db.sql,
			tasks: [onboardingDefinition, flakyDefinition],
			context: {},
		});
		const tasks = [
			conductor.createTask({ name: "onboarding" }, { invocable: true }, workflow(Onboarding, env)),
			conductor.createTask({ name: "flaky" }, { invocable: true }, workflow(Flaky, env)),
		];
		const orchestrator = Orchestrator.create({
			conductor,
			tasks,
			defaultWorker: { pollIntervalMs: 20, flushIntervalMs: 20 },
		});
		orchestrators.push(orchestrator);
		await conductor.ensureInstalled();
		return { db, env, conductor, orchestrator };
	}

	test("an instance runs its steps, sleeps and waits for an event sent to it", async () => {
		const { env, conductor, orchestrator } = await setup();
		const onboarding = workflowBinding(conductor, { name: "onboarding" });

		const instance = await onboarding.create({ id: "user-1", params: { email: "a@b.c" } });
		expect(instance.id).toBe("user-1");
		await expect(onboarding.create({ id: "user-1", params: { email: "x" } })).rejects.toThrow(
			"already exists",
		);
		expect(await instance.status()).toEqual({ status: "queued" });

		await orchestrator.start();
		await waitForCondition(async () => (await instance.status()).status === "waiting");

		const found = await onboarding.get("user-1");
		await found.sendEvent({ type: "approved", payload: { by: "ops" } });
		await waitForCondition(async () => (await instance.status()).status === "complete");

		expect(await instance.status()).toEqual({
			status: "complete",
			output: { welcomed: "welcomed user-1", approvedBy: "ops" },
		});
		expect(env.calls).toEqual(["welcome:a@b.c"]);
		await expect(onboarding.get("nobody")).rejects.toThrow("not found");
	}, 30000);

	test("an event sent before the wait is kept, and each wait takes one", async () => {
		const { conductor, orchestrator } = await setup();
		const onboarding = workflowBinding(conductor, { name: "onboarding" });
		const instance = await onboarding.create({ params: { email: "early@b.c" } });
		await instance.sendEvent({ type: "approved", payload: { by: "first" } });
		await instance.sendEvent({ type: "approved", payload: { by: "second" } });

		await orchestrator.start();
		await waitForCondition(async () => (await instance.status()).status === "complete");
		expect((await instance.status()).output).toMatchObject({ approvedBy: "first" });
	}, 30000);

	test("steps retry with their own limit, and a NonRetryableError reaches run()", async () => {
		const { env, conductor, orchestrator } = await setup();
		const flaky = workflowBinding(conductor, { name: "flaky" });
		const instance = await flaky.create();
		await orchestrator.start();
		await waitForCondition(async () => (await instance.status()).status === "complete", 10000);

		expect((await instance.status()).output).toEqual({ caught: "NonRetryableError: no" });
		expect(env.calls).toEqual(["retried", "retried", "retried", "refused"]);
	}, 30000);

	test("pause, resume and terminate control an instance", async () => {
		const { conductor, orchestrator } = await setup();
		const onboarding = workflowBinding(conductor, { name: "onboarding" });
		const paused = await onboarding.create({ params: { email: "p@b.c" } });
		await paused.pause();
		expect(await paused.status()).toEqual({ status: "paused" });
		await orchestrator.start();
		await new Promise((resolve) => setTimeout(resolve, 200));
		expect(await paused.status()).toEqual({ status: "paused" });
		await paused.resume();
		await waitForCondition(async () => (await paused.status()).status === "waiting");

		await paused.terminate();
		expect(await paused.status()).toEqual({ status: "terminated", error: "terminated" });
		await expect(paused.sendEvent({ type: "approved" })).rejects.toThrow("is not running");
	}, 30000);

	test("an error run() throws fails the instance without retries", async () => {
		const db = await pool.child();
		databases.push(db);
		const definition = defineTask({ name: "broken", payload: z.object({}) });
		const conductor = Conductor.create({ sql: db.sql, tasks: [definition], context: {} });
		let runs = 0;
		class Broken extends WorkflowEntrypoint<undefined, {}, void> {
			async run() {
				runs++;
				throw new Error("broken");
			}
		}
		const task = conductor.createTask({ name: "broken" }, { invocable: true }, workflow(Broken));
		const orchestrator = Orchestrator.create({ conductor, tasks: [task] });
		await conductor.ensureInstalled();
		const instance = await workflowBinding(conductor, { name: "broken" }).create();
		await orchestrator.drain();

		expect(runs).toBe(1);
		expect(await instance.status()).toEqual({ status: "errored", error: "broken" });
	}, 30000);

	test("durations take Cloudflare and Postgres Conductor forms", () => {
		expect(parseWorkflowDuration("10 seconds")).toBe(10_000);
		expect(parseWorkflowDuration("1 minute")).toBe(60_000);
		expect(parseWorkflowDuration("2 days")).toBe(172_800_000);
		expect(parseWorkflowDuration("5m")).toBe(300_000);
		expect(parseWorkflowDuration(250)).toBe(250);
		expect(() => parseWorkflowDuration("soon")).toThrow("invalid duration");
	});
});
