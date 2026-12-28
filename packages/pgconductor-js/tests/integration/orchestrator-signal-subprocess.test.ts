import { afterAll, afterEach, beforeAll, test, expect } from "vitest";
import { spawn } from "child_process";
import { writeFileSync, unlinkSync, existsSync, mkdirSync } from "fs";
import { join } from "path";
import { TestDatabasePool } from "../fixtures/test-database";
import type { TestDatabase } from "../fixtures/test-database";

let pool: TestDatabasePool;
const databases: TestDatabase[] = [];

beforeAll(async () => {
	pool = await TestDatabasePool.create();

	// Ensure tmp directory exists
	const tmpDir = join(__dirname, "../../tmp");
	if (!existsSync(tmpDir)) {
		mkdirSync(tmpDir, { recursive: true });
	}
}, 60000);

afterEach(async () => {
	await Promise.all(databases.map((db) => db.destroy()));
	databases.length = 0;
});

afterAll(async () => {
	await pool?.destroy();
});

/**
 * Helper to run a subprocess script and collect output.
 */
async function runSubprocess(scriptPath: string, signal: string): Promise<string> {
	const child = spawn("node", ["--import", "tsx", scriptPath], {
		stdio: ["ignore", "pipe", "pipe"],
		env: process.env,
	});

	let stdout = "";
	let stderr = "";

	child.stdout?.on("data", (data) => {
		stdout += data.toString();
	});

	child.stderr?.on("data", (data) => {
		stderr += data.toString();
	});

	// Wait for startup
	await new Promise<void>((resolve, reject) => {
		const timeout = setTimeout(() => {
			child.kill("SIGKILL");
			reject(
				new Error(
					`Timeout waiting for orchestrator to start.\nStdout: ${stdout}\nStderr: ${stderr}`,
				),
			);
		}, 10000);

		const checkInterval = setInterval(() => {
			if (stdout.includes("ORCHESTRATOR_STARTED")) {
				clearTimeout(timeout);
				clearInterval(checkInterval);
				resolve();
			}
		}, 100);
	});

	// Give it time to initialize
	await new Promise((r) => setTimeout(r, 500));

	// Send signal
	child.kill(signal as any);

	// Wait for process to exit
	await new Promise<void>((resolve, reject) => {
		const timeout = setTimeout(() => {
			child.kill("SIGKILL");
			reject(new Error(`Process did not exit within 5s after ${signal}`));
		}, 5000);

		child.on("exit", () => {
			clearTimeout(timeout);
			resolve();
		});
	});

	return stdout;
}

test("real process handles SIGTERM gracefully", async () => {
	const db = await pool.child();
	databases.push(db);

	const scriptPath = join(__dirname, "../../tmp/signal-test-sigterm.ts");
	writeFileSync(
		scriptPath,
		`
import { Conductor } from "../src/conductor";
import { Orchestrator } from "../src/orchestrator";
import { defineTask } from "../src/task-definition";
import { TaskSchemas } from "../src/schemas";
import { z } from "zod";
import { createSql } from "../tests/fixtures/sql";

const sql = createSql("${db.url}");

const taskDefinition = defineTask({
	name: "idle-task",
	payload: z.object({}),
});

const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema([taskDefinition]),
	context: {},
});
await conductor.ensureInstalled();

const task = conductor.createTask(
	taskDefinition,
	{ invocable: true },
	async (event, _ctx) => {
		// No-op task
	},
);

const orch = Orchestrator.create({ conductor, tasks: [task] });

console.log("ORCHESTRATOR_STARTED");

await orch.run();

console.log("ORCHESTRATOR_STOPPED");

await sql.end();
`,
	);

	const stdout = await runSubprocess(scriptPath, "SIGTERM");

	// Verify shutdown happened gracefully
	expect(stdout).toContain("ORCHESTRATOR_STARTED");
	expect(stdout).toContain("ORCHESTRATOR_STOPPED");

	// Cleanup
	unlinkSync(scriptPath);
}, 30000);

test("real process handles SIGINT gracefully", async () => {
	const db = await pool.child();
	databases.push(db);

	const scriptPath = join(__dirname, "../../tmp/signal-test-sigint.ts");
	writeFileSync(
		scriptPath,
		`
import { Conductor } from "../src/conductor";
import { Orchestrator } from "../src/orchestrator";
import { defineTask } from "../src/task-definition";
import { TaskSchemas } from "../src/schemas";
import { z } from "zod";
import { createSql } from "../tests/fixtures/sql";

const sql = createSql("${db.url}");

const taskDefinition = defineTask({
	name: "idle-task",
	payload: z.object({}),
});

const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema([taskDefinition]),
	context: {},
});
await conductor.ensureInstalled();

const task = conductor.createTask(
	taskDefinition,
	{ invocable: true },
	async (event, _ctx) => {
		// No-op task
	},
);

const orch = Orchestrator.create({ conductor, tasks: [task] });

console.log("ORCHESTRATOR_STARTED");

await orch.run();

console.log("ORCHESTRATOR_STOPPED");

await sql.end();
`,
	);

	const stdout = await runSubprocess(scriptPath, "SIGINT");

	// Verify shutdown happened gracefully
	expect(stdout).toContain("ORCHESTRATOR_STARTED");
	expect(stdout).toContain("ORCHESTRATOR_STOPPED");

	// Cleanup
	unlinkSync(scriptPath);
}, 30000);

test("duplicate signals are handled gracefully", async () => {
	const db = await pool.child();
	databases.push(db);

	const scriptPath = join(__dirname, "../../tmp/signal-test-duplicate.ts");
	writeFileSync(
		scriptPath,
		`
import { Conductor } from "../src/conductor";
import { Orchestrator } from "../src/orchestrator";
import { defineTask } from "../src/task-definition";
import { TaskSchemas } from "../src/schemas";
import { createSql } from "../tests/fixtures/sql";

const sql = createSql("${db.url}");
const taskDefinition = defineTask({ name: "slow-stop-task" });
const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema([taskDefinition]),
	context: {},
});
await conductor.ensureInstalled();

const task = conductor.createTask(taskDefinition, { invocable: true }, async (_event, ctx) => {
	console.log("HANDLER_STARTED");
	await new Promise((resolve) => ctx.signal.addEventListener("abort", resolve, { once: true }));
	console.log("HANDLER_ABORTED");
	// Keeps the graceful shutdown waiting while the duplicate signals arrive
	await new Promise((r) => setTimeout(r, 1000));
});

const orch = Orchestrator.create({
	conductor,
	tasks: [task],
	defaultWorker: { pollIntervalMs: 50 },
});
await conductor.invoke(taskDefinition, {});
await orch.run();
console.log("ORCHESTRATOR_STOPPED");
await sql.end();
process.exit(0);
`,
	);

	const child = spawn("node", ["--import", "tsx", scriptPath], {
		stdio: ["ignore", "pipe", "pipe"],
		env: process.env,
	});
	let stdout = "";
	child.stdout?.on("data", (data) => {
		stdout += data.toString();
	});
	const exited = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
		child.on("exit", (code, signal) => resolve({ code, signal })),
	);
	async function output(text: string) {
		const deadline = Date.now() + 15_000;
		while (!stdout.includes(text)) {
			if (Date.now() > deadline) throw new Error(`no ${text}: ${stdout}`);
			await new Promise((r) => setTimeout(r, 20));
		}
	}
	try {
		await output("HANDLER_STARTED");
		child.kill("SIGTERM");
		// The shutdown is under way: signals other than a second SIGINT or SIGTERM are ignored
		await output("HANDLER_ABORTED");
		child.kill("SIGHUP");
		child.kill("SIGUSR2");
		child.kill("SIGHUP");

		const exit = await Promise.race([
			exited,
			new Promise<"running">((r) => setTimeout(() => r("running"), 10_000)),
		]);
		expect(exit).toEqual({ code: 0, signal: null });
		expect(stdout).toContain("ORCHESTRATOR_STOPPED");
	} finally {
		child.kill("SIGKILL");
		unlinkSync(scriptPath);
	}
}, 30000);

test("long-running task with checkpoint exits quickly on signal", async () => {
	const db = await pool.child();
	databases.push(db);

	const scriptPath = join(__dirname, "../../tmp/signal-test-checkpoint.ts");
	writeFileSync(
		scriptPath,
		`
import { Conductor } from "../src/conductor";
import { Orchestrator } from "../src/orchestrator";
import { defineTask } from "../src/task-definition";
import { TaskSchemas } from "../src/schemas";
import { z } from "zod";
import { createSql } from "../tests/fixtures/sql";

const sql = createSql("${db.url}", { max: 5 });

const taskDefinition = defineTask({
	name: "infinite-loop-task",
	payload: z.object({}),
});

const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema([taskDefinition]),
	context: {},
});
await conductor.ensureInstalled();

let iterationCount = 0;

const task = conductor.createTask(
	taskDefinition,
	{ invocable: true },
	async (event, ctx) => {
		if (event.name === "pgconductor.invoke") {
			console.log("TASK_STARTED");

			// Infinite loop that checks abort via checkpoint
			while (true) {
				iterationCount++;
				console.log("ITERATION_" + iterationCount);

				// This will throw if aborted
				await ctx.checkpoint();

				// Simulate work
				await new Promise((r) => setTimeout(r, 1000));
			}
		}
	},
);

const orch = Orchestrator.create({ conductor, tasks: [task] });

console.log("ORCHESTRATOR_STARTED");

// Start orchestrator and invoke task
await orch.start();

// Invoke the infinite loop task
await conductor.invoke(taskDefinition, {});

// Let orchestrator run (will be stopped by signal)
await orch.stopped;

console.log("ORCHESTRATOR_STOPPED");

await sql.end();

// Give event loop time to drain
await new Promise((r) => setTimeout(r, 100));
process.exit(0);
`,
	);

	const child = spawn("node", ["--import", "tsx", scriptPath], {
		stdio: ["ignore", "pipe", "pipe"],
		env: process.env,
	});

	let stdout = "";
	child.stdout?.on("data", (data) => {
		stdout += data.toString();
	});

	// Wait for task to start running
	await new Promise<void>((resolve, reject) => {
		const timeout = setTimeout(() => {
			child.kill("SIGKILL");
			reject(new Error("Timeout waiting for task to start"));
		}, 10000);

		const checkInterval = setInterval(() => {
			if (stdout.includes("TASK_STARTED")) {
				clearTimeout(timeout);
				clearInterval(checkInterval);
				resolve();
			}
		}, 100);
	});

	// Wait for at least one iteration to complete
	await new Promise<void>((resolve) => {
		const checkInterval = setInterval(() => {
			if (stdout.includes("ITERATION_1")) {
				clearInterval(checkInterval);
				resolve();
			}
		}, 100);
	});

	// Record when we send the signal
	const signalTime = Date.now();

	// Send SIGTERM - task should abort at next checkpoint
	child.kill("SIGTERM");

	// Wait for process to exit
	await new Promise<void>((resolve, reject) => {
		const timeout = setTimeout(() => {
			child.kill("SIGKILL");
			reject(new Error(`Process did not exit within 3s after SIGTERM.\nStdout: ${stdout}`));
		}, 3000);

		child.on("exit", () => {
			clearTimeout(timeout);
			resolve();
		});
	});

	const exitTime = Date.now();
	const shutdownDuration = exitTime - signalTime;

	// Verify shutdown happened quickly (within ~2s - 1 iteration + overhead)
	expect(shutdownDuration).toBeLessThan(2500);

	// Verify the task started and ran at least one iteration
	expect(stdout).toContain("TASK_STARTED");
	expect(stdout).toContain("ITERATION_1");
	expect(stdout).toContain("ORCHESTRATOR_STOPPED");

	// Verify execution was released in database
	const executions = await db.sql`
		SELECT * FROM pgconductor._private_executions
		WHERE task_key = 'infinite-loop-task'
	`;

	// Execution should exist but not be locked
	expect(executions.length).toBeGreaterThan(0);
	const execution = executions[0];
	expect(execution?.locked_by).toBe(null);

	// Cleanup
	unlinkSync(scriptPath);
}, 30000);

test("a second SIGTERM exits while a handler keeps the graceful shutdown waiting", async () => {
	const db = await pool.child();
	databases.push(db);

	const scriptPath = join(__dirname, "../../tmp/signal-test-second-sigterm.ts");
	writeFileSync(
		scriptPath,
		`
import { Conductor } from "../src/conductor";
import { Orchestrator } from "../src/orchestrator";
import { defineTask } from "../src/task-definition";
import { TaskSchemas } from "../src/schemas";
import { createSql } from "../tests/fixtures/sql";

const sql = createSql("${db.url}");
const taskDefinition = defineTask({ name: "stuck-task" });
const conductor = Conductor.create({
	pool: sql.pool,
	tasks: TaskSchemas.fromSchema([taskDefinition]),
	context: {},
});
await conductor.ensureInstalled();

const task = conductor.createTask(taskDefinition, { invocable: true }, async () => {
	console.log("HANDLER_STARTED");
	// Ignores ctx.signal, so a graceful stop never finishes
	await new Promise(() => {});
});

const orch = Orchestrator.create({
	conductor,
	tasks: [task],
	defaultWorker: { pollIntervalMs: 50 },
});
await conductor.invoke(taskDefinition, {});
await orch.run();
console.log("ORCHESTRATOR_STOPPED");
`,
	);

	const child = spawn("node", ["--import", "tsx", scriptPath], {
		stdio: ["ignore", "pipe", "pipe"],
		env: process.env,
	});
	let stdout = "";
	child.stdout?.on("data", (data) => {
		stdout += data.toString();
	});
	const exited = new Promise<NodeJS.Signals | null>((resolve) =>
		child.on("exit", (_code, signal) => resolve(signal)),
	);
	try {
		const deadline = Date.now() + 15_000;
		while (!stdout.includes("HANDLER_STARTED")) {
			if (Date.now() > deadline) throw new Error(`handler did not start: ${stdout}`);
			await new Promise((r) => setTimeout(r, 50));
		}

		child.kill("SIGTERM");
		const first = await Promise.race([
			exited.then(() => "exited"),
			new Promise((r) => setTimeout(() => r("running"), 1000)),
		]);
		expect(first).toBe("running");

		child.kill("SIGTERM");
		const second = await Promise.race([
			exited,
			new Promise((r) => setTimeout(() => r("running"), 5000)),
		]);
		expect(second).toBe("SIGTERM");
		expect(stdout).not.toContain("ORCHESTRATOR_STOPPED");
	} finally {
		child.kill("SIGKILL");
		unlinkSync(scriptPath);
	}
}, 30000);
