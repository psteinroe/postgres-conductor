import { randomBytes } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { Pool } from "pg";
import { interceptStatements } from "./fixtures/sql";

// Random text of the given length, which Postgres stores out of line (TOAST) above about 2 KB
export function incompressible(length: number): string {
	return randomBytes(length).toString("base64").slice(0, length);
}

export async function waitForCondition(
	condition: () => boolean | Promise<boolean>,
	timeoutMs = 20_000,
): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!(await condition())) {
		if (Date.now() >= deadline) {
			throw new Error(`condition was not met within ${timeoutMs}ms`);
		}
		await sleep(25);
	}
}

// Migrations hold the text of every SQL function
function isMigration(statement: string): boolean {
	return statement.includes("create or replace function");
}

// Runs the first statement whose text or parameters contain `marker`, waits for `beforeLoss`,
// then fails it as if the connection dropped after the commit but before the response arrived.
// Another `code` fails it with an error the client does not retry.
export function loseFirstResponse(
	pool: Pool,
	marker: string,
	{ beforeLoss, code = "ECONNRESET" }: { beforeLoss?: () => Promise<void>; code?: string } = {},
): Pool {
	let lost = false;
	return interceptStatements(pool, async (statement, run) => {
		if (lost || isMigration(statement) || !statement.includes(marker)) return run();
		lost = true;
		await run();
		await beforeLoss?.();
		throw Object.assign(new Error(`lost response (${code})`), { code });
	});
}

// Fails statements containing `marker` before they run while `fail` returns an error
export function failStatements(pool: Pool, marker: string, fail: () => Error | null): Pool {
	return interceptStatements(pool, async (statement, run) => {
		const error = !isMigration(statement) && statement.includes(marker) ? fail() : null;
		if (error) throw error;
		return run();
	});
}

// Error shaped like a dropped connection, which DatabaseClient retries when given a signal
export function connectionError(code = "ECONNRESET"): Error {
	return Object.assign(new Error(`injected ${code}`), { code });
}

// Resolves "timeout" if the promise does not settle within ms
export function within(promise: Promise<unknown>, ms: number): Promise<"done" | "timeout"> {
	return Promise.race([
		promise.then(
			() => "done" as const,
			() => "done" as const,
		),
		sleep(ms).then(() => "timeout" as const),
	]);
}
