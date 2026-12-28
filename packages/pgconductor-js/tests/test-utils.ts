import { randomBytes } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import type { Pool, QueryConfig, QueryResult } from "pg";
import type { Sql } from "./fixtures/sql";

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

// Waits until the executions completed or failed for good
export async function waitForSettled(sql: Sql, ids: (string | null)[]): Promise<void> {
	await waitForCondition(async () => {
		const [row] = await sql<{ open: number }[]>`
			select count(*)::integer as open from pgconductor._private_executions
			where id = any(${ids}::uuid[]) and completed_at is null and failed_at is null
		`;
		return row?.open === 0;
	});
}

type Intercept = (
	/** Its text and parameters; one sent as text alone, such as `commit` or a migration, has none */
	statement: { text: string; values?: unknown[] },
	run: () => Promise<QueryResult>,
	/** Gives the connection back to the pool before the statement's answer is passed on */
	giveBack: () => void,
) => Promise<QueryResult>;

// The pool, with `around` run in place of every statement on its connections
export function intercept(pool: Pool, around: Intercept): Pool {
	const bound = (target: object, name: string | symbol) => {
		const value: unknown = Reflect.get(target, name);
		return typeof value === "function" ? value.bind(target) : value;
	};
	return new Proxy(pool, {
		get(target, name) {
			if (name !== "connect") return bound(target, name);
			return async () => {
				const client = await target.connect();
				let held = true;
				const release = (error?: Error | boolean) => {
					if (held) client.release(error);
					held = false;
				};
				return new Proxy(client, {
					get(_, method) {
						if (method === "release") return release;
						if (method !== "query") return bound(client, method);
						return (query: string | QueryConfig) => {
							const statement: QueryConfig = typeof query === "string" ? { text: query } : query;
							return around(statement, () => client.query(query), release);
						};
					},
				});
			};
		},
	});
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
	return intercept(pool, async ({ text, values }, run, giveBack) => {
		// JSON parameters do not count: a registration holds the keys of everything it registers
		const plain = values?.map(String).filter((value) => !/^[[{]/.test(value));
		if (lost || !plain || ![text, ...plain].join().includes(marker)) return run();
		lost = true;
		await run();
		giveBack();
		await beforeLoss?.();
		throw Object.assign(new Error(`lost response (${code})`), { code });
	});
}

// Fails statements containing `marker` before they run while `fail` returns an error
export function failStatements(pool: Pool, marker: string, fail: () => Error | null): Pool {
	return intercept(pool, async ({ text, values }, run) => {
		const error = values && text.includes(marker) ? fail() : null;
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
