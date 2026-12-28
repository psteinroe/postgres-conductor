// Interleaving controls for conformance and replay tests: pause handlers and database calls at
// chosen points, hold row locks on a connection of the test's own, and wait until a statement
// blocks on them. Nothing here knows a model.
import { connect, type Sql, type TransactionSql, type PoolSql } from "../fixtures/sql";
import { Deferred } from "../../src/lib/deferred";
import { waitForCondition } from "../test-utils";

/** A promise to wait on until the test resolves it, e.g. inside a handler */
export class Gate {
	private readonly deferred = new Deferred<void>();

	get isOpen(): boolean {
		return this.deferred.isSettled;
	}

	open(): void {
		this.deferred.resolve();
	}

	wait(): Promise<void> {
		return this.deferred.promise;
	}
}

/** Gates by key, created on first use by either side */
export class Gates<K> {
	private readonly gates = new Map<K, Gate>();
	private allOpen = false;

	get(key: K): Gate {
		let gate = this.gates.get(key);
		if (!gate) {
			gate = new Gate();
			this.gates.set(key, gate);
		}
		if (this.allOpen) gate.open();
		return gate;
	}

	/** Opens every gate, including ones created later: for cleanup */
	openAll(): void {
		this.allOpen = true;
		for (const gate of this.gates.values()) gate.open();
	}
}

/**
 * Lets calls through one at a time on the test's terms: closed, calls wait in `run()`;
 * `allow(n)` lets n through, `open()` all. `whenIdle()` resolves once no call that entered is
 * still running, so a test knows nothing it let through can still read or write.
 */
export class Valve {
	private permits = 0;
	private isOpen = false;
	private running = 0;
	private waiting: (() => void)[] = [];
	private idle: (() => void)[] = [];
	/** calls that entered and finished */
	passed = 0;

	constructor(open = false) {
		this.isOpen = open;
	}

	private wake(): void {
		while (this.waiting.length > 0 && (this.isOpen || this.permits > 0)) {
			if (!this.isOpen) this.permits--;
			this.waiting.shift()?.();
		}
	}

	open(): void {
		this.isOpen = true;
		this.wake();
	}

	close(): void {
		this.isOpen = false;
		this.permits = 0;
	}

	allow(n = 1): void {
		this.permits += n;
		this.wake();
	}

	/** Runs `fn` once the valve lets the call through */
	async run<T>(fn: () => Promise<T>): Promise<T> {
		if (this.isOpen || (this.permits > 0 && this.waiting.length === 0)) {
			if (!this.isOpen) this.permits--;
		} else {
			await new Promise<void>((resolve) => {
				this.waiting.push(resolve);
			});
		}
		this.running++;
		try {
			return await fn();
		} finally {
			this.running--;
			this.passed++;
			if (this.running === 0) for (const resolve of this.idle.splice(0)) resolve();
		}
	}

	/** Resolves once no call is running */
	whenIdle(): Promise<void> {
		if (this.running === 0) return Promise.resolve();
		return new Promise((resolve) => {
			this.idle.push(resolve);
		});
	}

	/** Resolves once `n` calls in total finished */
	async whenPassed(n: number, timeoutMs?: number): Promise<void> {
		await waitForCondition(() => this.passed >= n, timeoutMs);
	}

	/** Calls waiting to be let through */
	get queued(): number {
		return this.waiting.length;
	}
}

type AsyncMethod = (...args: never[]) => Promise<unknown>;
type MethodKeys<T> = { [K in keyof T]: T[K] extends AsyncMethod ? K : never }[keyof T];

export type Interception<A extends unknown[], R> = {
	/** runs before the call; it may wait, e.g. on a Gate or Valve */
	before?: (args: A, call: number) => Promise<void> | void;
	/** runs the call itself; defaults to calling the original */
	around?: (args: A, call: () => Promise<R>, n: number) => Promise<R>;
	/** runs after the call returned and before the caller sees the result */
	after?: (args: A, result: R, call: number) => Promise<void> | void;
	/** only calls for which this returns true are intercepted */
	filter?: (args: A) => boolean;
};

/**
 * Wraps an async method of an object (typically `conductor.db`) so the test can pause before,
 * around or after it. Returns the number of intercepted calls so far and `restore()`.
 */
export function intercept<T extends object, K extends MethodKeys<T>>(
	target: T,
	method: K,
	hooks: T[K] extends (...args: infer A) => Promise<infer R> ? Interception<A, R> : never,
): { calls: () => number; restore: () => void } {
	const original = target[method];
	if (typeof original !== "function") throw new Error(`${String(method)} is not a method`);
	const bound: (...args: unknown[]) => Promise<unknown> = original.bind(target);
	const typed: Interception<unknown[], unknown> = hooks;
	let calls = 0;
	const wrapped = async (...args: unknown[]) => {
		if (typed.filter && !typed.filter(args)) return bound(...args);
		const n = ++calls;
		await typed.before?.(args, n);
		const call = () => bound(...args);
		const result = typed.around ? await typed.around(args, call, n) : await call();
		await typed.after?.(args, result, n);
		return result;
	};
	Reflect.set(target, method, wrapped);
	return {
		calls: () => calls,
		restore: () => {
			Reflect.set(target, method, original);
		},
	};
}

class Rollback extends Error {}

/**
 * A transaction on a connection of its own that stays open until `commit()` or `rollback()`, so
 * the test can hold locks while the code under test runs. `run()` executes statements in it; an
 * observation read there sees the transaction's own writes before anyone else does.
 */
export class OpenTransaction {
	private readonly tasks: ((tx: TransactionSql) => Promise<void>)[] = [];
	private wake = new Deferred<void>();
	private end: "commit" | "rollback" | null = null;
	private readonly finished: Promise<void>;

	private constructor(
		private readonly sql: PoolSql,
		readonly pid: number,
		ready: Deferred<void>,
	) {
		this.finished = this.sql
			.begin(async (tx) => {
				ready.resolve();
				for (;;) {
					const task = this.tasks.shift();
					if (task) {
						await task(tx);
						continue;
					}
					if (this.end === "commit") return;
					if (this.end === "rollback") throw new Rollback();
					await this.wake.promise;
					this.wake = new Deferred<void>();
				}
			})
			.then(
				() => undefined,
				(error: unknown) => {
					if (!(error instanceof Rollback)) throw error;
				},
			)
			.finally(() => this.sql.end());
		// surfaced by commit() or rollback()
		this.finished.catch(() => {});
	}

	static async open(url: string): Promise<OpenTransaction> {
		const sql = connect(url, { max: 1 });
		const [row] = await sql<{ pid: number }[]>`select pg_backend_pid() as pid`;
		if (!row) throw new Error("no backend pid");
		const ready = new Deferred<void>();
		const tx = new OpenTransaction(sql, row.pid, ready);
		await ready.promise;
		return tx;
	}

	/** Runs statements in the transaction; an error in them rolls it back */
	run<T>(fn: (tx: TransactionSql) => Promise<T>): Promise<T> {
		if (this.end) throw new Error("the transaction has ended");
		const done = new Deferred<T>();
		this.tasks.push(async (tx) => {
			try {
				done.resolve(await fn(tx));
			} catch (error) {
				done.reject(error);
				throw error;
			}
		});
		this.wake.resolve();
		return done.promise;
	}

	async commit(): Promise<void> {
		this.end = this.end || "commit";
		this.wake.resolve();
		await this.finished;
	}

	async rollback(): Promise<void> {
		this.end = this.end || "rollback";
		this.wake.resolve();
		await this.finished;
	}
}

function quoteTable(table: string): string {
	return table
		.split(".")
		.map((part) => `"${part.replace(/"/g, '""')}"`)
		.join(".");
}

/**
 * Locks the rows of `table` matching `where` (column = value) `for update` in an open
 * transaction on its own connection. Statements that lock the rows wait until `commit()` or
 * `rollback()`; `run()` can write under the lock.
 */
export async function holdRowLock(
	url: string,
	table: string,
	where: Record<string, string | number | boolean>,
): Promise<OpenTransaction> {
	const tx = await OpenTransaction.open(url);
	const columns = Object.keys(where);
	const condition = columns
		.map((column, i) => `"${column.replace(/"/g, '""')}" = $${i + 1}`)
		.join(" and ");
	const rows = await tx.run((sql) =>
		sql.unsafe(
			`select 1 from ${quoteTable(table)} where ${condition || "true"} for update`,
			columns.map((c) => {
				const value = where[c];
				return value === undefined ? null : value;
			}),
		),
	);
	if (rows.length === 0) {
		await tx.rollback();
		throw new Error(`no row of ${table} matches ${JSON.stringify(where)}`);
	}
	return tx;
}

/** Waits until the backend `pid` waits for a lock another backend holds */
export async function waitUntilBlocked(sql: Sql, pid: number, timeoutMs?: number): Promise<void> {
	await waitForCondition(async () => {
		const [row] = await sql<{ blocked: boolean }[]>`
			select cardinality(pg_blocking_pids(${pid}::integer)) > 0 as blocked
		`;
		return row?.blocked === true;
	}, timeoutMs);
}

/** Waits until some backend waits for a lock `blockerPid` holds and returns its pid */
export async function waitForBlockedOn(
	sql: Sql,
	blockerPid: number,
	timeoutMs?: number,
): Promise<number> {
	let blocked = 0;
	await waitForCondition(async () => {
		const [row] = await sql<{ pid: number }[]>`
			select pid from pg_stat_activity
			where ${blockerPid}::integer = any(pg_blocking_pids(pid))
			limit 1
		`;
		blocked = row?.pid || 0;
		return blocked !== 0;
	}, timeoutMs);
	return blocked;
}
