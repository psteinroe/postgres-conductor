import { createHash } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import pg, { type ClientBase, type Pool, type PoolClient } from "pg";
import { cancelStatement } from "./cancel-statement.js";
import type { Statement } from "./sql.js";

export type RunStatement = <Rows>(statement: Statement<Rows>) => Promise<Rows>;

const CLOSE_TIMEOUT_MS = 1_000;

/** Bounds how long the caller waits. */
export type Bounds = {
	/** When it aborts, the call rejects with its reason at once and the statement is cancelled */
	deadline?: AbortSignal;
	/** Cancels only a statement still running this long after the deadline */
	cancelAfterMs?: number;
};

type Use = {
	client: ClientBase;
	/** Closes the connection once it is given back, instead of pooling it */
	discard: () => void;
};

type ConnectionsOptions = {
	/** Prepares each statement once per connection, so Postgres can keep its plan */
	prepare: boolean;
	/** An idle connection failed; the pool has removed it */
	onIdleError: (error: Error) => void;
};

const parametersOf = (connectionString: string | undefined) =>
	connectionString && URL.canParse(connectionString)
		? new URL(connectionString).searchParams
		: new URLSearchParams();

/** Whether the connection string leaves prepared statements on: `?prepare=false` turns them off. */
export const isPrepared = (connectionString: string | undefined): boolean =>
	parametersOf(connectionString).get("prepare") !== "false";

/** A pool of a connection string, for a conductor without a pool of its caller's. */
export function createPool(connectionString: string): Pool {
	const size = parametersOf(connectionString).get("max") ?? process.env.PGMAX;
	const max = Number(size);
	return new pg.Pool({
		connectionString,
		// Without a connection, every statement would wait forever
		max: size === undefined ? 10 : Number.isInteger(max) && max > 0 ? max : 1,
		connectionTimeoutMillis: 30_000,
		// A worker polls all the time, so its connections stay open, but none forever
		idleTimeoutMillis: 0,
		maxLifetimeSeconds: 45 * 60,
		keepAlive: true,
		keepAliveInitialDelayMillis: 60_000,
	});
}

// A connection that fails while nobody listens would end the process. Postgres can end one in the
// same packet that opens it, before its user could listen, so each is listened to from the start
const listenToErrors = (client: PoolClient): void => {
	client.on("error", () => {});
};

/** Runs statements on the connections of a pool, one statement at a time on each. */
export class Connections {
	/** The prepared statement's name of each text */
	private readonly names = new Map<string, string>();
	/** Gives up on each call that waits for a connection or an answer */
	private readonly waiting = new Set<(reason: unknown) => void>();

	private constructor(
		/** A pool, or the one connection of a caller, which stays the caller's */
		private readonly source: { pool: Pool } | { client: ClientBase },
		private readonly options: ConnectionsOptions,
	) {}

	static of(pool: Pool, options: ConnectionsOptions): Connections {
		// Without any listener, a failing idle connection would end the process
		if (pool.listenerCount("error") === 0) pool.on("error", options.onIdleError);
		if (!pool.listeners("connect").includes(listenToErrors)) pool.on("connect", listenToErrors);
		return new Connections({ pool }, options);
	}

	/**
	 * On a connection whose transaction the caller has opened. Nothing is prepared: a statement that
	 * is refused as outdated would fail the transaction.
	 */
	static on(client: ClientBase): Connections {
		return new Connections({ client }, { prepare: false, onIdleError: () => {} });
	}

	/** One connection with the pool's options, never closed for being idle or old. */
	own(): Connections {
		const { options } = this.pool;
		return Connections.of(
			new pg.Pool({
				...options,
				// The pool hides it from the spread
				password: options.password,
				max: 1,
				min: 0,
				idleTimeoutMillis: 0,
				maxLifetimeSeconds: 0,
			}),
			this.options,
		);
	}

	/** Runs one statement and returns its rows. */
	run<Rows>(statement: Statement<Rows>, bounds?: Bounds): Promise<Rows> {
		const query = statement.toQuery();
		return this.use(async ({ client, discard }) => {
			if (!this.options.prepare) return rowsOf<Rows>(client, query);
			try {
				return await rowsOf<Rows>(client, { ...query, name: this.nameOf(query.text) });
			} catch (error) {
				if (!isOutdated(error)) throw error;
				// It did not run. pg would send the prepared statement again and again
				discard();
				return rowsOf<Rows>(client, query);
			}
		}, bounds);
	}

	/** Runs `run` in a transaction, which commits when it returns and rolls back when it throws. */
	transaction<T>(
		run: (run: RunStatement, client: ClientBase) => Promise<T>,
		bounds?: Bounds,
	): Promise<T> {
		return this.use(async ({ client, discard }) => {
			await rowsOf(client, { text: "begin" });
			try {
				const result = await run((statement) => rowsOf(client, statement.toQuery()), client);
				await rowsOf(client, { text: "commit" });
				return result;
			} catch (error) {
				await client.query("rollback").catch(discard);
				throw error;
			}
		}, bounds);
	}

	/** Closes every connection at once; calls that still wait reject. */
	async close(): Promise<void> {
		const { pool } = this;
		if (pool.ending) return;
		const ended = pool.end();
		for (const giveUp of this.waiting) giveUp(endedError());
		// The pool also waits for a connection that is just being opened, which may take long
		await Promise.race([ended, sleep(CLOSE_TIMEOUT_MS, undefined, { ref: false })]);
	}

	private get pool(): Pool {
		if ("pool" in this.source) return this.source.pool;
		throw new Error("A conductor on a `client` only invokes, emits, signals and reads");
	}

	private async use<T>(run: (use: Use) => Promise<T>, bounds: Bounds = {}): Promise<T> {
		if ("client" in this.source) {
			const { client } = this.source;
			return this.wait(run({ client, discard: () => {} }), bounds.deadline, () => {});
		}
		const client = await this.connect(bounds.deadline);
		let discarded = false;
		let released = false;
		const discard = () => {
			discarded = true;
		};
		// For one the pool opened before it was given to us
		const onError = () => {};
		const release = () => {
			if (released) return;
			released = true;
			client.off("error", onError);
			client.release(discarded);
		};
		// Closes the connection at once: its answer may never come
		const cancel = () => {
			cancelStatement(client);
			discard();
			release();
			// With pg's `pipeline` option, a connection given back would first wait for the statement
			client.connection.stream.destroy();
		};
		client.on("error", onError);
		let timer: ReturnType<typeof setTimeout> | undefined;
		const work = async () => {
			try {
				return await run({ client, discard });
			} catch (error) {
				// The pool would hand it out again until its socket closes
				if (endsConnection(error)) discard();
				throw error;
			} finally {
				clearTimeout(timer);
				release();
			}
		};
		return this.wait(work(), bounds.deadline, () => {
			if (bounds.cancelAfterMs && !this.pool.ending)
				timer = setTimeout(cancel, bounds.cancelAfterMs);
			else cancel();
		});
	}

	private async connect(deadline?: AbortSignal): Promise<PoolClient> {
		if (this.pool.ending) throw endedError();
		const connecting = this.pool.connect();
		try {
			return await this.wait(connecting, deadline, () => {
				void connecting.then(
					(client) => client.release(),
					() => {},
				);
			});
		} catch (error) {
			throw deadline?.aborted ? error : connectionError(error);
		}
	}

	/**
	 * Waits for `pending`, but no longer than until the deadline aborts, whose reason it then rejects
	 * with, or until `close()`. Then it calls `onGiveUp`.
	 */
	private wait<T>(
		pending: Promise<T>,
		deadline: AbortSignal | undefined,
		onGiveUp: () => void,
	): Promise<T> {
		return new Promise<T>((resolve, reject) => {
			const done = () => {
				this.waiting.delete(giveUp);
				deadline?.removeEventListener("abort", onAbort);
			};
			const giveUp = (reason: unknown) => {
				done();
				onGiveUp();
				reject(reason);
			};
			const onAbort = () => giveUp(deadline?.reason);
			this.waiting.add(giveUp);
			pending.then(resolve, reject).finally(done);
			if (deadline?.aborted) onAbort();
			else deadline?.addEventListener("abort", onAbort, { once: true });
		});
	}

	private nameOf(text: string): string {
		let name = this.names.get(text);
		if (!name) {
			name = `pgconductor_${createHash("sha1").update(text).digest("hex")}`;
			this.names.set(text, name);
		}
		return name;
	}
}

async function rowsOf<Rows>(client: ClientBase, query: pg.QueryConfig): Promise<Rows> {
	try {
		const { rows } = await client.query(query);
		return rows as Rows;
	} catch (error) {
		throw connectionError(error);
	}
}

/** Not one of the codes that are retried: a closed pool stays closed. */
const endedError = (): Error =>
	Object.assign(new Error("The connections were closed"), { code: "CONNECTION_ENDED" });

/** pg's own errors about a connection have no code, which retries go by: gives them one. */
function connectionError(error: unknown): unknown {
	if (!(error instanceof Error) || "code" in error) return error;
	return Object.assign(new Error(error.message, { cause: error }), { code: "CONNECTION_CLOSED" });
}

/** Whether Postgres closes the connection after this error: a shutdown, or a timeout of the session. */
function endsConnection(error: unknown): boolean {
	const { code } = error as { code?: unknown };
	return typeof code === "string" && (code.startsWith("57P") || code === "25P03");
}

/** Whether Postgres refused a prepared statement because a schema change or a pooler outdated it. */
function isOutdated(error: unknown): boolean {
	const { code, routine } = error as { code?: unknown; routine?: unknown };
	// 26000: it is gone. 42P05: a pooler gave the name to another client
	return (
		code === "26000" ||
		code === "42P05" ||
		(code === "0A000" && routine === "RevalidateCachedQuery")
	);
}
