import { createHash } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
import pg, { type ClientBase, type ClientConfig, type Pool, type PoolClient } from "pg";
import { cancelStatement } from "./cancel-statement.js";
import type { Statement } from "./sql.js";
import { statementTypes } from "./statement-types.js";

export type RunStatement = <Rows>(statement: Statement<Rows>) => Promise<Rows>;
/** Runs a text without parameters, which may hold many statements. */
export type RunScript = (text: string) => Promise<unknown>;

const CLOSE_TIMEOUT_MS = 1_000;
const CONNECT_TIMEOUT_MS = 30_000;

/** Bounds how long the caller waits. */
export type Bounds = {
	/** When it aborts, the call rejects with its reason at once and the statement is cancelled */
	deadline?: AbortSignal;
	/** Cancels only a statement still running this long after the deadline */
	cancelAfterMs?: number;
};

/** A connection while a call has it. */
class Session {
	/** Whether it is closed once it is given back, instead of pooled */
	isDiscarded = false;

	constructor(readonly client: ClientBase) {}

	async send<Rows>(query: pg.QueryConfig): Promise<Rows> {
		try {
			const { rows } = await this.client.query({ ...query, types: statementTypes });
			return rows as Rows;
		} catch (error) {
			if (!isUsableAfter(error)) this.isDiscarded = true;
			throw connectionError(error);
		}
	}
}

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

/**
 * A client that gives up connecting after `timeoutMs`. A pool's own option of that name also bounds
 * the wait for a free connection, which may be long while statements wait on locks.
 */
function timedClient(timeoutMs: number) {
	return class extends pg.Client {
		constructor(config?: ClientConfig) {
			// A pool hides the password from the spread
			super({ ...config, password: config?.password, connectionTimeoutMillis: timeoutMs });
			// After an error of its own, such as a missing password, pg leaves the socket open: Postgres
			// then waits a minute for the login, and nobody can create or drop a database meanwhile
			this.connection.once("error", () => this.connection.stream.destroy());
		}
	};
}

/** A pool of a connection string, for a conductor without a pool of its caller's. */
export function createPool(connectionString: string, connectTimeoutMs = CONNECT_TIMEOUT_MS): Pool {
	const size = parametersOf(connectionString).get("max") ?? process.env.PGMAX;
	const max = Number(size);
	return new pg.Pool({
		connectionString,
		// Without a connection, every statement would wait forever
		max: size === undefined ? 10 : Number.isInteger(max) && max > 0 ? max : 1,
		Client: timedClient(connectTimeoutMs),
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
				connectionTimeoutMillis: undefined,
				Client:
					options.Client || timedClient(options.connectionTimeoutMillis || CONNECT_TIMEOUT_MS),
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
		return this.use(async (session) => {
			if (!this.options.prepare) return session.send<Rows>(query);
			try {
				return await session.send<Rows>({ ...query, name: this.nameOf(query.text) });
			} catch (error) {
				if (!isOutdated(error)) throw error;
				// It did not run. pg would send the prepared statement again and again
				session.isDiscarded = true;
				return session.send<Rows>(query);
			}
		}, bounds);
	}

	/**
	 * Runs `run` in a transaction, which commits when it returns and rolls back when it throws. Not on
	 * a caller's `client`: it would commit the caller's transaction.
	 */
	async transaction<T>(
		run: (run: RunStatement, script: RunScript) => Promise<T>,
		bounds?: Bounds,
	): Promise<T> {
		if ("client" in this.source) throw clientError();
		return this.use(async (session) => {
			await session.send({ text: "begin" });
			try {
				const result = await run(
					(statement) => session.send(statement.toQuery()),
					(text) => session.send({ text }),
				);
				await session.send({ text: "commit" });
				return result;
			} catch (error) {
				// Closing the connection rolls back too, and one that is lost or busy would not answer
				if (!session.isDiscarded) await session.send({ text: "rollback" }).catch(() => {});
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
		throw clientError();
	}

	private async use<T>(run: (session: Session) => Promise<T>, bounds: Bounds = {}): Promise<T> {
		if ("client" in this.source) {
			const { client } = this.source;
			return this.wait(run(new Session(client)), bounds.deadline, () => {});
		}
		const client = await this.connect(bounds.deadline);
		const session = new Session(client);
		let released = false;
		// For one the pool opened before it was given to us
		const onError = () => {};
		const release = () => {
			if (released) return;
			released = true;
			client.off("error", onError);
			client.release(session.isDiscarded);
		};
		// Closes the connection at once: its answer may never come
		const cancel = () => {
			cancelStatement(client);
			session.isDiscarded = true;
			release();
			// With pg's `pipeline` option, a connection given back would first wait for the statement
			client.connection.stream.destroy();
		};
		client.on("error", onError);
		let timer: ReturnType<typeof setTimeout> | undefined;
		const work = async () => {
			try {
				return await run(session);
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

/** Not one of the codes that are retried: a closed pool stays closed. */
const endedError = (): Error =>
	Object.assign(new Error("The connections were closed"), { code: "CONNECTION_ENDED" });

const clientError = (): Error =>
	new Error(
		"A conductor on a `client` only invokes, emits, signals and reads, as part of your transaction. To install the schema or run an orchestrator, pass a pool or a connectionString",
	);

/**
 * pg's own errors have no code, which retries go by: gives one to those about a connection that was
 * lost or never came. Any other, such as a missing password, fails the same way every time.
 */
function connectionError(error: unknown): unknown {
	if (!(error instanceof Error) || "code" in error) return error;
	const code = /^Connection terminated|is not queryable$/.test(error.message)
		? "CONNECTION_CLOSED"
		: /^timeout (expired|exceeded)/.test(error.message)
			? "CONNECT_TIMEOUT"
			: undefined;
	return code ? Object.assign(new Error(error.message, { cause: error }), { code }) : error;
}

/**
 * Whether the connection can run another statement after this one's error. Only an error Postgres
 * reported (it has a severity) says that the statement ended: after pg's own, such as that of the
 * app's `query_timeout`, it may still run. Postgres itself closes the connection after a shutdown
 * (57P) or a timeout of the session (25P03), and the pool would hand it out until its socket closes.
 */
function isUsableAfter(error: unknown): boolean {
	const { code, severity } = error as { code?: unknown; severity?: unknown };
	return severity !== undefined && typeof code === "string" && !/^57P|^25P03$/.test(code);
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
