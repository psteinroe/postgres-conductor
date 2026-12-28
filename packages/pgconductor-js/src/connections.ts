import { createHash } from "node:crypto";
import { Client, Pool, types, type ClientConfig, type PoolClient } from "pg";
import type { Logger } from "./lib/logger.js";
import type { Statement } from "./lib/sql.js";
import { waitFor } from "./lib/wait-for.js";

const DEFAULT_POOL_SIZE = 10;
const CONNECT_TIMEOUT_MS = 30_000;
const KEEP_ALIVE_MS = 60_000;
const MAX_LIFETIME_SECONDS = 45 * 60;
// How long a cancelled statement may take to end, and a pool to close, before connections are
// destroyed: the peer of one that does not answer may be gone
const GIVE_UP_AFTER_MS = 2_000;

// The functions that raise the errors of a prepared statement that did not run: the connection has
// no statement of that name (after `discard all`, or behind a pooler without support for prepared
// statements), has it already (such a pooler too), or a migration changed what it returns
const PREPARED_STATEMENT_ROUTINES = new Set([
	"FetchPreparedStatement",
	"StorePreparedStatement",
	"RevalidateCachedQuery",
]);

const parsers = new Map<number, (value: string) => unknown>([
	[types.builtins.BOOL, (value) => value === "t"],
	[types.builtins.INT2, Number],
	[types.builtins.INT4, Number],
	[types.builtins.INT8, String],
	[types.builtins.FLOAT4, Number],
	[types.builtins.FLOAT8, Number],
	[types.builtins.JSON, (value) => JSON.parse(value)],
	[types.builtins.JSONB, (value) => JSON.parse(value)],
	[types.builtins.TIMESTAMPTZ, (value) => new Date(value)],
]);

/** Parsers for the results of statements, whatever the app sets with `types.setTypeParser()` */
export const statementTypes: { getTypeParser: typeof types.getTypeParser } = {
	getTypeParser: (oid, format) => parsers.get(oid) || types.getTypeParser(oid, format),
};

// A statement is named after its text, so each connection prepares it once
const statementNames = new Map<string, string>();

function statementName(text: string): string {
	let name = statementNames.get(text);
	if (!name) {
		name = `pgconductor_${createHash("sha256").update(text).digest("base64url").slice(0, 16)}`;
		statementNames.set(text, name);
	}
	return name;
}

/** An error Postgres reported, after which the connection is usable */
function isPostgresError(error: unknown): error is Error & { code: string; routine?: string } {
	return (
		error instanceof Error &&
		"severity" in error &&
		"code" in error &&
		typeof error.code === "string"
	);
}

// node-postgres gives errors of the connection itself no code
function withConnectionCode(error: unknown): unknown {
	if (!(error instanceof Error) || "code" in error) return error;
	if (/^Connection terminated|not queryable$/.test(error.message)) {
		return Object.assign(error, { code: "CONNECTION_CLOSED" });
	}
	if (/^timeout (expired|exceeded)/.test(error.message)) {
		return Object.assign(error, { code: "CONNECT_TIMEOUT" });
	}
	return error;
}

/** Rejects with the signal's reason once it aborts, without waiting for the promise */
function untilAborted<T>(pending: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
	if (!signal) return pending;
	return new Promise<T>((resolve, reject) => {
		const abort = () => reject(signal.reason);
		if (signal.aborted) abort();
		signal.addEventListener("abort", abort, { once: true });
		void pending.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
	});
}

// What the types of node-postgres leave out
type CancelConnection = {
	connect(portOrPath: number | string, host?: string): void;
	requestSsl(): void;
	cancel(processId: number, secretKey: number): void;
};

function isCancelConnection(connection: object): connection is CancelConnection {
	return "connect" in connection && "requestSsl" in connection && "cancel" in connection;
}

function backendKey(client: object): [processId: number, secretKey: number] | null {
	return "processID" in client &&
		typeof client.processID === "number" &&
		"secretKey" in client &&
		typeof client.secretKey === "number"
		? [client.processID, client.secretKey]
		: null;
}

/**
 * Cancels what the client's backend runs, over a connection of its own, as the protocol wants it.
 * Resolves once Postgres handled the request, so it cannot hit a statement sent afterwards, or
 * after GIVE_UP_AFTER_MS. `client.cancel()` of node-postgres sends the request without TLS and
 * leaves connection errors unhandled.
 */
function cancelStatement(client: Client, config: ClientConfig): Promise<void> {
	const key = backendKey(client);
	const canceller = new Client(config);
	const { connection, host, port, ssl } = canceller;
	if (!key || !isCancelConnection(connection)) return Promise.resolve();
	const directSsl = "sslNegotiation" in canceller && canceller.sslNegotiation === "direct";
	const { stream } = connection;

	return new Promise((resolve) => {
		const send = () => connection.cancel(...key);
		connection.on("connect", () => {
			if (!ssl) send();
			else if (!directSsl) connection.requestSsl();
		});
		connection.on("sslconnect", send);
		const timeout = setTimeout(() => stream.destroy(), GIVE_UP_AFTER_MS);
		const done = () => {
			clearTimeout(timeout);
			resolve();
		};
		// Postgres answers by closing the connection
		connection.on("end", done);
		connection.on("error", done);
		if (host.startsWith("/")) connection.connect(`${host}/.s.PGSQL.${port}`);
		else connection.connect(port, host);
	});
}

/** Runs statements on one connection, one after another */
export class Session {
	/** Whether the connection may be unusable, or cannot run a statement it prepared */
	broken = false;

	constructor(
		private readonly client: Client,
		private readonly preparedStatements: boolean,
		private readonly logger: Logger,
		private readonly deadline: AbortSignal | undefined,
		private readonly inTransaction = false,
	) {}

	async run<TRows>(statement: Statement<TRows>): Promise<TRows> {
		const { text, values } = statement.compile();
		if (!this.preparedStatements) return this.send(text, values);
		try {
			return await this.send(text, values, statementName(text));
		} catch (error) {
			if (!isPostgresError(error) || !PREPARED_STATEMENT_ROUTINES.has(error.routine || "")) {
				throw error;
			}
			// The connection keeps its other statements, which may fail alike, so a new one replaces it
			this.broken = true;
			// The error aborted the transaction
			if (this.inTransaction) throw error;
			this.logger.warn(
				`Prepared statement not usable: ${error.message}. Running it unprepared on this connection. If this repeats, a connection pooler may not support prepared statements: set preparedStatements: false`,
			);
			return this.send(text, values);
		}
	}

	/** Runs SQL text without parameters, which may be several statements */
	async script(text: string): Promise<void> {
		await this.send(text);
	}

	async transaction<T>(work: (session: Session) => Promise<T>): Promise<T> {
		await this.script("begin");
		const session = new Session(
			this.client,
			this.preparedStatements,
			this.logger,
			this.deadline,
			true,
		);
		try {
			const result = await work(session);
			await this.script("commit");
			return result;
		} catch (error) {
			// A connection that cannot roll back is replaced, which ends the transaction
			await this.client.query("rollback").catch(() => {
				this.broken = true;
			});
			throw error;
		} finally {
			this.broken ||= session.broken;
		}
	}

	private async send<TRows>(text: string, values?: unknown[], name?: string): Promise<TRows> {
		this.deadline?.throwIfAborted();
		try {
			const { rows } = await this.client.query({
				text,
				values,
				name,
				types: statementTypes,
			});
			return rows as TRows;
		} catch (error) {
			// Postgres ends the connection after class 57P (a shutdown, an idle session) and 25P03 (an
			// idle transaction), but its end may not have arrived yet
			if (!isPostgresError(error) || /^57P|^25P03$/.test(error.code)) this.broken = true;
			throw withConnectionCode(error);
		}
	}
}

/** Where statements run */
export type ConnectionOptions = (
	| { connectionString: string; pool?: never; client?: never }
	| { pool: Pool; connectionString?: never; client?: never }
	/** A connection checked out by the caller, to be part of its transaction. It cannot run an orchestrator */
	| { client: Client; connectionString?: never; pool?: never }
) & {
	/**
	 * Whether each connection prepares a statement once and then runs it by name (default). Set it
	 * to false behind a connection pooler that does not support prepared statements.
	 */
	preparedStatements?: boolean;
};

/** Bounds the work on a connection: once `signal` aborts, the caller stops waiting */
export type Deadline = {
	signal?: AbortSignal;
	/** Cancels the statement only when it still runs this long after the deadline */
	cancelAfterMs?: number;
};

type Checkout = {
	client: Client;
	config: ClientConfig;
	/** Returns the connection to its pool, or destroys it */
	release: (destroy: boolean) => void;
};

// The option of the same name of a pool also bounds the wait for a free connection, which may be
// long while statements wait on locks
class TimedClient extends Client {
	constructor(config?: ClientConfig) {
		// a pool makes the password non-enumerable
		super({
			...config,
			password: config?.password,
			connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
		});
	}
}

/** The pool size `?max=` of a connection string sets, which node-postgres ignores */
function poolSize(connectionString: string): number {
	const max = /[?&]max=([^&]*)/.exec(connectionString)?.[1];
	if (max === undefined) return DEFAULT_POOL_SIZE;
	const size = Number(max);
	if (!Number.isInteger(size) || size < 1) {
		throw new Error(`max in the connection string must be a positive integer, got "${max}"`);
	}
	return size;
}

/** The connections statements run on: a pool, or one client the caller has checked out */
export class Connections {
	private readonly pool: Pool | null;
	private readonly client: Client | null;
	private readonly ownsPool: boolean;
	private readonly preparedStatements: boolean;
	// Settles once the statements on `client` finished, which takes them one at a time
	private clientFree: Promise<unknown> = Promise.resolve();
	// Connections of a pool of its own
	private readonly owned = new Set<PoolClient>();
	private readonly running = new Set<Client>();
	// Fails the statements that wait for a free connection, which an ended pool forgets
	private readonly waiting = new Set<(error: Error) => void>();

	constructor(
		options: ConnectionOptions & { ownsPool?: boolean },
		private readonly logger: Logger,
	) {
		this.preparedStatements = options.preparedStatements !== false;
		this.client = options.client || null;
		this.ownsPool = options.ownsPool || options.connectionString !== undefined;
		this.pool =
			options.pool ||
			(options.connectionString
				? new Pool({
						connectionString: options.connectionString,
						max: poolSize(options.connectionString),
						Client: TimedClient,
						keepAlive: true,
						keepAliveInitialDelayMillis: KEEP_ALIVE_MS,
						// Reconnecting would prepare every statement again
						idleTimeoutMillis: 0,
						maxLifetimeSeconds: MAX_LIFETIME_SECONDS,
					})
				: null);
		if (!this.pool && !this.client) {
			throw new Error("Postgres Conductor needs a connectionString, a pool or a client");
		}
		if (this.pool && this.ownsPool) {
			this.pool.on("connect", (client) => this.owned.add(client));
			this.pool.on("remove", (client) => this.owned.delete(client));
		}
		// Without a listener, an idle connection that ends would end the process
		if (this.pool && this.pool.listenerCount("error") === 0) {
			this.pool.on("error", (error) => {
				this.logger.warn(`Idle database connection ended: ${error.message}`);
			});
		}
	}

	/** A pool of one connection to the same database, never closed for being idle or old */
	single(): { pool: Pool; ownsPool: true; preparedStatements: boolean } {
		if (!this.pool) {
			throw new Error(
				"An orchestrator needs connections of its own: create the Conductor with a connectionString or a pool, not a client",
			);
		}
		const { options } = this.pool;
		const pool = new Pool({
			...options,
			password: options.password,
			Client: options.Client || TimedClient,
			max: 1,
			idleTimeoutMillis: 0,
			maxLifetimeSeconds: 0,
			maxUses: Infinity,
		});
		return { pool, ownsPool: true, preparedStatements: this.preparedStatements };
	}

	transaction<T>(work: (session: Session) => Promise<T>, deadline?: Deadline): Promise<T> {
		// Committing would commit the caller's transaction
		if (this.client) throw new Error("Needs a connectionString or a pool, not a client");
		return this.use((session) => session.transaction(work), deadline);
	}

	/**
	 * Runs `work` on a connection. Once the deadline aborts, it rejects with its reason at once and
	 * cancels the running statement; the connection is free again when that ended, or destroyed
	 * when it does not end.
	 */
	async use<T>(
		work: (session: Session) => Promise<T>,
		{ signal: deadline, cancelAfterMs = 0 }: Deadline = {},
	): Promise<T> {
		const acquiring = this.acquire();
		let checkout: Checkout;
		try {
			checkout = await untilAborted(acquiring, deadline);
		} catch (error) {
			// It may still arrive after the deadline
			if (deadline?.aborted) {
				acquiring.then(
					({ release }) => release(false),
					() => {},
				);
			}
			throw withConnectionCode(error);
		}

		const { client, release } = checkout;
		// A lost connection also emits an error, which would end the process
		const ignore = () => {};
		client.on("error", ignore);
		this.running.add(client);
		const session = new Session(client, this.preparedStatements, this.logger, deadline);
		const finish = (destroy: boolean) => {
			this.running.delete(client);
			release(destroy);
			client.removeListener("error", ignore);
		};
		// async, so that a work that throws rejects
		const running = (async () => work(session))();
		try {
			const result = await untilAborted(running, deadline);
			finish(session.broken);
			return result;
		} catch (error) {
			if (deadline?.aborted) void this.abandon(running, checkout, session, cancelAfterMs, finish);
			else finish(session.broken);
			throw error;
		}
	}

	private async abandon(
		running: Promise<unknown>,
		{ client, config }: Checkout,
		session: Session,
		cancelAfterMs: number,
		finish: (destroy: boolean) => void,
	): Promise<void> {
		const ended = new AbortController();
		const settled = running.then(
			() => ended.abort(),
			() => ended.abort(),
		);
		await waitFor(cancelAfterMs, { signal: ended.signal });
		if (ended.signal.aborted) return finish(session.broken);
		// Waits for the request too, so that it does not hit the connection's next statement
		await Promise.all([
			cancelStatement(client, config),
			Promise.race([settled, waitFor(GIVE_UP_AFTER_MS, { signal: ended.signal })]),
		]);
		finish(session.broken || !ended.signal.aborted);
	}

	private connect(pool: Pool): Promise<PoolClient> {
		return new Promise((resolve, reject) => {
			this.waiting.add(reject);
			void pool
				.connect()
				.then(resolve, reject)
				.finally(() => this.waiting.delete(reject));
		});
	}

	private async acquire(): Promise<Checkout> {
		if (this.pool) {
			const client = await this.connect(this.pool);
			return { client, config: this.pool.options, release: (destroy) => client.release(destroy) };
		}
		const { client } = this;
		if (!client) throw new Error("no connection");
		const { promise, resolve } = Promise.withResolvers<void>();
		const free = this.clientFree;
		this.clientFree = promise;
		await free;
		const { host, port, ssl } = client;
		return { client, config: { host, port, ssl }, release: () => resolve() };
	}

	/** Ends a pool of its own at once: statements still running fail */
	async close(): Promise<void> {
		if (!this.pool || !this.ownsPool || this.pool.ending) return;
		const ended = new AbortController();
		const end = this.pool.end().finally(() => ended.abort());
		for (const client of this.running) client.connection.stream.destroy();
		for (const fail of this.waiting) fail(new Error("The database connections were closed"));
		await Promise.race([end, waitFor(GIVE_UP_AFTER_MS, { signal: ended.signal })]);
		// An idle connection says goodbye first, which a peer that is gone never answers
		for (const client of this.owned) client.connection.stream.destroy();
	}
}
