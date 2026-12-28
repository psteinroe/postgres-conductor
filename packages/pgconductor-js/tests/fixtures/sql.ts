// Statements written as templates for tests, on node-postgres
import {
	Client,
	Pool,
	type PoolClient,
	type PoolConfig,
	type QueryConfig,
	type QueryResult,
} from "pg";
import { statementTypes } from "../../src/connections";
import { json, Statement, type SqlValue } from "../../src/lib/sql";
import { waitFor } from "../../src/lib/wait-for";

// oxlint-disable-next-line no-explicit-any
export type Row = Record<string, any>;

type Send = (config: QueryConfig) => Promise<QueryResult>;

/** A statement that runs once: when awaited, or at once with `execute()` */
export class Query<TRows> extends Statement<TRows> implements Promise<TRows> {
	readonly [Symbol.toStringTag] = "Query";
	private result: Promise<TRows> | null = null;

	constructor(
		strings: readonly string[],
		values: readonly SqlValue[],
		private readonly send: Send,
		private readonly parameters?: unknown[],
	) {
		super(strings, values);
	}

	execute(): Promise<TRows> {
		this.result ||= (async () => {
			const { text, values } = this.compile();
			const { rows } = await this.send({
				text,
				values: this.parameters || values,
				types: statementTypes,
			});
			return rows as TRows;
		})();
		return this.result;
	}

	// oxlint-disable-next-line no-thenable
	then<A = TRows, B = never>(
		resolve?: ((rows: TRows) => A | PromiseLike<A>) | null,
		reject?: ((error: unknown) => B | PromiseLike<B>) | null,
	): Promise<A | B> {
		return this.execute().then(resolve, reject);
	}

	catch<B = never>(reject?: ((error: unknown) => B | PromiseLike<B>) | null): Promise<TRows | B> {
		return this.execute().catch(reject);
	}

	finally(done?: (() => void) | null): Promise<TRows> {
		return this.execute().finally(done);
	}
}

/** Runs statements: on any connection of a pool, or all on one */
export interface Sql {
	<TRows = Row[]>(strings: TemplateStringsArray, ...values: SqlValue[]): Query<TRows>;
	unsafe<TRows = Row[]>(text: string, parameters?: unknown[]): Query<TRows>;
	run<TRows>(statement: Statement<TRows>): Query<TRows>;
	json(value: unknown): string;
}

/** Statements on one connection, one at a time, for `Conductor.create({ client })` */
export type ClientSql = Sql & {
	client: PoolClient;
	/** Undoes only the work when it fails */
	savepoint<T>(work: (sql: ClientSql) => Promise<T>): Promise<T>;
};
export type ReservedSql = ClientSql & { release: () => void };

export type SqlPool = Sql & {
	pool: Pool;
	begin<T>(work: (tx: ClientSql) => Promise<T>): Promise<T>;
	begin<T>(mode: string, work: (tx: ClientSql) => Promise<T>): Promise<T>;
	reserve(): Promise<ReservedSql>;
	/** Waits for running statements, for at most `timeout` seconds when given */
	end(options?: { timeout?: number }): Promise<void>;
};

function statements(send: Send): Sql {
	return Object.assign(
		<TRows = Row[]>(strings: TemplateStringsArray, ...values: SqlValue[]) =>
			new Query<TRows>(strings, values, send),
		{
			unsafe: <TRows = Row[]>(text: string, parameters?: unknown[]) =>
				new Query<TRows>([text], [], send, parameters),
			run: <TRows>(statement: Statement<TRows>) => new Query<TRows>(["", ""], [statement], send),
			json,
		},
	);
}

function onClient(client: PoolClient): ClientSql {
	let last: Promise<unknown> = Promise.resolve();
	const send: Send = (config) => {
		const result = last.then(() => client.query(config));
		last = result.catch(() => {});
		return result;
	};
	const sql: ClientSql = Object.assign(statements(send), {
		client,
		savepoint: async <T>(work: (sql: ClientSql) => Promise<T>): Promise<T> => {
			await sql`savepoint work`;
			try {
				return await work(sql);
			} catch (error) {
				await sql`rollback to savepoint work`;
				throw error;
			}
		},
	});
	return sql;
}

/** Connects to `url` with a pool whose connections stay open, so session settings last */
export function createSql(url: string, config: PoolConfig = {}): SqlPool {
	const pool = new Pool({ connectionString: url, idleTimeoutMillis: 0, ...config });
	const clients = new Set<PoolClient>();
	pool.on("connect", (client) => clients.add(client));
	pool.on("remove", (client) => clients.delete(client));
	// Tests drop databases and end backends
	pool.on("error", () => {});
	const ignore = () => {};

	const reserve = async (): Promise<ReservedSql> => {
		const client = await pool.connect();
		client.on("error", ignore);
		const release = () => {
			client.release();
			client.removeListener("error", ignore);
		};
		return Object.assign(onClient(client), { release });
	};

	// Unlike `pool.query()`, keeps the connection and its settings after an error
	const send: Send = async (config) => {
		const reserved = await reserve();
		try {
			return await reserved.client.query(config);
		} finally {
			reserved.release();
		}
	};

	let ended: Promise<void> | null = null;
	return Object.assign(statements(send), {
		pool,
		reserve,
		begin: async <T>(
			...args:
				| [work: (tx: ClientSql) => Promise<T>]
				| [mode: string, work: (tx: ClientSql) => Promise<T>]
		): Promise<T> => {
			const [mode, work] = args.length === 2 ? args : ["", args[0]];
			const tx = await reserve();
			try {
				await tx.unsafe(`begin ${mode}`);
				const result = await work(tx);
				await tx.unsafe("commit");
				return result;
			} catch (error) {
				await tx.unsafe("rollback").catch(ignore);
				throw error;
			} finally {
				tx.release();
			}
		},
		end: ({ timeout }: { timeout?: number } = {}) => {
			ended ||= pool.end();
			if (timeout === undefined) return ended;
			const done = new AbortController();
			void waitFor(timeout * 1000, { signal: done.signal }).then(() => {
				if (!done.signal.aborted) for (const client of clients) client.connection.stream.destroy();
			});
			return ended.finally(() => done.abort());
		},
	});
}

// Forwards everything but `replaced` to the target
function override<T extends object>(target: T, replaced: Record<string, unknown>): T {
	return new Proxy(target, {
		get(_, property) {
			if (typeof property === "string" && property in replaced) return replaced[property];
			const value: unknown = Reflect.get(target, property, target);
			return typeof value === "function" ? value.bind(target) : value;
		},
	});
}

/** A pool that answers statements with the rows `respond` returns, without a database */
export function fakePool(respond: (config: QueryConfig) => Row[] | Promise<Row[]>): Pool {
	return override(new Pool(), {
		connect: async () =>
			override(new Client(), {
				release: () => {},
				query: async (config: QueryConfig) => ({ rows: await respond(config) }),
			}),
	});
}

/**
 * A pool whose statements go through `intercept`, which gets their text and parameters, except JSON
 * ones. SQL without parameters (`begin`, a migration) is given as it is. Outside a transaction, the connection is free as soon as the statement ran, however long `intercept` takes.
 */
export function interceptStatements(
	pool: Pool,
	intercept: (statement: string, run: () => Promise<QueryResult>) => Promise<QueryResult>,
): Pool {
	return override(pool, {
		connect: async () => {
			const client = await pool.connect();
			let released = false;
			const release = (destroy?: boolean) => {
				if (released) return;
				released = true;
				client.release(destroy);
			};
			return override(client, {
				release,
				query: (config: string | QueryConfig) => {
					const { text, values = [] } = typeof config === "string" ? { text: config } : config;
					const parameters = values.map(String).filter((value) => !/^[[{]/.test(value));
					return intercept([text, ...parameters].join(), async () => {
						const result = await client.query(config);
						if (client.getTransactionStatus() === "I") release();
						return result;
					});
				},
			});
		},
	});
}
