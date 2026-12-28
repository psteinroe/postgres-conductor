import pg, { type Pool, type PoolClient, type PoolConfig } from "pg";
import { sql as template, Statement } from "../../src/lib/sql";
import { QueryBuilder } from "../../src/query-builder";

// How tests talk to Postgres: a template that runs on a pool of their own when awaited, so a test
// can write `await sql`…`` next to the conductor that uses the same `sql.pool`

type Rows = readonly any[];
type Runner = (query: pg.QueryConfig) => Promise<pg.QueryResult>;

/** A statement that runs once it is awaited; in another one, it is a part of that one */
class Query<T extends Rows = any[]> extends Statement<T> implements Promise<T> {
	readonly [Symbol.toStringTag] = "Query";
	private running: Promise<T> | undefined;

	constructor(
		statement: Statement<T>,
		private readonly runner: Runner,
	) {
		super(["", ""], [statement]);
	}

	execute(): Promise<T> {
		this.running ||= this.runner(this.toQuery()).then(({ rows }) => rows as unknown as T);
		return this.running;
	}

	// oxlint-disable-next-line unicorn/no-thenable
	then<A = T, B = never>(
		onfulfilled?: ((rows: T) => A | PromiseLike<A>) | null,
		onrejected?: ((reason: any) => B | PromiseLike<B>) | null,
	): Promise<A | B> {
		return this.execute().then(onfulfilled, onrejected);
	}

	catch<B = never>(onrejected: (reason: any) => B | PromiseLike<B>): Promise<T | B> {
		return this.execute().catch(onrejected);
	}

	finally(onfinally: () => void): Promise<T> {
		return this.execute().finally(onfinally);
	}
}

function on(runner: Runner) {
	const tag = <T extends Rows = any[]>(
		strings: TemplateStringsArray,
		...values: unknown[]
	): Query<T> => new Query(template<T>(strings, ...values), runner);
	return Object.assign(tag, {
		runner,
		json: template.json,
		/** `text` as it is, with `$1`, … for its parameters */
		unsafe: <T extends Rows = any[]>(text: string, parameters: unknown[] = []): Query<T> =>
			new Query(new Statement<T>([text], []), ({ text }) => runner({ text, values: parameters })),
	});
}

/** Runs statements: on any connection of a pool, on one connection or in a transaction */
export type Sql = ReturnType<typeof on>;
export type ReservedSql = Sql & {
	/** Gives out only this connection, and never takes it back */
	pool: Pool;
	release: () => void;
};
export type TransactionSql = Sql & {
	savepoint<T>(run: (tx: TransactionSql) => T | Promise<T>): Promise<T>;
};
export type PoolSql = Sql & {
	pool: Pool;
	begin<T>(run: (tx: TransactionSql) => T | Promise<T>): Promise<T>;
	begin<T>(mode: string, run: (tx: TransactionSql) => T | Promise<T>): Promise<T>;
	reserve(): Promise<ReservedSql>;
	end(): Promise<void>;
};

/** `config.max` connections, which stay open: fake time is a setting of the session */
export function connect(connectionString: string, config: PoolConfig = {}): PoolSql {
	const pool = new pg.Pool({ connectionString, idleTimeoutMillis: 0, ...config });
	// Databases are dropped under open connections
	pool.on("error", () => {});
	pool.on("connect", (client) => client.on("error", () => {}));
	const held = new Set<ReservedSql>();
	const reserve = async (): Promise<ReservedSql> => {
		const client = await pool.connect();
		const release = () => {
			if (held.delete(reserved)) client.release();
		};
		const reserved: ReservedSql = Object.assign(
			on((query) => client.query(query)),
			{ pool: poolOf(client), release },
		);
		held.add(reserved);
		return reserved;
	};
	async function begin<T>(
		...args:
			| [run: (tx: TransactionSql) => T | Promise<T>]
			| [mode: string, run: (tx: TransactionSql) => T | Promise<T>]
	): Promise<T> {
		const [mode, run] = args.length === 1 ? ["", args[0]] : args;
		const reserved = await reserve();
		try {
			return await transaction(
				reserved,
				{ begin: `begin ${mode}`, end: "commit", undo: "rollback" },
				run,
			);
		} finally {
			reserved.release();
		}
	}
	return Object.assign(
		on((query) => pool.query(query)),
		{
			pool,
			reserve,
			begin,
			end: async () => {
				if (pool.ending) return;
				for (const reserved of held) reserved.release();
				await pool.end();
			},
		},
	);
}

function poolOf(client: PoolClient): Pool {
	const borrowed = new Proxy(client, {
		get(target, name) {
			if (name === "release") return () => {};
			const value: unknown = Reflect.get(target, name);
			return typeof value === "function" ? value.bind(target) : value;
		},
	});
	return {
		connect: async () => borrowed,
		listenerCount: () => 1,
		listeners: () => [],
		on: () => {},
	} as unknown as Pool;
}

async function transaction<T>(
	sql: Sql,
	statements: { begin: string; end: string; undo: string },
	run: (tx: TransactionSql) => T | Promise<T>,
): Promise<T> {
	const tx: TransactionSql = Object.assign(on(sql.runner), {
		savepoint: <U>(inner: (tx: TransactionSql) => U | Promise<U>) =>
			transaction(
				sql,
				{ begin: "savepoint s", end: "release savepoint s", undo: "rollback to savepoint s" },
				inner,
			),
	});
	await sql.unsafe(statements.begin);
	try {
		const result = await run(tx);
		await sql.unsafe(statements.end);
		return result;
	} catch (error) {
		await sql.unsafe(statements.undo);
		throw error;
	}
}

type Runnable<S> = S extends Statement<infer T> ? (T extends Rows ? Query<T> : never) : S;
type RunnableBuilder = {
	[K in keyof QueryBuilder]: QueryBuilder[K] extends (...args: infer A) => infer R
		? (...args: A) => Runnable<R>
		: never;
};

/** The query builder, whose statements run on `sql` once awaited */
export function queryBuilder(sql: Sql): RunnableBuilder {
	return new Proxy(new QueryBuilder(), {
		get(builder, name) {
			const build: unknown = Reflect.get(builder, name);
			if (typeof build !== "function") return build;
			return (...args: unknown[]) => {
				const statement: unknown = build.apply(builder, args);
				return statement instanceof Statement ? new Query(statement, sql.runner) : statement;
			};
		},
	}) as unknown as RunnableBuilder;
}
