import type { DatabaseClient } from "./database-client.js";
import { Deferred } from "./lib/deferred.js";
import {
	startExecutionRow,
	type StartedExecution,
	type StartExecutionArgs,
} from "./query-builder.js";

/** Fewer calls each use their own statement */
const MIN_CALLS = 10;
// Limits of one shared statement, which locks the starting execution while it runs
const MAX_CALLS = 100;
const MAX_CHARS = 256 * 1024;

type Call = {
	args: StartExecutionArgs;
	started: Promise<StartedExecution | null>;
	resolve: (started: StartedExecution | null) => void;
	reject: (error: unknown) => void;
};

/**
 * Starts the executions of one attempt's `ctx.invoke()` calls. Many calls made in the same tick
 * share statements: each statement locks the starting execution, so one per call would run one
 * after another.
 *
 * Only calls with their default dedupe key share one. It names this execution and the step, so no
 * two calls of a statement meet on a key, and no other execution's calls wait for it.
 */
export class ExecutionStarter {
	/** Calls made in the same tick that can share a statement, by step key */
	#calls = new Map<string, Call>();

	constructor(
		private readonly db: Pick<DatabaseClient, "startExecution" | "startExecutions">,
		private readonly signal: AbortSignal,
	) {}

	/** Returns null when this worker no longer holds the starting execution */
	start(args: StartExecutionArgs): Promise<StartedExecution | null> {
		const { key } = args;
		const startOne = () => this.startOne(args);
		// A step key used twice: the first call stores the step, this one returns it
		const first = this.#calls.get(key);
		if (first) return first.started.then(startOne, startOne);
		if (args.spec.dedupe_key !== `${args.executionId}:${key}`) return startOne();
		const { promise: started, resolve, reject } = new Deferred<StartedExecution | null>();
		this.#calls.set(key, { args, started, resolve, reject });
		if (this.#calls.size === 1) queueMicrotask(() => this.flush());
		return started;
	}

	private startOne(args: StartExecutionArgs): Promise<StartedExecution | null> {
		return this.db.startExecution(args, { signal: this.signal });
	}

	private startEach(calls: Call[]): void {
		for (const { args, resolve, reject } of calls) this.startOne(args).then(resolve, reject);
	}

	private flush(): void {
		const calls = [...this.#calls.values()];
		this.#calls = new Map();
		if (calls.length < MIN_CALLS) return this.startEach(calls);

		let batch: Call[] = [];
		let rows: string[] = [];
		let chars = 0;
		const send = () => {
			void this.startTogether(batch, rows);
			batch = [];
			rows = [];
			chars = 0;
		};
		for (const call of calls) {
			let row: string;
			try {
				row = startExecutionRow(call.args);
			} catch {
				// Not serializable: fails on its own
				this.startEach([call]);
				continue;
			}
			if (batch.length === MAX_CALLS || chars + row.length > MAX_CHARS) send();
			batch.push(call);
			rows.push(row);
			chars += row.length;
		}
		send();
	}

	private async startTogether(calls: Call[], rows: string[]): Promise<void> {
		const [first] = calls;
		if (!first || calls.length < MIN_CALLS) return this.startEach(calls);
		const { executionId, queue, orchestratorId, claimToken } = first.args;
		try {
			const started = await this.db.startExecutions({
				executionId,
				queue,
				orchestratorId,
				claimToken,
				rows,
			});
			for (const { args, resolve } of calls) resolve(started.get(args.key) || null);
		} catch {
			// One call the database refuses rolls back all of them; on their own, only it fails. When
			// the statement committed and its response was lost, each call finds its step stored.
			this.startEach(calls);
		}
	}
}
