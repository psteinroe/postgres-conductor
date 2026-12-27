import type { DatabaseClient } from "./database-client.js";
import {
	startExecutionRow,
	type StartedExecution,
	type StartExecutionArgs,
} from "./query-builder.js";

// Limits of one statement, which holds the row lock of the starting execution while it runs
const MAX_CALLS = 500;
const MAX_CHARS = 1024 * 1024;

type Call = {
	args: StartExecutionArgs;
	resolve: (started: StartedExecution | null) => void;
	reject: (error: unknown) => void;
};

/**
 * Starts the executions of one attempt's `ctx.invoke()` calls. Calls made in the same tick share
 * statements: each statement locks the starting execution, so one per call would run one after
 * another. A call on its own keeps its own statement.
 */
export class ExecutionStarter {
	/** Calls made in the same tick, in order */
	#calls: Call[] = [];

	constructor(
		private readonly db: Pick<DatabaseClient, "startExecution" | "startExecutions">,
		private readonly signal: AbortSignal,
	) {}

	/** Returns null when this worker no longer holds the starting execution */
	start(args: StartExecutionArgs): Promise<StartedExecution | null> {
		return new Promise((resolve, reject) => {
			this.#calls.push({ args, resolve, reject });
			if (this.#calls.length === 1) queueMicrotask(() => this.flush());
		});
	}

	private flush(): void {
		const calls = this.#calls;
		this.#calls = [];
		if (calls.length === 1) return this.startEach(calls);

		let batch: Call[] = [];
		let rows = new Map<string, string>();
		let chars = 0;
		const send = () => {
			if (batch.length > 0) void this.startTogether(batch, [...rows.values()]);
			batch = [];
			rows = new Map();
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
			// Calls with the same step key return what the first one started
			if (rows.has(call.args.key)) continue;
			rows.set(call.args.key, row);
			chars += row.length;
		}
		send();
	}

	private startEach(calls: Call[]): void {
		for (const { args, resolve, reject } of calls)
			this.db.startExecution(args, { signal: this.signal }).then(resolve, reject);
	}

	private async startTogether(calls: Call[], rows: string[]): Promise<void> {
		const [first] = calls;
		if (!first || calls.length === 1) return this.startEach(calls);
		const { executionId, queue, orchestratorId, claimToken } = first.args;
		try {
			const started = await this.db.startExecutions({
				executionId,
				queue,
				orchestratorId,
				claimToken,
				rows,
				queues: calls.map(({ args }) => args.spec.queue),
			});
			for (const { args, resolve } of calls) {
				const result = started.get(args.key);
				// Each caller owns its result
				resolve(result ? { ...result } : null);
			}
		} catch {
			// One call the database refuses rolls back all of them; on their own, only it fails. When
			// the statement committed and its response was lost, each call finds its step stored.
			this.startEach(calls);
		}
	}
}
