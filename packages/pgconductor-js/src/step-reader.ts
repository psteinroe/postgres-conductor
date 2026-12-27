import type { DatabaseClient, Payload } from "./database-client.js";

// Limits of one page. A page that was mostly read lets the next one grow, up to the maximum.
const MIN_ROWS = 100;
const MAX_ROWS = 5000;
const MIN_BYTES = 64 * 1024;
const MAX_BYTES = 1024 * 1024;
const GROWTH = 4;
/** A larger result, as json text, is read only when its step is asked for */
const MAX_RESULT_BYTES = 64 * 1024;

type Waiter = {
	resolve: (result: Payload | null | undefined) => void;
	reject: (error: unknown) => void;
};

type Page = Map<string, { result: Payload | null; bytes: number }>;

const clamp = (value: number, min: number, max: number) => Math.min(Math.max(value, min), max);

/**
 * Reads the saved steps of one attempt. A replay asks for them one after another in the order they
 * were saved, so once a read found its step, the next one also fetches a page of the steps saved
 * after it.
 *
 * Only found steps are kept, and a stored result never changes, so a kept one is never stale. A
 * step that was not found is read again every time: dispatch, signals and settlement store steps
 * while the attempt runs.
 *
 * It holds one page at a time: at most MAX_ROWS steps and MAX_BYTES of keys and json text, plus the
 * result that crossed that limit (MAX_RESULT_BYTES).
 */
export class StepReader {
	/** Steps read ahead and not asked for yet. Taking one removes it, so each caller owns its result. */
	#page: Page = new Map();
	/** The last step of the last page: the next page starts after it */
	#after: string | null = null;
	/** What was taken from the current page */
	#taken = { rows: 0, bytes: 0 };
	/** The last read found a step, so the handler is probably still replaying */
	#replaying = false;
	#fetching = false;
	/** Keys asked for in the same tick, read with one statement */
	#batch = new Map<string, Waiter>();

	constructor(
		private readonly db: Pick<DatabaseClient, "loadStep" | "loadSteps">,
		private readonly execution: { id: string; queue: string },
		private readonly signal: AbortSignal,
	) {}

	/** The stored result of a step, or undefined when none was stored when this was called */
	async load(key: string): Promise<Payload | null | undefined> {
		const step = this.#page.get(key);
		if (step) {
			this.#page.delete(key);
			this.#taken.rows += 1;
			this.#taken.bytes += step.bytes;
			return step.result;
		}
		// Asked for twice at once: each caller gets a result of its own
		if (this.#batch.has(key)) return this.loadOne(key);
		return new Promise((resolve, reject) => {
			this.#batch.set(key, { resolve, reject });
			if (this.#batch.size === 1) queueMicrotask(() => void this.flush());
		});
	}

	private loadOne(key: string): Promise<Payload | null | undefined> {
		return this.db.loadStep(
			{ executionId: this.execution.id, queue: this.execution.queue, key },
			{ signal: this.signal },
		);
	}

	private async flush(): Promise<void> {
		const batch = this.#batch;
		this.#batch = new Map();
		try {
			const found = await this.read([...batch.keys()]);
			this.#replaying = found.size > 0;
			for (const [key, { resolve }] of batch) resolve(found.get(key));
		} catch (error) {
			for (const { reject } of batch.values()) reject(error);
		}
	}

	private async read(keys: string[]): Promise<Map<string, Payload | null>> {
		const ahead = this.#replaying && !this.#fetching;
		const [key] = keys;
		if (!ahead && keys.length === 1 && key !== undefined) {
			const result = await this.loadOne(key);
			return new Map(result === undefined ? [] : [[key, result]]);
		}
		if (ahead) this.#fetching = true;
		try {
			const steps = await this.db.loadSteps(
				{
					executionId: this.execution.id,
					queue: this.execution.queue,
					keys,
					after: this.#after,
					maxRows: ahead ? clamp(this.#taken.rows * GROWTH, MIN_ROWS, MAX_ROWS) : 0,
					maxBytes: clamp(this.#taken.bytes * GROWTH, MIN_BYTES, MAX_BYTES),
					maxResultBytes: MAX_RESULT_BYTES,
				},
				{ signal: this.signal },
			);
			const found = new Map<string, Payload | null>();
			const page: Page = new Map();
			let last: string | null = null;
			for (const { key: name, result, bytes, requested, omitted } of steps) {
				if (requested) {
					found.set(name, result);
					continue;
				}
				last = name;
				if (!omitted) page.set(name, { result, bytes });
			}
			if (last !== null) {
				// Drops what is left of the previous page, which the replay has passed
				this.#page = page;
				this.#taken = { rows: 0, bytes: 0 };
				this.#after = last;
			}
			return found;
		} finally {
			if (ahead) this.#fetching = false;
		}
	}
}
