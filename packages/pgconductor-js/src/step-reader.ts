import type { DatabaseClient, Payload } from "./database-client.js";

/** Saved steps an attempt reads one by one before it reads ahead: most replays never do */
const MIN_FOUND = 10;
/** Listing scans the whole history, so it may cover this many steps per step found before it */
const SCANNED_PER_FOUND = 500;
const MIN_LISTED = 500;
const MAX_LISTED = 2000;
/** A page is this many times the steps used from the last one */
const GROWTH = 4;
const MIN_PAGE = 10;
const MAX_PAGE = 1000;
/** Json text held for steps nobody asked for yet */
const MAX_AHEAD_BYTES = 256 * 1024;
/** Larger results are read when asked for */
const MAX_RESULT_BYTES = 64 * 1024;

const clamp = (value: number, min: number, max: number) => Math.min(Math.max(value, min), max);

type Page = { read: Promise<void>; results: Map<string, Payload | null> };

type ListedStep = {
	key: string;
	position: number;
	/** Stored size, or the size of the json text once a page measured a compressed result */
	bytes: number;
	compressed: boolean;
	asked: boolean;
	page?: Page;
};

/**
 * Reads the saved steps of one attempt. An attempt that found MIN_FOUND of them is replaying a long
 * handler: it then lists the keys of the steps saved after the last one it found, and reads those
 * in pages by key.
 *
 * It answers from memory only with a result it read, which never changes once stored. Any other
 * key is read from the database when asked for: dispatch, signals and settlement store steps while
 * the attempt runs, so neither a list nor a page can say that a step does not exist.
 *
 * Reading ahead is an optimization: when it fails, steps are read one by one.
 */
export class StepReader {
	#listed: ListedStep[] = [];
	#byKey = new Map<string, ListedStep>();
	/** Read or being read, and not asked for */
	readonly #ahead = new Set<ListedStep>();
	/** Steps found since the last list, and how many it takes to list again */
	#found = 0;
	#listAt = MIN_FOUND;
	#lastFound: string | null = null;
	#listing = false;
	/** The history was listed to its end, or reading ahead failed */
	#done = false;
	/** Steps used from the last page */
	#used = MIN_FOUND;
	/** Size of a compressed result's json text relative to its stored size, from the last page */
	#ratio = 4;

	constructor(
		private readonly db: Pick<DatabaseClient, "loadStep" | "loadSteps" | "listSteps">,
		private readonly execution: { id: string; queue: string },
		private readonly signal: AbortSignal,
	) {}

	/** The stored result of a step, or undefined when none was stored when this was called */
	async load(key: string): Promise<Payload | null | undefined> {
		const step = this.#byKey.get(key);
		if (!step) {
			const list = this.#lastFound !== null && this.#found >= this.#listAt;
			if (!list || this.#listing || this.#done) return this.loadOne(key);
			const [result] = await Promise.all([this.loadOne(key), this.list(this.#lastFound)]);
			// The list may have arrived after the step
			if (result !== undefined) this.markRead(key);
			return result;
		}
		// Each caller owns the result it gets, so a page's result is handed out once
		if (step.asked) return this.loadOne(key);
		step.asked = true;
		this.#ahead.delete(step);
		if (step.page) this.#used += 1;
		else this.readPage(step);
		const { page } = step;
		await page?.read;
		if (step.page === page) step.page = undefined;
		const result = page?.results.get(key);
		if (result === undefined) return this.loadOne(key);
		page?.results.delete(key);
		this.found(key);
		return result;
	}

	private found(key: string): void {
		this.#found += 1;
		this.#lastFound = key;
	}

	private markRead(key: string): void {
		const step = this.#byKey.get(key);
		if (!step || step.asked) return;
		step.asked = true;
		this.drop(step);
	}

	private async loadOne(key: string): Promise<Payload | null | undefined> {
		const result = await this.db.loadStep(
			{ executionId: this.execution.id, queue: this.execution.queue, key },
			{ signal: this.signal },
		);
		if (result !== undefined) {
			this.found(key);
			this.markRead(key);
		}
		return result;
	}

	/** List the steps saved after `after` */
	private async list(after: string | null): Promise<void> {
		if (after === null) return;
		this.#listing = true;
		const limit = clamp(this.#found * GROWTH, MIN_LISTED, MAX_LISTED);
		try {
			const steps = await this.db.listSteps(
				{
					executionId: this.execution.id,
					queue: this.execution.queue,
					after,
					limit,
					maxScanned: this.#found * SCANNED_PER_FOUND,
				},
				{ signal: this.signal },
			);
			if (!steps) {
				// Too long a history for the few steps found so far
				this.#listAt = this.#found * 2;
				return;
			}
			this.#listed = steps.map((step, position) => ({ ...step, position, asked: false }));
			this.#byKey = new Map(this.#listed.map((step) => [step.key, step]));
			this.#ahead.clear();
			this.#done = steps.length < limit;
			this.#found = 0;
			this.#listAt = MIN_FOUND;
		} catch {
			this.#done = true;
		} finally {
			this.#listing = false;
		}
	}

	private textBytes({ bytes, compressed }: ListedStep): number {
		return compressed ? bytes * this.#ratio : bytes;
	}

	/** Read `first` together with the steps listed after it, up to one that was read or asked for */
	private readPage(first: ListedStep): void {
		// The replay has passed these: a handler that skips steps must not fill the page with them
		for (const step of this.#ahead) if (step.position < first.position) this.drop(step);
		let room = MAX_AHEAD_BYTES;
		for (const step of this.#ahead) room -= this.textBytes(step);
		const size = clamp(this.#used * GROWTH, MIN_PAGE, MAX_PAGE);
		const maxBytes = Math.max(room, 0);
		const steps: ListedStep[] = [];
		for (let i = first.position + 1; i < this.#listed.length && steps.length + 1 < size; i++) {
			const step = this.#listed[i];
			if (!step || step.asked || step.page) break;
			const bytes = this.textBytes(step);
			if (bytes > MAX_RESULT_BYTES) continue;
			room -= bytes;
			if (room < 0) break;
			steps.push(step);
		}
		this.#used = 0;
		if (steps.length === 0) return;
		const page: Page = { results: new Map(), read: Promise.resolve() };
		for (const step of [first, ...steps]) step.page = page;
		for (const step of steps) this.#ahead.add(step);
		page.read = this.fillPage(page, first, steps, maxBytes);
	}

	private drop(step: ListedStep): void {
		step.page?.results.delete(step.key);
		step.page = undefined;
		this.#ahead.delete(step);
	}

	/** Never rejects: a step missing in `results` is read by itself */
	private async fillPage(
		page: Page,
		first: ListedStep,
		steps: ListedStep[],
		maxBytes: number,
	): Promise<void> {
		try {
			const loaded = await this.db.loadSteps(
				{
					executionId: this.execution.id,
					queue: this.execution.queue,
					keys: [first.key, ...steps.map(({ key }) => key)],
					maxBytes,
					maxResultBytes: MAX_RESULT_BYTES,
				},
				{ signal: this.signal },
			);
			const rows = new Map(loaded.map((row) => [row.key, row]));
			const [own] = loaded;
			if (own?.key === first.key) page.results.set(own.key, own.result);
			for (const step of steps) {
				const row = rows.get(step.key);
				if (row && step.compressed) {
					if (step.bytes > 0) this.#ratio = Math.max(row.bytes / step.bytes, 1);
					step.bytes = row.bytes;
					step.compressed = false;
				}
				// Dropped while the page was read
				if (step.page !== page) continue;
				if (row?.included) page.results.set(step.key, row.result);
				else this.drop(step);
			}
		} catch {
			this.#done = true;
			this.#listed = [];
			this.#byKey.clear();
			this.#ahead.clear();
		}
	}
}
