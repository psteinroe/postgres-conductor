import { AsyncLocalStorage } from "node:async_hooks";
import type { JsonValue, StoredSignal } from "./database-client.js";
import { AsyncQueue } from "./lib/async-queue.js";
import { coerceError } from "./lib/coerce-error.js";
import { isPermanentError, PermanentError } from "./permanent-error.js";
import { Deferred } from "./lib/deferred.js";

// Set while a handler runs, to what ends its delivery when it hangs up
const handlerScope = new AsyncLocalStorage<() => void>();

/**
 * Called by a hangup (`ctx.sleep()`, `ctx.complete()`, ...). A hangup never returns, so a handler
 * that hangs up never does either: its inbox stops waiting for it, and its signal stays undelivered.
 */
export function hangUpSignalHandler(): void {
	handlerScope.getStore()?.();
}

export type SignalInfo = {
	id: string;
	name: string;
	/**
	 * Names of the execution's listens (`ctx.listen()`) that the event this signal carries matched,
	 * in the order they were created; empty for a signal that did not come from a listen.
	 */
	listens: string[];
};

/** The signal that won a `{ signal: name }` branch of `ctx.waitForAny()`, with its payload. */
export type ReceivedSignal<T = JsonValue> = {
	id: string;
	name: string;
	payload: T;
};

export type SignalHandler<T = JsonValue> = (payload: T, info: SignalInfo) => unknown;

export type SignalInboxOptions = {
	/** Mark a signal delivered */
	ack: (id: string) => Promise<void>;
	/** A handler threw, or a signal could not be acknowledged, while the inbox was open */
	onError: (error: Error) => void;
	/** Runs a handler, e.g. in the trace the signal carries */
	run?: <T>(signal: StoredSignal, handle: () => Promise<T>) => Promise<T>;
};

/**
 * Delivers the signals of one execution attempt to its `ctx.onSignal` handlers, one at a time in
 * the order they were stored, and acknowledges each once its handler returned. A signal without a
 * handler when it is reached stays undelivered: if a handler for it registers later, settlement
 * re-queues the execution and the next attempt receives it.
 */
export class SignalInbox {
	private readonly handlers = new Map<string, SignalHandler>();
	private readonly queue = new AsyncQueue<StoredSignal>(Infinity);
	/** Ids received: a delayed signal is read on every poll until it is delivered */
	private readonly ids = new Set<string>();
	/** Ids a `ctx.waitForAny()` consumed: no handler receives them */
	private readonly taken = new Set<string>();
	private lastSeq = 0;
	private delivering: SignalInfo | null = null;
	private holds = 0;
	private resume: (() => void) | null = null;
	private consuming: Promise<void> | null = null;
	private closed = false;
	private stopped = false;
	private failure: Error | null = null;
	/** Signals received, and ones whose handler returned or that had no handler */
	private received = 0;
	private handled = 0;
	/** Handlers started */
	private _started = 0;
	private quietWaiters: (() => void)[] = [];

	constructor(private readonly opts: SignalInboxOptions) {}

	/** Signal names this attempt listened for */
	get names(): string[] {
		return [...this.handlers.keys()];
	}

	/** Handlers started so far */
	get started(): number {
		return this._started;
	}

	/**
	 * Highest sequence number received, or null while nothing is read for this inbox. Signals of an
	 * execution are stored one at a time, so every immediate one below it was read.
	 */
	get afterSeq(): number | null {
		return this.closed || this.handlers.size === 0 ? null : this.lastSeq;
	}

	listen(name: string, handler: SignalHandler): void {
		if (this.closed) {
			throw new Error(`Cannot listen for signal "${name}" after signal delivery stopped`);
		}
		if (this.handlers.has(name)) {
			throw new Error(`A handler for signal "${name}" is already registered`);
		}
		this.handlers.set(name, handler);
		this.consuming ||= this.consume();
	}

	/** Add an undelivered signal, in the order it is due; one received before is skipped */
	push(signal: StoredSignal): void {
		if (this.ids.has(signal.id) || this.closed) return;
		this.ids.add(signal.id);
		this.lastSeq = Math.max(this.lastSeq, signal.seq);
		this.received++;
		void this.queue.push(signal);
	}

	/**
	 * Take a signal away from the handlers, as a consuming `ctx.waitForAny()` branch that it won
	 * does, and mark it delivered. One received already is skipped, a later read of it ignored.
	 * A handler already running for it still runs to its end.
	 */
	take(id: string): Promise<void> {
		this.ids.add(id);
		this.taken.add(id);
		return this.opts.ack(id);
	}

	/**
	 * Stop delivering if no handler started since `started` was `since`, and every signal received
	 * was handled; signals received later stay undelivered. Returns whether it stopped.
	 */
	stopIfQuiet(since: number): boolean {
		if (this.consuming && (this._started !== since || !this.quiet)) return false;
		this.closed = true;
		this.stopped = true;
		this.queue.close();
		this.resume?.();
		this.notifyQuiet();
		return true;
	}

	/**
	 * Resolves once no handler runs and every signal received was handled, or delivery stopped.
	 * Without a handler nothing is delivered, so it resolves at once.
	 */
	whenQuiet(): Promise<void> {
		if (this.quiet || this.closed || !this.consuming) return Promise.resolve();
		return new Promise((resolve) => this.quietWaiters.push(resolve));
	}

	private get quiet(): boolean {
		return this.handled === this.received;
	}

	private notifyQuiet(): void {
		for (const resolve of this.quietWaiters.splice(0)) resolve();
	}

	/**
	 * Run `fn` without starting a handler, passing the signal whose handler is running and not yet
	 * acknowledged. Every other signal read so far stays undelivered until `fn` settles.
	 */
	async hold<T>(fn: (delivering: SignalInfo | null) => Promise<T>): Promise<T> {
		this.holds++;
		try {
			return await fn(this.delivering);
		} finally {
			this.holds--;
			if (this.holds === 0) this.resume?.();
		}
	}

	/**
	 * Stop accepting handlers and signals. With `drain`, deliver the signals already received
	 * first; otherwise stop after the running handler. Returns the error that failed delivery.
	 */
	async close({ drain }: { drain: boolean }): Promise<Error | null> {
		this.closed = true;
		this.stopped = !drain;
		this.queue.close();
		this.resume?.();
		this.notifyQuiet();
		await this.consuming;
		return this.failure;
	}

	private async consume(): Promise<void> {
		for await (const signal of this.queue) {
			while (this.holds > 0 && !this.closed) {
				await new Promise<void>((resolve) => (this.resume = resolve));
			}
			if (this.stopped) return;
			const handler = this.handlers.get(signal.name);
			if (!handler || this.taken.has(signal.id)) {
				this.markHandled();
				continue;
			}

			this._started++;
			const info = { id: signal.id, name: signal.name, listens: signal.listens || [] };
			this.delivering = info;
			const hungUp = new Deferred<"hung-up">();
			try {
				const handle = async () => {
					await handler(signal.payload, info);
				};
				const outcome = await Promise.race([
					handlerScope.run(
						() => hungUp.resolve("hung-up"),
						() => (this.opts.run ? this.opts.run(signal, handle) : handle()),
					),
					hungUp.promise,
				]);
				// The attempt ended with the handler
				if (outcome === "hung-up") return;
			} catch (err) {
				const message = `Signal handler for "${signal.name}" failed: ${coerceError(err).message}`;
				this.fail(
					isPermanentError(err) ? new PermanentError(message, { cause: err }) : new Error(message),
				);
				return;
			}

			try {
				await this.opts.ack(signal.id);
			} catch (err) {
				this.fail(coerceError(err));
				return;
			}
			this.delivering = null;
			this.markHandled();
		}
	}

	private markHandled(): void {
		this.handled++;
		if (this.quiet) this.notifyQuiet();
	}

	private fail(error: Error): void {
		this.failure = error;
		// once closed, the error is returned by close() instead
		if (!this.closed) this.opts.onError(error);
		this.closed = true;
		this.notifyQuiet();
	}
}
