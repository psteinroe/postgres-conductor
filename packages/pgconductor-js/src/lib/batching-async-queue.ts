type BatchConfig = { size: number; timeoutMs: number };

export type BatchGroup<T> = {
	taskKey: string;
	items: T[];
};

import type { PollableAsyncIterable } from "./async-queue.js";
import { Deferred } from "./deferred.js";

/**
 * AsyncQueue that automatically batches items based on configuration.
 *
 * Emits BatchGroup<T> objects containing taskKey metadata and items array.
 * - Items with batch config are accumulated and emitted as groups when size/timeout reached
 * - Items without batch config are emitted immediately as single-item groups
 * - Always emits BatchGroup<T> to downstream consumers
 */
export class BatchingAsyncQueue<T extends { task_key: string }> implements PollableAsyncIterable<
	BatchGroup<T>
> {
	private queue: BatchGroup<T>[] = [];
	private resolvers: ((value: IteratorResult<BatchGroup<T>>) => void)[] = [];
	// Pushes waiting for room in the queue
	private pushResolvers: (() => void)[] = [];
	private itemAvailableListeners = new Set<() => void>();
	// Shared by every waiter until the next release
	private releaseWaiter: Deferred<void> | null = null;
	private unreleased = 0;
	private closed = false;

	// Track batches per task
	private batches = new Map<
		string,
		{
			items: T[];
			timer: ReturnType<typeof setTimeout> | null;
		}
	>();

	constructor(
		private readonly capacity: number,
		private readonly batchConfigs: ReadonlyMap<string, BatchConfig>,
	) {}

	async push(item: T): Promise<void> {
		if (this.closed) return;

		// Wait while full (backpressure at push level, not emit level)
		while (this.queue.length >= this.capacity && !this.closed) {
			await new Promise<void>((resolve) => this.pushResolvers.push(resolve));
		}
		if (this.closed) return;

		const batchConfig = this.batchConfigs.get(item.task_key);

		if (batchConfig) {
			// Batched task: accumulate
			this.addToBatch(item, batchConfig);
		} else {
			// Non-batched: emit immediately as single-item group
			this.emitGroup({
				taskKey: item.task_key,
				items: [item],
			});
		}
	}

	private addToBatch(item: T, config: BatchConfig): void {
		let batch = this.batches.get(item.task_key);

		if (!batch) {
			batch = {
				items: [],
				timer: null,
			};
			this.batches.set(item.task_key, batch);
		}

		batch.items.push(item);

		// Start timeout on first item
		if (batch.items.length === 1) {
			batch.timer = setTimeout(() => {
				this.flushBatch(item.task_key);
			}, config.timeoutMs);
		}

		// Flush when size reached
		if (batch.items.length >= config.size) {
			this.flushBatch(item.task_key);
		}
	}

	private flushBatch(taskKey: string): void {
		const batch = this.batches.get(taskKey);
		if (!batch || batch.items.length === 0) return;

		if (batch.timer) {
			clearTimeout(batch.timer);
			batch.timer = null;
		}

		// Emit batch as group
		const { items } = batch;
		batch.items = [];
		this.emitGroup({
			taskKey,
			items,
		});
	}

	/**
	 * Number of items waiting for their batch to fill or time out.
	 */
	get accumulating(): number {
		let count = 0;
		for (const { items } of this.batches.values()) count += items.length;
		return count;
	}

	/**
	 * Emit every batch as it is, without waiting for its size or timeout.
	 */
	flushBatches(): void {
		for (const taskKey of this.batches.keys()) this.flushBatch(taskKey);
	}

	private emitGroup(group: BatchGroup<T>): void {
		if (this.closed) return;

		this.unreleased++;

		// If a consumer is waiting, deliver immediately (same as AsyncQueue)
		const resolver = this.resolvers.shift();
		if (resolver) {
			resolver({ value: group, done: false });
		} else {
			// No consumer waiting, add to queue (may temporarily exceed capacity)
			// Backpressure is managed at push() level, not here
			this.queue.push(group);
		}
		this.notifyItemAvailable();
	}

	tryNext(): BatchGroup<T> | undefined {
		const value = this.queue.shift();
		if (value) this.notifyPusher();
		return value;
	}

	async next(): Promise<IteratorResult<BatchGroup<T>>> {
		// Same logic as AsyncQueue
		const value = this.queue.shift();
		if (value) {
			this.notifyPusher();
			return { value, done: false };
		}
		if (this.closed) return { value: undefined as any, done: true };
		return new Promise((resolve) => this.resolvers.push(resolve));
	}

	onNextItemAvailable(listener: () => void): () => void {
		if (this.queue.length > 0) {
			listener();
			return () => {};
		}
		this.itemAvailableListeners.add(listener);
		return () => this.itemAvailableListeners.delete(listener);
	}

	/**
	 * Number of emitted groups that the consumer has not released yet.
	 */
	get pending(): number {
		return this.unreleased;
	}

	/**
	 * Mark an emitted group as processed.
	 */
	release(): void {
		this.unreleased--;
		this.releaseWaiter?.resolve();
		this.releaseWaiter = null;
	}

	/**
	 * Wait until the consumer releases a group or the queue is closed.
	 */
	waitForRelease(): Promise<void> {
		if (this.closed) return Promise.resolve();
		this.releaseWaiter ||= new Deferred<void>();
		return this.releaseWaiter.promise;
	}

	private notifyPusher(): void {
		if (this.queue.length < this.capacity) this.pushResolvers.shift()?.();
	}

	private notifyItemAvailable() {
		const listeners = [...this.itemAvailableListeners];
		this.itemAvailableListeners.clear();
		for (const listener of listeners) listener();
	}

	close(): void {
		if (this.closed) return;

		// Before closing, since emitGroup drops groups once closed
		this.flushBatches();

		// Now mark as closed
		this.closed = true;

		// Signal remaining waiting consumers as done
		for (const r of this.resolvers) r({ value: undefined as any, done: true });
		this.resolvers = [];
		this.releaseWaiter?.resolve();
		this.releaseWaiter = null;
		for (const pusher of this.pushResolvers.splice(0)) pusher();
	}

	[Symbol.asyncIterator]() {
		return this;
	}
}
