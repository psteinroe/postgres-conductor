import { noop } from "./noop.js";
import { waitFor } from "./wait-for.js";

type LimitedTask = {
	name: string;
	concurrency?: number | null;
	groupConcurrency?: number | null;
};
type Claimed = { id: string; task_key: string; group?: string | null };

/**
 * Ends the poll wait of a worker when one of its own settlements frees a slot of a concurrency
 * limit. A worker cannot see whether a limit holds work back, so it finds out: once a claim after
 * such a settlement started another execution under the same limit, the limit has a backlog and its
 * settlements keep ending the wait, until a claim finds nothing for it. All other limits share one
 * try, which is spent for `pollIntervalMs` when its claim finds nothing.
 */
export class LimitWakes {
	private readonly tasks: Map<string, LimitedTask>;
	// The limits each held execution counts against, and how many held executions each limit has
	private readonly slots = new Map<string, string[]>();
	private readonly counts = new Map<string, number>();
	// Limits with a slot freed since the last claim was sent, and those freed before it
	private readonly freed = new Set<string>();
	private readonly freedBefore = new Set<string>();
	private readonly backlogged = new Set<string>();
	private nextTryAt = 0;
	// Set when a settlement ended the wait before the current claim
	private early = false;
	private wake = noop;

	private constructor(
		tasks: LimitedTask[],
		private readonly pollIntervalMs: number,
	) {
		this.tasks = new Map(tasks.map((task) => [task.name, task]));
	}

	/** Null when no task has a limit, so such a worker tracks nothing */
	static create(tasks: LimitedTask[], pollIntervalMs: number): LimitWakes | null {
		const limited = tasks.filter((task) => task.concurrency || task.groupConcurrency);
		return limited.length > 0 ? new LimitWakes(limited, pollIntervalMs) : null;
	}

	/** Whether the held executions alone fill the limit of every one of these tasks */
	allFull(taskKeys: string[]): boolean {
		return (
			taskKeys.length > 0 &&
			taskKeys.every((key) => {
				const limit = this.tasks.get(key)?.concurrency;
				return !!limit && (this.counts.get(key) || 0) >= limit;
			})
		);
	}

	/** Call before a claim is sent */
	claiming(): void {
		for (const slot of this.freed) this.freedBefore.add(slot);
		this.freed.clear();
	}

	/** Call with what the claim returned, before any of it can settle */
	claimed(executions: Claimed[]): void {
		const found = new Set<string>();
		for (const execution of executions) {
			// Claimed again before the reply to its settlement arrived
			this.remove(execution.id);
			const slots = this.slotsOf(execution);
			if (slots.length === 0) continue;
			this.slots.set(execution.id, slots);
			for (const slot of slots) {
				found.add(slot);
				this.counts.set(slot, (this.counts.get(slot) || 0) + 1);
			}
		}
		let refilled = false;
		for (const slot of this.freedBefore) {
			const backlogged = this.backlogged.delete(slot);
			if (!found.has(slot)) continue;
			refilled = true;
			if (this.early || backlogged) this.backlogged.add(slot);
		}
		// The claim already saw a slot freed while it ran
		for (const slot of found) this.freed.delete(slot);
		if (this.early && !refilled) this.nextTryAt = Date.now() + this.pollIntervalMs;
		this.freedBefore.clear();
		this.early = false;
	}

	/** Call when a held execution settled, in whatever way: its slot is free */
	settled(executionId: string): void {
		const slots = this.remove(executionId);
		for (const slot of slots) this.freed.add(slot);
		if (this.worthClaiming(slots)) this.wake();
	}

	/** Waits like `waitFor()`, or until a settlement frees a slot worth claiming for */
	async wait(ms: number, signal: AbortSignal): Promise<void> {
		const woken = new AbortController();
		this.wake = () => {
			this.early = true;
			woken.abort();
		};
		if (this.worthClaiming([...this.freed])) this.wake();
		await waitFor(ms, { signal: AbortSignal.any([signal, woken.signal]) });
		this.wake = noop;
	}

	private worthClaiming(freed: string[]): boolean {
		if (freed.length === 0) return false;
		return Date.now() >= this.nextTryAt || freed.some((slot) => this.backlogged.has(slot));
	}

	private remove(executionId: string): string[] {
		const slots = this.slots.get(executionId) || [];
		this.slots.delete(executionId);
		for (const slot of slots) {
			const count = (this.counts.get(slot) || 0) - 1;
			if (count > 0) this.counts.set(slot, count);
			else this.counts.delete(slot);
		}
		return slots;
	}

	// An execution counts against the limit of its task, and against its group's in the task
	private slotsOf({ task_key, group }: Claimed): string[] {
		const task = this.tasks.get(task_key);
		const slots: string[] = [];
		if (task?.concurrency) slots.push(task_key);
		if (task?.groupConcurrency && group) slots.push(JSON.stringify([task_key, group]));
		return slots;
	}
}
