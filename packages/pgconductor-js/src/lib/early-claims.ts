// Early claims that may follow each other at once, e.g. along a chain of short tasks
const BURST = 10;
// Due times kept; work due after them is found by polling
const MAX_DUE = 1000;

/**
 * When a worker claims before its next poll: at the times its process made work ready, as far as
 * the budget allows. The budget regains one early claim every `intervalMs`, up to 10; without an
 * interval there are no early claims.
 */
export class EarlyClaims {
	// Ascending; at most one is in the past
	private due: number[] = [];
	// When the budget is full again
	private fullAt = 0;

	constructor(private readonly intervalMs: number | undefined) {}

	get enabled(): boolean {
		return this.intervalMs !== undefined;
	}

	/** Work is ready in `inMs`. Returns whether the next early claim may move. */
	add(inMs: number): boolean {
		if (this.intervalMs === undefined) return false;
		const now = Date.now();
		const next = this.due[0];
		if (inMs <= 0 && next !== undefined && next <= now) return false;
		const at = now + Math.max(inMs, 0);
		let index = this.due.length;
		while (index > 0 && (this.due[index - 1] || 0) > at) index--;
		if (index >= MAX_DUE) return false;
		this.due.splice(index, 0, at);
		if (this.due.length > MAX_DUE) this.due.pop();
		return this.due[0] !== next;
	}

	/** A claim is about to be sent, which finds everything ready by now */
	claiming(): void {
		const now = Date.now();
		this.due = this.due.filter((at) => at > now);
	}

	/** Milliseconds until the next early claim may be sent */
	get nextInMs(): number {
		const due = this.due[0];
		if (this.intervalMs === undefined || due === undefined) return Number.POSITIVE_INFINITY;
		return Math.max(due, this.spentUntil() - (BURST - 1) * this.intervalMs) - Date.now();
	}

	/** An early claim is sent */
	spend(): void {
		this.fullAt = this.spentUntil() + (this.intervalMs || 0);
	}

	// Never further away than an empty budget is, even after the system clock jumped back
	private spentUntil(): number {
		const now = Date.now();
		return Math.min(Math.max(this.fullAt, now), now + BURST * (this.intervalMs || 0));
	}
}
