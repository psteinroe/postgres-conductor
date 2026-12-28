import type { ClaimResult, DatabaseClient } from "../database-client.js";
import { noop } from "./noop.js";

// Least time between two refreshes
const REFRESH_INTERVAL_MS = 1000;

/**
 * Refreshes the statistics of a worker's partition when a claim finds them far out of date.
 *
 * A burst into a small queue leaves every connection with plans made for a tiny table, which scan
 * all of it, until autovacuum analyzes it about a minute later. The worker does so at once, next to
 * its claims.
 */
export class StatisticsRefresher {
	private running: Promise<void> | null = null;
	private refreshedAt = 0;
	private mayRepeat = false;

	constructor(
		private readonly db: Pick<DatabaseClient, "analyzePartition">,
		private readonly signal: AbortSignal,
	) {}

	/** Starts a refresh if the claim asks for one; never waits for it */
	afterClaim({ stale_statistics, executions }: ClaimResult, batchSize: number): void {
		if (!stale_statistics || this.running) return;
		if (Date.now() - this.refreshedAt < REFRESH_INTERVAL_MS) return;

		// A burst analyzed before it committed counts no rows ("sparse"), so a full claim afterwards
		// repeats the refresh once. A partition that is sparse for another reason stays so.
		const { partition, reason } = stale_statistics;
		const claimWasFull = batchSize > 0 && executions.length >= batchSize;
		if (reason === "sparse" && !(this.mayRepeat && claimWasFull)) return;
		this.mayRepeat = reason === "grown";

		this.running = this.db
			.analyzePartition(partition, { deadline: this.signal })
			.catch(noop) // logged by the client; claims work without it
			.finally(() => {
				this.running = null;
				this.refreshedAt = Date.now();
			});
	}

	/** Resolves when no refresh is running; the signal ends one early */
	async finished(): Promise<void> {
		await this.running;
	}
}
