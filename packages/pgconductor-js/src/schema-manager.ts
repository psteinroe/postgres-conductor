import { MigrationStore } from "./migration-store.js";
import { waitFor } from "./lib/wait-for.js";
import { DefaultLogger, type Logger } from "./lib/logger.js";
import type { DatabaseClient } from "./database-client.js";

const POLL_INTERVAL_MS = 2000;
const POLL_JITTER_MS = 500;
/** First wait for another process's migration; it doubles up to `POLL_INTERVAL_MS`. */
const MIN_POLL_INTERVAL_MS = 100;

/**
 * Handles all schema-related operations:
 * - Schema installation
 * - Migration execution with locking
 * - Live migration support
 * - Version tracking
 */
export class SchemaManager {
	private readonly migrationStore: MigrationStore;
	private readonly logger: Logger;

	constructor(
		private readonly db: DatabaseClient,
		options: { schemaName?: string; logger?: Logger } = {},
	) {
		this.migrationStore = new MigrationStore(options.schemaName || "pgconductor");
		this.logger = options.logger || new DefaultLogger();
	}

	/**
	 * Apply the migrations the database lacks, one transaction each under the migration lock.
	 * A breaking migration first signals older orchestrators to shut down and waits for them to
	 * exit. Reports `shouldShutdown` when the database is newer than this version.
	 */
	async ensureLatest(signal: AbortSignal): Promise<{
		migrated: boolean;
		shouldShutdown: boolean;
	}> {
		let installedVersion = await this.db.getInstalledMigrationNumber({ signal });
		const ourLatest = this.migrationStore.getLatestMigrationNumber();

		if (this.isNewer(installedVersion, ourLatest)) {
			return { migrated: false, shouldShutdown: true };
		}

		let migrated = false;
		let pollIntervalMs = MIN_POLL_INTERVAL_MS;

		while (true) {
			signal.throwIfAborted();
			const nextMigration = this.migrationStore.getMigration(installedVersion + 1);
			if (!nextMigration) {
				return { migrated, shouldShutdown: false };
			}

			const fence =
				nextMigration.breaking &&
				(await this.waitForOlderOrchestratorsToExit(nextMigration.version, signal));

			const status = await this.db.applyMigration(nextMigration, { fence, signal });

			if (status === "applied") {
				migrated = true;
				installedVersion = nextMigration.version;
				continue;
			}

			await waitFor(pollIntervalMs, { jitter: pollIntervalMs / 4, signal });
			signal.throwIfAborted();

			// Another process may have applied it meanwhile. Reading the version tells without the lock,
			// which processes waiting together would find busy again because of each other
			const version = await this.db.getInstalledMigrationNumber({ signal });
			if (this.isNewer(version, ourLatest)) {
				return { migrated, shouldShutdown: true };
			}
			pollIntervalMs =
				version > installedVersion
					? MIN_POLL_INTERVAL_MS
					: Math.min(pollIntervalMs * 2, POLL_INTERVAL_MS);
			installedVersion = version;
		}
	}

	private isNewer(installedVersion: number, ourLatest: number): boolean {
		if (installedVersion <= ourLatest) return false;
		this.logger.error(
			`Database has migrations up to version ${installedVersion}, but this binary only knows ${ourLatest}. Please deploy a newer orchestrator first.`,
		);
		return true;
	}

	private async waitForOlderOrchestratorsToExit(
		targetVersion: number,
		signal: AbortSignal,
		maxWaitMs: number = 4 * 60 * 60 * 1000,
	): Promise<boolean> {
		const start = Date.now();

		while (Date.now() - start < maxWaitMs) {
			signal.throwIfAborted();
			// Every time, so an older orchestrator that registers meanwhile, e.g. one restarted by its
			// platform, is signalled to shut down as well
			await this.db.sweepOrchestrators({ migrationNumber: targetVersion }, { signal });
			const remaining = await this.db.countActiveOrchestratorsBelow(
				{
					version: targetVersion,
				},
				{ signal },
			);

			if (remaining === 0) {
				return true;
			}

			await waitFor(POLL_INTERVAL_MS, {
				jitter: POLL_JITTER_MS,
				signal,
			});
		}

		this.logger.warn(
			`Timed out waiting for older orchestrators to exit within ${maxWaitMs}ms, continuing with migrations`,
		);
		return false;
	}
}
