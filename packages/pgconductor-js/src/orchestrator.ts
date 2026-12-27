import { createEventDispatchTask, EVENT_DISPATCH_QUEUE } from "./event-dispatch-task.js";
import { Worker, type WorkerConfig } from "./worker.js";
import { DatabaseClient } from "./database-client.js";
import { MigrationStore } from "./migration-store.js";
import { SchemaManager } from "./schema-manager.js";
import { Deferred } from "./lib/deferred.js";
import type { Conductor } from "./conductor.js";
import { type AnyTask, type ValidateTasksQueue, Task } from "./task.js";
import { PACKAGE_VERSION } from "./versions.js";
import { makeChildLogger, type Logger } from "./lib/logger.js";
import * as assert from "./lib/assert.js";
import { SIGNALS, type Signal } from "./lib/signals.js";
import { noop } from "./lib/noop.js";
import { coerceError } from "./lib/coerce-error.js";
import type { ShutdownReason } from "./query-builder.js";
import { waitFor } from "./lib/wait-for.js";

export type OrchestratorOptions<TTasks extends readonly AnyTask[] = readonly AnyTask[]> = {
	conductor: Conductor<any, any, any, any, any, any, any>;
	tasks?: ValidateTasksQueue<"default", TTasks>;
	defaultWorker?: Partial<WorkerConfig>;
	workers?: Worker[];
	/** How often the orchestrator heartbeats (default 5000) */
	heartbeatIntervalMs?: number;
	/**
	 * How long an orchestrator may go without a heartbeat before others remove it and release its
	 * executions (default 30000). At least four times `heartbeatIntervalMs`; use the same value on
	 * every orchestrator of a database
	 */
	staleAfterMs?: number;
	/**
	 * Stop gracefully on SIGINT, SIGTERM, SIGHUP, SIGUSR2 and SIGABRT, and exit at once on a second
	 * SIGINT or SIGTERM (default true). Set to false when the application handles process signals
	 * itself and calls `stop()`
	 */
	handleSignals?: boolean;
};

/**
 * Why an orchestrator stopped: `stop()` or a process signal, a migration newer than its code
 * (`breaking_migration` waits for it to stop), or another orchestrator that recovered it as stale.
 */
export type StopReason = "stop_requested" | "recovered_as_stale" | ShutdownReason;

type InternalOrchestratorOptions = {
	conductor: Conductor<any, any, any, any, any, any, any>;
	tasks?: readonly AnyTask[];
	defaultWorker?: Partial<WorkerConfig>;
	workers?: Worker[];
	heartbeatIntervalMs?: number;
	staleAfterMs?: number;
	handleSignals?: boolean;
};

const DEFAULT_HEARTBEAT_INTERVAL_MS = 5_000;
// Six missed heartbeats, so a crashed orchestrator's executions are released within about 35 seconds
const DEFAULT_STALE_AFTER_MS = 30_000;
// How long shutdown retries removing the orchestrator; stale recovery releases what it leaves behind
const CLEANUP_TIMEOUT_MS = 10_000;
// How long an unanswered heartbeat may still be answered after a new connection answered one
const LAST_CHANCE_MS = 1_000;

/**
 * Orchestrator manages the worker pool and handles:
 * - Worker lifecycle (start/stop)
 * - Heartbeat tracking
 * - Live migrations with graceful shutdown
 * - Stale orchestrator recovery
 */
export class Orchestrator {
	private readonly db: DatabaseClient;
	private readonly workers: Worker[] = [];
	private readonly orchestratorId: string;
	private readonly migrationStore: MigrationStore;
	private readonly schemaManager: SchemaManager;
	private readonly logger: Logger;
	private readonly heartbeatIntervalMs: number;
	private readonly staleAfterMs: number;
	private readonly handleSignals: boolean;

	private heartbeats: Promise<void> | null = null;
	private _heartbeatDb: DatabaseClient | null = null;
	private heartbeatController: AbortController | null = null;
	private _stopDeferred: Deferred<void> | null = null;
	private _startDeferred: Deferred<void> | null = null;
	private _abortController: AbortController | null = null;
	private stopReason: StopReason | undefined;

	private releaseSignalHandlers: (() => void) | null = null;

	private constructor(options: InternalOrchestratorOptions) {
		this.orchestratorId = crypto.randomUUID();
		this.db = options.conductor.db;
		this.logger = makeChildLogger(options.conductor.logger, {
			component: "orchestrator",
			orchestratorId: this.orchestratorId,
		});
		this.migrationStore = new MigrationStore();
		this.schemaManager = new SchemaManager(this.db, { logger: this.logger });
		this.heartbeatIntervalMs = options.heartbeatIntervalMs || DEFAULT_HEARTBEAT_INTERVAL_MS;
		this.staleAfterMs = options.staleAfterMs || DEFAULT_STALE_AFTER_MS;
		this.handleSignals = options.handleSignals !== false;
		// A heartbeat cycle may take a third of the stale age (see runHeartbeats), which leaves the round
		// trips of a cycle a third of the interval at the least
		if (!(this.heartbeatIntervalMs > 0) || !(this.staleAfterMs >= this.heartbeatIntervalMs * 4)) {
			throw new Error(
				`staleAfterMs (${this.staleAfterMs}) must be at least 4 times heartbeatIntervalMs (${this.heartbeatIntervalMs}), or live orchestrators look stale`,
			);
		}

		if (options.tasks?.length) {
			this.workers.push(
				options.conductor.buildWorker("default", options.tasks, options.defaultWorker, this.logger),
			);
		}

		for (const w of options.workers || []) {
			this.workers.push(w);
		}

		const queues = new Set<string>();
		for (const worker of this.workers) {
			if (worker.queueName === EVENT_DISPATCH_QUEUE) {
				throw new Error(`Queue "${EVENT_DISPATCH_QUEUE}" is reserved for internal use`);
			}
			if (queues.has(worker.queueName)) {
				throw new Error(
					`Orchestrator cannot configure multiple workers for queue "${worker.queueName}"; configure one worker with all tasks for that queue`,
				);
			}
			queues.add(worker.queueName);
		}

		if (options.conductor.events.length) {
			const { pollIntervalMs, idlePollIntervalMs, flushIntervalMs } = options.defaultWorker || {};
			this.workers.push(
				options.conductor.buildWorker(
					EVENT_DISPATCH_QUEUE,
					[createEventDispatchTask(this.db, options.conductor.options.eventRetention)],
					{
						concurrency: 1,
						fetchBatchSize: 10,
						flushBatchSize: 10,
						// Unset ones are left out, so the worker applies its own defaults
						...(pollIntervalMs !== undefined && { pollIntervalMs }),
						...(idlePollIntervalMs !== undefined && { idlePollIntervalMs }),
						...(flushIntervalMs !== undefined && { flushIntervalMs }),
					},
					this.logger,
				),
			);
		}
	}

	static create<const TTasks extends readonly Task<any, "default", any, any, any, any>[]>(
		options: OrchestratorOptions<TTasks>,
	): Orchestrator {
		return new Orchestrator(options);
	}

	/**
	 * Promise that resolves when orchestrator has started.
	 * (Migrations complete, workers registered and started)
	 */
	get started(): Promise<void> {
		return this._startDeferred?.promise || Promise.resolve();
	}

	/**
	 * Promise that resolves when orchestrator has stopped.
	 * (All workers stopped, cleanup complete)
	 */
	get stopped(): Promise<void> {
		return this._stopDeferred?.promise || Promise.resolve();
	}

	/**
	 * Start the orchestrator.
	 * Returns when startup is complete (all workers started).
	 * Orchestrator continues running in background until stop() is called.
	 */
	async start(): Promise<void> {
		return this._internalStart({ runOnce: false });
	}

	/**
	 * Start the orchestrator and wait until it stops.
	 * Equivalent to: await start(); return stopped;
	 * Returns when orchestrator has fully stopped.
	 */
	async run(): Promise<void> {
		await this._internalStart({ runOnce: false });
		return this.stopped;
	}

	/**
	 * Process all queued tasks once and stop automatically.
	 * Returns when all work is complete.
	 * Useful for testing and batch processing.
	 */
	async drain(): Promise<void> {
		await this._internalStart({ runOnce: true });
		return this.stopped;
	}

	private async _internalStart({ runOnce = false }: { runOnce?: boolean } = {}): Promise<void> {
		if (this._stopDeferred) {
			throw new Error("Orchestrator is already running");
		}

		this._stopDeferred = new Deferred<void>();
		// Startup can fail before callers have a reason to observe `stopped`.
		// Keep the rejection available to explicit awaiters while marking it handled.
		this._stopDeferred.promise.catch(noop);
		this._startDeferred = new Deferred<void>();
		this._abortController = new AbortController();
		this.stopReason = undefined;
		if (this.handleSignals) this.registerSignalHandlers();
		// Heartbeats run on a connection of their own, so handlers holding every pool connection cannot
		// make the orchestrator look stale
		this._heartbeatDb = this.db.withOwnConnection();

		(async () => {
			let error: Error | undefined;

			try {
				// Ensure schema is at latest version
				// ensureLatest() will check if migrations needed and:
				// - Try to acquire lock (non-blocking)
				// - If can't get lock, wait and recheck or shutdown
				// - Signal others to shut down (if schema exists)
				// - Wait for them to exit
				// - Apply migrations
				const { shouldShutdown } = await this.schemaManager.ensureLatest(this.signal);

				if (shouldShutdown) {
					throw new Error("The database schema is newer than this version of Postgres Conductor");
				}

				// Registration is the first heartbeat: the first cycle starts when it is sent
				const registrationSentAt = Date.now();
				const { shutdown_reason } = await this.heartbeatDb.registerOrchestrator(
					{
						orchestratorId: this.orchestratorId,
						version: PACKAGE_VERSION,
						migrationNumber: this.migrationStore.getLatestMigrationNumber(),
					},
					{ signal: this.signal },
				);

				if (shutdown_reason) {
					throw new Error(`Received shutdown signal during startup: ${shutdown_reason}`);
				}

				this.heartbeatController = new AbortController();
				this.heartbeats = this.runHeartbeats(this.heartbeatController.signal, registrationSentAt);

				const shutdown = this.waitForShutdownSignal();
				const workerLifecycles: Promise<void>[] = [];
				for (const worker of this.workers) {
					const lifecycle = runOnce
						? worker.drain(this.orchestratorId)
						: worker.run(this.orchestratorId);
					// Mark each lifecycle as observed before awaiting registration.
					lifecycle.catch(noop);
					workerLifecycles.push(lifecycle);
					// Registration retries until the worker stops, which happens in the catch below
					await Promise.race([worker.started, shutdown]);
					if (this.signal.aborted) throw new Error("Orchestrator was stopped during startup");
				}
				const allWorkers = Promise.all(workerLifecycles);

				// NOW signal that orchestrator has started
				this.startDeferred.resolve();

				// Wait for shutdown signal or all workers to complete. Running without workers keeps the
				// orchestrator registered (and heartbeating) until it is stopped; draining has nothing to do
				await (runOnce || this.workers.length ? Promise.race([allWorkers, shutdown]) : shutdown);

				// Stop gracefully, and fail if a worker could not settle its results
				await this.stopWorkers();
				await allWorkers;
			} catch (err) {
				error = coerceError(err);
				this.logger.error(err);
				await this.stopWorkers();

				// Only reject startDeferred if startup hasn't completed yet
				if (!this.startDeferred.isSettled) {
					this.startDeferred.reject(error);
				}
			} finally {
				// capture before cleanup nulls it
				const stopDeferred = this._stopDeferred;

				try {
					await this.cleanup();
				} catch (cleanupErr) {
					this.logger.error("Cleanup failed:", cleanupErr);
					error = coerceError(cleanupErr);
				}

				// resolve/reject AFTER cleanup, based on ANY error
				if (error) {
					stopDeferred?.reject(error);
				} else {
					stopDeferred?.resolve();
				}
			}
		})();

		// Wait for start to complete
		return this._startDeferred.promise;
	}

	/**
	 * Stop the orchestrator gracefully:
	 * 1. Stop all workers
	 * 2. Stop heartbeat
	 * 3. Clean up resources
	 *
	 * Waits until the orchestrator is fully stopped
	 */
	async stop(): Promise<void> {
		// Capture deferred before aborting (avoid race)
		const currentDeferred = this._stopDeferred;

		if (!currentDeferred) {
			return; // Not running
		}

		this.signalShutdown("stop_requested");

		// Wait for orchestrator to complete
		try {
			await currentDeferred.promise;
		} catch {
			// Ignore errors; already logged in start()
		}
	}

	/**
	 * Run the heartbeat loop until cleanup stops it, so the orchestrator stays live while workers drain:
	 * - Updates last_heartbeat_at every heartbeat
	 * - Stops when the database asks for a shutdown, such as for a newer migration
	 * - Stops when another orchestrator recovered us as stale
	 * - Recovers stale orchestrators after every heartbeat once its heartbeats have succeeded for the
	 *   stale age. This holds from registration on, so an orchestrator that starts right after a
	 *   database outage does not remove others that are still reconnecting
	 *
	 * A cycle runs from sending a heartbeat to the reply of the next one, and covers the recovery in
	 * between. Cycles of at most a third of the stale age keep this orchestrator's statements that far
	 * apart, so an outage it does not notice is shorter than that, and another orchestrator whose
	 * cycles keep the same bound heartbeats again within the stale age. A longer cycle starts the
	 * stale age anew, like a failed heartbeat (formal/orchestrators/StaleRecovery.tla)
	 */
	private async runHeartbeats(signal: AbortSignal, registrationSentAt: number): Promise<void> {
		// Whole milliseconds, as AbortSignal.timeout() takes no others
		const maxCycleMs = Math.floor(this.staleAfterMs / 3);
		// Registration heartbeated. Null after a failed heartbeat
		let liveSince: number | null = Date.now();
		let previousSentAt = registrationSentAt;
		let lastSucceededAt = Date.now();
		while (true) {
			await waitFor(this.heartbeatIntervalMs, { signal });
			if (signal.aborted) return;

			const sentAt = Date.now();
			const cycleStartedAt = previousSentAt;
			previousSentAt = sentAt;
			try {
				// A heartbeat that takes the stale age is cancelled, so the next one can find out that the
				// orchestrator was recovered; stopping cancels it at once
				const heartbeat = await this.sendHeartbeat(
					AbortSignal.any([signal, AbortSignal.timeout(this.staleAfterMs)]),
					maxCycleMs,
				);

				// Our row is gone, so another orchestrator recovered our executions
				if (!heartbeat) {
					this.logger.warn("Orchestrator was recovered as stale, shutting down");
					this.signalShutdown("recovered_as_stale");
					return;
				}

				if (heartbeat.shutdown_reason && !this.isShuttingDown) {
					this.logger.info(`Received shutdown signal: ${heartbeat.shutdown_reason}`);
					this.signalShutdown(heartbeat.shutdown_reason);
				}
				lastSucceededAt = Date.now();
			} catch (err) {
				if (signal.aborted) return;
				liveSince = null;
				// A short outage passes by itself; after the stale age others may recover this orchestrator
				const level = Date.now() - lastSucceededAt >= this.staleAfterMs ? "error" : "warn";
				this.logger[level]("Heartbeat error:", err);
				continue;
			}

			try {
				// The database may have been unreachable for the others as well, so after a failed heartbeat
				// or a slow cycle they get the stale age to heartbeat again
				const now = Date.now();
				liveSince = now - cycleStartedAt > maxCycleMs ? now : liveSince || now;
				if (now - liveSince >= this.staleAfterMs) {
					// Like a heartbeat, the recovery must run within a third of the stale age after this
					// heartbeat was sent; it is cancelled after that
					const deadline = AbortSignal.any([
						signal,
						AbortSignal.timeout(Math.max(0, sentAt + maxCycleMs - now)),
					]);
					await this.heartbeatDb.recoverStaleOrchestrators(
						{ maxAge: `${this.staleAfterMs} milliseconds` },
						{ signal, deadline },
					);
				}
			} catch (err) {
				if (signal.aborted) return;
				liveSince = null;
				// Not retried for the stale age, so heartbeats that succeed meanwhile do not mean it recovered
				this.logger.error("Stale recovery error:", err);
			}
		}
	}

	/**
	 * Send a heartbeat. One that is not answered within `spareAfterMs` is sent again on a new connection.
	 * If only that one is answered, the database works and the old connection is dead (its peer is gone
	 * without a reset, as after a failover), and so are likely those of the pool, whose statements
	 * would wait about 15 minutes: both are replaced. A database or a process that was only paused
	 * finds the answer to the first one waiting, and statements waiting on locks do not delay
	 * heartbeats, so none of these replaces anything.
	 *
	 * Not with a pool passed in, which is not ours to replace: heartbeats would only keep an
	 * orchestrator live whose workers hang, instead of letting others recover its executions.
	 */
	private async sendHeartbeat(deadline: AbortSignal, spareAfterMs: number) {
		const args = { orchestratorId: this.orchestratorId };
		const current = this.heartbeatDb;
		const first = current.orchestratorHeartbeat(args, { deadline });
		if (!this.db.replacesConnections) return first;

		const settled = new AbortController();
		const settle = () => settled.abort();
		first.then(settle, settle);
		await waitFor(spareAfterMs, { signal: settled.signal });
		if (settled.signal.aborted) return first;

		const spare = this.db.withOwnConnection();
		const decided = new AbortController();
		const spareDeadline = AbortSignal.any([deadline, decided.signal]);
		let unused = spare;
		try {
			const { heartbeat, db } = await Promise.any([
				first.then((heartbeat) => ({ heartbeat, db: current })),
				spare
					.orchestratorHeartbeat(args, { signal: spareDeadline, deadline: spareDeadline })
					.then((heartbeat) => ({ heartbeat, db: spare })),
			]);
			if (db === spare) await waitFor(LAST_CHANCE_MS, { signal: settled.signal });
			if (db === spare && !settled.signal.aborted) {
				this.logger.warn("Connections stopped answering, replacing them");
				this._heartbeatDb = spare;
				unused = current;
				this.db.replaceConnections();
			}
			return heartbeat;
		} catch {
			// Both failed
			return first;
		} finally {
			decided.abort();
			await unused.close();
		}
	}

	/** Start the shutdown; the first reason is kept */
	private signalShutdown(reason: StopReason): void {
		this.stopReason ??= reason;
		this.abortController.abort();
	}

	/**
	 * Wait for shutdown signal via abort controller
	 */
	private async waitForShutdownSignal(): Promise<void> {
		return new Promise((resolve) => {
			if (this.abortController.signal.aborted) {
				resolve();
				return;
			}

			this.abortController.signal.addEventListener("abort", () => {
				resolve();
			});
		});
	}

	/**
	 * Stop all workers gracefully
	 */
	private async stopWorkers(): Promise<void> {
		await Promise.all(this.workers.map((worker) => worker.stop()));
	}

	/**
	 * This will register the signal handlers to make sure the worker shuts down
	 * gracefully if it can. It will only register signal handlers once.
	 */
	private registerSignalHandlers() {
		assert.ok(!this.isStopped, "Why are we registering signal handlers when stopped?");
		assert.ok(!this.isShuttingDown, "Why are we registering signal handlers when shutting down?");

		const shutdownHandler = (signal: Signal) => {
			if (this.isShuttingDown) {
				// A second interrupt or termination means the caller will not wait: exit as without us
				if (signal === "SIGINT" || signal === "SIGTERM") {
					this.logger.warn(`Received ${signal} again while shutting down, exiting at once`);
					this.releaseSignalHandlers?.();
					process.kill(process.pid, signal);
					return;
				}
				this.logger.debug(`Ignoring duplicate signal: ${signal}, already shutting down`);
				return;
			}

			this.stop().catch(noop);
		};

		const stdioErrorHandler = () => {
			// when the pipe is broken, we need to noop stdout errors to prevent recursive crashes
			// otherwise, any logging during shutdown will cause a loop of errors
			// thanks graphile-worker for this tip!
			process.stdout.on("error", noop);
			process.stdout.off("error", stdioErrorHandler);
			process.stderr.on("error", noop);
			process.stderr.off("error", stdioErrorHandler);

			// trigger graceful handler
			shutdownHandler("SIGPIPE");
		};

		for (const signal of SIGNALS) {
			/*
			 * Though SIGPIPE is a terminal signal _normally_, this isn't the case for
			 * Node.js since libuv handles it. From the Node docs:
			 *
			 * > 'SIGPIPE' is ignored by default. It can have a listener installed.
			 * > -- https://nodejs.org/api/process.html
			 *
			 * We don't want the process to exit on SIGPIPE, so we ignore it (and rely on
			 * Node.js to handle it through the normal error channels).
			 */
			if (signal === "SIGPIPE") {
				continue;
			}
			process.on(signal, shutdownHandler);
		}
		process.stdout.on("error", stdioErrorHandler);
		process.stderr.on("error", stdioErrorHandler);

		this.releaseSignalHandlers = () => {
			for (const signal of SIGNALS) {
				process.off(signal, shutdownHandler);
			}
			process.stdout.off("error", stdioErrorHandler);
			process.stderr.off("error", stdioErrorHandler);
			this.releaseSignalHandlers = null;
		};
	}

	/**
	 * Clean up resources:
	 * - Stop heartbeat
	 * - Remove orchestrator from database and release locked executions
	 */
	private async cleanup(): Promise<void> {
		try {
			// Stop heartbeat; stopping cancels a statement in flight
			this.heartbeatController?.abort();
			await this.heartbeats;

			// Remove ourselves from orchestrators table and release locked executions, retrying until the
			// deadline, which also cancels a statement still running
			const deadline = AbortSignal.timeout(CLEANUP_TIMEOUT_MS);
			await this.heartbeatDb.orchestratorShutdown(
				{ orchestratorId: this.orchestratorId },
				{ signal: deadline, deadline },
			);
		} finally {
			await this.heartbeatDb.close();
			this._heartbeatDb = null;
			this.heartbeats = null;
			this.heartbeatController = null;
			this._stopDeferred = null;
			this._startDeferred = null;
			this._abortController = null;
			this.releaseSignalHandlers?.();
		}
	}

	get info() {
		return {
			id: this.orchestratorId,
			version: PACKAGE_VERSION,
			migrationNumber: this.migrationStore.getLatestMigrationNumber(),
			workerCount: this.workers.length,
			isRunning: this._stopDeferred !== null,
			shutdownSignal: this._abortController?.signal.aborted || false,
			/** Set once shutdown started, and kept after it; undefined when a drain finished by itself */
			stopReason: this.stopReason,
		};
	}

	/** The connection of its own that registration, heartbeats, stale recovery and shutdown run on */
	private get heartbeatDb(): DatabaseClient {
		if (!this._heartbeatDb) {
			throw new Error("Orchestrator is not running");
		}
		return this._heartbeatDb;
	}

	private get startDeferred(): Deferred<void> {
		if (!this._startDeferred) {
			throw new Error("Orchestrator is not running");
		}
		return this._startDeferred;
	}

	private get abortController(): AbortController {
		if (!this._abortController) {
			throw new Error("Orchestrator is not running");
		}
		return this._abortController;
	}

	private get signal(): AbortSignal {
		return this.abortController.signal;
	}

	get isStarted(): boolean {
		return this._startDeferred !== null;
	}

	get isStopped(): boolean {
		return this._stopDeferred === null;
	}

	get isShuttingDown(): boolean {
		return this._abortController?.signal.aborted || false;
	}
}
