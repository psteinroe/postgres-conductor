# Orchestrator API

The Orchestrator manages worker lifecycle and coordinates task execution.

## Orchestrator.create()

Create an orchestrator:

```typescript
import { Orchestrator } from "pgconductor-js";

const orchestrator = Orchestrator.create({
  conductor,            // Conductor instance
  tasks?,               // Tasks for default worker
  workers?,             // Custom workers
  defaultWorker?,       // Default worker config
  heartbeatIntervalMs?, // Heartbeat interval (default: 5000)
  staleAfterMs?,        // Stale age (default: 30000)
  handleSignals?        // Stop on process signals (default: true)
});
```

**Parameters:**

- `conductor`: Conductor instance
- `tasks`: (optional) Array of tasks on the `default` queue, run by the default worker. A task on another queue throws; run it on a worker from `conductor.createWorker()`
- `workers`: (optional) Array of custom workers from `conductor.createWorker()`
- `defaultWorker`: (optional) Configuration for default worker
- `heartbeatIntervalMs`: (optional) How often the orchestrator heartbeats. Default `5000`
- `staleAfterMs`: (optional) How long an orchestrator may go without a heartbeat before other orchestrators remove it and release its executions. Default `30000`; at least 4 times `heartbeatIntervalMs`, and the same on every orchestrator of a database. See [Crash Recovery](../scaling/horizontal.md#crash-recovery)
- `handleSignals`: (optional) Stop gracefully on SIGINT, SIGTERM, SIGHUP, SIGUSR2 and SIGABRT, and exit at once on a second SIGINT or SIGTERM: the orchestrator removes its listeners and raises the signal again, so the process ends as it would without them. Default `true`; set `false` when your application handles process signals and calls `stop()` itself

The Orchestrator is the registration authority for its workers. Configure at
most one worker for each queue (including the implicit `default` worker); put
all tasks for a queue on that worker. Multiple workers for one queue are
rejected rather than competing for registrations.

If the conductor has `events` configured, the Orchestrator also runs an internal
worker that dispatches emitted events to their subscribers.

**Default worker config:**

```typescript
{
  concurrency?: number,          // Max concurrent tasks (default: 10, fewer on a small pool)
  pollIntervalMs?: number,       // Poll interval (default: 1000)
  idlePollIntervalMs?: number,   // Poll interval after 30s without work (default: pollIntervalMs)
  flushIntervalMs?: number,      // Flush interval (default: 2000)
  fetchBatchSize?: number,       // Fetch batch size (default: concurrency)
}
```

On postgres.js's default pool of 10 connections, `concurrency` defaults to 8. See [Worker Configuration](worker-config.md#concurrency).

## orchestrator.start()

Start the orchestrator:

```typescript
await orchestrator.start();
```

- Initializes database schema (if needed)
- Opens a connection of its own for heartbeats; once its heartbeats have succeeded for `staleAfterMs`, it releases the executions of crashed orchestrators (see [Crash Recovery](../scaling/horizontal.md#crash-recovery))
- Starts all workers
- Sets up signal handlers (SIGINT, SIGTERM, SIGHUP, SIGUSR2, SIGABRT) unless `handleSignals` is `false`; a second SIGINT or SIGTERM exits at once
- Begins polling for executions

## orchestrator.stop()

Stop the orchestrator gracefully:

```typescript
await orchestrator.stop();
```

- Stops accepting new work
- Waits for current tasks to reach checkpoint
- Releases locked executions
- Cleans up database records
- Shuts down workers
- Gives up saving results or releasing executions when the database stays unreachable, or a statement waits on a lock, for about 10 seconds each: it cancels the statement, `stopped` then rejects, and stale orchestrator recovery releases the executions it still held. A heartbeat in flight is cancelled at once
- Leaves the database connection open, so the conductor stays usable and the orchestrator can be started again (see [`conductor.close()`](conductor.md#conductorclose))

## orchestrator.drain()

Process all queued tasks then stop:

```typescript
await orchestrator.drain();
```

- Starts the orchestrator
- Gives each worker one run-once pass
- Automatically stops after those passes finish; executions still running receive signals and cancellation until they do
- `stop()` interrupts it like a running orchestrator
- May leave work created after another queue's pass, such as event fan-out; call `drain()` again to process another pass

**Use case:** Testing

```typescript
test("processes tasks", async () => {
  await orchestrator.drain();
  expect(results).toEqual(expected);
});
```

## orchestrator.stopped

Promise that resolves when orchestrator stops:

```typescript
await orchestrator.start();

// Wait for shutdown signal
await orchestrator.stopped;

await conductor.close();
```

An orchestrator also stops by itself. `orchestrator.info.stopReason` says why, so an application can tell a stop it expects, such as a deploy with a new migration, from one it does not:

- `"stop_requested"`: `stop()` or a process signal
- `"breaking_migration"`: a newer version waits for this orchestrator to stop before it applies a breaking migration
- `"newer_migration_detected"`: a newer version applied a migration
- `"recovered_as_stale"`: another orchestrator found its heartbeats missing for `staleAfterMs` and released its executions

The first reason is kept, also after the orchestrator stopped, until it is started again. It is `undefined` before a shutdown starts and when `drain()` finished by itself. When the orchestrator fails, `stopped` rejects.

## orchestrator.info

Access orchestrator state:

```typescript
orchestrator.info.id              // Orchestrator ID (UUID)
orchestrator.info.isRunning       // boolean
orchestrator.info.shutdownSignal  // boolean, true once shutdown started
orchestrator.info.stopReason      // why it shut down, see orchestrator.stopped
orchestrator.isShuttingDown       // boolean
orchestrator.isStopped            // boolean
```

## What's Next?

- [Worker Configuration](worker-config.md) - Tune worker performance
- [Conductor API](conductor.md) - Task creation and invocation
- [Horizontal Scaling](../scaling/horizontal.md) - Run multiple workers

