# Worker Configuration

Tune worker performance with configuration options.

## Default Worker

Configure the default worker for tasks running on the default queue:

```typescript
const orchestrator = Orchestrator.create({
  conductor,
  tasks: [task1, task2, task3],
  defaultWorker: {
    concurrency: 10,          // Process 10 tasks simultaneously
    pollIntervalMs: 100,      // Check for work every 100ms
    flushIntervalMs: 2000,    // Flush results at least every 2 seconds
  },
});
```

## Custom Workers

Configure custom workers according to their task requirements:

```typescript
const highPriorityWorker = conductor.createWorker({
  queue: "high-priority",
  tasks: [urgentTask, criticalTask],
  config: {
    concurrency: 5,
    pollIntervalMs: 50,  // Poll more frequently
  },
});

const backgroundWorker = conductor.createWorker({
  queue: "background",
  tasks: [cleanupTask, reportTask],
  config: {
    concurrency: 2,
    pollIntervalMs: 1000, // Poll less frequently
  },
});

const orchestrator = Orchestrator.create({
  conductor,
  workers: [highPriorityWorker, backgroundWorker],
});
```

## Configuration Options

### concurrency

Maximum tasks processed simultaneously (default: 1, for the default worker and custom workers alike):

```typescript
{
  concurrency: 5  // Up to 5 tasks at once
}
```

**Considerations:**

- **I/O-bound tasks** (API calls, queries): start with 10 and raise it while the process, the database and the APIs keep up. With handlers that mostly wait, throughput grows almost in step with the concurrency
- **CPU-bound tasks:** keep it low. A process runs JavaScript on one thread, so more slots only make executions wait for each other; run more processes instead, about one per CPU core
- **Memory-intensive tasks:** keep it low, since up to `concurrency` payloads and handlers are in memory at once. For a batched task, each slot runs a whole batch
- **Order and shared state:** above 1, executions overlap and can finish in another order than they started. Keep 1 where handlers must not overlap within a process, or limit a single task across processes with [task-level concurrency](../task-execution/concurrency.md)
- **Connection pool:** when handlers use the pool you pass to the Conductor as `pool`, keep the concurrency of all workers together below its size (node-postgres opens up to 10 connections by default). Handlers that call `ctx.step()` or another `ctx` method while they hold a transaction on that pool need a second connection: once they hold every one, all of them hang. With `connectionString` the Conductor has a pool of its own, which handlers do not use up

### pollIntervalMs

How often to check for new work (milliseconds):

```typescript
{
  pollIntervalMs: 1000  // Check every 1000ms
}
```

**Considerations:**

- **Lower (50-100ms):** Low latency, higher database load
- **Higher (1000-5000ms):** Lower database load, higher latency

### idlePollIntervalMs

How often an idle worker checks for new work (milliseconds, default: `pollIntervalMs`, and never less than it). An idle worker polls as often as a busy one, although nearly every poll finds nothing. Such a poll writes nothing, but it is still a query and a round trip. Set it higher to save those:

```typescript
{
  pollIntervalMs: 1000,
  idlePollIntervalMs: 5000  // Check every 5s after 30s without work
}
```

A worker is idle once it runs nothing and has found no work for 30 seconds. It goes back to `pollIntervalMs` when it finds work, when a poll fails, and when its own process writes something that can make work ready: an invoke, an event, a signal, a cancellation, a schedule or a finished execution, through the same `Conductor`. That write also ends the current wait, so work written in the same process starts as soon as without the option.

What becomes due while the worker waits still runs on time: sleeps, retries, alarms, delayed signals, cron schedules and the opening of a task's [window](../task-execution/time-windows.md). Cancellations and signals reach running executions as fast as before.

**Trade-off:** a worker does not hear of work written by another process, such as an API server that only invokes tasks or a second `Conductor`. When idle, it can take up to `idlePollIntervalMs` to start that work. The delay adds up along a chain that crosses processes: if a task hands over to an idle worker of another process, which hands over to a third, each step can wait that long.

**Considerations:**

- **Use it** with many queues or processes that are idle most of the time, when the work comes from the same process or can wait a few seconds
- **Leave it unset** when another process writes the work and it must start within `pollIntervalMs`

### flushIntervalMs

The longest a finished execution's result waits before it is written (default 2000). While polls find a backlog (as much work as they asked for), a worker writes its results in batches: when `flushBatchSize` of them wait, when no further result arrived for 200 ms (or a tenth of this interval, if longer), or this interval after the first. So results of slow handlers do not wait for a batch that fills slowly. Once a poll finds less work than it asked for, nothing more is ready to run, so the worker writes results as they arrive (those that arrive during a write go into the next one), which unblocks what waits on them, such as a [concurrency](../task-execution/concurrency.md) limit or a waiting parent. Batches form when the database is busiest:

```typescript
{
  flushIntervalMs: 2000  // Write results at least every 2 seconds
}
```

**Considerations:**

- **Lower:** More database writes, faster result visibility
- **Higher:** Fewer database writes, batched updates

### flushBatchSize

Results written per statement while polls find a backlog (default: like `fetchBatchSize`, at least 10):

```typescript
{
  flushBatchSize: 50
}
```

### fetchBatchSize

Maximum executions fetched per poll. The default is `concurrency`, or, when every task of the worker is [batched](../task-execution/batching.md), `concurrency` times the smallest `batch.size`, up to 100. A worker never claims more executions than its free slots can run (a slot runs one execution, or one batch of a batched task), so the rest stays available to other workers. A poll takes a whole batch per free slot only when every task of the queue is batched; a queue that also has other tasks claims one execution per free slot, and its batches fill over several polls:

```typescript
{
  fetchBatchSize: 10  // Fetch up to 10 tasks
}
```

Postgres cannot return more than 256 MB of payloads and signals from one poll. When a poll exceeds that, the worker logs a warning and fetches fewer executions, then slowly more again.

**Considerations:**

- **Lower:** More polls, distributed across workers
- **Higher:** Fewer polls, more work per worker

## What's Next?

- [Concurrency](../task-execution/concurrency.md) - Control task concurrency
- [Orchestrator API](orchestrator.md) - Manage workers
- [Horizontal Scaling](../scaling/horizontal.md) - Run multiple workers
