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

Maximum tasks processed simultaneously:

```typescript
{
  concurrency: 5  // Up to 5 tasks at once
}
```

**Considerations:**

- CPU-bound tasks: Match CPU cores
- I/O-bound tasks: Higher concurrency
- Memory-intensive tasks: Lower concurrency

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

How often an idle worker checks for new work (milliseconds, default: `pollIntervalMs`, and never less than it). An idle worker polls as often as a busy one, although nearly every poll finds nothing, and every poll is a transaction that writes. Set it higher to save those:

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

### wakeIntervalMs

Lets a worker check for work before its next poll when its own process makes work ready (milliseconds, default: unset, which only polls). Without it, a workflow spends most of its time waiting for polls: each child of `ctx.invokeAndWait()` can wait up to `pollIntervalMs` to start, and so can its parent to resume.

```typescript
{
  pollIntervalMs: 1000,
  wakeIntervalMs: 100  // Up to 10 early checks at once, then one per 100ms on average
}
```

Early checks follow invokes, events, signals, settled children and results waited for, and sleeps, alarms and releases that come due, all through the same `Conductor`. Up to 10 may follow each other at once, so a short workflow runs without waiting; the worker regains one per `wakeIntervalMs`. Everything else is found by polling as before.

**Trade-off:** more statements. A steady stream of single invokes adds up to one check per `wakeIntervalMs` for each worker, and because checks find less work each, results are also written in smaller batches. With `wakeIntervalMs: 100`, one invoke every 100ms cost about 2 statements per execution instead of 0.6. A higher value costs less and delays work more once the 10 early checks are used up.

**It does not help with:**

- work written by another process or another `Conductor`, which waits for the next poll
- signals and cancellations for a running execution while every slot of the worker is busy, which are read once per `pollIntervalMs`

Signals sent by execution ID and dispatched events check every queue of the process, since the queue they reach is not known.

### flushIntervalMs

The longest a finished execution's result waits before it is written (default 2000). While polls find a backlog (as much work as they asked for), a worker writes its results in batches: when `flushBatchSize` of them wait, or this interval after the first. Once a poll finds less work than it asked for, nothing more is ready to run, so the worker writes results as they arrive (those that arrive during a write go into the next one), which unblocks what waits on them, such as a [concurrency](../task-execution/concurrency.md) limit or a waiting parent. Batches form when the database is busiest:

```typescript
{
  flushIntervalMs: 2000  // Write results at least every 2 seconds
}
```

**Considerations:**

- **Lower:** More database writes, faster result visibility
- **Higher:** Fewer database writes, batched updates

### flushBatchSize

Results written per statement while polls find a backlog (default: `concurrency`, at least 10):

```typescript
{
  flushBatchSize: 50
}
```

### fetchBatchSize

Maximum executions fetched per poll (default: `concurrency`). A worker never claims more executions than its free slots can run (a slot runs one execution, or one batch of a batched task), so the rest stays available to other workers. A poll takes a whole batch per free slot only when every task of the queue is batched; a queue that also has other tasks claims one execution per free slot, and its batches fill over several polls:

```typescript
{
  fetchBatchSize: 10  // Fetch up to 10 tasks
}
```

**Considerations:**

- **Lower:** More polls, distributed across workers
- **Higher:** Fewer polls, more work per worker

## What's Next?

- [Concurrency](../task-execution/concurrency.md) - Control task concurrency
- [Orchestrator API](orchestrator.md) - Manage workers
- [Horizontal Scaling](../scaling/horizontal.md) - Run multiple workers
