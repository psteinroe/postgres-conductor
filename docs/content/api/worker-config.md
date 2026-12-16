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
