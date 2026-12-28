# Batching

Process multiple items efficiently with batch invocation and batch task processing.

## Batch Invocation

Invoke multiple tasks in a single database operation:

```typescript
await conductor.invoke({ name: "send-email" }, [
  { payload: { to: "user1@example.com", subject: "Hello" } },
  { payload: { to: "user2@example.com", subject: "Hello" } },
  { payload: { to: "user3@example.com", subject: "Hello" } },
]);
```

This creates three task executions in one transaction, reducing database roundtrips.

### With Options

Each item can have its own options:

```typescript
await conductor.invoke({ name: "process-item" }, [
  {
    payload: { id: 1 },
    dedupe_key: "item-1",
    priority: 10,
  },
  {
    payload: { id: 2 },
    dedupe_key: "item-2",
    priority: 5,
  },
  {
    payload: { id: 3 },
    dedupe_key: "item-3",
    run_at: new Date(Date.now() + 3600000), // 1 hour later
  },
]);
```

## Batch Task Processing

Process multiple executions together in a single handler call. This is useful if you want to export to an external API that supports batch operations.

### Configuration

Define a batch task with `batch` config:

```typescript
const processBatch = conductor.createTask(
  {
    name: "process-items",
    batch: {
      size: 10,        // Max batch size
      timeoutMs: 5000, // Max wait time before processing partial batch
    },
  },
  { invocable: true },
  async (events, ctx) => {
    // events is an array of 1-10 items; name and payload keep their usual shape.
    // Each event also carries the identity of its claimed execution.
    for (const event of events) {
      ctx.logger.info(`Processing ${event.name} (${event.execution.id})`);
    }
  }
);
```

**Config options:**

- `size` - Maximum number of events to batch together
- `timeoutMs` - Maximum time to wait for a full batch before processing what's available

Each batch event has `{ name, payload?, execution }`. The read-only `execution` object contains `id`, `queue`, `task_key`, and `locked_by`. With a task schema, payloads and return values are validated per execution: one with an invalid payload fails on its own and the batch runs without it (see [Runtime Validation](../crafting-tasks/defining-tasks.md#runtime-validation)). Batch handlers can use `event.execution.id` for their own idempotency keys.

### Batch Tasks with Returns

Return an array of results matching the input:

```typescript
const processDataTask = defineTask({
  name: "process-data",
  payload: z.object({ value: z.number() }),
  returns: z.object({ doubled: z.number() }),
});

const processData = conductor.createTask(
  {
    name: "process-data",
    batch: { size: 20, timeoutMs: 1000 },
  },
  { invocable: true },
  async (events, ctx) => {
    // Must return array with same length as events
    return events.map(e => ({
      doubled: e.payload.value * 2,
    }));
  }
);

// Invoke
await conductor.invoke(
  { name: "process-data" },
  { value: 5 }
);
```

**Important**: The returned array must have the same length as the input array. Each result corresponds to the event at the same index.

A `PermanentError` in place of a result fails only that member, at once and without retries; a handler that throws fails every member. A task without a return type may return such an array too, with `undefined` for the members that succeeded. See [Failing Without Retries](retries.md#failing-without-retries).

### Batch Context

Batch tasks receive `BatchTaskContext` instead of regular `TaskContext`:

```typescript
const batchTask = conductor.createTask(
  {
    name: "batch-task",
    batch: { size: 10, timeoutMs: 5000 },
  },
  { invocable: true },
  async (events, ctx) => {
    // ctx is BatchTaskContext
    ctx.logger.info(`Processing ${events.length} events`);
    ctx.signal; // AbortSignal for cancellation

    // ctx.sleep("retry-later", 1000) reschedules the entire batch.
    // NOT available in batch tasks: ctx.step(), ctx.invokeAndWait().
  }
);
```

**BatchTaskContext has:**

- `logger` - Logging methods
- `signal` - AbortSignal for cancellation. Cancelling any execution of a running batch aborts it; the cancelled executions fail and the others run again without using up an attempt
- `sleep(id, duration)` - Reschedule all executions in the batch. On replay it returns once every execution in the batch has slept at `id`. A replayed batch can contain new executions, and then the whole batch sleeps again. While new executions keep arriving, one can sleep many times and wait far longer than `duration`, above all with large batches. To delay every execution, invoke the task with [`run_at`](delayed.md) instead, and use `sleep()` only for occasional pauses, such as after a rate limit.

**BatchTaskContext does NOT have:**

- `step()` - No step memoization
- `invoke()` - No child task invocation
- `executionId` - No single execution ID; use each `event.execution.id`

## What's Next?

- [Deduplication](deduplication.md) - Prevent duplicate executions
- [Worker Configuration](../api/worker-config.md) - Tune fetch batch size and polling
