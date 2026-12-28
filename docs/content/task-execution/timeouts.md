# Timeouts

Set time limits for task handlers and child task execution.

## Execution Timeout

Set `timeoutMs` to limit how long a handler may run:

```typescript
const task = conductor.createTask(
  { name: "sync-account", timeoutMs: 60000 }, // 1 minute
  { invocable: true },
  async (event, ctx) => {
    const response = await fetch(event.payload.url, { signal: ctx.signal });
    return response.json();
  }
);
```

When the timeout elapses, the worker:

1. Aborts `ctx.signal`
2. Fails the attempt with `Task timed out after 60000ms`
3. Frees the concurrency slot

The failed attempt is retried like any other failure until `maxAttempts` is reached (see [Retries & Backoff](retries.md)). For batch tasks, the timeout applies to the whole batch and every execution in it fails.

The timer covers a single run of the handler. When a task resumes after `ctx.sleep()`, `ctx.invokeAndWait()` or `ctx.waitForEvent()`, the timer starts again.

JavaScript cannot stop a running function. A handler that ignores `ctx.signal` keeps running after the timeout and may overlap with its own retry. Pass `ctx.signal` to I/O that supports it, or check `ctx.signal.aborted` in long loops. `ctx.step()` does not start new steps once the signal is aborted.

During shutdown, `stop()` waits for running handlers. The timeout still applies, so a handler that ignores `ctx.signal` delays shutdown by at most `timeoutMs`. [Cancelling](cancellation.md) its execution, before or during `stop()`, ends the wait as well.

The timeout is enforced by the worker that runs the handler. If the worker process dies, the execution stays locked until stale orchestrator recovery releases it, within about 35 seconds (see [Crash Recovery](../scaling/horizontal.md#crash-recovery)).

## Child Invocation Timeout

Pass a timeout when invoking child tasks:

```typescript
const parent = conductor.createTask(
  { name: "parent" },
  { invocable: true },
  async (event, ctx) => {
    try {
      const result = await ctx.invokeAndWait(
        "call-api",
        { name: "external-api" },
        { url: event.payload.url },
        { timeout: 30000 } // 30 second timeout
      );
      return result;
    } catch (error) {
      ctx.logger.error("API call timed out");
      throw error;
    }
  }
);
```

If the child doesn't complete within 30 seconds, `ctx.invokeAndWait()` throws a timeout error. Uncaught, it fails the attempt like any other error.

## Timeout Behavior

When a timeout occurs:

1. The parent task receives an error
2. The child task is cancelled: a pending child never runs, and a running child's `ctx.signal` is aborted
3. If the parent does not catch the error, the attempt fails and moves to retries

The timeout is memoized by the step name: when the handler replays after catching it, `ctx.invokeAndWait()` throws it again without invoking the child again.

To let the child keep running, start it with `ctx.invoke()` and wait for it with `ctx.waitForResult()`, whose timeout leaves the execution running.

## Infinite Timeout

The timeout is a duration: milliseconds, or a string such as `"30s"` or `"1h"`. `timeout: 0` times out at once. Omit the timeout option to wait indefinitely:

```typescript
// Wait forever for child to complete
const result = await ctx.invokeAndWait(
  "process-step",
  { name: "long-task" },
  { data: largeDataset }
  // No timeout - waits until complete
);
```

This uses `'infinity'::timestamptz` in the database.

## What's Next?

- [Child Invocation](../crafting-tasks/child-invocation.md) - Learn about child tasks
- [Retries & Backoff](retries.md) - Understand retry behavior
- [Cancellation](cancellation.md) - Cancel tasks explicitly
