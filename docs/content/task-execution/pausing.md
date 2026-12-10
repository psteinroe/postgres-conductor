# Pausing

Pause an execution to hold it where it is, for example while a downstream system is down or someone investigates it, and resume it later:

```typescript
await conductor.pause(executionId); // true if it is open
// ...
await conductor.resume(executionId); // true if it was paused
```

- A paused execution is not claimed by any worker until it is resumed
- A running execution stops at its worker's next poll: [`ctx.signal`](../api/task-context.md#ctxsignal) aborts, steps still running save their results, and the execution is released without spending an attempt. Until then it stays `running`. Code after the last saved step runs again when it resumes, like after any release
- What happens while it is paused is kept: signals it receives, events it waits for, children that settle and timeouts that pass take effect when it resumes. One of them may make it due at once
- `conductor.getExecution()` and `listExecutions()` report `pausedAt`, the time it was first paused; pausing again keeps it
- A paused execution can still be [cancelled](cancellation.md)
- `pause()` returns `false` for an execution that completed, failed or does not exist, and `resume()` for one that is not paused

Paused executions count in the `paused` column of [`queue_stats`](../scaling/monitoring.md), not as ready or suspended. Each worker's claim skips paused executions that are due, so a large number of them costs every poll some reads.

During a rolling deploy, orchestrators of an earlier version still claim paused executions until they are replaced.
