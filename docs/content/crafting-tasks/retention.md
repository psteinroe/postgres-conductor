# Retention Policies

Configure how long to keep completed and failed executions.

**By default, they are kept forever**, and the executions table grows without bound. A small execution with one step takes about 1 KB, so one execution per second adds about 30 GB a year. Larger payloads, results and more steps come on top. Set both `removeOnComplete` and `removeOnFail` on every task whose history you don't need forever.

## Task-Level Retention

Set retention when creating a task:

```typescript
const task = conductor.createTask(
  {
    name: "cleanup-task",
    removeOnComplete: { days: 7 },  // Remove after 7 days
    removeOnFail: { days: 30 },     // Keep failures longer
  },
  { invocable: true },
  async (event, ctx) => {
    // Task logic
  }
);
```

Old executions are automatically removed by the maintenance task.

Removing an execution also removes its result and frees its `dedupe_key`: a later invoke with that key runs the task again. Keep executions for longer than duplicates can arrive (see [Deduplication](../task-execution/deduplication.md#duplicate-keys)).

## Sharing Retention Between Tasks

There is no global setting. Spread a shared constant into each task's configuration:

```typescript
import type { TaskConfiguration } from "pgconductor-js";

const retention = {
  removeOnComplete: { days: 7 },
  removeOnFail: { days: 30 },
} satisfies Pick<TaskConfiguration, "removeOnComplete" | "removeOnFail">;

const sendEmail = conductor.createTask(
  { name: "send-email", ...retention },
  { invocable: true },
  async (event, ctx) => {
    // Task logic
  }
);
```

## Configuration Options

**Keep completed for 7 days:**

```typescript
{
  removeOnComplete: { days: 7 }
}
```

**Keep failures for 90 days:**

```typescript
{
  removeOnFail: { days: 90 }
}
```

**Remove completed executions as soon as they complete:**

```typescript
{
  removeOnComplete: true
}
```

**Never remove completed (keep forever):**

```typescript
{
  removeOnComplete: false
}
```

**Never remove failures:**

```typescript
{
  removeOnFail: false
}
```

## Choosing Retention Periods

**Short retention for high-volume tasks:**

```typescript
const highVolumeTask = conductor.createTask(
  {
    name: "process-webhook",
    removeOnComplete: true,  // Clean up quickly
    removeOnFail: { days: 7 },
  },
  { invocable: true },
  async (event, ctx) => {
    // Processes thousands per day
  }
);
```

**Long retention for auditing:**

```typescript
const auditedTask = conductor.createTask(
  {
    name: "financial-transaction",
    removeOnComplete: { days: 365 },  // Keep for 1 year
    removeOnFail: false,              // Never remove failures
  },
  { invocable: true },
  async (event, ctx) => {
    // Critical operations requiring audit trail
  }
);
```

**Dead-letter tasks:**

A [dead-letter](../task-execution/dead-letter-queue.md) task that only stores failures *completes* its executions, so its own `removeOnComplete` decides how long you can inspect them.

## How It Works

Postgres Conductor runs daily maintenance automatically on each queue:

- Removes old completed executions based on `removeOnComplete`
- Removes old failed executions based on `removeOnFail`
- Deletes the steps and other stored state of removed executions with them
- Fails pending executions of tasks the queue's workers no longer run (see [Maintenance](../scaling/maintenance.md#executions-of-removed-tasks))

`removeOnComplete: true` and `removeOnFail: true` do not wait for maintenance: the worker deletes the execution when it settles. Maintenance removes what is left:

- Executions that ended before you turned the setting on. The next daily run permanently deletes all of them; set a number of days to keep recent ones.
- With `removeOnFail: true`, orphaned children: executions that completed after their parent stopped waiting for them, which count as failed.

Each removal leaves dead rows that vacuum must reclaim (see [Database Health](../scaling/database-health.md)).

No manual intervention required. Maintenance does not release executions locked by a crashed worker: running orchestrators recover those through their heartbeats.

An execution's result is stored on the execution, so [`conductor.getExecution()` and `conductor.waitForResult()`](../api/conductor.md#conductorgetexecution) can only read it until the execution is removed. [`ctx.waitForResult()`](../api/task-context.md#ctxwaitforresult) receives the outcome if it started waiting before the removal, and throws if it starts after.

## What's Next?

- [Logging](logging.md) - Configure task logging
- [Testing](testing.md) - Unit test tasks
