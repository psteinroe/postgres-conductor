# Conductor API

The Conductor manages task definitions, database connections, and task invocation.

## Conductor.create()

Create a new Conductor instance:

```typescript
import { Conductor } from "pgconductor-js";

const conductor = Conductor.create({
  pool,                 // node-postgres pool (or use connectionString)
  prepare?,             // Set to false to send every statement in full
  tasks,                // task definitions from defineTask, e.g. [sendEmail]
  context,              // Custom context object
  middleware?,          // Optional per-attempt middleware
  logger?,              // Optional custom logger
  events?,              // Optional event definitions
  eventRetention?,      // Optional: how long emitted events are kept
  metadata?,            // Optional Standard Schema for execution metadata
  clock?,               // Optional time source, for tests
  telemetry?,           // Set to false to disable OpenTelemetry tracing
});
```

**Parameters:**

- `pool`: a [node-postgres](https://node-postgres.com) `Pool` (mutually exclusive with `connectionString`)
- `connectionString`: Postgres connection string (mutually exclusive with `pool`)
- `prepare`: (optional) `false` turns prepared statements off, for a [pooler](../getting-started/installation.md#connection-poolers) without support for them. Default `true`
- `tasks`: the task definitions from `defineTask`, as an array (`[sendEmail, processOrder]`), or `TaskSchemas` to add type-only ones (`TaskSchemas.fromUnion<…>()`, which chains `.fromSchema([…])`)
- `context`: Object passed to task handlers as `ctx.{property}` (see [Custom Context](../crafting-tasks/custom-context.md))
- `middleware`: (optional) Functions that run around every attempt of a non-batch task and can add to `ctx` (see [Middleware](../crafting-tasks/custom-context.md#middleware))
- `logger`: (optional) Custom logger implementation
- `events`: (optional) Array of event definitions from `defineEvent()` for typed custom events
- `eventRetention`: (optional) How long emitted events are kept after dispatch, as a [retention policy](../crafting-tasks/retention.md); default `{ days: 1 }`. It bounds what [`conductor.listEvents()`](#conductorlistevents) reads and how long `dedupe_key`s are remembered. `true` removes an event when its dispatch completes, and the next daily maintenance permanently removes the ones dispatched before
- `metadata`: (optional) Standard Schema that types and validates execution metadata (see [Execution Metadata](../crafting-tasks/execution-metadata.md))
- `clock`: (optional) Object with `now(): Date` that workers use instead of the system clock for cron schedules and time windows, still corrected to database time. Tests pass `createTestClock(pool)` (see [Testing](../crafting-tasks/testing.md))
- `telemetry`: (optional) `false` disables OpenTelemetry spans and trace context propagation. Enabled by default, using the globally registered provider

**Connection options:**

```typescript
// Option 1: Use a pool you already have
const pool = new pg.Pool({ connectionString });
pool.on("error", (error) => logger.warn("An idle database connection failed", error));
const conductor = Conductor.create({
  pool,
  tasks,
  context,
});

// Option 2: Provide connection string
const conductor = Conductor.create({
  connectionString: "postgres://localhost:5432/mydb",
  tasks,
  context,
});
```

With `connectionString`, the Conductor owns the connection pool. Call [`conductor.close()`](#conductorclose) when you are done with it. A `pool` you pass in stays yours to close, and its `error` events are yours to handle: node-postgres emits one when an idle connection fails, and without any listener it would end the process, so Postgres Conductor adds one if the pool has none.

node-postgres reads the connection string: `sslmode=require` verifies the server's certificate like `verify-full`; `sslmode=no-verify` does not.

If your app opens transactions on a `pool` it shares with Postgres Conductor, read [Invoking in a Transaction](#invoking-in-a-transaction): calling the conductor inside them can hang under load.

## conductor.createTask()

Register a task handler:

```typescript
const task = conductor.createTask(
  taskRef,              // { name, queue?, maxAttempts?, timeoutMs?, window?, removeOnComplete?, removeOnFail? }
  triggers,             // Trigger config or array of configs
  handler               // async (event, ctx) => result
);
```

**taskRef:**

```typescript
{
  name: string;                           // Task name (required)
  queue?: string;                         // Queue name (default: "default")
  maxAttempts?: number;                   // Max retry attempts (default: 3)
  timeoutMs?: number;                     // Fail an attempt that runs longer (default: none)
  concurrency?: number;                   // Max concurrent executions (default: unlimited)
  window?: [string, string];              // Time window (e.g., ["09:00", "17:00"])
  removeOnComplete?: boolean | { days: number };  // Remove completed executions (default: false, kept forever; true: when they complete, older ones by maintenance)
  removeOnFail?: boolean | { days: number };      // Remove failed executions (default: false, kept forever; true: when they fail, older ones and orphaned children by maintenance)
  batch?: { size: number; timeoutMs: number };  // Batch processing config
  deadLetter?: { queue: string; task?: Task };    // Final-failure destination
}
```

**triggers:**

Single trigger:
```typescript
{ invocable: true }
{ cron: "0 9 * * *", name: "schedule-name" }
```

Multiple triggers:
```typescript
[
  { invocable: true },
  { cron: "0 9 * * *", name: "morning" },
  { cron: "0 17 * * *", name: "evening" },
]
```

**handler:**

```typescript
async (event, ctx) => {
  // event.name: "pgconductor.invoke" | <schedule-name>
  // For invocable: event.payload contains the task payload
  // For cron: event.name is the schedule name (e.g., "hourly", "daily")
  // ctx: Task context with step(), sleep(), invoke(), logger, etc.

  return result; // Optional return value
}
```

A handler that throws fails the attempt, and the execution is retried until it has used `maxAttempts`. A `PermanentError` (`import { PermanentError } from "pgconductor-js"`) thrown by the handler, a `ctx.step()` callback, a `ctx.onSignal()` handler or middleware fails the execution permanently at once, with its message as the error. A batch handler returns one in place of a member's result to fail only that member. See [Failing Without Retries](../task-execution/retries.md#failing-without-retries).

## conductor.invoke()

Invoke a task:

```typescript
const executionId = await conductor.invoke(
  { name: "task-name", queue?: "queue-name" },
  payload,
  options?
);
```

`queue` may be left out only for a task on the `default` queue: naming a task of another queue without it is a type error, here and wherever a task is named (`getExecution()`, `waitForResult()`, `signal()`, `ctx.invoke()`, `ctx.unschedule()`, ...).

**Single invocation:**

```typescript
await conductor.invoke(
  { name: "send-email" },
  { to: "user@example.com", subject: "Hello" },
  {
    dedupe_key?: string,
    priority?: number,
    run_at?: Date,
    throttle?: { seconds: number },
    debounce?: { seconds: number },
    metadata?: Metadata,  // Execution metadata, at most 8 KB
    onSettled?: { signal: { task: { name: string, queue?: string }, key: string } },
  }
);
```

Returns the execution ID, or `null` when `throttle` finds its time slot taken (see [Deduplication](../task-execution/deduplication.md)); only an invoke with `throttle` is typed `string | null`.

`onSettled: { signal }` sends the open execution of the task holding `key` a `pgconductor.settled` signal (`SettledSignal`) once the execution completes, fails permanently or is cancelled; see [Telling an Actor When It Settles](../crafting-tasks/child-invocation.md#telling-an-actor-when-it-settles). It applies only when the call starts the execution. Batch items take it too.

**Batch invocation:**

```typescript
const ids = await conductor.invoke(
  { name: "process-item" },
  [
    { payload: { id: 1 }, dedupe_key: "item-1" },
    { payload: { id: 2 }, dedupe_key: "item-2" },
    { payload: { id: 3 }, priority: 10 },
  ]
);
```

Returns one ID per item, in the order of the items: `ids[i]` belongs to the `i`th item, and is `null` for an item whose `throttle` found its slot taken.

### Invoking in a Transaction

To invoke a task only if your transaction commits, create a conductor on the transaction's own `client`:

```typescript
const client = await pool.connect();
try {
  await client.query("begin");
  await client.query("insert into orders (id) values ($1)", [order.id]);

  const txConductor = Conductor.create({ client, tasks, context: {} });
  await txConductor.invoke({ name: "send-receipt" }, { orderId: order.id });
  await client.query("commit");
} catch (error) {
  await client.query("rollback");
  throw error;
} finally {
  client.release();
}
```

The invocation commits and rolls back with the transaction. [`emit()`](#conductoremit) (pass `events` too) and [`signalWithStart()`](#conductorsignalwithstart) work the same way. Use such a conductor only inside its transaction, and not for an orchestrator. Keep the transaction short: another `signalWithStart()` for the same key waits until it ends.

**Don't call a conductor that shares the pool inside a transaction.** The call is not part of the transaction, and it needs a second connection from the pool:

```typescript
// ❌ Can hang for good
await client.query("begin");
await client.query("insert into orders (id) values ($1)", [order.id]);
await conductor.invoke({ name: "send-receipt" }, { orderId: order.id });
await client.query("commit");
```

Once as many transactions are open as the pool has connections (10 by default), each waits for a connection that only another can free. The same happens in a handler that calls `ctx.step()` or another `ctx` method inside a transaction, and then `orchestrator.stop()` hangs too. To avoid it:

- **In requests**, use a conductor on `client`, as above, or invoke after the transaction.
- **In handlers**, put the transaction inside the step: `ctx.step("save", () => saveAll(pool, data))`.
- **If you must nest them**, give Postgres Conductor its own pool through `connectionString`, or make the shared pool larger than the worker's `concurrency` plus all other transactions open at once.

An own pool also keeps `invoke()` from waiting behind your app's slow queries. With it, a call inside a transaction does not hang, but it still commits on its own.

## conductor.createWorker()

Create a custom worker for a queue:

```typescript
const worker = conductor.createWorker({
  queue: "queue-name",
  tasks: [task1, task2],
  config: {
    concurrency?: number,       // default: 1
    pollIntervalMs?: number,
    idlePollIntervalMs?: number,
    flushIntervalMs?: number,
    fetchBatchSize?: number,
  },
});
```

## conductor.ensureInstalled()

Initialize database schema:

```typescript
await conductor.ensureInstalled();
```

Called automatically by Orchestrator.start(), but useful for manual schema setup. Safe to call from several processes at once. Throws if the database schema is newer than this version of Postgres Conductor.

## conductor.emit()

Emit a typed custom event:

```typescript
await conductor.emit(
  "event-name",
  { /* event payload */ },
  options?: { metadata?: Metadata; dedupe_key?: string }
);
```

Returns the event ID. Events trigger tasks with matching event triggers. Triggered executions
inherit the event's `metadata`.

`dedupe_key` deduplicates the emit: repeating it for the same event name emits nothing and returns
the original event ID. Keys are scoped per event name and remembered while the event is kept: 1–2
days after it was dispatched by default (`eventRetention`). See [Deduplicating Emits](../crafting-tasks/triggers.md#deduplicating-emits).

See [Task Triggers](../crafting-tasks/triggers.md) for details on event-triggered tasks.

## conductor.cancel()

Cancel an execution:

```typescript
const cancelled = await conductor.cancel(
  executionId,
  options?: { reason?: string }
);
```

Returns `true` if cancelled, `false` if already completed.

Executions it waits on with `ctx.invokeAndWait()` and executions it started with `ctx.invoke(..., { cancelWithParent: true })` are cancelled with it. See [Cancellation](../task-execution/cancellation.md#cancellation-states).

## conductor.signal()

Send a signal to an execution by ID, or to the non-terminal execution of a task that holds a key (the key [`signalWithStart()`](#conductorsignalwithstart) addresses it by). Returns `false` if the execution is completed, failed, cancelled or unknown, or no non-terminal execution holds the key. Sending a signal id again stores it once. See [Signals](../task-execution/signals.md#sending-signals).

```typescript
await conductor.signal(executionId, { name: "input", id: requestId, payload: { text: "hi" } });

// by key: starts nothing
await conductor.signal(
  { task: { name: "session", queue: "default" }, key: "thread-1" }, // queue is optional
  { name: "stop", id: requestId },
);

// by task and execution ID: typed by the task's signals, and throws for an execution of another task
await conductor.signal({ task: { name: "session" }, id: executionId }, { name: "input", id: requestId, payload });

// delivered at a time: neither a handler nor a wake-up sees it before
await conductor.signal(executionId, { name: "expire", id: `expire:${at.toISOString()}` }, { at });
```

With the task, by key or as `{ task, id }`, the payload of a signal the task [declares](../crafting-tasks/defining-tasks.md#signals) is typed by its schema's input and checked against it: an invalid payload throws and sends nothing. `{ task, id }` also throws if the execution belongs to another task. By execution ID alone, the payload is any JSON value. See [Typed Signals](../task-execution/signals.md#typed-signals).

With `at`, the signal is stored now and delivered at that time: a running execution receives it with the worker's first poll after `at`, an idle actor wakes at `at` (or at its alarm, if earlier). See [Delayed Signals](../task-execution/signals.md#delayed-signals).

By key, the lookup and the signal run in one transaction under the lock `signalWithStart()` takes on the task and key, so a signal sent while `signalWithStart()` starts the execution for that key waits for it and reaches the new execution.

## conductor.signalWithStart()

Signal the non-terminal execution of a task for a key, or start one that receives the signal first. Returns the execution ID and whether this call started it.

```typescript
const { id, started } = await conductor.signalWithStart({
  task: "session",
  queue: "default", // optional
  key: "thread-1",
  signal: { name: "input", id: requestId, payload }, // typed and checked by the task's declared signals
  input: {}, // used only when it starts an execution (default: {})
  state: {}, // optional: its state (ctx.setState()), used only when it starts an execution; validated against the task's state schema
  listen: { thread: { event: chatMessage, filter: { threadId: ["1"] } } }, // optional: ctx.listen()s when it starts one
  priority: 0, // optional
  metadata: {}, // optional
});
```

A listen in `listen` with `exclusive: true` whose name another open execution of the task holds makes the call throw a `ListenHeldError` (`listen`, `heldBy`) and start nothing. See [Exclusive Listens](../crafting-tasks/triggers.md#exclusive-listens).

## conductor.getExecution()

Read an execution by ID, by key or by dedupe key:

```typescript
const execution = await conductor.getExecution(executionId);

// pass the task to type the payload, state and result
const execution = await conductor.getExecution({ name: "send-email" }, executionId);

// the non-terminal execution that holds a key (see signalWithStart())
const session = await conductor.getExecution({ task: { name: "session" }, key: "thread-1" });

// the execution invoked with a dedupe_key
const order = await conductor.getExecution({ task: { name: "process-order" }, dedupeKey: "order-123" });
```

- By key, it reads only a pending or running execution: a completed, failed or cancelled one no longer holds its key
- By dedupe key, it reads the execution that holds the `dedupe_key`, whatever its status, until retention removes it. Throttled and debounced executions are keyed by their time slot, so a key may have several of them, and this lookup does not read them
- Both read the task's unique index on the key, and both type the execution by the task

Returns `null` if nothing matches or the execution was removed by its [retention policy](../crafting-tasks/retention.md). Otherwise the execution below. Read with a task, `payload`, `state` and `result` are typed by the task's definition; by ID alone, `payload` and `state` are any JSON object and `result` is `unknown`:

```typescript
{
  id: string;
  taskKey: string;
  queue: string;
  status: "pending" | "running" | "completed" | "failed" | "cancelled";
  key: string | null;         // the key signalWithStart() addresses it by
  payload: TPayload;          // the execution's input
  state: TState | null;       // what it last set with ctx.setState()
  metadata: Metadata | null;  // its metadata, typed by the conductor's metadata schema
  waitingStepKey: string | null; // step key of the wait it is suspended at, see below
  listens: string[];          // names of its ctx.listen()s, in the order they were created
  result: TResult | null;     // return value, set when completed
  error: string | null;       // last attempt's error, or the cancellation reason
  attempts: number;
  createdAt: Date;
  completedAt: Date | null;
  failedAt: Date | null;
}
```

`pending` covers executions that wait for their first attempt, a retry, a sleep, a child or an event. `cancelled` is reported once the cancellation has settled; until then a running execution stays `running`.

`waitingStepKey` is the step key of the wait the execution is suspended at (`ctx.waitForEvent()`, `ctx.waitForAny()`, `ctx.waitForResult()`, `ctx.invokeAndWait()`), and `pgconductor.idle` for an idle [actor](../task-execution/actors.md). It is `null` while the execution runs, sleeps, waits for its first attempt or a retry, and once it ended. For the steps it saved, use [`conductor.getSteps()`](#conductorgetsteps).

`listens` names the [listens](../crafting-tasks/triggers.md#listening-for-events) set by `ctx.listen()` and `signalWithStart({ listen })` and not removed by `ctx.unlisten()`. Listening again under a name with another event, filter or exclusivity creates it anew, so it moves to the end. Listens end with their execution: one that completed, failed or was cancelled has none.

## conductor.getSteps()

How far an execution got: how many steps it saved, and the keys of the last ones in the order they were saved, newest last:

```typescript
const { count, recent } = await conductor.getSteps(executionId, { limit: 10 }); // default 10
// { count: 12, recent: ["fetch", "summarize", ..., "reply"] }
```

Saved steps include memoized waits, invocations and sleeps by their step keys. An unknown or removed execution has `{ count: 0, recent: [] }`. It reads all steps of the execution, which is why execution reads leave them out.

## conductor.getEvent()

Read an emitted event by ID:

```typescript
const event = await conductor.getEvent(eventId);
// { id: string; name: string; payload: object; createdAt: Date }
```

Returns `null` if the ID is unknown or the event was removed by `eventRetention`.

## conductor.listEvents()

Read the kept events of one name, in the order they were stored:

```typescript
const thread = await conductor.listEvents({
  name: "slack.message",
  where: { channel: "C1", threadTs: "1.0" }, // payload contains these fields
  order: "asc",                             // or "desc", newest first
  limit: 100,                               // default 100
  offset: 0,
});
```

The payload is typed by the event's definition. Other filters:

- `since`: only events stored after this `Date`
- `after` / `before`: only events stored after or before a kept event, by ID. With `order: "desc"` and `limit: 1`, `before` reads the event just before it

`conductor.countEvents()` takes the same query without `order`, `limit` and `offset` and returns how many events it matches. Events are kept for `eventRetention` (default one day), so only those are read. Reads by name and by payload fields use indexes that cover only events.

## conductor.listExecutions()

List a task's executions, in the order they were created or newest first:

```typescript
const open = await conductor.listExecutions({
  task: { name: "approval" },
  where: { sessionId: "worker:w_1" }, // payload contains these fields
  metadata: { tenant: "acme" },        // metadata contains these fields
  open: true,                          // only pending, waiting or running ones
  order: "asc",                        // or "desc", newest first
  limit: 100,                          // default 100
  offset: 0,
});
```

Each entry has the fields of [`conductor.getExecution()`](#conductorgetexecution), with `payload`, `state` and `result` typed by the task's definition and `metadata` (also the filter) by the conductor's metadata schema. `listens` is read only for the entries returned. Executions removed by their [retention policy](../crafting-tasks/retention.md) are not listed. Listing open executions uses an index that covers only those; a task's settled ones are read through the `task_key` index and filtered.

## conductor.listListeners()

The open executions an event would reach through their [listens](../crafting-tasks/triggers.md#listening-for-events), matched as dispatch matches them, without emitting anything. Each entry has the fields of [`conductor.getExecution()`](#conductorgetexecution), whose `listens` names all of its listens, and `matched`, the names of the listens the event matches, in the order they were created:

```typescript
const listeners = await conductor.listListeners({
  event: "chat.message",
  payload: { threadId: "1" },
  task: { name: "conversation" }, // optional: only this task's executions
  limit: 100,                      // default 100
});
```

With `task`, each entry's `payload`, `state` and `result` are typed by the task's definition, as `listExecutions()` types them. Without it, the entries may belong to any task and are typed as by `getExecution(executionId)`.

## conductor.waitForResult()

Poll an execution until it settles and return its result:

```typescript
const result = await conductor.waitForResult(
  { name: "send-email" },     // optional, types the result
  executionId,
  {
    timeout?: DurationInput,  // milliseconds or a string such as "30s"; rejects with a TimeoutError
    pollIntervalMs?: number,  // fixed delay between reads; default: grows from 20 to 1000
    signal?: AbortSignal,     // rejects with the abort reason
  },
);
```

Resolves with the return value of a completed execution. The timeout does not wait for a read in flight, so a blocked database cannot delay the rejection (a read still running a second later is cancelled), and `timeout: 0` rejects at once. Rejects with the error message if the execution failed or was cancelled, and rejects if the execution does not exist. The result is only available while the execution exists: with `removeOnComplete: true` the execution is removed when it completes, so `waitForResult` rejects with a not found error.

By default the delay between reads starts at 20 ms and grows with the time already waited, up to one second, so a short task's result arrives soon after it finished and a long task costs about one read per second. The task still starts only when its worker polls (`pollIntervalMs` of the worker, one second by default). Set `pollIntervalMs` here to read at a fixed interval instead.

Inside a task, use [`ctx.waitForResult()`](task-context.md#ctxwaitforresult) instead: it suspends the task rather than polling and returns failures and cancellations as values.

## conductor.close()

Close the connection pool created from `connectionString`:

```typescript
await orchestrator.stop();
await conductor.close();
```

Stopping an orchestrator leaves the connection open, so the conductor can keep invoking tasks and the orchestrator can be started again. Close the conductor last. If you passed in a `pool`, `close()` does nothing; call `pool.end()` yourself.

## What's Next?

- [Task Context API](task-context.md) - Available methods in task handlers
- [Orchestrator API](orchestrator.md) - Manage workers and task execution
- [Defining Tasks and Events](../crafting-tasks/defining-tasks.md) - Define tasks with Zod schemas
