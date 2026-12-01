# Task Triggers

Tasks can be triggered in multiple ways:

- **Invocable** - Triggered manually via `conductor.invoke()`
- **Cron** - Triggered on a schedule
- **Custom Events** - Triggered when you emit custom application events

## Invocable Tasks

Invocable tasks are triggered manually via `conductor.invoke()`:

```typescript
const processOrder = conductor.createTask(
  { name: "process-order" },
  { invocable: true },
  async (event, ctx) => {
    ctx.logger.info("Processing order:", event.payload);
  }
);
```

Invoke it:

```typescript
await conductor.invoke(
  { name: "process-order" },
  { orderId: "123", items: ["widget"] }
);
```

## Cron Tasks

Cron tasks run on a schedule defined with cron syntax:

```typescript
const dailyReport = conductor.createTask(
  { name: "daily-report" },
  { cron: "0 9 * * *" }, // Every day at 9 AM
  async (event, ctx) => {
    ctx.logger.info("Generating daily report");
    // Generate and send report
  }
);
```

## Custom Event Triggers

React to custom application events with type-safe payloads.

### Defining Events

First, define your custom events:

```typescript
import { defineEvent } from "pgconductor-js";
import { z } from "zod";

export const userCreated = defineEvent({
  name: "user.created",
  payload: z.object({
    userId: z.string(),
    email: z.string(),
    name: z.string(),
  }),
});
```

### Creating Event Handlers

Register the event in your conductor and create a task to handle it:

```typescript
const conductor = Conductor.create({
  connectionString: "postgres://localhost/mydb",
  tasks: TaskSchemas.fromSchema([taskDef]),
  events: [userCreated],
  context: {},
});

const onUserCreated = conductor.createTask(
  { name: "send-welcome-email" },
  { event: "user.created" },
  async (event, ctx) => {
    // event.name === "user.created"
    // event.payload is fully typed!
    // event.id is the event's id, as emit() returned it
    const { userId, email, name } = event.payload;

    await sendEmail({
      to: email,
      subject: `Welcome ${name}!`,
    });
  }
);
```

### Emitting Events

Emit events from anywhere in your application:

```typescript
await conductor.emit("user.created", {
  userId: "user-123",
  email: "alice@example.com",
  name: "Alice",
});
```

#### Deduplicating Emits

Webhook providers redeliver, so ingress may emit the same delivery twice. Pass a `dedupe_key` to make the emit idempotent:

```typescript
const eventId = await conductor.emit("slack.mentioned", payload, {
  dedupe_key: `slack:${delivery.eventId}`,
});
```

`emit()` always returns the event ID that Postgres Conductor assigned; the `dedupe_key` is your own key and is never returned. Repeating a `dedupe_key` for the same event name stores nothing and returns the original event ID, even when two emits race. Keys are scoped per event name: the same `dedupe_key` under two event names emits two events. A key is remembered while its dispatch execution exists. Completed dispatches are kept for one day by default and removed by the daily maintenance run of the internal queue, so a key deduplicates for 1–2 days after its event was dispatched. Outside that window, the same `dedupe_key` emits a new event. `Conductor.create({ eventRetention: { days: 30 } })` keeps events, and their keys, longer.

### Reading Events

Emitted events stay readable while they are kept (`eventRetention`, default one day):

```typescript
const event = await conductor.getEvent(eventId);
const thread = await conductor.listEvents({
  name: "slack.message",
  where: { channel: "C1", threadTs: "1.0" },
  order: "desc",
  limit: 20,
});
const count = await conductor.countEvents({ name: "slack.message", where: { channel: "C1" } });
```

See [`conductor.listEvents()`](../api/conductor.md#conductorlistevents).

From SQL, pass the key as `p_dedupe_key`: `pgconductor.emit_event('slack.mentioned', payload, p_dedupe_key := 'slack:' || event_id)`.

Each event is stored as an internal dispatch execution. Destination inserts are atomic within one database statement. If dispatch retries before the source execution completes, it re-evaluates current subscriptions: existing deliveries are deduplicated, but newly registered subscriptions may receive additional deliveries. Handlers should be prepared for at-least-once delivery. Only orchestrators whose conductor has `events` configured dispatch events.

### Emitting from Database Triggers

Postgres Conductor does not create or manage triggers on application tables. If a database change should emit an event, define the trigger in your own migrations and call `pgconductor.emit_event()`:

```sql
create function app.emit_user_created()
returns trigger
language plpgsql
as $$
begin
  perform pgconductor.emit_event('user.created', to_jsonb(new));
  return new;
end;
$$;

create trigger emit_user_created
after insert on app.users
for each row execute function app.emit_user_created();
```

Because `emit_event()` inserts the dispatch execution in the current transaction, emission is committed or rolled back with the database change.

### Event Filters

Declare top-level scalar fields as filterable, then register typed predicates on handlers:

```typescript
const orderChanged = defineEvent({
  name: "order.changed",
  payload: z.object({
    status: z.string(),
    region: z.string(),
    amount: z.number(),
    note: z.string().optional(),
  }),
  filterable: ["status", "region", "amount", "note"],
});

conductor.createTask(
  { name: "handle-paid-us-orders" },
  {
    event: "order.changed",
    filter: {
      status: ["paid", "trial"],
      region: [{ prefix: "us-" }],
      amount: [{ numeric: [">=", 10, "<", 100] }],
      note: [{ exists: false }],
    },
  },
  async (event, ctx) => {
    // Both fields matched; values within one field are alternatives.
  }
);
```

Fields are combined with AND and alternatives within a field with OR. Supported alternatives are:

- a string, number, boolean, or `null` for type-sensitive equality;
- `{ prefix: "literal" }` for a literal string prefix (`%`, `_`, and `\\` have no special meaning);
- `{ numeric: [">=", 10, "<", 100] }` for a one- or two-bound numeric range;
- `{ exists: true }` or `{ exists: false }` for field presence;
- `{ "anything-but": value }` for one atomic scalar exclusion.

Missing fields differ from JSON `null`. An `anything-but` predicate must be the field's only alternative. Filters are compiled into flat typed terms: alternatives for one field are ORed, while SQL requires every distinct filter field to match. Exact, prefix, and numeric-range terms use operator-specific indexes; presence and exclusions are evaluated set-wise in the same query. A filter may contain up to 8 fields and 4 alternatives per field; literal prefixes are limited to 64 characters.

### Field Selection

For large events, you can select only specific fields to reduce payload size:

```typescript
conductor.createTask(
  { name: "log-user-id" },
  { event: "user.created", fields: "userId" },
  async (event, ctx) => {
    // event.payload only contains { userId: string }
    ctx.logger.info("User created:", event.payload.userId);
  }
);
```

## Waiting for Events in a Task

A running task can also wait for a custom event. `ctx.waitForEvent()` subscribes and suspends
in one call, so it only sees events emitted after it has been registered:

```typescript
const payment = await ctx.waitForEvent("payment", {
  event: paymentReceived,
  filter: { orderId: [orderId] },
  timeout: "1h",
});
```

When the event is a response to something the task does itself, such as posting an approval
request, subscribe before the side effect and wait after it. Otherwise a fast response could
be emitted before the wait is registered and be missed:

```typescript
const subscription = await ctx.subscribe("approval", {
  event: approvalDecided,
  filter: { approvalId: [approvalId] },
});
await ctx.step("post-card", () => postApprovalCard(approvalId));
const decision = await subscription.wait({ timeout: "24h" });
```

A matching event emitted after `subscribe()` resolves is kept for `wait()`, even if the task
is still running. The timeout starts at `wait()`. See [ctx.subscribe()](../api/task-context.md#ctxsubscribe).

To wait for whichever of several events comes first, subscribe to each and pass the
subscriptions to `ctx.waitForAny()`. It returns the one that received an event first, or
`{ key: "timeout" }`:

```typescript
const reply = await ctx.subscribe("reply", {
  event: threadReplied,
  filter: { interactionId: [interactionId] },
});
const winner = await ctx.waitForAny(
  "approval-or-reply",
  { decision: subscription, reply },
  { timeout: "24h" },
);
```

The other subscriptions are removed when one wins. See
[ctx.waitForAny()](../api/task-context.md#ctxwaitforany).

## Listening for Events

A wait receives one event. An execution that should receive every matching event for a while,
such as an [actor](../task-execution/actors.md) that follows a conversation, listens instead.
`ctx.listen()` registers a listen under a name with the same filters as triggers, and each
matching event arrives as a [signal](../task-execution/signals.md) named after the event, with the
event's payload and its id as the signal id:

```typescript
ctx.onSignal("chat.message", (payload, { id }) => handle(id, payload));
await ctx.listen("thread", { event: chatMessage, filter: { threadId: [threadId] } });

// later, in this or another activation
await ctx.unlisten("thread");
```

- A listen lasts across attempts and activations until `ctx.unlisten()` or the end of the
  execution. A signal wakes an idle actor, so a listening actor sleeps until its events arrive
- Listens end with their execution: once it completes, fails or is cancelled, they are removed,
  and reads no longer return them
- Events emitted after `listen()` resolves reach it. An event that matches several listens of one
  execution arrives once, and the handler's second argument names them all (`listens`)
- Listening again under a name replaces its listen, unless event, filter and `exclusive` stay the
  same
- `signalWithStart({ listen })` registers listens by name when it starts the execution, so events
  emitted right after the start reach it before its first activation

### Exclusive Listens

An exclusive listen holds its name: while an open execution of the task listens exclusively under
a name, no other execution of the task can. Use it for "one execution per conversation":

```typescript
try {
  await conductor.signalWithStart({
    task: "conversation",
    key: workerId,
    signal: { name: "start", id: `start:${workerId}` },
    listen: { [threadKey]: { event: chatMessage, filter: { threadId: [threadId] }, exclusive: true } },
  });
} catch (error) {
  if (!(error instanceof ListenHeldError)) throw error;
  // error.heldBy is the execution that follows the conversation
  await conductor.signal(error.heldBy, { name: "message", id: requestId, payload });
}
```

- A refused `ctx.listen()` or `signalWithStart()` throws a `ListenHeldError` with the listen's name
  (`listen`) and the execution that holds it (`heldBy`), and writes nothing: `signalWithStart()`
  starts no execution, `ctx.listen()` adds no listen
- The check is atomic: of executions listening under a name at once, exactly one holds it
- The holder may listen again under its name. An execution that ended holds no name
- Only exclusive listens hold names: a listen without `exclusive` under the same name is neither
  refused nor refuses others

A trigger with `unlistened: true` fires only for the events no execution listens for, for example
to route an event to whoever handles it, and the rest to a default handler:

```typescript
conductor.createTask(
  { name: "route-message" },
  { event: "chat.message", unlistened: true },
  async (event) => startConversation(event.payload),
);
```

Every event goes one way: to the executions listening for it, or to the `unlistened` triggers.
An event whose listeners all end while it is dispatched goes to the triggers, and one delivered to
a listener never goes to them, even when the dispatch is retried after the listener ended.

`conductor.getExecution()`, `listExecutions()` and `ctx.listens` read the names of an
execution's listens, in the order they were created, so others can see what it follows without
copying the names into its state. `conductor.listListeners()` finds the open executions an event
would reach, with the names of their listens it matches (`matched`), without emitting it:

```typescript
const listeners = await conductor.listListeners({
  event: "chat.message",
  payload: { threadId: "1" },
  task: { name: "conversation" }, // optional
});
// [{ id, taskKey, key, payload, state, listens: ["thread", "all"], ..., matched: ["thread"] }]
```

Listens are matched when the event is dispatched, together with triggers and waits. The
dispatcher stores the matched events as signals in a statement of its own, which locks the
listening executions in one go, so it never waits on them while holding the waiting ones.

## Multiple Triggers

Tasks can respond to multiple trigger types:

```typescript
const flexibleTask = conductor.createTask(
  { name: "flexible-task" },
  [
    { invocable: true },
    { cron: "0 * * * *", name: "hourly" },
    { event: "user.created" },
  ],
  async (event, ctx) => {
    // Discriminate based on event.name
    if (event.name === "pgconductor.invoke") {
      // Manually invoked
      const payload = event.payload;
    } else if (event.name === "hourly") {
      // Cron-triggered by "hourly" schedule
    } else if (event.name === "user.created") {
      // Custom event
      const { userId, email, name } = event.payload;
    }
  }
);
```

## What's Next?

- [Retries and Steps](retries-and-steps.md) - Handle retries safely with steps
- [Child Invocation](child-invocation.md) - Invoke other tasks from within a task
- [Cron Scheduling](../task-execution/cron.md) - Learn more about cron syntax and dynamic schedules
