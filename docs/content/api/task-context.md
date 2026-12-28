# Task Context API

The task context (`ctx`) provides methods and properties available inside task handlers.

## ctx.step()

Run a callback and save its result under the step name:

```typescript
const result = await ctx.step(
  stepName: string,
  fn: (ctx) => Promise<T>
): Promise<T>
```

**Example:**

```typescript
const task = conductor.createTask(
  { name: "multi-step" },
  { invocable: true },
  async (event, ctx) => {
    const data = await ctx.step("fetch", async () => {
      return await fetchData();
    });

    const processed = await ctx.step("process", async () => {
      return processData(data);
    });

    return { result: processed };
  }
);
```

**Behavior:**
- First call: Executes `fn`, then saves its result in the database
- Later calls (retries and resumes): Return the saved result without executing `fn`
- `fn` runs again if the attempt ends before its result is saved, for example when it throws or the worker crashes after its side effect. Pass idempotency keys to external services (see [What Steps Guarantee](../crafting-tasks/retries-and-steps.md#what-steps-guarantee))
- Step names must be unique within a task execution
- `fn` gets a `ctx` of its own. If it calls `ctx`, it must use that one: see [Callbacks Get Their Own ctx](#callbacks-get-their-own-ctx)

## Callbacks Get Their Own ctx

The callbacks of `ctx.step()`, `ctx.onSignal()` and `ctx.onSettled()` get a `ctx` as their last argument. Name it `ctx`, so it hides the outer one:

```typescript
await ctx.step("export", async (ctx) => {
  for (const page of pages) {
    await exportPage(page);
    await ctx.checkpoint(); // stops here on shutdown
  }
});

ctx.onSignal("expire", async (payload, info, ctx) => {
  await ctx.step("close", () => closeSession());
});
```

It is a full task context of the same execution: the same step names, state, conductor `context` and middleware additions. Only one thing differs. A call that ends the attempt, such as `ctx.sleep()`, or `ctx.step()` while the worker stops, never returns, so the callback never does either. The callback's own `ctx` tells the worker which callback that is.

- **With the outer `ctx`**, the worker keeps waiting for the callback. The execution then holds its slot, and `orchestrator.stop()` hangs, until `timeoutMs` passes. Without a timeout it never ends
- **An error is logged** when a callback calls the outer `ctx` before its first `await`, and when the worker still waits for a callback 10 seconds after the attempt ended
- **Pass it on:** functions and services a callback calls must use its `ctx` too. One that middleware built with the outer `ctx` still uses that one, so build it again for the callback's `ctx`
- **In nested callbacks**, use the innermost `ctx`. When a step inside a signal handler ends the attempt, the handler ends with it
- **Code beside a callback**, such as work that goes on while signal handlers run, uses the outer `ctx`
- A step that ended the attempt is not saved, so it runs again from its start
- `ctx.untilIdle()` gives its callback no `ctx`: the caller waits for the callback, so both use the same one. The callback of `ctx.updateState()` only computes the state and must not call `ctx`

## ctx.sleep()

Pause execution for a duration:

```typescript
await ctx.sleep(
  stepName: string,
  duration: DurationInput // milliseconds, or a string such as "15s", "15m", "1h" or "1d"
): Promise<void>
```

**Example:**

```typescript
const task = conductor.createTask(
  { name: "delayed-task" },
  { invocable: true },
  async (event, ctx) => {
    await ctx.step("step1", () => doWork());

    await ctx.sleep("pause", "1h");

    await ctx.step("step2", () => moreWork());
  }
);
```

**Behavior:**
- Task hangs up (releases worker)
- Resumes after duration expires
- The handler runs again from the start: steps return their saved results and this sleep returns at once

## ctx.waitForEvent()

Wait durably for the next matching custom event. The event must belong to the Conductor's
runtime `events` catalog. Filters use the same typed operators and matching semantics as
event-triggered tasks. The subscription is persisted before the worker is released, so a restart
does not lose the wait.

```typescript
const event = await ctx.waitForEvent("payment", {
  event: paymentReceived,
  filter: { orderId: [orderId] },
  timeout: 60_000,
});
// event.name and event.payload are typed from paymentReceived
```

A matching event is delivered once and cached by the step key. The subscription becomes active
when registration commits; earlier events do not satisfy the wait. If the timeout wins,
`WaitForEventTimeoutError` is thrown. An event and the timeout never both win: the first one
recorded for the step key is final.

To wait for an event caused by your own side effect, use `ctx.subscribe()` so the
subscription is active before the side effect runs. To wait for the first of several
events, use `ctx.waitForAny()`.

## ctx.subscribe()

Subscribe to a custom event without suspending, then wait for it later:

```typescript
const subscription = await ctx.subscribe(
  stepKey: string,
  options: { event: EventDefinition, filter?: Filter }
): Promise<EventSubscription>

await subscription.wait(options?: { timeout?: DurationInput })
```

**Example:**

```typescript
const subscription = await ctx.subscribe("approval", {
  event: approvalDecided,
  filter: { approvalId: [approvalId] },
});
await ctx.step("post-card", () => postApprovalCard(approvalId));
const decision = await subscription.wait({ timeout: "24h" });
```

**Behavior:**
- The subscription is active once `subscribe()` resolves. The execution keeps running.
- One matching event emitted after that is stored under the step key, even while the
  execution is still running or retrying. Events emitted before `subscribe()` do not match.
- `wait()` returns the stored event immediately, or suspends like `ctx.waitForEvent()` until a
  matching event arrives. It throws `WaitForEventTimeoutError` if the timeout wins.
- The timeout starts when `wait()` is first called, not at `subscribe()`.
- The subscription is memoized by the step key: retries and resumes reuse it rather than
  creating a new one. `ctx.waitForEvent(stepKey, ...)` with the same key is equivalent to
  `wait()`.

## ctx.waitForAny()

Wait for whichever of several subscriptions receives an event first, an execution settles first, a signal arrives, or a timeout:

```typescript
const winner = await ctx.waitForAny(
  stepKey: string,
  branches: Record<
    string,
    | EventSubscription
    | { execution: string, task?: { name: string, queue?: string } }
    | SignalBranch<T> // { signal: string }
  >,
  options?: { timeout?: DurationInput }
): Promise<
  | { key: string, event }
  | { key: string, outcome: ExecutionOutcome }
  | { key: string, signal: { id: string, name: string, payload: T } }
  | { key: "timeout" }
>
```

**Example:**

```typescript
const decision = await ctx.subscribe("decision", {
  event: approvalDecided,
  filter: { approvalId: [approvalId] },
});
const reply = await ctx.subscribe("reply", {
  event: threadReplied,
  filter: { interactionId: [interactionId] },
});
await ctx.step("post-card", () => postApprovalCard(approvalId));

const winner = await ctx.waitForAny("approval-or-reply", { decision, reply }, { timeout: "24h" });

if (winner.key === "decision") {
  // winner.event is typed as the approvalDecided event
} else if (winner.key === "reply") {
  // winner.event is typed as the threadReplied event
} else {
  // winner.key === "timeout"
}
```

An `{ execution: id }` branch wins when that execution settles, with the same outcome as
[`ctx.waitForResult()`](#ctxwaitforresult):

```typescript
const { id: toolId } = await ctx.invoke("start-tool", { name: "run-tool" }, input);
const click = await ctx.subscribe("click", { event: buttonClicked, filter: { toolId: [toolId] } });

const winner = await ctx.waitForAny("tool-or-click", { tool: { execution: toolId }, click }, { timeout: "1h" });
if (winner.key === "tool") {
  // winner.outcome: { status: "completed", result } | { status: "failed", error } | { status: "cancelled", reason }
}
```

A `{ signal: name }` branch wins when this execution receives a signal with that name, so a
long-running execution can wait for its next input instead of ending. The wait does not consume
the signal: [`ctx.onSignal()`](../task-execution/signals.md) handlers still receive it.

```typescript
ctx.onSignal("input", (payload, { id }) => saveInput(id, payload));

for (let n = 0; ; n++) {
  await processSavedInputs(ctx, n);
  const winner = await ctx.waitForAny(
    `idle:${n}`,
    { input: { signal: "input" }, tool: { execution: toolId } },
    { timeout: "1h" },
  );
  if (winner.key !== "input") break;
  // winner.signal: { id, name, payload } of the signal that won
}
```

The payload is memoized with the winner, so a replay returns it. It is typed by the task's
declaration of the signal and parsed with its schema; a payload that does not match throws (see
[Typed Signals](../task-execution/signals.md#typed-signals)).
Annotate a branch as `SignalBranch<T>` to type another; it is not checked, like the type of a
`ctx.onSignal<T>()` handler. Otherwise the payload is a `JsonValue`, and `null` for a signal
sent without one:

```typescript
const decision: SignalBranch<{ status: "approved" | "rejected"; by: string }> = {
  signal: "decision",
};
const winner = await ctx.waitForAny("decided", { decision, withdrawn: { signal: "withdrawn" } });
if (winner.key === "decision") {
  // winner.signal.payload: { status: "approved" | "rejected"; by: string }
}
```

**Behavior:**
- Each value is a subscription from `ctx.subscribe()`, an `{ execution: id }` branch or a
  `{ signal: name }` branch, and `winner.key` is the name you gave it in the object. Execution
  and signal branches are registered by `waitForAny()` itself and memoized under the step key
  `<stepKey>:<name>`.
- A signal branch wins at once when the execution holds a signal with that name whose
  `ctx.onSignal()` handler has not returned yet, including one stored before the call. Otherwise
  the next signal with that name wakes the execution. No signal handler starts from the call
  until the wait has registered, so only a signal handled before the call does not count.
- A signal stays undelivered until a handler for its name returns, so register a handler for
  every signal branch: without one, the signal wins every later wait at once.
- Add `task` to an execution branch to type `winner.outcome.result` by that task's return type.
  An execution of another task is then not found.
- Exactly one branch wins. One that already holds an event or outcome wins without suspending,
  including an execution that settled before the call. If several do, the one stored first
  wins, and ties go to the one listed first. Otherwise the execution suspends until the first
  matching event, settlement or signal.
- Losing executions keep running; the wait never cancels them.
- The timeout starts when `waitForAny()` is first called. When it wins, the result is
  `{ key: "timeout" }` instead of an error, so `timeout` cannot be used as a name. An event or
  outcome after the timeout does not win, even when the task resumes later.
- At least one branch must be open: a race whose branches are all closed by an earlier
  `waitForAny()` or already timed out, or one without branches, throws
  `waitForAny "<stepKey>" has no open branch`.
- When the wait settles, all of the subscriptions are removed. Calling `wait()` on one that did
  not win throws, unless its event arrived before the wait settled.
- The result is memoized by the step key, so retries and resumes return the same winner.

## ctx.emit()

Emit a typed custom event from a task:

```typescript
const eventId = await ctx.emit(
  "event-name",
  { /* event payload */ },
  options?: {
    dedupe_key?: string,
    metadata?: Metadata | ((metadata: Metadata | undefined) => Metadata),
  }
);
```

The event, and the executions it triggers, inherit `ctx.metadata` unless `metadata` overrides it
for this event. A function receives the current metadata; the result is validated against the
Conductor's `metadata` schema.

Emits are not memoized, so a retried attempt emits again. Pass a `dedupe_key` derived from the
execution's input to emit once across attempts: repeating it for the same event name emits nothing
and returns the original event ID. Keys are scoped per event name and remembered for 1–2 days after
the event was dispatched. See [Deduplicating Emits](../crafting-tasks/triggers.md#deduplicating-emits).

## ctx.invokeAndWait()

Invoke a child task and wait for result:

```typescript
const result = await ctx.invokeAndWait(
  stepName: string,
  taskRef: { name: string, queue?: string },
  payload: TPayload,
  options?: {
    timeout?: DurationInput, // milliseconds, or a string such as "30s"
    group?: string,
    priority?: number, // defaults to the priority of this execution
    metadata?: Metadata | ((metadata: Metadata | undefined) => Metadata),
  }
): Promise<TResult> // inferred from the task's return type
```

**Example:**

```typescript
const parent = conductor.createTask(
  { name: "parent" },
  { invocable: true },
  async (event, ctx) => {
    const childResult = await ctx.invokeAndWait(
      "call-child",
      { name: "child-task" },
      { input: event.payload.value },
      { timeout: "30s" }
    );

    return { final: childResult.output + 10 };
  }
);
```

**Behavior:**
- Creates child execution
- Parent hangs up and waits
- Returns child's result, memoized by the step name
- Throws if the timeout elapses first; the child is cancelled. The timeout is memoized by the
  step name, so retries and resumes throw it again instead of invoking the child again.
  `timeout: 0` times out at once; omit `timeout` to wait indefinitely
- If the child fails permanently or is cancelled, the parent fails permanently with
  `Child execution failed: <error>` without running its handler again, so a `catch` around
  `invokeAndWait()` does not see it. Use `ctx.invoke()` and
  [`ctx.waitForResult()`](#ctxwaitforresult) to handle a failed child as a value
- The child inherits `ctx.metadata` unless `metadata` overrides it for that child
- The child runs at this execution's [priority](../task-execution/priority.md#child-priority)
  unless `priority` sets its own

## ctx.invoke()

Invoke a task without waiting for it and return the execution ID, and whether this call started
it:

```typescript
const { id, started } = await ctx.invoke(
  stepName: string,
  taskRef: { name: string, queue?: string },
  payload: TPayload,
  options?: {
    dedupe_key?: string,
    metadata?: Metadata | ((metadata: Metadata | undefined) => Metadata),
    run_at?: Date,
    priority?: number,
    group?: string,
    cancelWithParent?: boolean,
    onSettled?: { signal: { task: { name: string, queue?: string }, key: string } },
  }
): Promise<{ id: string, started: boolean }>
```

**Example:**

```typescript
const intake = conductor.createTask(
  { name: "intake" },
  { invocable: true },
  async (event, ctx) => {
    const { id: handoffId } = await ctx.invoke("handoff", { name: "support-flow" }, event.payload);
    return { handoffId };
  }
);

// elsewhere
const result = await conductor.waitForResult({ name: "support-flow" }, handoffId);
```

**Behavior:**
- Creates the execution and memoizes its ID, and whether it started it, under the step name in
  one statement, so retries and resumes return the same ID and `started`
- The execution is independent: this task does not wait for it, its failure does not fail this
  task, and cancelling this task does not cancel it
- With `cancelWithParent: true`, the execution is cancelled with this task's reason when this task
  is cancelled or fails permanently, in any state and transitively for executions it started the
  same way. One that completed first stays completed. The link is set only when this call starts
  the execution
- With `onSettled: { signal: { task, key } }`, the open execution of `task` holding `key` gets a
  `pgconductor.settled` signal (`SettledSignal`: `executionId`, `taskKey`, `status`, `result`,
  `error`) once the execution completes, fails permanently or is cancelled, so an
  [actor](../task-execution/actors.md) learns of it without waiting; it receives the signal with
  [`ctx.onSettled()`](#ctxonsettled). See
  [Telling an Actor When It Settles](../crafting-tasks/child-invocation.md#telling-an-actor-when-it-settles).
  Set only when this call starts the execution
- `dedupe_key` defaults to a key derived from this execution and the step name. Pass your own to
  reconnect to an execution: if one of the task already holds the key, its ID is returned with
  `started: false`, and nothing is started or updated
- The execution inherits `ctx.metadata` unless `metadata` overrides it
- Wait for it with [`ctx.waitForResult()`](#ctxwaitforresult) or an `{ execution: id }` branch of
  `ctx.waitForAny()`, or read it by ID with `conductor.getExecution()`

## ctx.waitForResult()

Wait until an execution settles and return its outcome as a value:

```typescript
const outcome = await ctx.waitForResult(
  stepKey: string,
  taskRef?: { name: string, queue?: string },  // optional, types the result
  executionId: string,
  options?: { timeout?: DurationInput }
): Promise<
  | { status: "completed", result: TResult }
  | { status: "failed", error: string }
  | { status: "cancelled", reason: string }
  | { status: "timeout" }
>
```

**Example:**

```typescript
const { id } = await ctx.invoke("start-tool", { name: "run-tool" }, input);
await ctx.step("announce", () => postMessage("Tool started"));

const outcome = await ctx.waitForResult("tool-result", { name: "run-tool" }, id, { timeout: "24h" });
if (outcome.status === "completed") {
  // outcome.result
} else if (outcome.status === "timeout") {
  // the tool is still running
}
```

**Behavior:**
- Works for any execution ID, typically one started with `ctx.invoke()` or `conductor.invoke()`.
- The task suspends until the execution settles. Whatever ends the execution wakes it in the
  same transaction: a completion, a failure after the last retry, a cancellation while pending
  or running, and the removal of a pending schedule execution (`cancelled` with reason `Schedule removed`). Dropping the queue
  of the execution does not wake it.
- A failed or cancelled execution never fails the waiting task; the outcome is the value.
  `failed` carries the last error and `cancelled` the cancellation reason.
- An execution that already settled returns at once without suspending.
- The timeout starts at the first call and resolves to `{ status: "timeout" }`. The execution
  keeps running. An outcome after the timeout resolves to `{ status: "timeout" }` too, even when
  the task resumes later.
- The outcome is memoized by the step key, so retries and resumes return it even after the
  execution has been removed by retention. It is a `ctx.waitForAny()` with one branch named
  `result`, so it also uses the step key `<stepKey>:result`.
- Throws if the execution does not exist when the wait starts, including one already removed by
  retention. A wait that started before the removal still receives the outcome.
- With a task, the result is typed by its return type and an execution of another task is not
  found. Without one, `ctx.waitForResult<TResult>(stepKey, executionId)` types the result as
  `TResult`. Neither validates the result.

## ctx.onSignal()

Listen for signals by name. Signals stored before the handler started are delivered first, in order. A signal handler that throws fails the attempt. See [Signals](../task-execution/signals.md).

```typescript
ctx.onSignal("input", async (payload, { id, name, listens }, ctx) => {
  await ctx.step(`input:${id}`, () => handleInput(payload));
});
```

The third argument is the handler's own `ctx`, which it must use instead of the outer one. See [Callbacks Get Their Own ctx](#callbacks-get-their-own-ctx).

`listens` names the execution's [listens](../crafting-tasks/triggers.md#listening-for-events) that the event the signal delivers matched, in the order they were created; it is empty for a signal that did not come from a listen.

The payload of a signal the task declares is parsed with its schema, and the handler receives the schema's output; one that does not match is logged as an error and skipped. Other names, such as the event names of `ctx.listen()`, take any `JsonValue`. `ctx.onSignal<T>()` types the payload as `T` without a check. See [Typed Signals](../task-execution/signals.md#typed-signals).

## ctx.onSettled()

Receive the outcomes of executions started with `onSettled: { signal: { task, key } }` naming this execution's task and key, as `SettledSignal`s (`executionId`, `taskKey`, `status`, `result`, `error`). The `onSettled` option of [`ctx.invoke()`](#ctxinvoke) and `conductor.invoke()` sends the signal; `ctx.onSettled()` receives it. See [Telling an Actor When It Settles](../crafting-tasks/child-invocation.md#telling-an-actor-when-it-settles).

```typescript
ctx.onSettled(async ({ executionId, status, result, error }, { id }, ctx) => {
  await ctx.step(`report:${executionId}`, () => report(status, result, error));
});
```

- A shorthand for `ctx.onSignal(SETTLED_SIGNAL, handler)`, with the payload checked as a `SettledSignal`: one that is not is logged as an error and counts as delivered without reaching the handler
- Both register the handler of `pgconductor.settled`, so use one of them; registering both throws
- `ctx.onSettled<T>()` types `result` as `T` without a check
- `SETTLED_SIGNAL` names the signal for a `{ signal: SETTLED_SIGNAL }` branch of `ctx.waitForAny()`

## ctx.untilIdle()

Wait until `fn` resolves while no signal is delivered, then stop delivering signals to this attempt. Before each call of `fn` it waits for a running signal handler and for signals already read, so `fn` never sees a handler half done. `fn` runs again whenever a handler started while it ran. A handler must not wait for something only `fn` does, or neither ever finishes. Signals stored later stay undelivered: they re-queue the execution when it completes, or start an actor's next activation. See [Actors](../task-execution/actors.md#going-idle).

```typescript
await ctx.untilIdle(() => session.waitUntilIdle());
await session.close(); // no signal handler runs any more
```

## ctx.setAlarm()

Only in an [actor](../task-execution/actors.md): wake it at `at` once the activation returned, unless a signal wakes it earlier. Each activation sets its own alarm; `null`, the default, sleeps until a signal.

```typescript
ctx.setAlarm(new Date(Date.now() + 60 * 60 * 1000));
```

An alarm does not reach a running activation; a [delayed signal](../task-execution/signals.md#delayed-signals) does.

## ctx.complete()

Complete this execution with `result` and hang up. The result is typed by the task's `returns` and validated like a returned one; a task without `returns` completes without one. It is how an [actor](../task-execution/actors.md#ending-an-actor) ends, also from a signal handler or within `ctx.untilIdle()`. The execution completes for good: waiters receive the result, its listens end, and undelivered signals do not re-queue it.

```typescript
ctx.complete(result: Returns): Promise<never>

ctx.onSignal("stop", async (payload, info, ctx) => {
  await ctx.complete({ summary: "stopped" });
});
```

## ctx.listen()

Receive the events that match a filter as signals named after the event, until `ctx.unlisten()` or the end of the execution. The signal's payload is the event's, its id the event's id, and `listens` the names of the listens it matched. Listening again under a name replaces its listen, unless event, filter and `exclusive` stay the same. Not memoized; it hangs up when the attempt no longer holds the execution. See [Listening for Events](../crafting-tasks/triggers.md#listening-for-events).

```typescript
ctx.onSignal("chat.message", (payload, { id }) => handle(id, payload));
await ctx.listen("thread", { event: chatMessage, filter: { threadId: [threadId] } });
```

With `exclusive: true`, the name is held among the open executions of this task: while another one holds it, the call throws a `ListenHeldError` (`listen`, `heldBy`: the holder's execution ID) and listens for nothing. See [Exclusive Listens](../crafting-tasks/triggers.md#exclusive-listens).

```typescript
await ctx.listen(threadKey, { event: chatMessage, filter: { threadId: [threadId] }, exclusive: true });
```

## ctx.unlisten()

Remove the listen with this name, if there is one.

```typescript
await ctx.unlisten("thread");
```

`ctx.listens` reads the names of the execution's listens.

## ctx.setState()

Replace what this execution tells others about itself, a JSON object or `null`. [`conductor.getExecution()`](conductor.md#conductorgetexecution) and `listExecutions()` return it. The write happens at once and is not memoized, so a replay writes again; it hangs up when the attempt no longer holds the execution. `ctx.state` reads it back.

With a [state schema](../crafting-tasks/defining-tasks.md#execution-state), the state is typed and validated: an invalid state throws with its issues and writes nothing, and the schema's output is written. `null` clears the state. State writes of an attempt run one after another, so `setState()` waits for the `updateState()` calls started before it.

```typescript
await ctx.setState({ status: "waiting", topics: ["billing"] });
```

## ctx.updateState()

Apply `fn` to the current state and write what it returns, like `ctx.setState()`; returning `undefined` writes nothing. Returns the state written (the schema's output), or `undefined` if nothing was written.

```typescript
const state = await ctx.updateState((state) => ({
  status: "busy",
  topics: [...(state?.topics || []), topic],
}));
```

The state writes of an attempt run one after another, in the order they were called: each `fn` sees the state the previous write left, so concurrent callers, such as signal handlers and tool calls running at once, do not lose updates. `fn` may be async; if it throws, or its result is invalid, the call rejects, nothing is written and later writes still run. `fn` must not write the state itself (`setState()` or `updateState()`), since that write waits for `fn`. Like `setState()`, it is not memoized and writes again on a replay.

## ctx.sendSignal()

Send a signal to an execution by ID, or to the non-terminal execution of a task that holds a key, like [`conductor.signal()`](conductor.md#conductorsignal). Idempotent by signal id. Returns `false` if the execution is completed, failed, cancelled or unknown, or no non-terminal execution holds the key. It starts nothing, so it takes no `metadata`. With `at`, the signal is [delivered at that time](../task-execution/signals.md#delayed-signals).

```typescript
await ctx.sendSignal(executionId, { name: "input", id: "report-1", payload });
await ctx.sendSignal({ task: { name: "session" }, key: threadKey }, { name: "stop", id: "stop-1" });
await ctx.sendSignal({ task: { name: "session" }, id: executionId }, { name: "input", id: "report-2", payload });
// delivered at expiresAt, also to this execution while it runs
await ctx.sendSignal(ctx.executionId, { name: "expire", id: `expire:${expiresAt.toISOString()}` }, { at: expiresAt });
```

With the task, the payload is typed and checked like [`conductor.signal()`](conductor.md#conductorsignal)'s.

## ctx.signalWithStart()

Like `conductor.signalWithStart()`, and validates `state` and checks the signal's payload against the target task's schemas the same way. Sends the signal and memoizes the execution ID and whether it started the execution under the step key in one statement, so retries and resumes return the same `{ id, started }`, also after the execution completed. An execution it starts inherits this execution's metadata unless `metadata` overrides it, as for `ctx.invoke()`. `metadata` applies only when the call starts the execution: a running one keeps its metadata.

```typescript
const { id: sessionId, started } = await ctx.signalWithStart("start-session", {
  task: "session",
  key: threadKey,
  signal: { name: "input", id: messageId, payload },
  metadata: (metadata) => ({ ...metadata, replyTo: threadKey }), // optional
});
```

## Reads

A task reads executions, listeners and events like the conductor, typed the same way by its task catalog: [`getExecution()`](conductor.md#conductorgetexecution), [`listExecutions()`](conductor.md#conductorlistexecutions), [`getSteps()`](conductor.md#conductorgetsteps), [`listListeners()`](conductor.md#conductorlistlisteners), [`getEvent()`](conductor.md#conductorgetevent), [`listEvents()`](conductor.md#conductorlistevents) and [`countEvents()`](conductor.md#conductorlistevents). A read is aborted with the attempt.

```typescript
const request = await ctx.getExecution({ task: { name: "request" }, dedupeKey: requestId });
const workers = await ctx.listListeners({ event: "chat.message", payload, task: { name: "session" } });
```

Reads are not memoized: a replay reads the current rows again. When what a read returns decides what a durable step does, read inside that step.

## ctx.checkpoint()

Stop the handler here if `ctx.signal` is aborted or the task is outside its time window:

```typescript
await ctx.checkpoint(): Promise<void>
```

**Example:**

```typescript
const task = conductor.createTask(
  { name: "delete-old-data", window: ["02:00", "04:00"] },
  { invocable: true },
  async (event, ctx) => {
    let hasMore = true;

    while (hasMore) {
      hasMore = await deleteBatch(1000); // safe to repeat

      await ctx.checkpoint(); // stop here on shutdown or when the window closes
    }
  }
);
```

**Behavior:**
- Returns at once while `ctx.signal` is not aborted and the task is inside its time window
- Otherwise stops the handler. On shutdown or outside the window, the execution is released and
  runs again later; on cancellation or timeout, it ends like any cancelled or timed-out attempt
- Saves nothing: a released execution runs its handler again from the start, so the work since
  the last saved step repeats. Use `ctx.step()` for results that must not be recomputed
- `ctx.step()` checks the same before each step

## ctx.schedule()

Dynamically schedule a cron task. Not memoized: a retried or resumed attempt that reaches it
schedules again, which replaces the pending execution of `scheduleName`:

```typescript
await ctx.schedule(
  taskRef: { name: string, queue?: string },
  scheduleName: string,
  cronOptions: {
    cron: string,
    priority?: number,
    group?: string,
    metadata?: TMetadata | ((metadata: TMetadata | undefined) => TMetadata)
  },
  payload?: TPayload
): Promise<void>
```

Every occurrence runs with the payload, priority, group and metadata of the schedule. Metadata
defaults to this execution's metadata; `metadata` overrides it as for `ctx.invoke()`. A function
runs once, when scheduling. Scheduling `scheduleName` again replaces them for the pending and
later occurrences; an occurrence that already started keeps its own, also while it sleeps or waits.

**Example:**

```typescript
await ctx.schedule(
  { name: "report-task" },
  "user-123-daily",
  { cron: "0 9 * * *" },
  { userId: "123" }
);
```

## ctx.unschedule()

Remove a dynamic cron schedule. Not memoized: a retried or resumed attempt that reaches it removes
the schedule again:

```typescript
await ctx.unschedule(
  taskRef: { name: string, queue?: string },
  scheduleName: string
): Promise<void>
```

**Example:**

```typescript
await ctx.unschedule(
  { name: "report-task" },
  "user-123-daily"
);
```

## ctx.logger

Built-in logger:

```typescript
ctx.logger.info(message: string, ...args: unknown[]): void
ctx.logger.error(message: string, ...args: unknown[]): void
ctx.logger.debug(message: string, ...args: unknown[]): void
ctx.logger.warn(message: string, ...args: unknown[]): void
```

**Example:**

```typescript
ctx.logger.info("Processing order", { orderId: "123" });
ctx.logger.error("Failed to process", error);
```

## ctx.signal

AbortSignal for cancellation:

```typescript
ctx.signal: AbortSignal
```

**Example:**

```typescript
const task = conductor.createTask(
  { name: "cancellable" },
  { invocable: true },
  async (event, ctx) => {
    for (const item of items) {
      if (ctx.signal.aborted) {
        throw new Error("Task was cancelled");
      }
      await processItem(item);
    }
  }
);
```

## ctx.metadata

Readonly metadata of the current execution, typed by the Conductor's `metadata` schema:

```typescript
ctx.metadata: Readonly<Metadata> | undefined
```

Children, emitted events and dynamic schedules created from this execution inherit it. See
[Execution Metadata](../crafting-tasks/execution-metadata.md).

## ctx.state

The state of the current execution: the last `ctx.setState()` or `ctx.updateState()`, also of an earlier attempt or activation, or the `state` that `signalWithStart()` started it with. `null` without one. Typed by the task's [state schema](../crafting-tasks/defining-tasks.md#execution-state), any JSON object without one, and read as stored.

```typescript
ctx.state: Readonly<State> | null
```

## ctx.listens

The names of the current execution's [listens](../crafting-tasks/triggers.md#listening-for-events) in the order they were created: the ones it had when the attempt started, including those of earlier attempts or activations and of `signalWithStart({ listen })`, then as this attempt's `ctx.listen()` and `ctx.unlisten()` left them.

```typescript
ctx.listens: readonly string[]
```

## ctx.createdAt

When the current execution was created:

```typescript
ctx.createdAt: Date
```

## ctx.executionId

Current execution ID:

```typescript
ctx.executionId: string
```

**Example:**

```typescript
ctx.logger.info(`Execution ID: ${ctx.executionId}`);
```

## ctx.queue

Queue of the current execution:

```typescript
ctx.queue: string
```

Batch handlers have no `ctx.executionId` or `ctx.queue`; each event carries `event.execution.id`
and `event.execution.queue`.

## Custom Context

You can extend the task context with your own services and utilities.

See [Custom Context](../crafting-tasks/custom-context.md) for details.

## What's Next?

- [Custom Context](../crafting-tasks/custom-context.md) - Extend context with custom services
- [Conductor API](conductor.md) - Task creation and invocation
- [Orchestrator API](orchestrator.md) - Worker management
