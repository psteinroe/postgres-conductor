# Workflows

`pgconductor-js/workflows` lets you write durable workflows in the shape of [Cloudflare Workflows](https://developers.cloudflare.com/workflows/): a class with a `run(event, step)` method, and a binding to create and control its instances. A workflow is an ordinary task underneath, so everything else Postgres Conductor offers still applies to it.

## Defining a Workflow

Define the task as usual. Its payload is the workflow's params, its returns the output:

```typescript
import { Conductor, Orchestrator, defineTask } from "pgconductor-js";
import { WorkflowEntrypoint, workflow, workflowBinding, type WorkflowEvent, type WorkflowStep } from "pgconductor-js/workflows";
import { z } from "zod";

const onboarding = defineTask({
  name: "onboarding",
  payload: z.object({ email: z.string() }),
  returns: z.object({ approvedBy: z.string() }),
});

type Env = { mailer: Mailer };

class Onboarding extends WorkflowEntrypoint<Env, { email: string }, { approvedBy: string }> {
  async run(event: WorkflowEvent<{ email: string }>, step: WorkflowStep) {
    await step.do("send welcome", async () => {
      await this.env.mailer.send(event.payload.email, "Welcome!");
    });

    await step.sleep("give them a day", "1 day");

    const approval = await step.waitForEvent<{ by: string }>("wait for approval", {
      type: "approved",
      timeout: "7 days",
    });

    await step.do(
      "activate",
      { retries: { limit: 10, delay: "30 seconds", backoff: "exponential" }, timeout: "5 minutes" },
      () => activate(event.instanceId),
    );

    return { approvedBy: approval.payload.by };
  }
}
```

Register it with `workflow()`, which turns the class into the task's handler:

```typescript
const conductor = Conductor.create({ sql, tasks: [onboarding], context: {} });

const onboardingTask = conductor.createTask(
  { name: "onboarding" },
  { invocable: true },
  workflow(Onboarding, { mailer }),
);

await Orchestrator.create({ conductor, tasks: [onboardingTask] }).start();
```

The class is type-checked against the task: params and output must match its payload and returns, and `env` is required when the class needs one.

## Instances

A binding creates and finds instances, like a Cloudflare binding:

```typescript
const workflows = workflowBinding(conductor, { name: "onboarding" });

const instance = await workflows.create({ id: `user-${userId}`, params: { email } });
await instance.sendEvent({ type: "approved", payload: { by: "ops" } });

const same = await workflows.get(`user-${userId}`);
await same.status(); // { status: "waiting" }
await same.pause();
await same.resume();
await same.terminate();
```

| Method | What it does |
| --- | --- |
| `create({ id?, params? })` | Starts an instance. Without `id`, a random one. Throws if an instance with the id exists, also one that ended and is still kept by [retention](retention.md) |
| `createBatch([...])` | `create()` for each item |
| `get(id)` | The instance with that id; throws if there is none |
| `instance.status()` | `{ status, output?, error? }` |
| `instance.sendEvent({ type, payload })` | Sends an event that the next `step.waitForEvent()` of its type receives; throws once the instance ended |
| `instance.pause()` / `resume()` | [Pauses](../task-execution/pausing.md) the instance; a running one stops at its next step |
| `instance.terminate()` | [Cancels](../task-execution/cancellation.md) the instance |

`status` is one of `queued` (not started yet), `running`, `waiting` (sleeping, waiting for an event, or backing off before a step's retry), `paused`, `waitingForPause` (paused while running), `complete` (with `output`), `errored` (with `error`), `terminated`, or `unknown` (no such instance, or removed by retention).

An instance's id is the `dedupe_key` of its execution, and `instance.executionId` the execution's id, so `conductor.getExecution()`, `getSteps()` and the rest of the API work on it too. `create()` checks for an existing instance before it invokes, so two calls for one id at the same instant are not refused against each other: the second updates the first if it has not started yet, or supersedes it otherwise (see [Deduplication](../task-execution/deduplication.md)).

## Steps

| Cloudflare | Postgres Conductor | Notes |
| --- | --- | --- |
| `step.do(name, [config], fn)` | [`ctx.step()`](retries-and-steps.md#retrying-a-step) with `retries` and `timeout` | Defaults as in Cloudflare: 5 retries from 10 seconds, exponential, and a 10 minute timeout. Once the retries are used up, the step throws a `StepFailedError`, on that run and on every replay |
| `step.sleep(name, duration)` | `ctx.sleep()` | Durations are milliseconds, `"10s"`/`"5m"`/`"1d"`, or `"10 seconds"`/`"1 day"` |
| `step.sleepUntil(name, date)` | `ctx.sleep()` until then | |
| `step.waitForEvent(name, { type, timeout })` | `ctx.waitForAny()` with a [consuming](../api/task-context.md#consuming-signals) signal branch | Events sent before the wait are kept, each wait takes one, in the order they were sent. Times out after 24 hours by default with a `WaitForEventTimeoutError` |
| `NonRetryableError` | `NonRetryableError`, a `PermanentError` | Thrown in a step, the step fails at once and throws it to `run()` (also on replays). Thrown from `run()`, the instance fails |

An error that `run()` throws fails the instance at once, without the task's retries, as in Cloudflare: only steps retry. A crash or a lost database connection does not count: the instance runs again on another worker, as any task does.

Step results must be JSON, and like any task, `run()` replays from the start after every sleep, wait and retry, with saved steps returning their results. Keep code outside steps deterministic.

## Beyond Cloudflare's API

`this.ctx` of the class is the task context, for what the workflow API does not cover, for example [`ctx.invokeAndWait()`](child-invocation.md) to run another task as a child, `ctx.emit()`, or `ctx.setState()`. A workflow can also invoke a workflow by creating an instance from a step, and the task options work as usual: concurrency, priority, time windows, `timeoutMs`, retention.

Because instances are executions in your Postgres, the SQL function `pgconductor.invoke()` with the instance id as its dedupe key starts one in the same transaction as your own writes, for example from a trigger, which Cloudflare cannot offer.

## Not Supported

- `instance.restart()`: start a new instance with a new id instead
- Step results that are not JSON (Cloudflare uses structured clone)
- `this.ctx.waitUntil()` and the other parts of Cloudflare's `ExecutionContext`
