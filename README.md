<div align="center">
  <img src="docs/content/images/logo.png" alt="Postgres Conductor" width="300">

  # Postgres Conductor
  Durable execution using only Postgres

  [Documentation](https://pg-conductor.dev/)
</div>

> [!WARNING]
> Project still in development. Please open an issue if you have any feedback or wishes!

## Why Postgres Conductor?

**Durable Execution** - Tasks survive crashes and restarts through automatic step memoization

**Multiple Triggers** - Invocable APIs, cron schedules, and durable custom events

**Workflows** - Invoke child tasks and wait for results with full type safety

**Signals** - Send data to running executions, or start one per key with `signalWithStart`

**Performance** - Process up to 20,000 jobs per second with just Postgres

**Type-Safety** - Share common event and task schemas across your services

**Simple Infrastructure** - No Redis, no message queues - just Postgres

## Installation

Postgres Conductor is available on npm:

```bash
pnpm install pgconductor-js @opentelemetry/api
```

`@opentelemetry/api` is a required peer dependency. Without a registered OpenTelemetry SDK, tracing is a no-op.

The package is ESM-only and runs on Node.js 22+. It ships its own TypeScript types. CommonJS projects can load it with `await import("pgconductor-js")`.

Releases follow semantic versioning; before 1.0.0, a minor release may contain breaking changes, so depend on a minor version (`~0.2.0`) and read the [release notes](https://github.com/psteinroe/postgres-conductor/releases) before upgrading. Each package version carries the schema migrations it needs and applies them on startup.

## Quick Start

Here's a minimal example to get you started:

### Define a Task

Tasks are defined with a name and optional payload schema using [Standard Schema](https://standardschema.dev/):

```typescript
import { z } from "zod";
import { defineTask } from "pgconductor-js";

const greetTask = defineTask({
  name: "greet",
  payload: z.object({ name: z.string() }),
});
```

### Create the Conductor

The Conductor manages task definitions and the database connection:

```typescript
import { Conductor } from "pgconductor-js";

const conductor = Conductor.create({
  connectionString: "postgres://localhost:5432/mydb",
  tasks: [greetTask],
  context: {},
});
```


### Implement the Task Handler

Create a task handler that defines what happens when the task runs:

```typescript
const greet = conductor.createTask(
  { name: "greet" },
  { invocable: true }, // Allow invocation
  async (event, ctx) => {
    const { name } = event.payload;
    ctx.logger.info(`Hello, ${name}!`);
  }
);
```

### Set Up the Orchestrator

The Orchestrator runs workers that execute tasks:

```typescript
import { Orchestrator } from "pgconductor-js";

const orchestrator = Orchestrator.create({
  conductor,
  tasks: [greet],
  defaultWorker: { concurrency: 10 }, // Run up to 10 executions at once (default: 1)
});

await orchestrator.start();
console.log("Worker running. Press Ctrl+C to stop.");
await orchestrator.stopped;
await conductor.close();
```

### Invoke the Task

In a separate process, invoke the task via an instance of the `Conductor`:

```typescript
await conductor.invoke(
  { name: "greet" },
  { name: "World" }
);
```
