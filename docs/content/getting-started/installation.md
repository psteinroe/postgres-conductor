# Installation

Postgres Conductor is available on npm:

```bash
pnpm install pgconductor-js @opentelemetry/api
```

`@opentelemetry/api` is a required peer dependency. Without a registered OpenTelemetry SDK, tracing is a no-op.

The package is ESM-only and runs on Node.js 22+. It ships its own TypeScript types. CommonJS projects can load it with `await import("pgconductor-js")`.

## Database Setup

Postgres Conductor manages the `pgconductor` schema itself. All you have to do is provide a connection string. On startup, it will create the schema and run any migrations if necessary.

```typescript
const conductor = Conductor.create({
    connectionString: "postgres://localhost:5432/mydb"
});

const orchestrator = Orchestrator.create({
    conductor,
});

// This will run `ensureInstalled()` during startup
await orchestrator.start();

// Alternatively, call it manually form the conductor
await conductor.ensureInstalled();
```

>![INFO]
> If this library will ever ship breaking changes to the schema, it will gracefully handle the upgrade via [live migrations](../scaling/live-migrations.md).

### Connections per process

With `connectionString`, a process opens up to 10 pool connections as it needs them, plus one per running orchestrator for heartbeats. Each can use over 10 MB of memory on the server. Count them against `max_connections` for every process, including old and new ones that overlap during a deploy.

Set the pool size in either of two ways:

- In the connection string: `connectionString: "postgres://localhost:5432/mydb?max=5"`
- With your own postgres.js instance: `sql: postgres(url, { max: 5 })`

With your own postgres.js 3 instance, set `max` as an option: `?max=5` in its URL or `PGMAX=5` gives a single connection.

A small pool is as fast for most work, but a statement that is slow or waits on a lock holds up others on its connection.

### Connection poolers

Connect orchestrators directly to Postgres, or through a pooler in session mode. In transaction mode, heartbeats share the pooler's server connections with your handlers, so long transactions can delay them until the orchestrator [looks stale](../scaling/horizontal.md#crash-recovery).

A pooler in transaction mode must support prepared statements, such as PgBouncer 1.21 or later with `max_prepared_statements` above 0. Without that support, postgres.js 3 can [silently store wrong data](https://github.com/porsager/postgres/issues/1197), such as JSON objects as strings and `true` as `false`, or never settle a query. `conductor.invoke()` still reports success for the wrong data.

If you can't enable it, turn prepared statements off, in either of two ways:

- With your own postgres.js instance: `sql: postgres(url, { prepare: false })`
- In the connection string: `connectionString: "postgres://localhost:6432/mydb?prepare=false"`

Every poll then sends its full SQL text, about 0.9 GB a day for an idle worker with default settings. A higher [`idlePollIntervalMs`](../api/worker-config.md#idlepollintervalms) reduces that.

Don't run `discard all` or `deallocate all` on a `sql` instance you share with Postgres Conductor. It causes the same corruption without a pooler.

## Versions and Upgrades

Releases are published to npm with [provenance](https://docs.npmjs.com/generating-provenance-statements) and follow semantic versioning. Before 1.0.0, a minor release may contain breaking changes, so depend on a minor version:

```bash
pnpm add pgconductor-js@~0.2.0
```

Every release lists its changes on [GitHub Releases](https://github.com/psteinroe/postgres-conductor/releases). Prereleases are published under the `next` tag (`pnpm add pgconductor-js@next`).

A package version carries the migrations of its schema. Migrations are append-only: a release never changes a migration an earlier release shipped, so upgrading only ever adds migrations, which the orchestrator applies on startup. An orchestrator refuses to start against a database whose schema is newer than its package, so once a release migrated the database, roll forward instead of back.

## What's Next?

Learn how to [create your first task](first-task.md).
