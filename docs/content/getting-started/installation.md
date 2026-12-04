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

## Versions and Upgrades

Releases are published to npm with [provenance](https://docs.npmjs.com/generating-provenance-statements) and follow semantic versioning. Before 1.0.0, a minor release may contain breaking changes, so depend on a minor version:

```bash
pnpm add pgconductor-js@~0.2.0
```

Every release lists its changes on [GitHub Releases](https://github.com/psteinroe/postgres-conductor/releases). Prereleases are published under the `next` tag (`pnpm add pgconductor-js@next`).

A package version carries the migrations of its schema. Migrations are append-only: a release never changes a migration an earlier release shipped, so upgrading only ever adds migrations, which the orchestrator applies on startup. An orchestrator refuses to start against a database whose schema is newer than its package, so once a release migrated the database, roll forward instead of back.

## What's Next?

Learn how to [create your first task](first-task.md).
