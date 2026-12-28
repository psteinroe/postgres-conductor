# Upgrading to 0.4

Callbacks of the task context get a `ctx` of their own, and Postgres Conductor now connects through [node-postgres](https://node-postgres.com) (`pg`) instead of postgres.js.

## Deploying 0.4

0.4 installs migrations 4 to 13 when its first orchestrator starts. Deploy as usual; you do not have to stop 0.3 first:

1. The new orchestrator migrates while 0.3 orchestrators still run.
2. A 0.3 orchestrator notices this at its next heartbeat (5 seconds by default), takes no new work, finishes what it runs and stops.
3. From then on, 0.3 refuses to start on this database, so only 0.4 processes tasks. Start enough of them early in the deploy.

**You cannot go back to 0.3** once the migrations are installed. If something goes wrong, fix it in a newer version.

**On a large installation, build one index before you deploy.** Migration 10 replaces an index on the executions table, and reads and writes wait while it is built. See [Migrations that Lock the Executions Table](../scaling/live-migrations.md#migrations-that-lock-the-executions-table).

## Cron trigger names

A cron trigger name can no longer contain `::`. Such a trigger never ran, and `createTask()` now throws for it. Rename it before you deploy.

## Callbacks use their own ctx

Signal handlers and steps now get a `ctx` of their own. Change every callback that calls the outer `ctx`, also through functions and services it passes `ctx` to:

```typescript
// Before
ctx.onSignal("expire", async (payload, info) => {
  await ctx.step("close", () => closeSession());
});
ctx.onSettled(async (settled) => {
  await ctx.setState({ status: settled.status });
});
await ctx.step("start", async () => {
  await ctx.invoke("report", { name: "report" }, {});
});

// After
ctx.onSignal("expire", async (payload, info, ctx) => {
  await ctx.step("close", () => closeSession());
});
ctx.onSettled(async (settled, info, ctx) => {
  await ctx.setState({ status: settled.status });
});
await ctx.step("start", async (ctx) => {
  await ctx.invoke("report", { name: "report" }, {});
});
```

Old code still compiles and runs, but a worker that stops during such a call waits for the callback, without a `timeoutMs` for good. It logs an error that names the task and the callback. Step names do not change, so executions that started on 0.3 go on. `ctx.complete()` of the outer `ctx` still works in a signal handler. See [Callbacks Get Their Own ctx](../api/task-context.md#callbacks-get-their-own-ctx).

## Passing connections

The `sql` option is gone. Pass a node-postgres pool as `pool`:

```typescript
// Before
const conductor = Conductor.create({ sql: postgres(url, { max: 20 }), tasks, context });

// After
import { Pool } from "pg";

const conductor = Conductor.create({
  pool: new Pool({ connectionString: url, max: 20 }),
  tasks,
  context,
});
```

A pool's `connectionTimeoutMillis` also bounds how long a statement waits for a free connection. Leave it out, or set it well above your longest statements.

Your app can keep using postgres.js for its own queries. Give Postgres Conductor a `connectionString` or its own `pool` then, and count both pools against `max_connections`.

## Invoking in a transaction

Pass the transaction's client as `client`:

```typescript
// Before
await sql.begin(async (tx) => {
  await Conductor.create({ sql: tx, tasks, context: {} }).invoke({ name: "send-receipt" }, { orderId });
});

// After
const client = await pool.connect();
try {
  await client.query("begin");
  await Conductor.create({ client, tasks, context: {} }).invoke({ name: "send-receipt" }, { orderId });
  await client.query("commit");
} catch (error) {
  await client.query("rollback");
  throw error;
} finally {
  client.release();
}
```

Such a conductor cannot install the schema or run an orchestrator. See [Invoking in a Transaction](../api/conductor.md#invoking-in-a-transaction).

If your app's transactions run on postgres.js, call the SQL function in them instead:

```typescript
await tx`select pgconductor.invoke(p_task_key := 'send-receipt', p_queue := 'default', p_payload := ${tx.json({ orderId })})`;
```

## Connection strings

A `connectionString` is now read by node-postgres:

| In the connection string | postgres.js | Now |
|---|---|---|
| `sslmode=require` | Encrypts without checking the certificate | Also checks the certificate, like `verify-full` |
| `sslmode=prefer` | Encrypts if the server can | Requires encryption and checks the certificate |
| `sslrootcert=system` | Uses the system's authorities | Looks for a file named `system` and fails: leave it out |
| `max`, `prepare=false` | Set | Still set |
| `idle_timeout`, `max_lifetime`, `connect_timeout` | Set | Ignored: pass a `pool` |
| Several hosts | Tries each | Not supported |

**Check `sslmode` before you deploy.** If your server's certificate is not signed by a public authority, connections with `sslmode=require` now fail. Add the authority with `sslrootcert=/path/to/ca.pem`, or keep the old behavior with `uselibpqcompat=true&sslmode=require`. The CLI's `--db-url` is read in the same way.

## Many calls at once

postgres.js sent further statements on a busy connection without waiting for its results. Now each connection runs one statement at a time, so when more calls are open than the pool has connections, the others wait. If you start many executions with separate `conductor.invoke()` calls, use one [batch invocation](../api/conductor.md#conductorinvoke) instead, or make the pool larger.

## Tests

`createTestClock()` takes the pool, which must have one connection that stays open:

```typescript
const pool = new Pool({ connectionString: testDatabaseUrl, max: 1, idleTimeoutMillis: 0 });
const clock = createTestClock(pool);
const conductor = Conductor.create({ pool, tasks, context, clock });
```

## Errors

Database errors that reach your code, for example from `conductor.invoke()`, are those of node-postgres. `code` and `detail` are the same, but the fields `column_name`, `constraint_name`, `schema_name` and `table_name` are now `column`, `constraint`, `schema` and `table`. A lost connection still has the code `CONNECTION_CLOSED`, or that of the system, such as `ECONNRESET`.
