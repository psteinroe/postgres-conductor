# Upgrading to node-postgres

Postgres Conductor now connects through [node-postgres](https://node-postgres.com) (`pg`) instead of postgres.js. The change brings no migration of its own, and old and new versions can run side by side during a deploy.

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
