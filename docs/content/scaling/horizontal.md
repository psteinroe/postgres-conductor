# Horizontal Scaling

Scale task processing by running multiple workers and partitioning work across queues.

## Understanding Partitioning

All executions live in a single Postgres table: `pgconductor._private_executions`. The `queue` column logically partitions this table.

**How workers claim executions:**

```sql
-- Simplified version of what each worker does
select * from pgconductor._private_executions
where queue = 'default'           -- Filter to this queue's partition
  and locked_at is null           -- Not already claimed
  and run_at <= now()             -- Ready to run
order by priority, run_at
limit 10
for update skip locked;           -- Lock rows, skip if another worker grabbed them
```

**The contention problem:**

When multiple workers process the **same queue**, they all fight over the same rows:

```typescript
// 10 workers all polling WHERE queue = 'default'
// All trying to lock the same subset of rows
// High row-level lock contention in Postgres
const orchestrator = Orchestrator.create({
  conductor,
  tasks: [task1, task2, task3], // All use default queue
});

// Deploy with 10 replicas - workers compete for locks!
```

`SKIP LOCKED` keeps workers from waiting on each other's rows, but every worker scans the same head of the queue and has to step over the rows others hold. With many workers, each claim does more work for fewer rows.

**The partitioning solution:**

Once you hit scalability issues with the default queue, you can migrate some tasks to separate queues using the `createWorker` API. Since each queue is a separate partition of the executions table, workers on different queues lock different rows:

```typescript
// Workers on "fast" queue: WHERE queue = 'fast'
const fastWorker = conductor.createWorker({
  queue: "fast",
  tasks: [fastTask],
  config: { concurrency: 10 },
});

// Workers on "slow" queue: WHERE queue = 'slow'
// These workers never see "fast" rows - zero contention
const slowWorker = conductor.createWorker({
  queue: "slow",
  tasks: [slowTask],
  config: { concurrency: 2 },
});

const orchestrator = Orchestrator.create({
  conductor,
  workers: [fastWorker, slowWorker],
  tasks: [task1, task2, task3] // You can use the default queue alongside workers
});
```

**Why this helps:**

- Each queue has its own partition of the executions table
- Workers on different queues don't compete for locks
- You can scale each queue independently based on its workload

## One Queue, One Codebase

Every orchestrator that polls a queue must run the same task set. Replicas of one service share its queues, and different versions only overlap briefly during a rolling deploy. Separate services must use separate queues, the same constraint as Temporal task queues.

The rule exists because registration owns the whole queue. When a worker starts, it registers its tasks and replaces the queue's cron schedules and event subscriptions with the ones it declares. Schedules and subscriptions of tasks it does not run are removed, so a task deleted from the codebase is cleaned up by the next deploy. Pending executions of a deleted task are [failed by maintenance](maintenance.md#executions-of-removed-tasks) a day later. Two services sharing a queue would remove each other's schedules and subscriptions on every start, and fail each other's executions.

**Rolling deploys:** while old and new replicas overlap, an old replica that restarts registers the old task set again. That removes the cron schedules and event subscriptions that only the new version declares, until a replica of the new version starts again. Maintenance does not fail executions of the new version's tasks meanwhile, as long as a replica of the new version runs it. If that happens after the rollout has finished, restart one replica of the new version.

## Crash Recovery

Every orchestrator heartbeats every 5 seconds. An orchestrator without a heartbeat for 30 seconds is stale: the next orchestrator to heartbeat removes it and releases its executions, which other workers then claim and retry. A crashed process's executions run again within about 35 seconds while another orchestrator is running. When every process crashed, the first one to start again releases them about 35 seconds after it started (see the outage guard below).

Heartbeats run on a connection of the orchestrator's own, so handlers that hold every connection of the pool, such as long transactions, do not delay them. Each orchestrator keeps this one extra connection open; like the connection postgres.js uses for `listen`, it is not closed for being idle or old. Behind a pooler in transaction mode, long transactions can still delay them; see [Connection poolers](../getting-started/installation.md#connection-poolers).

A failed heartbeat is logged as a warning, and as an error once none has succeeded for the stale age.

Both durations are options of the orchestrator. Use the same values on every orchestrator of a database:

```typescript
const orchestrator = Orchestrator.create({
  conductor,
  tasks,
  heartbeatIntervalMs: 5_000, // default
  staleAfterMs: 30_000, // default; at least 4 times heartbeatIntervalMs
});
```

A shorter stale age releases a crashed process's work sooner, but makes a process that is briefly blocked or disconnected look crashed sooner.

A heartbeat can still be late when the process is blocked: a handler that keeps the event loop busy for 30 seconds makes its orchestrator look stale. Other orchestrators then recover it, its handlers are aborted, its executions run again elsewhere, and it stops. Keep CPU-heavy work off the event loop, for example in worker threads.

After a database outage, every orchestrator's last heartbeat is old. An orchestrator recovers others only once its heartbeats have succeeded for the stale age (30 seconds), counting from when it registered, its last failed heartbeat, or its last heartbeat cycle (from sending one heartbeat to the reply of the next) that took more than a third of the stale age (10 seconds). This holds for an orchestrator that just started too, so the others have that long to reconnect: an orchestrator that was removed stops for good. An outage short enough to fall between two of its heartbeats goes unnoticed, so another orchestrator is safe from it as long as its own heartbeat cycles take at most a third of the stale age as well.

### Connections That Fall Silent

After a failover, or when a host or a network device dies, connections can fall silent: nothing is answered, but no error arrives either. Postgres Conductor sends a heartbeat that gets no answer for a third of the stale age (10 seconds) again on a new connection. If that one is answered, it replaces its connections, so workers continue about 11 to 16 seconds after the connections fell silent. A `conductor.invoke()` waiting on an old connection is not sent again, since it may have arrived: it fails when the operating system gives up. The same connections can keep a process alive after `orchestrator.stop()`, so end it with `process.exit()`.

This needs a pool that Postgres Conductor created from `connectionString`. It never replaces a `sql` instance you pass in: other orchestrators recover the executions, but the workers of that process wait until the operating system gives up on the connections, about 15 minutes on Linux by default. The `keep_alive` option of postgres.js does not shorten this, because keepalive does not run while a sent statement is unacknowledged. The Linux setting `net.ipv4.tcp_retries2` does: with `docker run --sysctl net.ipv4.tcp_retries2=5`, workers continued after about 30 seconds in our test. It applies to every TCP connection of the container.

Liveness uses the database's real time, so the fake time of [tests](../crafting-tasks/testing.md#controlling-time) does not make orchestrators stale.

## Postgres Version

A worker claims the due executions of its queue by priority and due time. On Postgres 18, the index skip scan jumps straight to the due executions of each priority, so a poll costs the same however many executions sleep. On older versions, a poll that finds fewer due executions than its batch size also reads past the queue's sleeping executions (`ctx.sleep()`, actor alarms, waits with a timeout). Executions that wait without a timeout, such as idle actors, are never read. For queues with many sleeping executions, use Postgres 18.

## When to Scale Horizontally

**Scale up (more processes) when:**

- Queue depth is consistently high (`ready` and `oldest_ready_age` in [`pgconductor.queue_stats`](monitoring.md))
- Workers are CPU-bound

**Scale out (more queues) when:**

- Lock contention is high (many workers on same queue)
- Different task types have different resource needs
- You want independent scaling per workload type

## What's Next?

- [Worker Configuration](../api/worker-config.md) - Tune worker performance
- [Maintenance Task](maintenance.md) - Database housekeeping
- [Live Migrations](live-migrations.md) - Zero-downtime deployments
