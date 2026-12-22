# Database Health

A queue writes far more rows than it keeps. Every execution is inserted, updated when a worker claims it, and updated or deleted when it settles. Postgres never overwrites a row in place: each update and delete leaves the old version behind as a dead tuple, and the indexes keep pointing at it until it is removed. Each execution leaves at least two dead tuples, and an entry in each index of its queue's partition for each of them.

Two things remove them. Index scans mark entries of dead tuples so later scans skip them, and vacuum removes the tuples and their entries for good. Both can only remove a tuple that no open snapshot of the database may still see. The oldest such snapshot is the *horizon*, and anything that holds it back makes dead tuples pile up, however well vacuum is tuned.

## How a Queue Degrades

Claiming reads the queue's ready executions in priority order through a partial index. When dead entries pile up in that index, every claim steps over them, and so does settlement. Nothing fails: claims get slower until workers no longer keep up, the backlog grows, and the growing backlog makes claims slower still.

Measured with `pnpm perf:health` (Postgres 15 in a container on a busy laptop, 1,000 executions a second with `removeOnComplete: true`, 50 concurrent handlers), with another connection holding a snapshot open for 60 seconds, like a long report. One run, latencies over 5-second samples:

| | Claim p50 | Claim p95 | Settle p95 | Ready backlog |
| --- | --- | --- | --- | --- |
| Before | 6 ms | 21 ms | 27 ms | ~100 |
| After 30 s of the snapshot | 12 ms | 30 ms | 53 ms | ~100 |
| After 60 s of the snapshot | 24 ms | 150 ms | 194 ms | 3,550 and growing |
| 5 s after it ended | 8 ms | 71 ms | 90 ms | ~100 |

Across four runs, claim p50 rose about threefold while the snapshot was held, and in two of them workers fell behind (backlogs of 2,000 and 3,550) within the minute. The queue recovers once the snapshot ends: scans clean the index again, and autovacuum removes the dead tuples at its next run. A snapshot that never ends, because overlapping queries keep one open at all times, keeps the queue degraded.

By comparison, turning autovacuum off for the partition while nothing held the horizon doubled claim latency over three minutes (p50 from 7 ms to 15 ms) and grew the partition from 27 MB to 79 MB, without a backlog. The horizon matters more than vacuum.

## What Holds the Horizon Back

- **Long transactions** in the same database: reports, analytics, migrations, a `pg_dump`, or a session left `idle in transaction`. A single query running for 10 minutes holds the horizon for 10 minutes.
- **Overlapping queries**: three 40-second reports started 20 seconds apart never let the horizon move, although none of them is long.
- **Handlers' own transactions**: a handler that opens a transaction and awaits something slow inside it holds the horizon for that long. Postgres Conductor's own statements are short, and no transaction stays open while a handler runs.
- **Replication slots** with an `xmin`, and **standbys with `hot_standby_feedback = on`**: a long query on the standby holds the horizon of the primary. Both hold it back for every database of the server.
- **Prepared transactions** that were never committed or rolled back.

## Keeping the Horizon Moving

**Run reports elsewhere.** Run analytics on a replica without `hot_standby_feedback`, where a long query is cancelled instead of holding the primary back, or on a separate database server. Another database on the same server does not hold the queue's horizon back, unless it uses a replication slot or standby feedback.

**Bound transactions of other workloads.** Give roles that run reports or ad-hoc queries timeouts, so a forgotten session cannot hold the horizon for hours:

```sql
alter role reporting set statement_timeout = '5min';
alter role reporting set idle_in_transaction_session_timeout = '1min';
-- Postgres 17 and later: bounds the whole transaction, however many statements it runs
alter role reporting set transaction_timeout = '10min';
```

Timeouts cannot stop overlapping queries; limiting how many reports run at once can.

**Keep handlers' transactions short.** Do slow work, like HTTP calls, outside the transaction:

```typescript
const data = await ctx.step("fetch", () => fetchFromApi(event.payload.url));
await ctx.step("save", () => sql.begin((tx) => saveAll(tx, data)));
```

**Drop replication slots that are no longer used.** An inactive slot holds the horizon back until it is dropped.

## Autovacuum

Each queue has its own partition, so autovacuum vacuums a busy queue on its own, without scanning the history of other queues. With the default settings, autovacuum kept up with 1,000 executions a second in the measurement above: the default threshold is reached within seconds, and the partition was vacuumed about once a minute, the server's `autovacuum_naptime`. Lowering the partition's `autovacuum_vacuum_scale_factor` and `autovacuum_vacuum_threshold` and removing its cost delay did not make it vacuum more often, and no setting lets vacuum remove what the horizon still protects. To vacuum a busy queue more often, lower `autovacuum_naptime` for the server.

Per-table settings help a queue that keeps a long history (`removeOnComplete: { days: 30 }`) at a lower throughput: by default, autovacuum waits until dead tuples reach 20% of the table, so a partition with 10 million retained executions waits for 2 million dead tuples. Find the queue's partition with the second query under [Monitoring](#monitoring) and lower the scale factor:

```sql
alter table pgconductor.executions_default_c21f969b
  set (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 10000);
```

The settings stay on the partition until the queue is dropped.

## Monitoring

Two queries show whether vacuum keeps up. Run them as a role with `pg_read_all_stats` (included in `pg_monitor`): without it, sessions of other roles show without their transactions.

**What holds the horizon back**, oldest first: transactions of this database's sessions, standbys with `hot_standby_feedback`, replication slots and prepared transactions:

```sql
select *
from (
  select
    case when a.backend_type = 'walsender' then 'standby' else 'transaction' end as kind,
    a.pid,
    coalesce(nullif(a.application_name, ''), a.backend_type) as holder,
    a.state,
    clock_timestamp() - a.xact_start as duration,
    age(coalesce(a.backend_xmin, a.backend_xid)) as xid_age,
    left(a.query, 200) as query
  from pg_stat_activity a
  where a.pid <> pg_backend_pid()
    and (a.datname = current_database() or a.backend_type = 'walsender')
    and coalesce(a.backend_xmin, a.backend_xid) is not null
  union all
  select 'replication slot', s.active_pid, s.slot_name::text,
    case when s.active then 'active' else 'inactive' end, null, age(s.xmin), null
  from pg_replication_slots s
  where s.xmin is not null
  union all
  select 'prepared transaction', null, p.gid, 'prepared',
    clock_timestamp() - p.prepared, age(p.transaction), null
  from pg_prepared_xacts p
  where p.database = current_database()
) holders
order by xid_age desc;
```

`duration` is how long the transaction has been open, and `xid_age` how many transactions ago the oldest snapshot it holds was taken: how far it holds the horizon back. A few short transactions are normal; one that stays for minutes is what slows the queue down.

**Dead tuples and vacuum runs** of the tables every execution writes: one row per queue partition, with its queue, and the steps, signals and subscriptions tables:

```sql
select
  s.relname as "table",
  replace(substring(pg_get_expr(c.relpartbound, c.oid) from $$IN \('(.*)'\)$$), $$''$$, $$'$$) as queue,
  s.n_live_tup as live_tuples,
  s.n_dead_tup as dead_tuples,
  s.last_autovacuum,
  s.autovacuum_count,
  pg_size_pretty(pg_total_relation_size(s.relid)) as size
from pg_stat_user_tables s
join pg_class c on c.oid = s.relid
where s.schemaname = 'pgconductor'
  and (c.relispartition or s.relname in (
    '_private_steps', '_private_execution_signals', '_private_custom_event_subscriptions'
  ))
order by s.n_dead_tup desc;
```

Worth alerting on:

- a transaction or slot in the first query with a `duration` or `xid_age` that keeps growing for more than a few minutes
- `dead_tuples` of a partition growing while `last_autovacuum` does not move
- `oldest_ready_age` in [`queue_stats`](monitoring.md) growing although workers have free capacity

## Measuring

`pnpm perf:health` in `packages/pgconductor-js` runs the measurement above against a Postgres container (or `DATABASE_URL`): a baseline, a phase with a snapshot held open, and the recovery. It prints claim and settle latency, the backlog, dead tuples, HOT updates and autovacuum runs every 5 seconds. Its environment variables set the rate, the phase length, `removeOnComplete` and storage parameters of the partition to compare; see the top of `perf/queue-health.ts`.

## What's Next?

- [Monitoring](monitoring.md) - Queue stats
- [Retention Policies](../crafting-tasks/retention.md) - How long executions are kept
