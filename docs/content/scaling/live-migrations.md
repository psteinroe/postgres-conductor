# Live Migrations

Postgres Conductor deploys schema updates with zero downtime using automatic migration coordination.

## Overview

When you deploy a new version with schema changes, orchestrators coordinate to apply migrations safely without requiring manual shutdown or intervention.

## How It Works

When an orchestrator starts, it:

1. **Checks migration status** - Compares database version with its own migration version
2. **Attempts migration lock** - Uses Postgres advisory locks to coordinate with other orchestrators
3. **Signals old workers** - For breaking changes, tells older orchestrators to shut down gracefully
4. **Waits for completion** - Ensures old workers finish their current tasks
5. **Applies migrations** - Runs migrations in a transaction
6. **Registers and starts** - Begins processing tasks with the new schema

A breaking migration is applied only while no older orchestrator is registered. While it waits (at most 4 hours), it signals every older orchestrator again every few seconds, so one that your platform restarts meanwhile shuts down as well. An older orchestrator that starts during the migration waits for it and then refuses to start, as does any orchestrator whose code is older than the database schema.

This happens automatically on every orchestrator startup.

## Migrations that Lock the Executions Table

Migration 10 replaces an index on the executions table, which blocks reads and writes while the new one is built: well under a second per million executions, longer when the table is not in memory. It waits at most 2 seconds for the lock, then lets other statements run and tries again a few seconds later. A transaction that stays open on the executions table holds it up, and the new orchestrator starts once it has been applied.

On a large installation, build the index before you deploy. The migration finds it by its name and then needs the lock only for a moment. Run this in `psql`, outside a transaction, while the old version runs:

```sql
select format(
  'create index concurrently if not exists %I on pgconductor.%I (task_key, split_part(dedupe_key, ''::'', 2)) where cron_expression is not null and completed_at is null and failed_at is null',
  'idx_' || c.relname || '_open_schedule',
  c.relname
)
from pg_inherits i
join pg_class c on c.oid = i.inhrelid
where i.inhparent = 'pgconductor._private_executions'::regclass
\gexec
```

If a build fails, the migration replaces the invalid index it leaves behind.

## What's Next?

- [Horizontal Scaling](horizontal.md) - Add more workers for capacity
- [Worker Configuration](../api/worker-config.md) - Tune worker performance
- [Maintenance Task](maintenance.md) - Database housekeeping
