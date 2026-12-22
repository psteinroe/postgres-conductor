-- Views for whether vacuum keeps up with the queue tables (docs/content/scaling/database-health.md).
-- Every claim and settlement leaves dead row versions behind, and vacuum, like the index scans that
-- skip dead entries for good, can only remove those no open snapshot of the database may still see.
-- A long transaction, overlapping queries, a replication slot or a standby with hot_standby_feedback
-- holds that horizon back, and claims slow down as they step over dead entries, without any error.

-- dead row versions and vacuum runs of the tables every execution writes: one row per executions
-- partition, with its queue, plus steps, signals and subscriptions. the partition name is derived
-- from the queue name as _private_manage_queue_partition() derives it
create view pgconductor.table_stats as
select
    s.relname::text as "table",
    q.name as queue,
    s.n_live_tup as live_tuples,
    s.n_dead_tup as dead_tuples,
    s.last_autovacuum,
    s.last_vacuum,
    s.autovacuum_count,
    pg_total_relation_size(s.relid) as total_bytes
from pg_stat_user_tables s
left join pgconductor._private_queues q
    on s.relname = 'executions_'
        || left(regexp_replace(lower(q.name), '[^a-z0-9]+', '_', 'g'), 15)
        || '_' || left(md5(q.name), 8)
where s.schemaname = 'pgconductor'
    and (q.name is not null or s.relname in (
        '_private_steps', '_private_execution_signals', '_private_custom_event_subscriptions'
    ));

-- what holds the horizon of this database back, oldest first: transactions of its sessions
-- (active, idle in transaction or prepared), and replication slots and standbys
-- (hot_standby_feedback), which hold it back for every database. xid_age is the transactions
-- since the oldest snapshot or transaction id it holds. sessions of other roles show only to
-- roles with pg_read_all_stats (pg_monitor); the querying session is left out
create view pgconductor.vacuum_horizon as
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
    select
        'replication slot',
        s.active_pid,
        s.slot_name::text,
        case when s.active then 'active' else 'inactive' end,
        null,
        age(s.xmin),
        null
    from pg_replication_slots s
    where s.xmin is not null
    union all
    select
        'prepared transaction',
        null,
        p.gid,
        'prepared',
        clock_timestamp() - p.prepared,
        age(p.transaction),
        null
    from pg_prepared_xacts p
    where p.database = current_database()
) holders
order by xid_age desc;
