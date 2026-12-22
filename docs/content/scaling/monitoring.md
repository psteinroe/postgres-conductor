# Monitoring

## Queue Stats

`pgconductor.queue_stats` reports the executions of every queue:

```sql
select * from pgconductor.queue_stats;
```

| Column | Description |
| --- | --- |
| `queue` | Queue name |
| `ready` | Executions due to run and not claimed by a worker |
| `oldest_ready_age` | How long the oldest ready execution has been due, null when none is ready |
| `running` | Executions claimed by a worker |
| `suspended` | Executions scheduled for later: sleeping, waiting on a child, event, result or signal, backing off before a retry, or delayed |
| `idle` | [Actors](../task-execution/actors.md) between activations, waiting for a signal or their alarm |
| `failed_last_hour` | Executions that failed permanently in the last hour, not counting cancellations or executions already removed by their [retention policy](../crafting-tasks/retention.md) |

A growing `ready` count or `oldest_ready_age` means workers do not keep up with the queue: add workers or raise their concurrency (see [Horizontal Scaling](horizontal.md)). Ready executions of a task outside its [time window](../task-execution/time-windows.md) or at its [concurrency](../task-execution/concurrency.md) limit also wait here.

An idle actor often has no alarm and waits for a signal indefinitely, so `idle` grows with the number of open actors and says nothing about backlog. An actor whose alarm or delayed signal is due counts as `ready` until a worker claims it, and one woken by a signal is `ready` at once.

Each count reads a partial index, so the view stays cheap however many completed and failed executions are kept: its cost grows with the executions that have not finished yet and with the failures of the last hour. With a million executions, of which 50,000 are not finished, it reads those 50,000 rows and the last hour's failures, about 25 ms on a laptop.

Claims that get slower while the backlog grows, without errors, often mean that vacuum cannot keep up: see [Database Health](database-health.md#monitoring) for queries that show what holds vacuum back and whether it keeps up.

## What's Next?

- [Database Health](database-health.md) - Dead tuples, vacuum and the horizon

- [Horizontal Scaling](horizontal.md) - Add more workers
- [Maintenance Task](maintenance.md) - Database housekeeping
