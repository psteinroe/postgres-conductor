# Orchestrator models

Two promises about the `_private_orchestrators` table, in two models.

```sh
just verify orchestrators    # the models pass, the mutations and findings fail
```

## Breaking migrations (`BreakingMigration.tla`)

Promise: once a `--!breaking` migration commits, no orchestrator of an older version runs with a
row or claims.

One newer orchestrator applies one breaking migration while two older ones run, crash, are
restarted by their platform (up to 2 restarts) and lose a registration response (up to 1, retried
with the same id). Stale recovery (`StaleRecovery.tla`) may delete the row of a dead process or of
a live one at any time.

| Action | Code |
|---|---|
| `Sweep` | `sweepOrchestrators` (`set shutdown_reason = 'breaking_migration'`), on every poll of `waitForOlderOrchestratorsToExit` |
| `Count` | `countActiveOrchestratorsBelow`, then `waitFor` and poll again |
| `LockShare` | `applyMigration` with `fence`: advisory lock, ledger check, `lock table ... in share mode` |
| `Check` | `select exists (... migration_number < version)`; busy rolls back and `ensureLatest()` waits again |
| `Commit` | the migration SQL and the `schema_migrations` insert commit |
| `Start` | a restarted process: `ensureLatest()` refuses a newer schema (`shouldShutdown`) |
| `Register`, `RegisterReply`, `LoseRegisterReply` | `registerOrchestrator` (upsert returning `coalesce(shutdown_reason, newer_migration_detected)`), retried after a lost response |
| `Claim` | `buildGetExecutions`: `claim_clock` locks the owner row `for key share`; no row, no claim |
| `Heartbeat` | `orchestratorHeartbeat` returning a shutdown reason or no row, which aborts |
| `StopWorkers`, `Cleanup` | `stopWorkers()`, then `orchestratorShutdown` deleting the row |
| `Crash` | the process dies (or cleanup gives up after 10s); its row stays |
| `RecoverDead`, `RecoverLive` | `_private_remove_orchestrators(p_max_age)` |

Inserts, updates and deletes of `_private_orchestrators` wait while the migration holds the share
lock (`~locked`); a claim's `for key share` does not. `Register` reads `schema_migrations` after it
got its lock: Postgres takes a statement's execution snapshot after the locks of parse analysis or
plan revalidation, so an insert that waited for the share lock sees the committed migration.

Invariants `NoClaimAfterMigration` and `NoneRunningAfterMigration`; liveness `EventuallyMigrated`.
Passes with 14,275 distinct states.

- `NoShareLock.cfg` checks without the share lock (exit 12). The checker finds: a restarted older
  orchestrator passes `ensureLatest()`, the check finds no older row, the restarted one's
  `registerOrchestrator` inserts with a snapshot before the commit and gets no shutdown reason, the
  migration commits, and the older orchestrator runs and claims on the new schema.
- `SweepOnce.cfg` sweeps only on the first poll (exit 13). An older orchestrator restarted during
  the wait registers without `shutdown_reason`, no heartbeat ever reports one, and the wait never
  ends.

Left out: the 4h timeout of the wait, after which `ensureLatest()` applies the migration without the
fence (by design); several migrations and several newer orchestrators (the advisory lock makes them
take turns); heartbeat responses that are lost (`shutdown_reason` stays on the row, so the next
heartbeat reports it again: a lost one is a step without effect). An older orchestrator whose row
stale recovery deleted while it runs no longer claims, but its handlers may still finish after the
commit (their writes are fenced by `locked_by` and the claim token).

## Stale recovery (`StaleRecovery.tla`)

Promises: (1) a live orchestrator is never recovered as stale, also across database outages
("after a database outage the others get the stale age to reconnect, whether this orchestrator was
running or just started"); (2) a crashed orchestrator's row is eventually deleted, which releases its
executions.

Time is discrete: `Tick` moves real time by one unit (`clock_timestamp()` and `Date.now()` alike),
every other step takes none. Each heartbeat and recovery statement answers within `MaxLatency`
ticks (an assumption about the environment). Ages and timers are capped where larger values compare
the same, so time is unbounded. Three orchestrators: two registered at the start (one may crash), one
that registers later; one database outage of any length.

| Action | Code |
|---|---|
| `Register` | `registerOrchestrator`; `runHeartbeats` starts with `liveSince = Date.now()` |
| `SendHeartbeat` | `waitFor(heartbeatIntervalMs)` ended, `orchestratorHeartbeat` sent (`sentAt`) |
| `CommitHeartbeat` | the update commits `last_heartbeat_at = clock_timestamp()`, returning a row only if it exists |
| `FailHeartbeat` | the statement fails while the database is down |
| `HeartbeatReply` | the `runHeartbeats` loop after the await: no row stops, an error sets `liveSince = null`, success keeps `liveSince` unless the heartbeat took longer than the interval, and recovers once `now - liveSince >= staleAfterMs` |
| `Recover`, `FailRecover` | `recoverStaleOrchestrators` -> `_private_remove_orchestrators(p_max_age)` deletes rows older than the stale age and releases their executions |
| `Crash`, `DbDown`, `DbUp` | the environment |

Invariant `LiveKeepsRow` (only stale recovery deletes a row of a running orchestrator); liveness
`CrashedReleased`.

| Config | Interval, staleAfter, latency (ticks) | Result |
|---|---|---|
| `StaleRecovery.cfg` | 1, 6, 0 (the default 5s/30s) | passes, 471,534 distinct states |
| `OneInterval.cfg` (mutation) | 1, 1, 0 | exit 12: one failed heartbeat, and an orchestrator that registered meanwhile recovers the live one |
| `RecoverAtStart.cfg` (mutation: `liveSince` the stale age ago at registration) | 1, 6, 0 | exit 12: an orchestrator registers right after an outage and at its first heartbeat recovers one whose heartbeats failed during it |
| `MinStaleAfter.cfg` (finding) | 1, 2, 0 | exit 12, see below |
| `SlowRoundTrips.cfg` (finding) | 1, 6, 1 | exit 12, see below |

### Findings

The grace after an outage comes from the recovering orchestrator's own failed heartbeat
(`liveSince = null`). An outage that falls between two of its heartbeats resets nothing, while a
live orchestrator whose heartbeats fell into it may have missed two in a row. `staleAfterMs` must
cover those missed heartbeats on its own.

- `MinStaleAfter.cfg`: with `staleAfterMs` = 2 intervals, the least the constructor accepts, and
  instant round trips: A registered at T. The database goes down just after T + 1 interval and comes
  back just before T + 2. A's heartbeats at T + 1 and T + 2 both fail; C registers at T + 1 just
  before the outage and heartbeats at T + 2 just after it, so it never fails. At its heartbeat at
  T + 3, C has been live for 2 intervals, A's `last_heartbeat_at` is 3 intervals old (A's retry is
  due at the same moment), and C deletes A's row and releases its executions while A runs them.
  3 intervals pass at these bounds.
- `SlowRoundTrips.cfg`: with the default 6 intervals and round trips of up to one interval (which
  `runHeartbeats` does not count as slow), the heartbeat period of an orchestrator is up to 3
  intervals, so an outage of nearly 3 intervals can fall between two of C's heartbeats. A's
  heartbeats fail through it, and before its first success after the outage, 7 intervals after its
  last one, C recovers A.
  (8 intervals fail too at these bounds.)

In both, the recovered orchestrator's executions are claimed again by others while its handlers
still run (its settlements are fenced by the claim token), and its next heartbeat finds no row and
stops it. The default configuration with fast round trips passes.

Left out: heartbeat deadlines (a heartbeat taking the stale age is cancelled; with `MaxLatency` below
the interval it never happens), outages seen by only some connections (they are the same as a
global outage that the others do not hit), more than one outage, clock drift between processes (all
times are database `clock_timestamp()`, `Date.now()` measures only durations).

Last checked against the code at b5e7858.
