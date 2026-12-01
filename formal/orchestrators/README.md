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

Promises: (1) a live orchestrator whose heartbeat cycles take at most a third of the stale age is
never recovered as stale, also across database outages and right after it or another orchestrator
started; (2) a crashed orchestrator's row is eventually deleted, which releases its executions.

A cycle runs from sending a heartbeat to the reply of the next one (the first from sending
registration) and includes the recovery in between. The rule of the code (`Rule = "cycle"`): a cycle
longer than `staleAfterMs / 3` starts the stale age anew, like a failed heartbeat, and the recovery
after a heartbeat is cancelled `staleAfterMs / 3` after that heartbeat was sent. Then the recovering
orchestrator's statements are at most a third of the stale age apart, so an outage it does not hit is
shorter than that, and a victim whose cycles keep the same bound misses at most a third before the
outage, the outage, and a third after it: the stale age. The constructor requires `staleAfterMs` of
at least 4 intervals, so a cycle leaves a third of an interval for its round trips.

Time is discrete: `Tick` moves real time by one unit (`clock_timestamp()` and `Date.now()` alike),
every other step takes none. Each statement answers within `MaxLatency` ticks; `MaxLatency =
StaleAfter` covers round trips up to the heartbeat's deadline, after which it is cancelled. Ages and
timers are capped where larger values compare the same, so time is unbounded. `MaxCycle` is the
promise's bound on the victim's cycles (`healthy`, and the cycle in progress).

| Action | Code |
|---|---|
| `Register` | `registerOrchestrator` (`registrationSentAt`); `runHeartbeats` starts with `liveSince = Date.now()` |
| `SendHeartbeat` | `waitFor(heartbeatIntervalMs)` ended, `orchestratorHeartbeat` sent (`sentAt`, `cycleStartedAt`) |
| `CommitHeartbeat` | the update commits `last_heartbeat_at = clock_timestamp()`, returning a row only if it exists |
| `FailHeartbeat`, `CancelHeartbeat` | the statement fails while the database is down, or its deadline (`staleAfterMs`) cancels it |
| `HeartbeatReply` | the `runHeartbeats` loop after the await: no row stops, an error sets `liveSince = null`, a slow cycle sets `liveSince = now`, and it recovers once `now - liveSince >= staleAfterMs` |
| `Recover`, `FailRecover` | `recoverStaleOrchestrators` -> `_private_remove_orchestrators(p_max_age)` deletes rows older than the stale age and releases their executions; fails in an outage or at its deadline |
| `Crash`, `DbDown`, `DbUp` | the environment |

Invariant `HealthyKeepsRow` (only stale recovery deletes a row of a running orchestrator); liveness
`CrashedReleased`.

| Config | Rule | Interval, staleAfter, latency, MaxCycle (ticks) | Result |
|---|---|---|---|
| `StaleRecovery.cfg` (3 orchestrators, a crash, a late start) | cycle | 1, 6, 0, 2 | passes with liveness, 471,534 distinct states |
| `CycleDefault.cfg` (one running, one starting later) | cycle | 1, 6, 6, 2 | passes, 5,822,212 distinct states |
| `CycleMinRatio.cfg` (the least ratio, half-interval ticks) | cycle | 2, 8, 8, 2 | passes, 8,430,303 distinct states |
| `NoRecoveryDeadline.cfg` (mutation) | cycle without the recovery deadline | 1, 6, 6, 2 | exit 12 |
| `TripMinRatio.cfg` (mutation: the earlier rule at the new least ratio) | trip | 2, 8, 8, 2 | exit 12 |
| `SlowRoundTrips.cfg` (the earlier code) | trip | 1, 6, 1, 2 | exit 12 |
| `MinStaleAfter.cfg` (the earlier code) | trip | 1, 2, 0, 1 | exit 12 |
| `OneInterval.cfg` (mutation) | trip | 1, 1, 0, 1 | exit 12 |
| `RecoverAtStart.cfg` (mutation: `liveSince` the stale age ago at registration) | cycle | 1, 6, 0, 2 | exit 12 |

The counterexamples, in the code's words:

- `MinStaleAfter.cfg`, the earlier least ratio (2 intervals) and rule, instant round trips: A
  registered at T. The database goes down just after T + 1 and comes back just before T + 2. A's
  heartbeats at T + 1 and T + 2 both fail; C registers at T + 1 just before the outage and heartbeats
  at T + 2 just after it, so it never fails. At its heartbeat at T + 3, C has been live for 2
  intervals, A's `last_heartbeat_at` is 3 intervals old, and C deletes A's row and releases its
  executions while A runs them.
- `SlowRoundTrips.cfg`, the earlier rule at the default 6 intervals: round trips of up to one
  interval are not slow there, so C's heartbeats can be 3 intervals apart and an outage of nearly 3
  intervals falls between two of them. A's heartbeats fail through it, and C recovers A before A's
  first success after it.
- `NoRecoveryDeadline.cfg`: C's recovery is sent, waits through an outage C never sees, and runs
  after it, when A's last heartbeat is older than the stale age.
- `TripMinRatio.cfg`: 4 intervals with the earlier rule fail too; the ratio alone is not enough.
- `OneInterval.cfg`: one failed heartbeat, and an orchestrator that registered meanwhile recovers A.
- `RecoverAtStart.cfg`: an orchestrator registers right after an outage and at its first heartbeat
  recovers one whose heartbeats failed during it.

Left out: more than one outage; outages seen by only some connections (the same as a global outage
the others do not hit); a cancelled statement that still runs later (the model takes a deadline to
cancel it); clock drift between processes (all times are database `clock_timestamp()`, `Date.now()`
measures only durations).

Last checked against the code at 0e4d951.
