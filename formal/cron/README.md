# Cron chain model

Promises (AGENTS.md, Cron Schedules):

1. A schedule that is not removed always has a live occurrence of its definition, and at most one
   that was never claimed. A claimed occurrence inserts its successor before the handler runs,
   memoized under the `pgconductor.next-occurrence` step in the same statement, so retries, lost
   responses and crashes neither break nor fork the chain.
2. After a schedule is removed (registration dropping a static cron, `_private_unschedule()`) or
   replaced (`_private_schedule()`, i.e. `ctx.schedule()`), no occurrence of the old definition
   starts a successor, no occurrence that ran is deleted, and on removal every live occurrence of
   it is cancelled (suspended) or flagged (running).

```sh
just verify cron
```

## Invariants

| Name | |
|---|---|
| `ChainIntact` | outside a removal, a live, uncancelled occurrence of the current definition exists (none needed after unschedule) |
| `AtMostOnePending` | at most one available occurrence that was never claimed |
| `NoRanDeleted` | no delete removes an occurrence whose handler started |
| `NoOldSuccessor` | after a removal or replacement commits, no never-claimed occurrence of the old definition is left |
| `OldCancelled` | after a removal commits, every live occurrence of the old definition is cancelled |
| `ReachesHorizon` (liveness) | the chain of the current definition reaches the last slot, unless unscheduled |

## Actions

| Action | Code |
|---|---|
| `Tick` | the database clock reaching the next slot |
| `Claim` | `buildGetExecutions` (`for update skip locked`, `is_available`, `run_at <= now`) |
| `ScheduleNext` / `ScheduleNextTx` | `worker.ts` `scheduleNextExecution` before the handler, calling `_private_schedule_next_occurrence()`: queue row `for share`, the claimed row `for update` (claim token, `not cancelled`, no step), the "later scheduled time, not ended" check, the insert (`on conflict ... do update`), the step |
| `ScheduleNextLost` | the same function committing with its response lost, retried by `query()` with the worker signal |
| `Settle` | `buildReturnExecutions`: completed, failed (a cancelled row fails whatever the result) or suspended (sleep, wait, retry: available again with its steps) |
| `Crash`, `Recover` | an orchestrator dying, `_private_remove_orchestrators()` releasing its rows (a lost claim response released by `released_orphans` takes the same path) |
| `Start` | the caller computing the new first `run_at` with `nextCronOccurrence()`: `registerWorker`, `ctx.schedule()`, nothing for `ctx.unschedule()` |
| `Lock` | queue row `for update`; registration then runs its upsert of the cron schedules (`on conflict ... do update`, no `is_available` condition) |
| `DeleteSnap`, `DeleteApply` | the `removed` CTE delete of pending occurrences without steps: its snapshot, then the rows it deletes (a row claimed meanwhile fails the `is_available` recheck; the `not exists (steps)` subquery is evaluated against the snapshot) |
| `ReplaceInsert` | `_private_schedule()`'s upsert (`do update ... where e.is_available`) and commit |
| `CancelSnap`, `CancelApply` | `perform cancel_execution(e.id) ... where e.is_available` (snapshot), then `cancel_execution()` locking and re-reading each row: a pending one fails, a running one is flagged |
| `FlagSnap`, `FlagApply` | `update ... set cancelled = true where locked_by is not null` (snapshot, then the recheck on the rows it updates), then the commit |

Rows the remover inserted are invisible to others and rows it inserted or updated are skipped by
claims (`rins`, `rlocked`) until it commits. An occurrence's definition (`def`) stands for its
cron expression and payload; a removed static schedule's rows are those whose cron is not in the
registration (`(task_key, name, cron_expression) not in ...`), a replaced dynamic schedule's rows
are those whose dedupe key differs from the new one.

## Checks

| Config | Exit | Result (states) |
|---|---|---|
| `CronChain.cfg` | 0 | replacing a dynamic schedule keeps every promise (643,272 generated, 261,472 distinct) |
| `RemovalFixed.cfg` | 0 | every removal kind with the proposed fix (`CancelInOne`) (1,917,760 generated, 786,346 distinct) |
| `RemovalGap.cfg` | 12 | finding 1, `OldCancelled` |
| `ClockRaceReplace.cfg` | 12 | finding 2, `ChainIntact` |
| `ClockRaceRegister.cfg` | 12 | finding 3, `ChainIntact` |
| `NoQueueLock.cfg` | 12 | mutation: no queue row lock in `_private_schedule_next_occurrence()`. `NoRanDeleted`: the delete takes its snapshot, a worker claims the occurrence, stores its successor and step and suspends, and the delete removes the occurrence that ran (its step is not in the snapshot) |
| `NoLaterGuard.cfg` | 12 | mutation: no "later scheduled time" guard. `AtMostOnePending`: `ctx.schedule()` replaces while an occurrence runs, and the running occurrence then inserts the old successor next to the new occurrence |
| `SuccessorAfter.cfg` | 12 | mutation: successor inserted after the handler. `ChainIntact`: the handler fails permanently and the schedule has no occurrence left |

## Findings

1. **A removal misses an occurrence released while it runs** (`RemovalGap.cfg`;
   `_private_unschedule()` and `_private_register_worker()`). The cancel statement selects only
   `is_available` rows and the flag statement only `locked_by is not null` rows, in separate
   statements. An occurrence that is running when `cancel_execution()`'s statement takes its
   snapshot and released (stale recovery, `released_orphans` after a lost claim response) before
   the flag statement updates it matches neither. The removal commits with it available and not
   cancelled; if it had not stored its step yet, its next claim inserts a successor and the removed
   schedule runs on forever. Confirmed against Postgres: a transaction holding the claimed row,
   releasing it and committing while `_private_unschedule()` waits on it leaves the row
   `is_available` and not cancelled, and `_private_schedule_next_occurrence()` on its next claim
   inserts `dynamic::nightly::<next>`. `RemovalFixed.cfg` passes with one statement calling
   `cancel_execution()` for every live occurrence (it locks and re-reads each row, failing a pending
   one and flagging a running one).
2. **`ctx.schedule()` can lose its replacement** (`ClockRaceReplace.cfg`). The caller computes the
   first `run_at` before `_private_schedule()` runs. When the old occurrence with that same
   timestamp comes due and is claimed in between, the delete skips it (`dedupe_key <> p_dedupe_key`)
   and the upsert changes nothing (`where e.is_available`); the running old occurrence then
   continues the chain with the old cron and payload (or, if it stored its successor first, the
   delete removes that successor and the chain ends).
3. **Registration can end a changed static schedule** (`ClockRaceRegister.cfg`). Same window for
   `registerWorker`: when the occurrence whose timestamp the new cron computed is already running
   and stored its successor, the upsert (no `is_available` condition) moves the running row to the
   new cron, and the cleanup deletes its successor (old cron, no steps). The running row has its
   step, so no successor follows: the schedule has no occurrence until the next registration.
   Confirmed against Postgres by calling `_private_register_worker()` with the running row's
   dedupe key and a new cron: only the running row is left.

Findings 2 and 3 need the clock to reach the computed slot between the caller's
`nextCronOccurrence()` and the statement (`ClockRace`), and old and new crons sharing that
time; `CronChain.cfg` excludes it.

## Bounds and what is left out

One schedule, slots 1..3 plus a horizon slot that is never due, two workers, one removal or
replacement, at most one crash, each occurrence suspends at most once. Left out: several schedules,
`ctx.unschedule()` racing `ctx.schedule()`, dynamic schedules removed by registration, payload and
metadata copies, result waiters and `onSettled` of removed rows, time windows, retention.

Last checked against the code at b5e7858.
