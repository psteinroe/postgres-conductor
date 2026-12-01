# Cron chain model

Promises (AGENTS.md, Cron Schedules):

1. A schedule that is not removed always has a live occurrence of its definition, and at most one
   that was never claimed. A claimed occurrence inserts its successor before the handler runs,
   memoized under the `pgconductor.next-occurrence` step in the same statement, so retries, lost
   responses and crashes neither break nor fork the chain.
2. After a schedule is removed (registration dropping a static cron, `_private_unschedule()`) or
   replaced (`_private_schedule()`, i.e. `ctx.schedule()`, or registration changing a static cron),
   no occurrence of the old definition starts a successor, no occurrence that ran is deleted, and on
   removal every live occurrence of it is cancelled (failed or flagged).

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
| `Start` | the caller computing the new first slot with `nextCronOccurrence()`: `registerWorker` in `worker.ts`, `ctx.schedule()`, nothing for `ctx.unschedule()` |
| `RetrySlot` | the slot is taken (`Taken`): registration returns its dedupe key, `_private_schedule()` returns false, both before changing anything, and the caller computes the next slot (`MAX_SLOT_RETRIES`) |
| `Lock` | queue row `for update`, then registration locks the rows of its slots and upserts them; `_private_schedule()` locks the schedule's live rows |
| `DeleteSnap`, `DeleteApply` | the `removed` CTE delete of pending occurrences without steps: its snapshot, then the rows it deletes (a row claimed meanwhile fails the `is_available` recheck; the `not exists (steps)` subquery is evaluated against the snapshot) |
| `ReplaceInsert` | `_private_schedule()`'s upsert and commit |
| `CancelSnap`, `CancelApply` | `perform cancel_execution(e.id)` for every live old occurrence (snapshot), then `cancel_execution()` locking and re-reading each row: a pending one fails, a running one is flagged |
| `FlagSnap`, `FlagApply` | only with `CancelInOne = FALSE`, the code before the fix: `cancel_execution()` only for available rows, then `update ... set cancelled = true where locked_by is not null` |

`Taken` is, for registration, an occurrence at the computed slot that was claimed, ran (has its
step) or ended; for a replacement, such an occurrence at that slot or later (the old chain got
there first, and its successor would not see the new occurrence as later).

Rows the remover inserted are invisible to others and rows it inserted or locked are skipped by
claims (`rins`, `rlocked`) until it commits. An occurrence's definition (`def`) stands for its
cron expression and payload; a removed static schedule's rows are those whose cron is not in the
registration (`(task_key, name, cron_expression) not in ...`), a replaced dynamic schedule's rows
are those whose dedupe key differs from the new one.

## Checks

| Config | Exit | Result (states) |
|---|---|---|
| `CronChain.cfg` | 0 | every removal kind, the clock free to pass the computed slot (2,728,697 generated, 1,038,490 distinct) |
| `RemovalGap.cfg` | 12 | the code before the fix (`CancelInOne = FALSE`). `OldCancelled`: `ctx.unschedule()` locks the queue row, the delete takes its snapshot, a worker claims occurrence 1, the delete and the `cancel_execution()` statement skip it (claimed), the flag statement's snapshot sees it locked, stale recovery releases it, the flag update rechecks `locked_by is not null` and skips it. It stays available and uncancelled, and its next claim starts a successor of the removed schedule |
| `ClockRaceReplace.cfg` | 12 | the code before the fix (`RetryTakenSlot = FALSE`). `ChainIntact`: `ctx.schedule()` computes slot 1, slot 1 comes due and is claimed, the delete skips it, the upsert changes nothing (`where e.is_available`); the old chain continues |
| `ClockRaceRegister.cfg` | 12 | the code before the fix (`RetryTakenSlot = FALSE`). `ChainIntact`: registration computes slot 1, whose occurrence is running and stored its successor; the upsert moves it to the new cron, the cleanup deletes its successor (old cron, no steps); once it ends no occurrence is left |
| `NoQueueLock.cfg` | 12 | mutation: no queue row lock in `_private_schedule_next_occurrence()`. `NoRanDeleted`: the delete takes its snapshot, a worker claims the occurrence, stores its successor and step and suspends, and the delete removes the occurrence that ran (its step is not in the snapshot) |
| `NoLaterGuard.cfg` | 12 | mutation: no "later scheduled time" guard. `AtMostOnePending`: `ctx.schedule()` replaces while an occurrence runs, and the running occurrence then inserts the old successor next to the new occurrence |
| `SuccessorAfter.cfg` | 12 | mutation: successor inserted after the handler. `ChainIntact`: the handler fails permanently and the schedule has no occurrence left |

## Findings (fixed in this PR)

1. **A removal missed an occurrence released while it ran** (`RemovalGap.cfg`). Fixed: one
   statement calls `cancel_execution()` for every live old occurrence.
2. **`ctx.schedule()` could lose its replacement** (`ClockRaceReplace.cfg`). Fixed:
   `_private_schedule()` locks the schedule's live occurrences and returns false without changes
   when an occurrence at the computed slot or later was claimed, ran or ended; `ctx.schedule()`
   retries with the next slot. Checking only the computed slot is not enough: the model then finds
   a slot the old chain has passed, whose running occurrence inserts its successor next to the new
   one, and a suspended occurrence that ran being moved to the new definition.
3. **Registration could end a changed static schedule** (`ClockRaceRegister.cfg`). Fixed:
   registration locks the rows of its slots and returns the dedupe keys of those claimed, run or
   ended without changing anything; the worker retries with the next slots.

Each has an integration test in `tests/integration/cron-scheduling.test.ts` ("the slot a removal or
replacement computed is taken meanwhile") that fails against the code before the fix.

## Keeping it in step with the code

`covers` lists the SQL functions and TypeScript methods the actions stand for (grouped by action),
so `just verify-drift` flags a change to them that leaves the model alone.

`packages/pgconductor-js/tests/integration/formal-cron.test.ts` drives the real SQL with one driver
per action, with fake time (`db.clock`): claims (`buildGetExecutions`, batch size 1; the test locks
the other occurrences while it claims, so the claim takes the slot the model names), settlement
(`completed`, `permanently_failed` for `"failed"`, `released` for `"suspended"`),
`_private_schedule_next_occurrence()` with the next slot after the clock (as
`scheduleNextExecution` computes it), `_private_remove_orchestrators()` for `Recover`, and the
removers through `DatabaseClient` (`RetrySlot` is one call that reports the slot taken; the caller's
loop in `ctx.schedule()` and `register` is covered by `cron-scheduling.test.ts`).

A remover is one statement, so the steps inside it are forced with row locks: before `Lock` the
test locks the row the delete (`DeleteSnap`..`DeleteApply`) or `cancel_execution()`
(`CancelSnap`..`CancelApply`) will wait for, takes the steps interleaved there inside that
transaction, and commits it to let the remover go on. The remover's writes are invisible until it
commits while the model shows them at once, so its own steps are observed as `{}`, the interleaved
steps as `{now, step, cancelled}` (read inside the lock's transaction) and every other step in full
(`now`, `st`, `def`, `step`, `cancelled`). No hidden steps or stuttering.

- Conformance: unschedule while the occurrence is claimed (the delete waits, the claim runs, the
  occurrence is flagged and fails), unschedule while it is released (`cancel_execution()` waits,
  recovery releases it, it fails), `ctx.schedule()` and registration whose slot was claimed
  meanwhile (`RetrySlot`, the next slot). Each conforms to `CronChain.cfg` and not to the mutation
  of the bug it shows.
- Replay: the counterexamples of `RemovalGap.cfg`, `ClockRaceReplace.cfg` and
  `ClockRaceRegister.cfg` on the fixed design (`behaviorOf`). The fixed design cannot take each as
  is, so the test moves the step to where the code puts it: the release happens while
  `cancel_execution()` waits (and the claim the delete skipped before the removal, since the test
  cannot hold the same row for both waits), the claim of a replaced slot after the replacement
  (`_private_schedule()` locks it), and `RetrySlot` before `Lock`.
- Simulation: 1000 behaviours of seed 7, of which it replays two per removal kind and three with
  steps interleaved in a remover's wait. Skipped: a removal computing a slot later than the next
  one (the code computes the next), steps interleaved with a remover anywhere but one wait on one
  row (a replacement never waits in the middle: `_private_schedule()` locks every live occurrence
  first), and waits on several rows (the remover's order of visiting them is not the model's).

## Bounds and what is left out

One schedule, slots 1..3 plus a horizon slot that is never due, two workers, one removal or
replacement (with its retries), at most one crash, each occurrence suspends at most once. Left out:
several schedules, `ctx.unschedule()` racing `ctx.schedule()`, dynamic schedules removed by
registration, payload and metadata copies, result waiters and `onSettled` of removed rows, time
windows, retention, running out of `MAX_SLOT_RETRIES`.

Last checked against the code at e156a5a.
