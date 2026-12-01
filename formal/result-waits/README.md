# Result waits model

Promise: a registered `ctx.waitForResult()` or `{ execution: id }` branch of `ctx.waitForAny()` is
never lost. It is resolved with the awaited execution's outcome or times out, and the waiter is
woken. An outcome that settles after the deadline is not stored, so the wait times out. A race
settles one winner (the branch stored first), and a replay returns the same one.

```sh
just verify result-waits    # the design passes, every mutation fails
pnpm vitest run tests/integration/formal-result-waits.test.ts   # conformance and replay
```

| Action | Code |
|---|---|
| `ClaimAwaited`, `ClaimWaiter` | `buildGetExecutions` (`for update skip locked`, `attempts + 1`); the waiter when woken or when its `run_at` (the deadline) passed |
| `SettleSnapshot` | `buildReturnExecutions` starts: its snapshot |
| `SettleLock` | `notifying`: a row whose snapshot shows result waiters goes to `_private_lock_notifying`, which locks it with the waiters it reads now (`_private_notified_executions`) all at once (`_private_lock_executions`: nowait, else wait for one busy row alone holding none, retry); then `valid_results ... for update of e`, which re-reads the newest row, `result_waiters` included. A row whose snapshot showed no waiters is locked there alone |
| `SettleCommit` | `completed_results` / `permanently_failed_children` (cancelled when flagged, `permanently_failed` when `attempts_exhausted`) or `retried` (`attempts < max_attempts`), then `resolved_result_waits` calling `_private_resolve_result_waits`, which locks the waiter unless `notifying` did |
| `CrashAwaited` | the awaited's worker dies: its settlement rolls back and `_private_remove_orchestrators` releases the row, setting `attempts_exhausted` when no attempt is left; its update waits for a lock another statement holds |
| `CrashWaiter` | the same for the waiter: its race rolls back, stale recovery releases it |
| `CancelLock`, `CancelBody` | `cancel_execution()`: `_private_lock_executions` on its graph and the executions it notifies (`_private_notified_executions`, the waiter), all at once, then flag a running row or fail a pending one (`pending` CTE) and resolve its `result_waiters`; also `clearWaitingState`, which cancels a timed-out child with it |
| `SupersedeSnapshot`, `SupersedeLock`, `SupersedeCommit` | `invoke()` superseding a running execution (`superseded ... for update`, then `resolved` locks the waiter) |
| `LoadStep` | `waitForAny()`'s `loadStep` returning the memoized winner on a replay |
| `RaceLockAwaited` | `_private_register_event_race`: `_private_lock_executions(v_awaited_ids)`, all at once |
| `RaceBody` | the rest of it under the waiter's row lock: `settled` (outcome of an ended execution at once), `registered` + `result_waiters` append, winner by `step.created_at` then branch order, deadline set by the first call and the timeout after it, suspend; or store the winner, close branches, delete subscriptions and remove entries from open executions' `result_waiters` |
| `ResolveVars` (in the commits) | `_private_resolve_result_waits`: `locked_waiters ... for update`, `stored_steps` only while the subscription exists and `expires_at >= now`, `deleted_waits`, `woken` |
| `Tick` | time passes the deadline |

`covers` lists these functions for the drift check (`just verify-drift`).

Row locks are explicit (`lockA`, `lockW`). Since #141 settlement and `cancel_execution()` lock an
ending awaited row together with its waiter, never holding one while waiting for the other. Two
paths still hold the row and then lock the waiter: a settlement whose snapshot showed no waiters
(the race appended itself after it) and `invoke()` superseding. The race locks the awaited rows and
then the waiter's, so nothing holds the waiter while it waits for an awaited row.

Properties: `OutcomeBeforeDeadline` (a branch holds the awaited's real outcome, and only if it ended
before the deadline), `TimeoutOnlyIfNoOutcome`, `OneStableWinner` (every replay returns the winner,
which is the branch stored first), `NoStaleWaiters`, `NeverRaises` (no 'has no open branch'),
`NoDeadlock` (no lock cycle between the race and an ending statement), and the liveness property
`EventuallyReturns` (`<>[]` the race settled and the waiter returned).

Mutations, each with the counterexample the checker finds:

| Config | Change | Fails | Trace |
|---|---|---|---|
| `SnapshotWaiters.cfg` | settlement and superseding read `result_waiters` from the snapshot | `TimeoutOnlyIfNoOutcome` | the awaited's settlement takes its snapshot, the race registers (appends to `result_waiters`) and suspends, the settlement locks the row and completes it with the snapshot's empty `result_waiters`; the deadline passes and the race times out although the outcome settled before it |
| `SnapshotWaitersNoTimeout.cfg` | the same, without a timeout | `EventuallyReturns` | the same lost entry: the waiter stays suspended at `run_at = infinity` |
| `WaiterFirst.cfg` | the race locks the waiter before the awaited rows | `NoDeadlock` | settlement takes its snapshot before the race registers, so it locks the awaited row alone; the waiter times out and its replay locks its own row and waits for the awaited row, while the settlement waits for the waiter's row in `_private_resolve_result_waits` (Postgres aborts one with a deadlock error) |
| `NoExpiryCheck.cfg` | `_private_resolve_result_waits` ignores `expires_at` | `OutcomeBeforeDeadline` | the race suspends, `cancel_execution()` locks the awaited row, the deadline passes, the cancel stores the outcome |
| `RowThenWaiter.cfg` | the design before #141: settlement and `cancel_execution()` lock the row, then the waiter | passes (520,564 states) | nothing here holds the waiter while it waits for an awaited row; the deadlock this order caused needs the waiter's cascade to a linked child, which `formal/cancellation` (`NotifyAfterLock.cfg`) covers |
| `NoCleanup.cfg` | a settled race keeps its entries | `NoStaleWaiters` | one awaited is already cancelled and wins at once; the other, still pending, keeps the waiter's entry |

Results at the bounds below (2 awaited executions, one waiter, one cancel of the first, one
supersede of the second, `max_attempts` 2, one crash): `ResultWaits.cfg` (timeout) 518,097
distinct states, `NoTimeout.cfg` 142,878, both with liveness, a few seconds each.

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-result-waits.test.ts` runs the waiter in a real
orchestrator (`ctx.waitForAny()` over two executions) and drives the awaited executions like a
worker, through the real `DatabaseClient`: claims, settlements, `cancel_execution()`, `invoke()`
superseding and `_private_remove_orchestrators`. It observes `aStatus`, `attempts`, `exhausted`,
`waiting`, `sub`, `step`, `winner`, `wStatus` and `returned` in one snapshot after every step.

- Forcing: `RaceLockAwaited` holds the waiter's row lock, so the real race locks the awaited rows and
  waits; `RaceBody` releases it. A settlement whose snapshot the model takes while or before a race
  holds the awaited row runs in a transaction of the test's own: it takes its snapshot, waits for
  the race's lock, reads the locked row after the race's commit and commits at `SettleCommit`. Other
  statements run at the step that commits them; their snapshot and lock steps change nothing
  observed, and the model lets nothing else take the row in between. `Tick` moves the deadline
  (`expires_at`, and `run_at` of the suspended waiter) instead of the clock, and a claim after a
  retry moves the backoff's `run_at`.
- Conformance: a settlement whose snapshot predates the race resolves it from the locked row (and
  does not conform to `SnapshotWaiters`); an outcome stored before the deadline wins over the timeout
  (and does not conform to `NoCleanup`); a settlement whose snapshot shows the waiter, started while
  the test holds the waiter's row, waits without holding the awaited row and then holds both
  (`_private_lock_notifying`), once for a retry and once for the completion that resolves the wait.
- Replay: the counterexamples of `SnapshotWaiters`, `NoExpiryCheck` and `NoCleanup`, taken on the
  design with `behaviorOf()`, end on the real code where the design does; replayed against the
  `SnapshotWaiters` states, the real code differs at `SettleCommit` (`sub`, `step`, `wStatus`). Six
  seeded `-simulate` behaviours (seed 7), two of them with a settlement started under a race.
  Not replayed: `CrashWaiter` (it would kill the test's orchestrator) and so `LoadStep`, which only
  follows it; and behaviours where a settlement started under a race would have to hold its rows
  across a step that takes them, or a `Tick` before it commits. `WaiterFirst`'s counterexample
  starts with `RaceLockWaiter`, which the design has no action for.

Replay found one gap in the model, now fixed: stale recovery released an awaited row while
`invoke()` superseding it held its lock (`CrashAwaited` between `SupersedeLock` and
`SupersedeCommit`), so the supersede failed a pending row. The real recovery's update waits for that
lock and then finds the row ended, so `CrashAwaited` now needs the row unlocked (or locked by the
settlement it rolls back). The model also counted an attempt only when it failed; it now counts
claims like the code, and a crashed last attempt leaves the row `attempts_exhausted`.

Left out: several waiters on one execution, `{ signal }` and event branches in the same race, the
waiter's own cancellation or completion while it waits, removal of the awaited row by retention
(`remove_on_complete_days = 0`: a race registered after it raises 'not found', by design),
`_private_fail_waiting_parents` and orphaned children as ending paths (they call the same function
from the same locked rows), removing pending schedule executions, claim tokens and lost responses
of the waiter (a crash stands for them), and the exact timestamps behind the winner order.

Last checked against the code at e7e06be (#141).
