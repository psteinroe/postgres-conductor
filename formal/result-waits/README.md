# Result waits model

Promise: a registered `ctx.waitForResult()` or `{ execution: id }` branch of `ctx.waitForAny()` is
never lost. It is resolved with the awaited execution's outcome or times out, and the waiter is
woken. An outcome that settles after the deadline is not stored, so the wait times out. A race
settles one winner (the branch stored first), and a replay returns the same one.

```sh
just verify result-waits    # the design passes, every mutation fails
```

| Action | Code |
|---|---|
| `ClaimAwaited`, `ClaimWaiter` | `buildGetExecutions` (`for update skip locked`); the waiter when woken or when its `run_at` (the deadline) passed |
| `SettleSnapshot` | `buildReturnExecutions` starts: its snapshot |
| `SettleLock` | `valid_results ... for update of e`, which waits for the row lock and re-reads the newest row, `result_waiters` included |
| `SettleCommit` | `completed_results` / `permanently_failed_children` (cancelled when flagged) or a retry, then `resolved_result_waits` calling `_private_resolve_result_waits` |
| `CrashAwaited`, `CrashWaiter` | a worker crash or failed statement: the transaction rolls back, stale recovery releases the row |
| `CancelLock`, `CancelBody` | `cancel_execution()`: `_private_lock_executions`, then flag a running row or fail a pending one (`pending` CTE) and resolve its `result_waiters`; also `clearWaitingState`, which cancels a timed-out child with it |
| `SupersedeSnapshot`, `SupersedeLock`, `SupersedeCommit` | `invoke()` superseding a running execution (`superseded ... for update`, `resolved`) |
| `LoadStep` | `waitForAny()`'s `loadStep` returning the memoized winner on a replay |
| `RaceLockAwaited` | `_private_register_event_race`: `_private_lock_executions(v_awaited_ids)`, all at once |
| `RaceBody` | the rest of it under the waiter's row lock: `settled` (outcome of an ended execution at once), `registered` + `result_waiters` append, winner by `step.created_at` then branch order, deadline set by the first call and the timeout after it, suspend; or store the winner, close branches, delete subscriptions and remove entries from open executions' `result_waiters` |
| `ResolveVars` (in the commits) | `_private_resolve_result_waits`: `locked_waiters ... for update`, `stored_steps` only while the subscription exists and `expires_at >= now`, `deleted_waits`, `woken` |
| `Tick` | time passes the deadline |

Row locks are explicit (`lockA`, `lockW`): a statement that ends an awaited execution holds its row
and then locks the waiter's row; the race locks the awaited rows and then the waiter's.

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
| `WaiterFirst.cfg` | the race locks the waiter before the awaited rows | `NoDeadlock` | the race suspends; `cancel_execution()` locks the pending awaited row; the waiter times out and its replay locks its own row and waits for the awaited row, while the cancel waits for the waiter's row in `_private_resolve_result_waits` (Postgres aborts one with a deadlock error) |
| `NoExpiryCheck.cfg` | `_private_resolve_result_waits` ignores `expires_at` | `OutcomeBeforeDeadline` | the race suspends, `cancel_execution()` locks the awaited row, the deadline passes, the cancel stores the outcome |
| `NoCleanup.cfg` | a settled race keeps its entries | `NoStaleWaiters` | one awaited is already cancelled and wins at once; the other, still running, keeps the waiter's entry |

Results at the bounds below (2 awaited executions, one waiter, one cancel of the first, one
supersede of the second, `max_attempts` 2, one crash): `ResultWaits.cfg` (timeout) 471,157
distinct states, `NoTimeout.cfg` 128,350, both with liveness, a few seconds each.

Left out: several waiters on one execution, `{ signal }` and event branches in the same race, the
waiter's own cancellation or completion while it waits, removal of the awaited row by retention
(`remove_on_complete_days = 0`: a race registered after it raises 'not found', by design),
`_private_fail_waiting_parents` and orphaned children as ending paths (they call the same function
from the same locked rows), removing pending schedule executions, claim tokens and lost responses
of the waiter (a crash stands for them), and the exact timestamps behind the winner order.

Last checked against the code at b5e7858.
