# Cancellation model

Promises (AGENTS.md, "Cancel With Parent", "Cascade Failures", "Lock Order"):

1. No deadlock: `cancel_execution()`, settlement, `clearWaitingState` and
   `_private_register_event_race` never wait for each other's row locks in a cycle.
2. When an execution ends by permanent failure or cancellation, every `cancelWithParent` child and
   every waiting ancestor ends too. This includes a child started while the cancel waited for a lock,
   and a child completed in the same settlement batch stays completed.
3. Cancelling a running execution only flags it, and its settlement cascades.

```sh
just verify cancellation    # passes, mutations fail
```

**Found and fixed: a linked child notifying its own parent.** The first version of this model
found a deadlock (Postgres: `40P01`). A parent's settlement locks parent, then child
(`_private_cancel_linked_children` → `cancel_execution(child)`). A path that ends the child (its
settlement, or `cancel_execution(child)`) locks child, then parent, through `_private_signal_settled`
(the child's `onSettled` signal names the parent's key) or `_private_resolve_result_waits` (the
parent is in the child's `result_waiters`). Now an ending execution is locked together with the
executions it notifies, all at once with `_private_lock_executions()`:
- settlement's `notifying` CTE calls `_private_lock_notifying()` before `valid_results`, for claimed
  rows that are linked children or have result waiters or `onSettled`;
- `cancel_execution()` adds `_private_notified_executions()` of its graph to its set.

`NotifyAfterLock.cfg` keeps the old order as a mutation. `lock-order.test.ts` has the four
interleavings: settlement or `cancel_execution` of the child, each with `onSettled` or
`result_waiters`.

The settlement gate reads the snapshot, and a parent's `ctx.waitForResult(child)` can append it to
`result_waiters` after that snapshot. The model found this (`ResultWaitParent.cfg` with a gate on
waiters alone), so linked children always take the combined lock. `cancel_with_parent` is set only
by the insert.

## Model

Executions: `g` waits on `p` (invokeAndWait, no timeout). `p` waits on `w` (invokeAndWait with a
timeout, `WithAwaited`). `c1` and `c2` are linked children of `p` (`cancel_with_parent`), and `c2`
is started by `p`'s `ctx.invoke()` while `p` runs (`LateChild`). Row locks are explicit: `owner[r]`
holds the transaction that locked `r`, and `want[t]` the row `t` waits for. A transaction keeps its
locks until it commits. Reads follow READ COMMITTED: a row another transaction holds is read as it
was last committed (`saved`), so a statement that filters and then locks still waits for that row,
then re-checks it. Statements that lock one row and hold nothing else are single atomic steps.

| Action | Code |
|---|---|
| `Claim` | `buildGetExecutions` (`for update skip locked`) |
| `Invoke` | `startExecution` (`ctx.invoke()` with `cancelWithParent`): locks the claimed parent row and inserts the child. It does not check `cancelled`, so it can commit while the cancelled attempt is being settled |
| `StartSettle`, `StartBatch`, `BeginLock` | `buildReturnExecutions` taking its snapshot. With `LockNotified`, the `notifying` CTE runs a frame with `fx = "settle"` (`_private_lock_notifying`) over the claimed rows and the executions they notify. `StartBatch` is `p` (permanent failure) and `c1` (completion) in one flush |
| `SLock` | `valid_results ... for update of e`, one claimed row at a time; reads `cancelled` from the locked row |
| `SLocks` | `_private_complete_children` (waiting parent of a completed child), `_private_fail_waiting_parents` (ancestors, child first), `_private_resolve_result_waits` (result waiters) |
| `SWrite` | the write CTEs: completed, orphaned, failed, released rows, woken parents, failed ancestors |
| `SNotify` | `_private_signal_settled` after `writes`: locks the `onSettled` target |
| `Cascade` | `_private_cancel_linked_children`: children read after the writes, then `cancel_execution(child)` for each one |
| `StartCancel` | `cancel_execution()` called by a user, on `p`, `g` or `c1` |
| `FRead`, `FLock`, `FWait`, `FCheck` | `cancel_execution()`'s loop (and `_private_lock_notifying`'s, which has the same shape). The first iteration locks nothing and reads the set: the graph (descendants, unclaimed ancestors, linked children), plus with `LockNotified` the executions it notifies (`Notified`). `_private_lock_executions` takes `for update nowait` on the whole set, or waits for one busy row alone (a rolled-back subtransaction) and retries. The set is read again after locking, and a changed set releases the frame's locks |
| `FrameAct` | after the loop: a running target is only flagged; otherwise running descendants are flagged, pending rows of the graph fail, and their linked children are cascaded |
| `FNotify` | `cancel_execution`'s `_private_resolve_result_waits` and `_private_signal_settled` for the rows it failed: lock the executions they notify |
| `StartClear`, `ClLockP` | `buildClearWaitingState`: `cancel_execution(w)` (a nested frame), then the update locks `p` |
| `StartRace`, `RLock1`, `RLock2` | `_private_register_event_race` for `ctx.waitForResult()`: `_private_lock_executions(awaited)`, then the waiter, then `result_waiters` |

Properties: `NoWaitCycle` (no two transactions wait for each other), `NoLateCompletion` (no linked
child completes after its parent's failure committed), `FlaggedNeverCompletes`, `CompletedStays`
(action property), and the liveness properties `CascadeComplete`, `AncestorFails` and
`FlaggedSettles`. A `Terminated` stutter step makes everystate's deadlock check (exit 11) report any
state where nothing can move before everything has ended.

## Checks and bounds

At most two transactions in flight (`MaxTx = 2`), so a cycle has length 2. Each user cancel, race,
clear and batch runs once, and each child is released (suspended) at most once.

| Config | Bounds | Result |
|---|---|---|
| `Cancellation.cfg` | g, p, c1, c2 (late), batch, users cancel p and g | passes, 1,515,314 states |
| `Awaited.cfg` | g, p, w, c1, clearWaitingState, waitForResult(w), users cancel p and g | passes, 1,474,135 states |
| `Liveness.cfg` | g, p, c1 (late), batch, users cancel p and g, with liveness | passes, 62,587 states |
| `OnSettledParent.cfg` | c1's `onSettled` names p; users cancel p and c1 | passes, 47,891 states |
| `ResultWaitParent.cfg` | p in c1's `result_waiters` (waitForResult(c1)); users cancel p and c1 | passes, 100,550 states |
| `HoldAndWait.cfg` | mutation: `_private_lock_executions` locks row by row and waits holding them | fails `NoWaitCycle`: `p`'s settlement holds p and g and cascades to c1; a user's `cancel_execution(g)` has locked c1 (its array starts with linked children) and waits for p |
| `StaleSnapshot.cfg` | mutation: the cascade uses the children of the caller's first snapshot | fails `NoLateCompletion`: `p`'s settlement takes its snapshot, `ctx.invoke()` commits c2, the settlement locks p and cascades only the snapshot's children, and c2 later completes under a failed parent |
| `NotifyAfterLock.cfg` | mutation, the design before the fix: c1 is locked, then the parent it notifies | fails `NoWaitCycle`: `p`'s settlement holds p and its cascade waits for c1; c1's settlement (or `cancel_execution(c1)`) holds c1 and `_private_signal_settled` waits for p |

## Left out

- `drop_queue()`, `signal_with_start()`, `invoke()` superseding, schedule removal, event dispatch
  and listens. These take locks on other paths, and the last three also notify.
- Ancestors failed by `_private_fail_waiting_parents` notify their own result waiters and
  `onSettled` targets while settlement holds the child and those ancestors. The model gives `g` none.
- Postgres's deadlock detector and `DatabaseClient` retries. The model reports the cycle instead of
  aborting one side.
- Claim tokens, crashes, lost responses and stale-orchestrator recovery. `locked_by` is the claim.
- Deeper graphs (grandchildren of linked children, chains longer than g → p → w) and more than two
  concurrent transactions.
- Orphaned children (a child that completed after its parent stopped waiting fails in
  `orphaned_children`, not `terminal_failures`) do not cascade to their linked children. This is
  intended: the child's handler completed, and a completed execution leaves its linked children
  running. The failure only reports that nobody took the result.

Last checked against the code at dd852b9.
