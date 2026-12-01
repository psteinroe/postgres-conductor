# Cancellation model

Promises (AGENTS.md, "Cancel With Parent", "Cascade Failures", "Lock Order"):

1. No deadlock: `cancel_execution()`, settlement, `clearWaitingState` and
   `_private_register_event_race` never wait for each other's row locks in a cycle.
2. When an execution ends by permanent failure or cancellation, every `cancelWithParent` child and
   every waiting ancestor ends too. This includes a child started while the cancel waited for a lock,
   and a child completed in the same settlement batch stays completed.
3. Cancelling a running execution only flags it, and its settlement cascades.

```sh
just verify cancellation    # passes, mutations fail, findings fail (see below)
```

**Finding: promise 1 does not hold when a linked child notifies its own parent.**
`OnSettledParent.cfg` and `ResultWaitParent.cfg` fail `NoWaitCycle`, and the same interleaving
against Postgres aborts the parent's settlement with `40P01 deadlock detected`. The parent's
settlement locks parent, then child (`_private_cancel_linked_children` → `cancel_execution(child)`).
The child's settlement locks child, then parent, through `_private_signal_settled` (the child was
started with `onSettled: { signal }` naming the parent's key) or through
`_private_resolve_result_waits` (the parent is in the child's `result_waiters`). The lock-order
rules "a parent before its linked children" and "a settled execution before its `onSettled` target
or result waiters" contradict each other when the target is the linked parent. `DatabaseClient`
retries `40P01`, so the cost is a `deadlock_timeout` (1s) stall and an aborted statement, not a
hang.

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
| `StartSettle`, `StartBatch` | `buildReturnExecutions` taking its snapshot. `StartBatch` is `p` (permanent failure) and `c1` (completion) in one flush |
| `SLock` | `valid_results ... for update of e`, one claimed row at a time; reads `cancelled` from the locked row |
| `SLocks` | `_private_complete_children` (waiting parent of a completed child), `_private_fail_waiting_parents` (ancestors, child first), `_private_resolve_result_waits` (result waiters) |
| `SWrite` | the write CTEs: completed, orphaned, failed, released rows, woken parents, failed ancestors |
| `SNotify` | `_private_signal_settled` after `writes`: locks the `onSettled` target |
| `Cascade` | `_private_cancel_linked_children`: children read after the writes, then `cancel_execution(child)` for each one |
| `StartCancel` | `cancel_execution()` called by a user |
| `FRead`, `FLock`, `FWait`, `FCheck` | `cancel_execution()`'s loop. The first iteration locks nothing and reads the graph. `_private_lock_executions` takes `for update nowait` on the whole set, or waits for one busy row alone (a rolled-back subtransaction) and retries. The graph (descendants, unclaimed ancestors, linked children) is read again after locking, and a changed graph releases the frame's locks |
| `FrameAct` | after the loop: a running target is only flagged; otherwise running descendants are flagged, pending rows of the graph fail, and their linked children are cascaded |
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
| `Cancellation.cfg` | g, p, c1, c2 (late), batch, users cancel p and g | passes, 1,175,690 states |
| `Awaited.cfg` | g, p, w, c1, clearWaitingState, waitForResult(w), users cancel p and g | passes, 1,144,636 states |
| `Liveness.cfg` | g, p, c1 (late), batch, users cancel p and g, with liveness | passes, 50,358 states |
| `HoldAndWait.cfg` | mutation: `_private_lock_executions` locks row by row and waits holding them | fails `NoWaitCycle`: `p`'s settlement holds p and g and cascades to c1; a user's `cancel_execution(g)` has locked c1 (its array starts with linked children) and waits for p |
| `StaleSnapshot.cfg` | mutation: the cascade uses the children of the caller's first snapshot | fails `NoLateCompletion`: `p`'s settlement takes its snapshot, `ctx.invoke()` commits c2, the settlement locks p and cascades only the snapshot's children, and c2 later completes under a failed parent |
| `OnSettledParent.cfg` | finding: linked child with `onSettled` naming its parent | fails `NoWaitCycle` (see above) |
| `ResultWaitParent.cfg` | finding: parent in its linked child's `result_waiters` | fails `NoWaitCycle` (see above) |

## Left out

- `drop_queue()`, `signal_with_start()`, `invoke()` superseding, schedule removal, event dispatch
  and listens. These take locks on other paths.
- Postgres's deadlock detector and `DatabaseClient` retries. The model reports the cycle instead of
  aborting one side.
- Claim tokens, crashes, lost responses and stale-orchestrator recovery. `locked_by` is the claim.
- Deeper graphs (grandchildren of linked children, chains longer than g → p → w) and more than two
  concurrent transactions.
- An orphaned child (completed, but its parent stopped waiting) fails with "Parent timed out" in
  `orphaned_children`, not in `terminal_failures`, so its own linked children are not cascaded. The
  model gives `p` and `w` no linked children of their own, so it does not check this case.

Last checked against the code at b4d316a.
