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
(`_private_cancel_linked_children` → `_private_cancel_executions(children)`). A path that ends the child (its
settlement, or `cancel_execution(child)`) locks child, then parent, through `_private_signal_settled`
(the child's `onSettled` signal names the parent's key) or `_private_resolve_result_waits` (the
parent is in the child's `result_waiters`). Now an ending execution is locked together with the
executions it notifies, all at once with `_private_lock_executions()`:
- settlement's `notifying` CTE calls `_private_lock_notifying()` before `valid_results`, for claimed
  rows that are linked children or have result waiters or `onSettled`;
- `_private_cancel_executions()` (behind `cancel_execution()` and the cascade) adds
  `_private_notified_executions()` of its graph to its set.

`NotifyAfterLock.cfg` keeps the old order as a mutation. `lock-order.test.ts` has the four
interleavings: settlement or `cancel_execution` of the child, each with `onSettled` or
`result_waiters`.

The settlement gate reads the snapshot, and a parent's `ctx.waitForResult(child)` can append it to
`result_waiters` after that snapshot. The model found this (`ResultWaitParent.cfg` with a gate on
waiters alone), so children (`parent_execution_id`, set only by the insert) always take the
combined lock.

**Found and fixed: a failed waiting ancestor notifying its linked parent.** `AncestorNotify.cfg`
covers h → g → p: g is a linked child of h, g's `onSettled` names h, and g waits on p
(invokeAndWait). Postgres also returned `40P01` for this case. p's settlement held p, then g
(`_private_fail_waiting_parents`), then waited for h (`_private_signal_settled` for g). h's failure
held h, and its cascade (cancelling g) waited for g and p. `_private_lock_notifying` now also
locks, in the same step:
- the waiting ancestors that the failure of the rows it gets as failing (or finds flagged) fails;
- the executions those ancestors notify.

`AncestorsAfterLock.cfg` keeps the old order as a mutation.

**Lost notifications:** no ending path can drop a notification. Each one sends its notifications
after its writes, and locks the target only after re-reading it. When the target is still open, it
is notified under its lock, and a target that ended meanwhile needs nothing. The model checks the
locking, not delivery.

**The graph at once:** `cancel_execution()` used to end its target with the executions it waits on
and that wait on it, and then to call itself for every linked child, holding its locks. Now
`_private_cancel_executions()` ends everything it locked, linked subtree included, in one step, and
a cascade passes it up to 100 children at a time (`CascadeBatch`). A cascade that waits for a batch
holds what its caller locked and the batches before it, as it held the children before the one it
waited for.

**Known, not modelled:** flushes that settle results of two families crosswise deadlock: one settles
parent A (failing) and z1, the other parent z (failing) and a1, a1 a linked child of A and z1 of z.
Each holds its results when its cascade waits for the other's. Postgres aborts one with `40P01`,
which the settlement retries. The model has one batch, so it does not find this.

**Orphans:** a child that completed after its parent stopped waiting fails in `orphaned_children`
with "Parent timed out before child completed". It now cascades to its linked children like
`terminal_failures`. Its result is discarded and it ends as failed. The model counts orphans as
terminal for the cascade.

## Model

Executions: `g` waits on `p` (invokeAndWait, no timeout). `p` waits on `w` (invokeAndWait with a
timeout, `WithAwaited`). `c1` and `c2` are linked children of `p` (`cancel_with_parent`), and `c2`
is started by `p`'s `ctx.invoke()` while `p` runs (`LateChild`). With `WithH`, `g` is a linked
child of `h`, and with `GNotifiesH` its `onSettled` names `h`. Row locks are explicit: `owner[r]`
holds the transaction that locked `r`, and `want[t]` the row `t` waits for. A transaction keeps its
locks until it commits. Reads follow READ COMMITTED: a row another transaction holds is read as it
was last committed (`saved`: status, waits and the `cancelled` flag), so a statement that filters
and then locks still waits for that row, then re-checks it. Statements that lock one row and hold
nothing else are single atomic steps. An `onSettled` target flagged `cancelled` gets no signal
(`_private_signal_settled` and `_private_notified_executions` skip it), so it is not locked either;
the conformance tests found that the model had ignored the flag there.

| Action | Code |
|---|---|
| `Claim` | `buildGetExecutions` (`for update skip locked`) |
| `Invoke` | `startExecution` (`ctx.invoke()` with `cancelWithParent`): locks the claimed parent row and inserts the child. It does not check `cancelled`, so it can commit while the cancelled attempt is being settled |
| `StartSettle`, `StartBatch`, `BeginLock` | `buildReturnExecutions` taking its snapshot. With `LockNotified`, the `notifying` CTE runs a frame with `fx = "settle"` (`_private_lock_notifying`) over the claimed rows and the executions they notify. `StartBatch` is `p` (permanent failure) and `c1` (completion) in one flush |
| `SLock` | `valid_results ... for update of e`, one claimed row at a time; reads `cancelled` from the locked row |
| `SLocks` | `_private_complete_children` (waiting parent of a completed child), `_private_fail_waiting_parents` (ancestors, child first), `_private_resolve_result_waits` (result waiters) |
| `SWrite` | the write CTEs: completed, orphaned, failed, released rows, woken parents, failed ancestors |
| `SNotify` | `_private_resolve_result_waits` and `_private_signal_settled`: lock the executions that the ended rows (completed, failed, orphaned, failed ancestors) notify |
| `Cascade` | `_private_cancel_linked_children`: children read after the writes, then `_private_cancel_executions` for `CascadeBatch` of them at a time, in id order |
| `StartCancel` | `cancel_execution()` called by a user, on `p`, `g` or `c1` |
| `FRead`, `FLock`, `FWait`, `FCheck` | `_private_cancel_executions()`'s loop (and `_private_lock_notifying`'s, which has the same shape). The first iteration locks nothing and reads the set: the graph (descendants, unclaimed ancestors, and the linked children of all of these; of a running or ended target, or a running linked child, itself alone), plus with `LockNotified` the executions it notifies (`Notified`). `_private_lock_executions` takes `for update nowait` on the whole set, or waits for one busy row alone (a rolled-back subtransaction) and retries. The set is read again after locking, and a changed set releases the frame's locks |
| `FrameAct` | after the loop: running rows of the graph are flagged, pending ones fail, ended ones stay |
| `FNotify` | `_private_cancel_executions`'s `_private_resolve_result_waits` and `_private_signal_settled` for the rows it failed: lock the executions they notify |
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
| `Cancellation.cfg` | g, p, c1, c2 (late), batch, users cancel p and g | passes, 1,314,402 states |
| `CascadeBatches.cfg` | the same with `CascadeBatch = 1`: the cascade takes c1 and c2 in two batches | passes, 1,330,146 states |
| `Awaited.cfg` | g, p, w, c1, clearWaitingState, waitForResult(w), users cancel p and g | passes, 1,517,224 states |
| `Liveness.cfg` | g, p, c1 (late), batch, users cancel p and g, with liveness | passes, 71,340 states |
| `OnSettledParent.cfg` | c1's `onSettled` names p; users cancel p and c1 | passes, 48,384 states |
| `ResultWaitParent.cfg` | p in c1's `result_waiters` (waitForResult(c1)); users cancel p and c1 | passes, 91,093 states |
| `AncestorNotify.cfg` | h → g → p, g's `onSettled` names h; users cancel h and g | passes, 482,210 states |
| `AncestorsAfterLock.cfg` | mutation, the design before the second fix: the failed ancestors and their targets are locked after the child | fails `NoWaitCycle`: h's settlement holds h and its cascade waits for p; p's settlement holds p and g, and `_private_signal_settled` for g waits for h |
| `HoldAndWait.cfg` | mutation: `_private_lock_executions` locks row by row and waits holding them | fails `NoWaitCycle`: `p`'s settlement holds p and g and cascades to c1; a user's `cancel_execution(g)` has locked c1 (first in its set) and waits for p |
| `StaleSnapshot.cfg` | mutation: a cascade uses the children of the caller's first snapshot, and a cancel the graph of its first read | fails `NoLateCompletion`: `p`'s settlement takes its snapshot, `ctx.invoke()` commits c2, the settlement locks p and cascades only the snapshot's children, and c2 later completes under a failed parent |
| `NotifyAfterLock.cfg` | mutation, the design before the fix: c1 is locked, then the parent it notifies | fails `NoWaitCycle`: `p`'s settlement holds p and its cascade waits for c1; c1's settlement (or `cancel_execution(c1)`) holds c1 and `_private_signal_settled` waits for p |

`covers` lists the SQL functions and builders these actions stand for (`just verify-drift`).

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-cancellation.test.ts` runs the real statements
with the model's transactions. Each `settle_<row>` or `cancel_<row>` is an open transaction on a
connection of its own, so its statement can finish before its separate `Commit` step:
- `StartSettle` runs `buildReturnExecutions` in it, and `StartCancel` runs `cancel_execution()`;
- `Commit` commits it;
- `Claim` and `Invoke` are `getExecutions` and `startExecution`.

The code takes a statement's steps (`FRead` ... `SNotify`) inside one statement: it runs until it
waits for a lock or is done. So the tests replay eager behaviours. `eagerBehavior()` asks
everystate for the behaviour of a configuration where, after each event, the transaction that can
move steps until it waits or is done. The test compares the real system with the model in two
places, using `pgrowlocks`, `pg_locks` and statuses:
- where a model transaction starts to wait: who holds which row, and who waits for which;
- where its statement is done: what it holds.

It also compares the committed statuses after each commit. The steps inside a statement are not
compared.

- Conformance:
  - the resolved deadlock interleaving;
  - `cancel_execution(c1)` locking the parent its `onSettled` names (no behaviour of
    `NotifyAfterLock.cfg`);
  - a failure waiting for an ancestor's notified execution without holding the ancestor (no
    behaviour of `AncestorsAfterLock.cfg`);
  - a cancel cascading over a child started while it waited (no behaviour of `StaleSnapshot.cfg`).

  A mutation whose statements take other steps is checked against the run's events and observed
  states with `-hidden`: as many steps as the largest gap, plus 4.
- Replay:
  - the events of the `NotifyAfterLock.cfg` and `AncestorsAfterLock.cfg` counterexamples, taken
    eagerly on the design the code has and committed: every transaction ends on the code as in the
    model;
  - seeded `-simulate` behaviours of `OnSettledParent.cfg`, `AncestorNotify.cfg` and
    `Cancellation.cfg`, with their events re-taken eagerly. Skipped are behaviours with a batch,
    since the harness claims each row with its own orchestrator, and behaviours whose events
    cannot happen once statements run eagerly. The latter is mostly a commit of a statement that,
    run eagerly, waits for a lock.

`pgrowlocks` gives no backend for a lock taken in a subtransaction (the `begin ... exception`
blocks of `_private_lock_executions`). So each transaction whose statement is done tests the
locked rows itself with `for update nowait` in a savepoint.

## Left out

- `drop_queue()`, `signal_with_start()`, schedule removal, event dispatch and listens. These take locks on other paths, and the last three also notify.
- Result waiters of failed ancestors (only `onSettled` is modelled for `g`). They are locked by the
  same function.
- Postgres's deadlock detector and `DatabaseClient` retries. The model reports the cycle instead of
  aborting one side.
- Claim tokens, crashes, lost responses and stale-orchestrator recovery. `locked_by` is the claim.
- Deeper graphs (grandchildren of linked children, chains longer than g → p → w) and more than two
  concurrent transactions.

Last checked against the code with migration 4 (on 5b9ebe0), with the conformance and replay tests.
