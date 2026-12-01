# Claim fencing model

Promise: at most one attempt of an execution can settle, save steps or acknowledge signals at a
time. A late or retried request from an earlier claim (the same orchestrator after a lost
response, or a stale orchestrator that was recovered but still runs) never modifies a newer
claim, no execution stays locked by an orchestrator whose row is gone, and an execution claimed
by a worker that crashed or lost the claim's response is eventually released and run.

```sh
just verify claims    # the design passes, the mutations and the finding fail
```

| Property | Kind | Meaning |
|---|---|---|
| `FencedWrites` | invariant | a settlement or step save passes the fence only for the row's current claim |
| `NoOrphanLock` | invariant | every `locked_by` names a registered orchestrator, or one whose recovery is releasing it |
| `ClaimHeld` | invariant | a running attempt of a registered orchestrator still holds its claim (nothing released or re-claimed it) |
| `AllCompleted` | liveness | every execution completes |

| Action | Code |
|---|---|
| `ClaimStart` | `Worker.claim()` sending `getExecutions` with `held: [...this.held.keys()]`; `buildGetExecutions`'s `claim_clock` (`for key share` on the owner row; no row, no claim) |
| `ClaimCommit` | `claimed` (fresh `claim_token = gen_random_uuid()`) and `released_orphans` (`locked_by = o and not (e.id = any(held))`) committing; the response sets `this.held` and starts the attempt, or is lost (`getExecutions` is never retried) |
| `ClaimGiveUp` | a connection error while the claim statement still runs in Postgres; the worker polls again (only `LateClaims`) |
| `SaveStep` | `buildSaveStep`, `buildAckSignals` (`locked_by` + `claim_token`) |
| `Finish` | the flush sending a result to `buildReturnExecutions`; `retry` stands for a failure with attempts left or a sleep |
| `Resend` | `query()` retrying the settlement after a connection error |
| `Apply` | `valid_results ... locked_by = o and claim_token = r.claim_token for update of e`; `dup` is the original statement committing beside its retry |
| `ReceiveReply` / `LoseReply` | the settlement's response: `this.release(id, claimToken)` drops the held entry only for that token |
| `Crash` | the process dies; statements it sent may still commit |
| `RemoveBegin` | `_private_remove_orchestrators()`'s delete statement taking its snapshot (another orchestrator's heartbeat finds this one stale, crashed or alive) |
| `DeleteOwner` | `delete from _private_orchestrators`, waiting for the key share locks of claims in flight |
| `Release` | the second statement `update ... set locked_by = null where locked_by = any(v_ids)`, then commit |

## Mutations

| Config | Change | Exit | Counterexample |
|---|---|---|---|
| `NoClaimToken.cfg` | settlement and saveStep match `locked_by` only | 12 | p1 claims (token 1) and fails with retries left; a connection error leaves that settlement running beside its retry; one copy commits, p1 claims again (token 2), and the other copy releases token 2's claim |
| `SameSnapshot.cfg` | recovery releases what the delete's snapshot saw locked | 12 | p1's claim holds the owner-row lock; recovery takes its snapshot (nothing locked); the claim commits; the delete proceeds and the release misses the row, locked by a deleted orchestrator |
| `SameSnapshotLiveness.cfg` | the same, checked for completion | 13 | as above with p1 crashed: the execution is never claimed again |
| `NoOwnerLock.cfg` | claims read the owner row without `for key share` | 12 | p1's claim reads its row; recovery deletes it and releases nothing; the claim commits a row locked by a deleted orchestrator |
| `NoHeldRelease.cfg` | no `released_orphans` | 13 | a claim's response is lost and the row stays locked by a live orchestrator forever |

## Finding: a late claim statement releases a running execution

`LateClaimHeld.cfg` (exit 12) fails `ClaimHeld` on the current design, in four steps: p1 sends a
claim with `held = []`; the connection fails while Postgres still runs the statement (Postgres
does not notice a gone client while the statement waits on a row lock, e.g. in
`released_orphans`); p1 polls again on another connection, claims e1 (token 1), adds it to
`held` and starts the handler; the first statement then commits and its `released_orphans`
releases e1, which was not in the `held` it was sent with. The next claim by any worker runs e1
again while the first attempt still runs. The writes of the first attempt are fenced
(`FencedWrites`, `NoOrphanLock` and `AllCompleted` still pass with late claims, `LateClaims.cfg`),
so nothing is corrupted, but the handler runs twice at once. AGENTS.md assumes "A worker claims
one statement at a time, so no claim it does not hold is in flight", which a connection error
breaks: `getExecutions` has no deadline that cancels the statement. Possible fixes: give
`getExecutions` a `deadline` and wait for the cancellation before the next claim, or have
`released_orphans` skip rows claimed after the statement's caller last saw a response (e.g. pass
the worker's claim count or a per-worker claim generation and release only older claims).

## Bounds

| Config | Bounds | Distinct states |
|---|---|---|
| `ClaimFencing.cfg` | 1 execution, 2 orchestrators, 1 fault, 1 retry, no late claims | 91,678 |
| `TwoExecutions.cfg` | 2 executions, 1 fault, no retries, no late claims | 1,735,092 |
| `LateClaims.cfg` | 1 execution, 1 fault (late claims included), 1 retry | 422,989 |

A fault is one of: a crash of p1, a lost claim or settlement response, a statement committing
twice, a late claim. p2 (`Survivor`) never crashes and is never recovered as stale, so someone is
left to run the execution; p1 may be recovered as stale while it still runs (no fault needed).
With two faults (late claims included) the single-execution model has 9,057,997 states, too many
for `just verify`; it passes `TypeOK`, `FencedWrites` and `NoOrphanLock` (checked once, liveness
not checked).

Left out: batches and concurrency above one slot per worker, other queues, cancellation,
`attempts_exhausted`, signals and polling of running executions (`running`), suspension
(`release` on a suspended result), a recovered orchestrator restarting with a new id, recovery of
the survivor, and the worker stopping after it was recovered (it keeps running, which allows
more). Claims stop once every execution completed (a reduction: they would claim nothing).

Last checked against the code at b5e7858.
