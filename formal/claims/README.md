# Claim fencing model

Promise: at most one attempt of an execution can settle, save steps or acknowledge signals at a
time. A late or retried request from an earlier claim (the same orchestrator after a lost
response or a claim statement it gave up on, or a stale orchestrator that was recovered but still
runs) never modifies or releases a newer claim, no execution stays locked by an orchestrator
whose row is gone, and an execution claimed by a worker that crashed or lost the claim's response
is eventually released and run.

```sh
just verify claims    # the design passes, the mutations fail
```

| Property | Kind | Meaning |
|---|---|---|
| `FencedWrites` | invariant | a settlement or step save passes the fence only for the row's current claim |
| `NoOrphanLock` | invariant | every `locked_by` names a registered orchestrator, or one whose recovery is releasing it |
| `ClaimHeld` | invariant | a running attempt of a registered orchestrator still holds its claim (nothing released or re-claimed it) |
| `AllCompleted` | liveness | every execution completes |

| Action | Code |
|---|---|
| `ClaimStart` | `Worker.claim()` sending `getExecutions` with `held: { ids: [...this.held.keys()], generation: ++this.claimGeneration }`; `buildGetExecutions`'s `claim_clock` (`for key share` on the owner row; no row, no claim) |
| `ClaimCommit` | `claimed` (fresh `claim_token = gen_random_uuid()`, `claim_generation` = the statement's) and `released_orphans` (`locked_by = o and not (e.id = any(held.ids)) and coalesce(e.claim_generation, 0) < held.generation`) committing; the response sets `this.held` and starts the attempt, or is lost (`getExecutions` is never retried) |
| `ClaimGiveUp` | a connection error while Postgres still runs the claim statement (it waits on a lock, or the query reaches the server late); the worker polls again (only `LateClaims`) |
| `SaveStep` | `buildSaveStep`, `buildAckSignals` (`locked_by` + `claim_token`) |
| `Finish` | the flush sending a result to `buildReturnExecutions`; `retry` stands for a failure with attempts left or a sleep |
| `Resend` | `query()` retrying the settlement after a connection error |
| `Apply` | `valid_results ... locked_by = o and claim_token = r.claim_token for update of e`; `dup` is the original statement committing beside its retry |
| `ReceiveReply` / `LoseReply` | the settlement's response: `this.release(id, claimToken)` drops the held entry only for that token |
| `Crash` | the process dies; statements it sent may still commit |
| `RemoveBegin` | `_private_remove_orchestrators()`'s delete statement taking its snapshot (another orchestrator's heartbeat finds this one stale, crashed or alive) |
| `DeleteOwner` | `delete from _private_orchestrators`, waiting for the key share locks of claims in flight |
| `Release` | the second statement `update ... set locked_by = null where locked_by = any(v_ids)`, then commit |

The generation is not a number in the model: `srv[o]` keeps o's claim statements in the order
they were sent, and each one has the set `newer` of rows whose `claim_generation` is above its
own (rows a later statement claimed). That is all `released_orphans` compares, and it keeps the
state space finite.

## Mutations

| Config | Change | Exit | Counterexample |
|---|---|---|---|
| `NoGeneration.cfg` | `released_orphans` without the `claim_generation` check (the code before this fix) | 12 | p1 sends a claim with `held = []` and gives up on it after a connection error while Postgres still runs it; p1 claims again, gets e1 and starts its handler; the first statement commits and releases e1, which was not in its held list, so e1 runs twice at once |
| `NoClaimToken.cfg` | settlement and saveStep match `locked_by` only | 12 | p1 claims (token 1) and fails with retries left; a connection error leaves that settlement running beside its retry; one copy commits, p1 claims again (token 2), and the other copy releases token 2's claim |
| `SameSnapshot.cfg` | recovery releases what the delete's snapshot saw locked | 12 | p1's claim holds the owner-row lock; recovery takes its snapshot (nothing locked); the claim commits; the delete proceeds and the release misses the row, locked by a deleted orchestrator |
| `SameSnapshotLiveness.cfg` | the same, checked for completion | 13 | as above with p1 crashed: the execution is never claimed again |
| `NoOwnerLock.cfg` | claims read the owner row without `for key share` | 12 | p1's claim reads its row; recovery deletes it and releases nothing; the claim commits a row locked by a deleted orchestrator |
| `NoHeldRelease.cfg` | no `released_orphans` | 13 | a claim's response is lost and the row stays locked by a live orchestrator forever |

`NoGeneration.cfg` is the bug this model found: AGENTS.md assumed "a worker claims one statement
at a time, so no claim it does not hold is in flight", which a connection error breaks.
`claim-ownership.test.ts` ("a claim that commits after the worker gave up on it does not release a
newer claim") reproduces it against Postgres.

## Bounds

| Config | Bounds | Distinct states |
|---|---|---|
| `ClaimFencing.cfg` | 1 execution, 2 orchestrators, 1 fault, 1 retry | 132,510 |
| `TwoFaults.cfg` | 1 execution, 2 faults, 1 retry | 916,487 |
| `TwoExecutions.cfg` | 2 executions, 1 fault, no retries, no late claims | 1,735,092 |

A fault is one of: a crash of p1, a lost claim or settlement response, a statement committing
twice, a late claim. p2 (`Survivor`) never crashes and is never recovered as stale, so someone is
left to run the execution; p1 may be recovered as stale while it still runs (no fault needed).

Left out: batches and concurrency above one slot per worker, other queues, cancellation,
`attempts_exhausted`, signals and polling of running executions (`running`), suspension
(`release` on a suspended result), a recovered orchestrator restarting with a new id, recovery of
the survivor, the worker stopping after it was recovered (it keeps running, which allows more),
and a second `Worker` for the same orchestrator and queue (the orchestrator refuses one, and keeps
its workers, so the generation only grows). Claims stop once every execution completed (a
reduction: they would claim nothing).

Last checked against the code at CODE_SHA.
