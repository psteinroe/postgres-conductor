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
| `ClaimStart` | `Worker.claim()` sending `getExecutions` with `held: { ids: [...this.held.keys()], generation: ++this.claimGeneration }`; `buildGetExecutions`'s `claim_clock` (`for key share` on the owner row; no row, no claim), when its snapshot has something to claim or release (`Work`); an idle poll locks and writes nothing, so it is left out, except one that may still run after the worker gave up on it (`LateClaims`) |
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

The attempt actions take the claim token `t` (`SaveStep(t)`, `Finish(t, out)`, `Resend(t)`,
`Apply(kind, t, dup)`, `ReceiveReply(t)`, `LoseReply(t)`): a token names one attempt, its
settlement and its step save. `everystate conform` finds an action in `Next` only under a
quantifier over a constant set, so they range over `1..MaxTokens`; `TypeOK` fails if claims make
more tokens than that, so the bound never hides a behaviour (each configuration has the same
state count as without it).

`covers` lists the functions and methods these actions stand for; `just verify-drift` flags a
change to them that does not touch this directory.

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-claims.test.ts` runs two real orchestrators
(one worker each, concurrency 1) on one execution and forces the model's steps on them:

| Action | Driver |
|---|---|
| `ClaimStart(o)` | takes o's next `getExecutions` call when its held list and batch size (`full`) are the model's; a call that arrived before a step changed them is answered with nothing and never runs (a claim that never reached Postgres) |
| `ClaimCommit(o, i, lost)` | runs the i-th held call on the code's `DatabaseClient`; its result reaches the worker, the call rejects after the commit (`lost`), or, after `ClaimGiveUp`, it goes nowhere |
| `ClaimGiveUp(o)` | rejects o's live call before it ran: the statement commits later, at its `ClaimCommit` |
| `Finish(t, out)` | opens the handler of claim t, which returns or (`retry`) calls `ctx.sleep(0)` and is released; waits until its `returnExecutions` call arrives |
| `Apply("settle", t, dup)` | runs claim t's held settlement call (again, for `dup`) |
| `ReceiveReply(t)` / `LoseReply(t)` | resolves or rejects the worker's settlement call; after a rejection `settleEach` sends it again, which `Resend(t)` waits for |
| `Crash(o)` | stops answering o's calls and opening its handlers; its statements still run when the model says |
| `RemoveBegin(o)` | holds o's orchestrator row `for no key update` and calls `_private_remove_orchestrators(p_id)`, which waits on it (claims' `for key share` still pass) |
| `DeleteOwner(o)` / `Release(o)` | reads the state (nothing committed yet), lets the delete go and waits for the function; its release commits with it |

Observed after each step, on the test's own connection: `status`, `lockedBy` and `token` of e1
(claim tokens numbered in the order claims made them, as the model does). The conformance tests
force three races (the late claim, recovery racing a claim with a late settlement of the
recovered orchestrator, a settlement committing twice) and show each run is no behaviour of the
mutation it rules out (`NoGeneration`, `SameSnapshot`, `NoClaimToken`). The replay tests run the
`NoGeneration` counterexample on the fixed design (the real late claim keeps e1, and differs from
the mutation's state at that step) and four seeded `-simulate` behaviours of `ClaimFencing.cfg`.
Behaviours with `SaveStep` are skipped (a save the fence rejects makes the real attempt hang up
as suspended, a step the model leaves out), and so are ones with a step between `DeleteOwner` and
`Release` (the function releases right after its delete).

## Mutations

| Config | Change | Exit | Counterexample |
|---|---|---|---|
| `NoGeneration.cfg` | `released_orphans` without the `claim_generation` check (the code before this fix) | 12 | p1 sends a claim with `held = []` and gives up on it after a connection error while Postgres still runs it; p1 claims again, gets e1 and starts its handler; the first statement commits and releases e1, which was not in its held list, so e1 runs twice at once |
| `NoClaimToken.cfg` | settlement and saveStep match `locked_by` only | 12 | p1 claims (token 1) and fails with retries left; a connection error leaves that settlement running beside its retry; one copy commits, p1 claims again (token 2), and the other copy releases token 2's claim |
| `SameSnapshot.cfg` | recovery releases what the delete's snapshot saw locked | 12 | p1's claim holds the owner-row lock; recovery takes its snapshot (nothing locked); the claim commits; the delete proceeds and the release misses the row, locked by a deleted orchestrator |
| `SameSnapshotLiveness.cfg` | the same, checked for completion | 13 | as above with p1 crashed: the execution is never claimed again |
| `NoOwnerLock.cfg` | claims read the owner row without `for key share` | 12 | p1's claim reads its row; recovery deletes it and releases nothing; the claim commits a row locked by a deleted orchestrator |
| `NoHeldRelease.cfg` | no `released_orphans` | 13 | a claim's response is lost and the row stays locked by a live orchestrator forever |
| `GateWithoutOrphans.cfg` | a claim locks its owner row only for executions to claim, not for ones to release | 13 | a claim's response is lost; every later poll has nothing to claim, so it releases nothing and the row stays locked by a live orchestrator |

`NoGeneration.cfg` is the bug this model found: AGENTS.md assumed "a worker claims one statement
at a time, so no claim it does not hold is in flight", which a connection error breaks.
`claim-ownership.test.ts` ("a claim that commits after the worker gave up on it does not release a
newer claim") reproduces it against Postgres.

## Bounds

| Config | Bounds | Distinct states |
|---|---|---|
| `ClaimFencing.cfg` | 1 execution, 2 orchestrators, 1 fault, 1 retry, 4 tokens | 90,399 |
| `TwoFaults.cfg` | 1 execution, 2 faults, 1 retry, 5 tokens | 735,817 |
| `TwoExecutions.cfg` | 2 executions, 1 fault, no retries, no late claims, 5 tokens | 573,848 |

A fault is one of: a crash of p1, a lost claim or settlement response, a statement committing
twice, a late claim. p2 (`Survivor`) never crashes and is never recovered as stale, so someone is
left to run the execution; p1 may be recovered as stale while it still runs (no fault needed).

Left out: batches and concurrency above one slot per worker, other queues, cancellation,
`attempts_exhausted`, signals and polling of running executions (`running`), suspension
(`release` on a suspended result), a recovered orchestrator restarting with a new id, recovery of
the survivor, the worker stopping after it was recovered (it keeps running, which allows more),
and a second `Worker` for the same orchestrator and queue (the orchestrator refuses one, and keeps
its workers, so the generation only grows).

Last checked against the code at 5080e97 with the owner lock taken only for work.
