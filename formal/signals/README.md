# Signal settlement model

Promise: a completion never drops a signal its handlers did not get.

```sh
just verify signals    # the model passes, the mutation fails
```

| Action | Code |
|---|---|
| `Send` | `_private_store_signal()` (insert + `signal_count + 1`, one transaction under the row lock) |
| `Claim` | `buildGetExecutions` reading undelivered signals |
| `Poll` | the running poll (`running` in `getExecutions`) |
| `Deliver` | `SignalInbox` running a handler and acknowledging it |
| `BeginSettle` | inbox drain, then `buildReturnExecutions` taking its snapshot |
| `Settle` | `valid_results ... for update` and `signal_requeued` |

`SnapshotCount.cfg` reads `signal_count` from the snapshot instead of the locked row. The checker
finds: claim, settlement starts, a sender commits a signal, settlement completes with it undelivered.

Bounds: 3 signals, one worker, one execution. Left out: delayed signals, actors, `ctx.complete()`,
crashes and retries, several workers and claim tokens, signal names without a handler.

## Trace conformance

`packages/pgconductor-js/tests/integration/signal-conformance.test.ts` runs the real worker and
settlement and records one observation per model step (`action`, `params` and the variables the
database shows: `status`, `stored`, `delivered`, `count`; `inbox`, `phase` and the snapshot stay
unlogged). The test drives every step itself, with no hook in product code: it sends signals at
chosen points, gates the handler and its `ctx.onSignal` acknowledgements, wraps
`returnExecutions`, and reads the row and its signals on its own connection after each step, so
observations are in commit order. `status` is `running` only for the claim token of the last
recorded `Claim`. `Poll` is logged when a handler starts for a signal sent during the attempt.
Each run is checked with `everystate conform` (exit 0).

| Trace | Run |
|---|---|
| `traces/settle-race.jsonl` | a sender holds the row lock with `s3` uncommitted while settlement takes its snapshot and waits for the lock; `s3` commits, settlement re-queues, attempt 2 delivers `s3` and completes. It does not conform to `SnapshotCount.cfg` (exit 20). |
| `traces/send-after-return.jsonl` | `s2` is sent after the handler returned, before settlement starts; settlement re-queues |
| `traces/settle-race-completed.jsonl` | hand-mutated `settle-race`: settlement completes with `s3` undelivered (exit 20) |

```sh
cd packages/pgconductor-js
AGENT=1 pnpm vitest run tests/integration/signal-conformance.test.ts
# refresh the fixtures from a run
AGENT=1 PGC_TRACE_DIR=/tmp/pgc-traces pnpm vitest run tests/integration/signal-conformance.test.ts
```

Last checked against the code at b5e7858.
