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

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-signals.test.ts` has one driver per action that
forces the step on the real worker and settlement (see "Conformance and replay" in
`formal/README.md`): claims and running polls pass a valve one call at a time (`Claim`, `Poll`), the
handler and its `ctx.onSignal` acknowledgements wait on gates (`Deliver`, `BeginSettle`), and
settlement waits until `Settle` lets it run. A `Send` between `BeginSettle` and `Settle` is stored by
a sender holding the row lock settlement waits for, and observed in that transaction. After every
step the test reads `status`, `stored`, `delivered` and `count` on its own connection (`inbox`,
`phase` and the snapshot stay unlogged).

- Conformance: two hand-picked step orders, checked with `everystate conform` (exit 0).
- Replay: `SnapshotCount.cfg`'s counterexample, taken on `SignalSettlement.cfg` with `behaviorOf()`
  and continued to completion: the real settlement re-queues and the next attempt delivers the
  signal. Against the mutation's own states the replay fails at `Settle`. Then five behaviours of
  `-simulate num=40 -depth 24 -seed 3` are replayed and compared step by step.
- The code takes only the behaviours that deliver signals in the order they were sent:
  `SignalInbox` runs one handler at a time in `seq` order, the model delivers any signal read. The
  replay skips the others.

| Trace | Run |
|---|---|
| `traces/settle-race.jsonl` | a sender holds the row lock with `s3` uncommitted while settlement takes its snapshot and waits for the lock; `s3` commits, settlement re-queues, attempt 2 delivers `s3` and completes. It does not conform to `SnapshotCount.cfg` (exit 20). |
| `traces/unread-signal.jsonl` | `s2` is stored after the last poll of the attempt; settlement re-queues and attempt 2 delivers it |
| `traces/settle-race-completed.jsonl` | hand-mutated `settle-race`: settlement completes with `s3` undelivered (exit 20) |

```sh
cd packages/pgconductor-js
AGENT=1 pnpm vitest run tests/integration/formal-signals.test.ts
# refresh the fixtures from a run
AGENT=1 PGC_TRACE_DIR=/tmp/pgc-traces pnpm vitest run tests/integration/formal-signals.test.ts
```

Last checked against the code at b5e7858.
