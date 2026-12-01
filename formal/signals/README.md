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

Last checked against the code at b5e7858.
