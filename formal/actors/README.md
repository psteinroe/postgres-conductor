# Actor signals model

Promises:

1. No signal stored for an open actor is lost: every signal whose name the actor handles reaches a
   `ctx.onSignal` handler, unless the actor ended through `ctx.complete()` or failure. A signal for
   a name without a handler stays undelivered (`NoLostSignal`).
2. An idle actor with an undelivered due signal is not left asleep (`IdleWakes`).
3. `ctx.complete()` is final: nothing re-opens the execution (`CompleteIsFinal`).
4. With activations that return, the actor goes quiet: a signal without a handler, an alarm or a
   delayed signal costs a bounded number of activations (`Quiet`, in `Quiet.cfg`).

```sh
just verify actors    # the model passes, the mutations fail
```

The actor follows the documented pattern: it registers its handlers before it awaits anything, so
`Handled` is `signal_names` of every attempt, and it ends an activation with `ctx.untilIdle()`. In
`ActorSignals.cfg` an activation may also run forever (no fairness on `Return`), so signals must
reach a running activation without waiting for it to end.

| Action | Code |
|---|---|
| `Send` | `signal_execution()` locking the open row, then `_private_store_signal()`: insert (seq), `signal_count + 1`, and for an unlocked idle actor `run_at = least(run_at, deliver_at)` (delayed) or `run_at = now, waiting_step_key = null` (immediate) |
| `ClaimBegin` | `buildGetExecutions` starting: `claim_clock` and the snapshot, in which the row is a candidate and its due undelivered signals are read |
| `ClaimLock` | `for update skip locked` rechecking the newest row version, `claimed` locking it and clearing `waiting_step_key`; the snapshot's signals prime the `SignalInbox` |
| `Poll` | `running_signals` of the running poll: immediate signals with `seq > after_seq`, every due delayed signal whatever its seq; `SignalInbox.push` skipping ids it has |
| `StartHandler`, `Ack` | `SignalInbox.consume` running a handler, then `opts.ack` setting `delivered_at` |
| `Skip` | `SignalInbox.consume` skipping a signal whose name has no handler |
| `Return` | `ctx.untilIdle()` stopping the quiet inbox (`stopIfQuiet`), the activation returning, `close({ drain: false })`, an `idle` result with `ctx.setAlarm()` |
| `Complete` | `ctx.complete()`, also from a running handler: a `completed` result with `final: true` |
| `Fail` | a throwing activation: `failed` (retried) or `permanently_failed` |
| `SettleBegin` | `buildReturnExecutions` starting: `now_ts` and the snapshot (the unlocked `signal_count`, undelivered signals) |
| `Settle` | `valid_results ... for update`, `signal_requeued`, then `updated_signal_requeued`, `updated_idle` (`run_at = least(alarm, next delayed signal)`), the completion, retry or failure |
| `Crash` | the worker process dying, also between a handler and its acknowledgement, or after a claim whose response was lost |
| `Release` | `_private_remove_orchestrators()` (stale recovery) or `released_orphans` of the next claim |
| `Tick` | time passing |

Mutations, each with the counterexample the checker finds:

- `IdleSkipsRequeue.cfg` (exit 13): idle results skip `signal_requeued`. The activation returns,
  settlement takes its snapshot, a sender stores `a` under the row lock (the row is locked, so it
  does not wake it), settlement sets the actor idle with no alarm: `a` is never delivered.
- `NoIdleWake.cfg` (exit 13): `_private_store_signal()` does not wake an idle actor. The actor goes
  idle with no alarm, `a` is stored: it sleeps forever with `a` undelivered.
- `DelayedBySeq.cfg` (exit 13): the running poll reads a due delayed signal only with
  `seq > after_seq`. The idle actor's alarm is at 2; at 1 `b` is stored with `at: 2` (seq 1), then
  `a` (seq 2) wakes the actor; the claim reads only `a` (b is not due), so `after_seq` is 2; at 2
  `b` is due but its seq is below `after_seq`, and the activation, which keeps running, never
  receives it.
- `FinalRequeued.cfg` (exit 12): `signal_requeued` does not skip a final result. A signal stored
  during the activation re-queues the execution that called `ctx.complete()`.

Bounds: one actor, one worker at a time (a crashed one is replaced), two signals (`a` for `n1`,
immediate; `b` for `n2`, sent with `at: 2`, so immediate when sent at 2 or later), time 0..3, at
most one crash or retried failure. `ActorSignals.cfg`: 151,841 distinct states; `Quiet.cfg`
(`n2` has no handler, every activation returns): 119,116. It also passes at time 0..4 with two
faults (686,355 distinct states, 8s).

Left out: registering a handler after the handler awaited (a signal reached before it is skipped
and re-queues the execution on every attempt; the docs require registering first), an activation
that returns without `ctx.untilIdle()` (`close({ drain: false })` may leave read signals undelivered;
they re-queue the next activation), the order in which the inbox delivers (any order is allowed),
several workers and claim tokens, `attempts_exhausted` after crashes, retry backoff (a retry is due
at once), signal waits (`ctx.waitForAny()` signal branches, `due_signal_branches`), listens,
cancellation, `signal_with_start()` inserting the execution, and running signal handlers that
acknowledge after a sibling failed or hung up (the model drops them, which leaves more undelivered).

Last checked against the code at b5e7858.
