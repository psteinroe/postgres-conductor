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
pnpm vitest run tests/integration/formal-actors.test.ts    # in packages/pgconductor-js
```

The actor follows the documented pattern: it registers its handlers before it awaits anything, so
`Handled` is `signal_names` of every attempt, and it ends an activation with `ctx.untilIdle()`. In
`ActorSignals.cfg` an activation may also run forever (no fairness on `Return`), so signals must
reach a running activation without waiting for it to end.

| Action | Code |
|---|---|
| `Send` | `signal_execution()` locking the open row, then `_private_store_signal()`: insert (seq), `signal_count + 1`, and for an unlocked idle actor `run_at = least(run_at, deliver_at)` (delayed) or `run_at = now, waiting_step_key = null` (immediate) |
| `ClaimBegin` | `buildGetExecutions` starting: `claim_clock` and the snapshot, in which the row is a candidate and its due undelivered signals are read |
| `ClaimLock` | `for update skip locked` rechecking the newest row version, `claimed` locking it and clearing `waiting_step_key`; the snapshot's signals, in seq order, prime the `SignalInbox` |
| `Poll` | `running_signals` of the running poll (`claim` in `worker.ts`): immediate signals with `seq > after_seq`, every due delayed signal whatever its seq, in seq order; `SignalInbox.push` skipping ids it has |
| `StartHandler`, `Ack` | `SignalInbox.consume` running the handler of the next queued signal, then `opts.ack` (`buildAckSignals`) setting `delivered_at`. A handler still running when the activation completed or threw finishes and is acknowledged before the worker reports the result (`signals.close({ drain: false })` in `executeSingleTask`) |
| `Skip` | `SignalInbox.consume` skipping a signal whose name has no handler |
| `Return(a)` | `ctx.setAlarm()`, `ctx.untilIdle()` stopping the quiet inbox (`whenQuiet`, `stopIfQuiet`), the activation returning, `close({ drain: false })`, an `idle` result with `reschedule_in_ms` (`a` ticks; `INF` without an alarm) |
| `Complete` | `ctx.complete()` in the activation: a `completed` result with `final: true` |
| `CompleteInHandler` | `ctx.complete()` in the running handler, which hangs up (`hangUpSignalHandler`), so its signal is never acknowledged |
| `Fail(r)` | the activation throwing: `failed` (`retry`, with attempts left) or `permanently_failed` (`failed`, e.g. a `PermanentError`) |
| `HandlerFails(r)` | the running handler throwing: `signal-failed`, the signal stays undelivered |
| `SettleBegin` | `buildReturnExecutions` starting: `now_ts` and the snapshot (the unlocked `signal_count`, undelivered signals) |
| `Settle` | `valid_results ... for update`, `signal_requeued`, then `updated_signal_requeued`, `updated_idle` (`run_at = least(now_ts + reschedule_in_ms, next delayed signal)`), the completion, the retry (its 15s backoff is shorter than a tick) or the failure |
| `Crash` | the worker process dying, also between a handler and its acknowledgement, or after a claim whose response was lost |
| `Release` | `_private_remove_orchestrators()` (stale recovery) or `released_orphans` of the next claim |
| `Tick` | time passing |

`covers` lists these blocks for the drift check.

Mutations, each with the counterexample the checker finds:

- `IdleSkipsRequeue.cfg` (exit 13): idle results skip `signal_requeued`. After a claim of `b`, `a`
  is stored while the activation runs; the activation handles `b` and returns (its inbox never
  read `a`), and settlement sets the actor idle with its alarm beyond the horizon: `a` is never
  delivered.
- `NoIdleWake.cfg` (exit 13): `_private_store_signal()` does not wake an idle actor. The actor goes
  idle, `a` is stored: it sleeps forever with `a` undelivered.
- `DelayedBySeq.cfg` (exit 13): the running poll reads a due delayed signal only with
  `seq > after_seq`. `b` is stored with `at: 2` (seq 1), then `a` (seq 2); the claim at time 1
  reads only `a`, so `after_seq` is 2; once `b` is due its seq is below `after_seq`, and the
  activation, which keeps running, never receives it.
- `FinalRequeued.cfg` (exit 12): `signal_requeued` does not skip a final result. A signal stored
  while `ctx.complete()` settles re-queues the execution.

Bounds: one actor, one worker at a time (a crashed one is replaced), two signals (`a` for `n1`,
immediate; `b` for `n2`, sent with `at: 2`, so immediate when sent at 2 or later), time 0..3, at
most one crash or retried failure, alarms 0 or 2 ticks after the activation returns.
`ActorSignals.cfg`: 55,034 distinct states; `Quiet.cfg` (`n2` has no handler, every activation
returns, no alarm that is due at once, which would re-run the actor forever by its own choice):
35,217.

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-actors.test.ts` drives the real worker,
`SignalInbox` and settlement through the model's actions, one driver per action, with one tick of
the model being one hour of `db.clock` fake time. It observes `now`, `ended`, `locked`, `idle`,
`runAt`, `stored`, `delivered` and `deliverAt` after every step, without `hidden` or `stutter`:
every step of the model, observable or not, is a line of the trace.

- Conformance: three hand-picked runs (a signal stored under the row lock an idle settlement waits
  for; a delayed signal with a lower seq than the immediate one that woke the actor, read by the
  running poll once due; `ctx.complete()` while a handler runs and a signal arrives during its
  settlement) conform to `ActorSignals.cfg` and not to `IdleSkipsRequeue.cfg`, `DelayedBySeq.cfg`
  and `FinalRequeued.cfg`.
- Replay: each mutation's counterexample, taken on `ActorSignals.cfg` and continued until the
  signal is delivered (or the actor completed), ends on the real code where the design's model
  does; replayed against the mutation's own states, the code differs at its last step (for
  `DelayedBySeq` no observed variable differs before the design's poll delivers `b`).
- Six seeded `-simulate` behaviours that return an activation and acknowledge a signal replay step
  by step.

The code takes only part of the model's behaviours, and the tests skip the rest (`drivable`):

- `SignalInbox` starts a handler as soon as its signal is queued and the previous handler returned,
  and the worker waits for a running handler before it reports the result. The model may complete
  or fail an activation before the handler of a queued signal starts (leaving it for the next
  attempt); the code delivers it. Both keep the promises.
- `for update skip locked` skips a row a sender holds rather than waiting, so a test cannot hold a
  claim between its snapshot and its row lock: counterexamples with steps there are replayed with
  the claim taken in one go (`claimAtOnce`).
- Fake time is a setting of the session a blocked settlement runs on, so no `Tick` can happen
  between settlement's snapshot and its row lock.
- Crashes after a claim ran and stale recovery are not forced; a crash before the claim is.

Left out of the model: registering a handler after the handler awaited (a signal reached before it
is skipped and re-queues the execution on every attempt; the docs require registering first), an
activation that returns without `ctx.untilIdle()` (`close({ drain: false })` may leave read signals
undelivered; they re-queue the next activation), several workers and claim tokens,
`attempts_exhausted` after crashes, signal waits (`ctx.waitForAny()` signal branches,
`due_signal_branches`), listens, cancellation, and `signal_with_start()` inserting the execution.

Last checked against the code at eea16b9.
