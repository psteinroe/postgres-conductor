# Execution keys and listens

Three promises, one model each:

1. `ExecutionKeys.tla`: at most one open (non-terminal, non-cancelled) execution holds a
   `(task, key, queue)`. `signal_with_start()` signals the open holder or starts exactly one, and
   never fails because another call started one at the same time. A signal sent by key is never
   lost when it races an insert: it reaches the open execution, or returns false when none is open.
2. `ExclusiveListens.tla`: an execution whose call to put exclusive listens returns holds every
   name it asked for while it is open, so at most one open execution of a task holds a name. A
   refused call (`PGC02`) names an open holder and writes nothing, and two calls never deadlock.
3. `ListenDelivery.tla`: an event created after a listen of an open execution is stored as a
   signal in it, no listen gets an event created before it, and a task trigger with `unlistened`
   gets no delivery for an event that matched a listen of an open execution. Every event reaches
   its listeners or its `unlistened` triggers, never both.

```sh
just verify keys-and-listens    # the models pass, the mutations fail
```

## ExecutionKeys

| Action | Code |
|---|---|
| `Call` | `signal_with_start()` or `signal_execution_by_key()` begins |
| `LockKey` | `_private_lock_key()`: `pg_advisory_xact_lock`, held until commit |
| `Select` | the `select ... where key = p_key and completed_at is null and failed_at is null and not cancelled` taking its snapshot |
| `LockRow` | its `for update`: waits for a row lock, then re-checks the newest row version |
| `SignalHolder` | `_private_store_signal()` into the locked row, commit |
| `ReturnFalse` | `signal_execution_by_key()` returning false |
| `Insert` | `insert into _private_executions` with `key`: the partial unique index on `(task_key, key, queue)` waits for an uncommitted insert of the key and raises `unique_violation` for a committed open row |
| `CommitInsert` | `_private_store_signal()` into the new row, commit |
| `Settle` | `buildReturnExecutions` completing or failing the holder (row lock, no key lock) |
| `Cancel` | `cancel_execution()` flagging the holder, which frees the key |

`NoKeyLock.cfg` drops `_private_lock_key()`. The checker finds: two `signal_with_start()` calls
both select no row, one inserts and commits, and the other's insert raises `unique_violation`
(`NoStartError`). The same mutation also lets `signal_execution_by_key()` take its snapshot before
a `signal_with_start()` commits its insert and return false once the execution is open
(`NoLostByKeySignal`).

Bounds: 3 senders, each making one call of either kind, 3 execution ids. 13,828 distinct states,
plus the liveness property that every call ends.

## ExclusiveListens

| Action | Code |
|---|---|
| `Call` | `_private_set_listens()` (ctx.listen()) or `signal_with_start(p_listens)` on insert calling `_private_put_listens()`; the call holds its execution's row lock |
| `Insert` | `insert ... on conflict (task_key, queue, step_key) where kind = 'execution_listen' and exclusive do nothing`, one name at a time in `order by l.name`; an unchanged listen it holds is kept (`continue when found`) |
| `Holder` | the `select subscription.execution_id` after an empty insert: raise `PGC02` when found (rolls back the call), loop and insert again when the holder ended meanwhile |
| `Commit` | the call's transaction commits |
| `End` | settlement or `cancel_execution()` ending the execution and deleting its subscriptions |

`CallerOrder.cfg` puts the names in the caller's order (one execution `n1, n2`, the other
`n2, n1`): each inserts its first name, then waits on the other's uncommitted insert, a deadlock
(Postgres would abort one with `40P01`). `NoRetryIfEnded.cfg` leaves the loop when the holder
ended between the empty insert and the select: x1 holds both names, x2's insert of `n1` finds x1's
row, x1 ends, x2 finds no holder and returns without a row for `n1`, so it believes it holds a name
it does not (`CallerHoldsNames`).

`refusedOn` is the name `PGC02` names (`detail.listen`): it tells the orders apart in a recorded
run, since a refusal in caller order can only come at x2's first name, `n2`.

Bounds: 2 executions of one task, 2 names, repeated calls. 94 distinct states, plus the liveness
property that every call ends.

## ListenDelivery

| Action | Code |
|---|---|
| `Listen` | `ctx.listen()` / `signalWithStart({ listen })`: an `execution_listen` subscription with its `created_at` |
| `End` | settlement or `cancel_execution()` ending the listener and deleting its subscriptions |
| `Emit` | `emit_event()` inserting the dispatch execution |
| `Dispatch` | `buildDispatchCustomEvents`: `listens` (`source.created_at > subscription.created_at`, execution open); `candidates` skips an `unlistened` trigger when the event has a `pgconductor.listened` step and defers it when listens matched; `inserted_destinations` inserts the rest. One statement that locks no listener and returns the listens and deferred triggers |
| `DeliverListens` | `buildDeliverListens` -> `_private_deliver_listens()`: `_private_lock_executions()`, `_private_store_signal()` for each listener still open, the `pgconductor.listened` step when one was open, and the deferred triggers when none was and no step exists |
| `Settle` | the dispatch handler returns and settlement completes the dispatch execution |
| `Retry` | a crash or lost response after either statement; the dispatch is retried from the first |
| `RetryDeliver` | a lost response of the second statement; `query()` runs it again with the same arguments |

`IgnoreUnlistened.cfg` inserts the trigger's delivery although a listen matched
(`UnlistenedOnlyIfNoListener`). `IgnoreCreatedAt.cfg` drops the `created_at` comparison: a listen
made after the emit gets the event (`NoEarlyDelivery`).

`ListenerEnds.cfg` and `RetryAfterDelivery.cfg` check the two races below on their own, at the
bounds that show them; `ListenDelivery.cfg` checks them with everything else.

- `NoDeferToDelivery.cfg` is the design before the fix (`EventRouted`): x1 listens, the event is
  emitted, `buildDispatchCustomEvents` matches x1's listen and skips the `unlistened` trigger, x1 is
  cancelled or completes, `_private_deliver_listens()` skips x1 because it ended, and the dispatch
  completes. The event reached no one, without any crash. `tests/integration/listens.test.ts`
  ("an event whose listener ends between the dispatch statements ...") reproduces it by cancelling
  the listener at the start of `_private_deliver_listens()`.
- `NoListenedStep.cfg` drops the `pgconductor.listened` step (`NotRoutedTwice`): x1 gets the
  event as a signal, the dispatch fails before settling, x1 ends, and the retried dispatch finds no
  listen, so it inserts the `unlistened` trigger's delivery too. A lost response of the second
  statement does the same through the deferred trigger. Reproduced by "a retried dispatch does not
  send an event delivered to a listener to unlistened triggers".

Bounds: 1 event, 2 listeners, 1 `unlistened` trigger, at most 2 retries. 878 distinct states, plus
the liveness property that the dispatch completes.

## Conformance and replay

`packages/pgconductor-js/tests/integration/formal-keys-and-listens.test.ts` runs the three models
against the real functions, with one driver per action. Senders and listen calls run in
transactions of their own (`OpenTransaction`), and the observed variables are read on the test's
own connection after each step commits.

- **ExecutionKeys** observes `status`, `signals`, `result` and `keyLock` (the granted advisory lock,
  from `pg_locks`). `LockKey` calls `_private_lock_key()` in the sender's transaction. The call
  itself runs at the step that writes (`SignalHolder`, `ReturnFalse`, `Insert`): the select and its
  row lock cannot be paused apart inside one plpgsql call, so `Select` and `LockRow` are no-ops. With
  the key lock held since `LockKey`, nothing can start an execution in between, and the row re-check
  gives the same outcome either way. `Settle` claims and completes through `buildGetExecutions` and
  `buildReturnExecutions`, and `Cancel` calls `cancel_execution()`. The conformance runs record a
  real wait for the key lock (`hidden: 3` for the unlogged `LockKey`, `Select` and `LockRow` of a
  call that runs whole). They fail `NoKeyLock.cfg` through `keyLock`, the one variable that tells
  the two apart: every run of the design is also a run of the mutation that happens to schedule the
  calls apart. Replay takes `NoKeyLock.cfg`'s counterexample on the design, where p2's steps wait
  until p1 committed, and p2 then signals instead of inserting.
- **ExclusiveListens** observes `open`, `held` and `refusedOn`. A test trigger before each listen
  insert waits on an advisory lock per (execution, name), so the test lets a call put one name at a
  time. Before-insert triggers run before the unique index's conflict check. The code takes `Insert`
  finding the name held and its `Holder` check in one statement. Replay therefore only forces
  behaviours where `Holder` follows right away and refuses. The "holder ended in between" path
  (`RetryIfEnded`, `NoRetryIfEnded.cfg`'s counterexample) has no point to pause, so it is checked
  on the model only. `CallerOrder.cfg`'s deadlock replays on the design as a refusal at `n1`.
- **ListenDelivery** observes `open`, `listening`, `signalled`, `triggered` and `listened`. It runs
  `buildDispatchCustomEvents` and `buildDeliverListens` one at a time (the second only when listens
  matched, like `dispatchCustomEvents`), and `Retry` releases and claims the dispatch execution
  again. Every action can be forced, so the counterexamples of `NoDeferToDelivery.cfg`,
  `NoListenedStep.cfg` and `IgnoreUnlistened.cfg` and seeded `-simulate` behaviours replay without
  filters.

The code took no step the models forbid.

## Left out

Signal delivery and settlement after a signal is stored (see `formal/signals`); listens that
change between the statements (replaced or removed by `ctx.unlisten()`); several events and their
order; filters (every listen matches the event); non-exclusive listens; `onSettled` targets, which
take no key lock; `invoke()` superseding; the `queue` and `task` dimensions (one of each).

Last checked against the code at f3d202d.
