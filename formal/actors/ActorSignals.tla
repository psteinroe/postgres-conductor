------------------------------ MODULE ActorSignals ------------------------------
(***************************************************************************)
(* The promises (AGENTS.md, Signals and Actors):                           *)
(*  1. No signal stored for an open actor is lost: every one whose name    *)
(*     the actor handles reaches a ctx.onSignal handler, unless the actor  *)
(*     ended through ctx.complete() or failure. A signal for a name        *)
(*     without a handler stays undelivered.                                *)
(*  2. An idle actor with an undelivered due signal is not left asleep.    *)
(*  3. ctx.complete() is final: nothing re-opens the execution.            *)
(*                                                                         *)
(* One actor, one worker at a time (a crashed one is replaced), senders    *)
(* storing signals concurrently, one of them delayed. The actor is the     *)
(* documented pattern: it registers its handlers before it awaits anything *)
(* (so `Handled` is `signal_names` of every attempt) and ends an           *)
(* activation with ctx.untilIdle(), which stops the inbox once every       *)
(* signal read was handled; it may also run for as long as it likes.      *)
(*                                                                         *)
(* A claim and a settlement are one statement each, but two steps: the     *)
(* statement's snapshot (and now_ts) is taken when it starts, the row is   *)
(* locked (or rechecked, EvalPlanQual) later, and a sender holding the row *)
(* lock may commit in between.                                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Handled,           \* names the actor registers ctx.onSignal handlers for (signal_names)
  MaxTime,           \* clock ticks 0..MaxTime
  MaxFaults,         \* crashes and retried failures, together
  FairReturn,        \* TRUE: every activation eventually returns (checks that the actor goes quiet)
  IdleRequeue,       \* TRUE: idle results go through signal_requeued (the code)
  WakeIdle,          \* TRUE: _private_store_signal() wakes an unlocked idle actor (the code)
  DueDelayedAnySeq,  \* TRUE: the running poll reads every due delayed signal, whatever its seq (the code)
  HonorFinal         \* TRUE: signal_requeued skips final results, from ctx.complete() (the code)

\* Two signals: "a" for n1, sent at once; "b" for n2, sent with { at: Delay["b"] }.
Signals == {"a", "b"}
Name == [s \in Signals |-> IF s = "a" THEN "n1" ELSE "n2"]
Delay == [s \in Signals |-> IF s = "a" THEN 0 ELSE 2]

INF == MaxTime + 1       \* 'infinity'::timestamptz
None == "none"

Min(x, y) == IF x <= y THEN x ELSE y
MinOf(S) == IF S = {} THEN INF ELSE CHOOSE x \in S : \A y \in S : x <= y
Max0(S) == IF S = {} THEN 0 ELSE CHOOSE x \in S : \A y \in S : x >= y

VARIABLES
  now,          \* _private_current_time()
  faults,       \* crashes and retried failures so far
  \* _private_executions row of the actor
  ended,        \* "open" | "completed" | "failed" (completed_at / failed_at)
  locked,       \* locked_by is not null
  idle,         \* waiting_step_key = 'pgconductor.idle'
  runAt,        \* run_at, INF for infinity
  \* _private_execution_signals rows
  stored,       \* stored signals (signal_count is their number)
  seq,          \* seq of each stored signal, 0 while not stored
  deliverAt,    \* deliver_at, 0 for null (due)
  delivered,    \* delivered_at is set
  \* worker
  phase,        \* "none" | "claiming" | "running" | "returned" | "settling"
  inbox,        \* SignalInbox: ids received (pushed) in this attempt
  handled,      \* SignalInbox: received signals whose handler returned, or that had no handler
  handler,      \* the signal whose handler runs and is not acknowledged yet, or None
  result,       \* None | "idle" | "final" | "retry" | "failed"
  alarm,        \* ctx.setAlarm() of the activation, INF without one
  \* statement snapshots
  snapNow,      \* now_ts / claim_clock of the claim or settlement in progress
  snapCand,     \* claim: the row is a candidate in the snapshot
  snapSigs,     \* claim: due undelivered signals in the snapshot
  snapCount,    \* settlement: signal_count of the unlocked read (snapshot value)
  snapUnd,      \* settlement: undelivered signals in the snapshot
  \* ghost
  completeSettled \* a ctx.complete() result was settled

vars == <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
          phase, inbox, handler, handled, result, alarm, snapNow, snapCand, snapSigs,
          snapCount, snapUnd, completeSettled>>

TypeOK ==
  /\ now \in 0..MaxTime /\ faults \in 0..MaxFaults
  /\ ended \in {"open", "completed", "failed"}
  /\ locked \in BOOLEAN /\ idle \in BOOLEAN /\ runAt \in 0..INF
  /\ stored \subseteq Signals /\ delivered \subseteq stored
  /\ seq \in [Signals -> 0..Cardinality(Signals)]
  /\ deliverAt \in [Signals -> 0..MaxTime]
  /\ phase \in {"none", "claiming", "running", "returned", "settling"}
  /\ inbox \subseteq stored /\ handled \subseteq inbox
  /\ handler \in Signals \cup {None}
  /\ result \in {None, "idle", "final", "retry", "failed"}
  /\ alarm \in 0..INF /\ snapNow \in 0..MaxTime
  /\ snapCand \in BOOLEAN /\ snapSigs \subseteq Signals
  /\ snapCount \in 0..Cardinality(Signals) /\ snapUnd \subseteq Signals
  /\ completeSettled \in BOOLEAN

Init ==
  \* signalWithStart() inserted the actor; it is due at once
  /\ now = 0 /\ faults = 0
  /\ ended = "open" /\ locked = FALSE /\ idle = FALSE /\ runAt = 0
  /\ stored = {} /\ seq = [s \in Signals |-> 0] /\ deliverAt = [s \in Signals |-> 0]
  /\ delivered = {}
  /\ phase = "none" /\ inbox = {} /\ handled = {} /\ handler = None
  /\ result = None /\ alarm = INF
  /\ snapNow = 0 /\ snapCand = FALSE /\ snapSigs = {} /\ snapCount = 0 /\ snapUnd = {}
  /\ completeSettled = FALSE

Due(s) == deliverAt[s] = 0 \/ deliverAt[s] <= now
\* The worker holds the row (claimed, not settled); otherwise a lock is a dead worker's
Holds == phase \in {"running", "returned", "settling"}
\* SignalInbox.afterSeq: the highest seq received
AfterSeq == Max0({seq[s] : s \in inbox})
\* unconstrained_candidates: is_available, run_at <= now_ts, run_at < infinity
Claimable(t) == ~locked /\ ended = "open" /\ runAt <= t /\ runAt < INF

WorkerVars == <<phase, inbox, handler, handled, result, alarm>>
SnapVars == <<snapNow, snapCand, snapSigs, snapCount, snapUnd>>

Tick ==
  /\ now < MaxTime
  /\ now' = now + 1
  /\ UNCHANGED <<faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 WorkerVars, SnapVars, completeSettled>>

\* signal_execution() / signal_execution_by_key(): lock the open row, then
\* _private_store_signal(): insert (seq), signal_count + 1, and for an unlocked idle actor
\* either move run_at to least(run_at, deliver_at) (delayed) or wake it (run_at = now,
\* waiting_step_key = null). Refused once the execution ended.
Send(s) ==
  /\ s \notin stored /\ ended = "open"
  /\ LET dAt == IF Delay[s] > now THEN Delay[s] ELSE 0
         sleeping == ~locked /\ idle
     IN /\ stored' = stored \cup {s}
        /\ seq' = [seq EXCEPT ![s] = Cardinality(stored) + 1]
        /\ deliverAt' = [deliverAt EXCEPT ![s] = dAt]
        /\ IF dAt /= 0
             THEN /\ runAt' = IF sleeping THEN Min(runAt, dAt) ELSE runAt
                  /\ UNCHANGED idle
             ELSE IF WakeIdle /\ sleeping
               THEN runAt' = now /\ idle' = FALSE
               ELSE UNCHANGED <<runAt, idle>>
  /\ UNCHANGED <<now, faults, ended, locked, delivered, WorkerVars, SnapVars, completeSettled>>

\* buildGetExecutions starts: claim_clock and the statement snapshot, in which the row is a
\* candidate and its due undelivered signals are read.
ClaimBegin ==
  /\ phase = "none" /\ Claimable(now)
  /\ phase' = "claiming"
  /\ snapNow' = now /\ snapCand' = TRUE
  /\ snapSigs' = {s \in stored \ delivered : Due(s)}
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 inbox, handler, handled, result, alarm, snapCount, snapUnd, completeSettled>>

\* `for update skip locked` rechecks the newest row version (is_available, run_at <= now_ts)
\* and `claimed` locks it and clears waiting_step_key. The signals returned are the snapshot's,
\* which prime the SignalInbox before the handler runs.
ClaimLock ==
  /\ phase = "claiming"
  /\ IF snapCand /\ Claimable(snapNow)
       THEN /\ locked' = TRUE /\ idle' = FALSE
            /\ phase' = "running" /\ inbox' = snapSigs /\ handled' = {} /\ handler' = None
       ELSE /\ phase' = "none"
            /\ UNCHANGED <<locked, idle, inbox, handled, handler>>
  /\ UNCHANGED <<now, faults, ended, runAt, stored, seq, deliverAt, delivered,
                 result, alarm, SnapVars, completeSettled>>

\* running_signals of the running poll: immediate signals with seq > after_seq, and every due
\* delayed signal whatever its seq, until delivered; SignalInbox.push skips ids it received.
Poll ==
  /\ phase = "running"
  /\ LET new == {s \in stored \ delivered :
                   IF deliverAt[s] = 0 THEN seq[s] > AfterSeq
                   ELSE deliverAt[s] <= now /\ (DueDelayedAnySeq \/ seq[s] > AfterSeq)}
     IN /\ ~(new \subseteq inbox)
        /\ inbox' = inbox \cup new
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 phase, handler, handled, result, alarm, SnapVars, completeSettled>>

\* SignalInbox.consume: starts the handler of a received signal, one at a time
StartHandler(s) ==
  /\ phase = "running" /\ handler = None
  /\ s \in inbox \ handled /\ Name[s] \in Handled
  /\ handler' = s
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 phase, inbox, handled, result, alarm, SnapVars, completeSettled>>

\* SignalInbox.consume: a signal whose name has no handler is skipped and stays undelivered
Skip(s) ==
  /\ phase = "running" /\ handler = None
  /\ s \in inbox \ handled /\ Name[s] \notin Handled
  /\ handled' = handled \cup {s}
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 phase, inbox, handler, result, alarm, SnapVars, completeSettled>>

\* The handler returned; opts.ack sets delivered_at, fenced by the claim token
Ack ==
  /\ phase = "running" /\ handler /= None
  /\ delivered' = delivered \cup {handler}
  /\ handled' = handled \cup {handler}
  /\ handler' = None
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt,
                 phase, inbox, result, alarm, SnapVars, completeSettled>>

\* ctx.untilIdle(): whenQuiet, fn, stopIfQuiet; the activation returns, the worker closes the
\* inbox without draining (signals read later are ignored) and reports `idle` with the alarm.
Return ==
  /\ phase = "running" /\ handler = None /\ inbox \subseteq handled
  /\ phase' = "returned" /\ result' = "idle"
  /\ alarm' \in {INF} \cup {t \in (now + 1)..MaxTime : TRUE}
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 inbox, handler, handled, SnapVars, completeSettled>>

\* ctx.complete(): aborts with reason `completed` at any point, also from a running handler,
\* whose signal stays unacknowledged; the worker reports a `completed` result with final: true.
Complete ==
  /\ phase = "running"
  /\ phase' = "returned" /\ result' = "final" /\ handler' = None
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 inbox, handled, alarm, SnapVars, completeSettled>>

\* The activation throws: `failed` (retried) or `permanently_failed`
Fail ==
  /\ phase = "running"
  /\ \/ faults < MaxFaults /\ result' = "retry" /\ faults' = faults + 1
     \/ result' = "failed" /\ UNCHANGED faults
  /\ phase' = "returned" /\ handler' = None
  /\ UNCHANGED <<now, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 inbox, handled, alarm, SnapVars, completeSettled>>

\* buildReturnExecutions starts: now_ts and the snapshot (the unlocked signal_count, the
\* undelivered signals)
SettleBegin ==
  /\ phase = "returned"
  /\ phase' = "settling"
  /\ snapNow' = now /\ snapCount' = Cardinality(stored) /\ snapUnd' = stored \ delivered
  /\ UNCHANGED <<now, faults, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 inbox, handler, handled, result, alarm, snapCand, snapSigs, completeSettled>>

\* valid_results locks the row (for update) and reads signal_count from it. signal_requeued:
\* the locked count exceeds the snapshot's, or a due undelivered signal is named in
\* signal_names, unless the result is final. Then updated_signal_requeued (run at once),
\* updated_idle (attempts 0, 'pgconductor.idle', run_at = least(alarm, next delayed signal)),
\* the completion, the retry or the failure.
Settle ==
  /\ phase = "settling"
  /\ LET dueUnd == \E s \in snapUnd :
                     (deliverAt[s] = 0 \/ deliverAt[s] <= snapNow) /\ Name[s] \in Handled
         checked == \/ result = "idle" /\ IdleRequeue
                    \/ result = "final" /\ ~HonorFinal
         requeue == checked /\ (Cardinality(stored) > snapCount \/ dueUnd)
         nextDelayed == MinOf({deliverAt[s] : s \in {x \in snapUnd : deliverAt[x] > snapNow}})
     IN CASE requeue ->
               /\ locked' = FALSE /\ idle' = FALSE /\ runAt' = snapNow
               /\ UNCHANGED ended
          [] result = "idle" ->
               /\ locked' = FALSE /\ idle' = TRUE /\ runAt' = Min(alarm, nextDelayed)
               /\ UNCHANGED ended
          [] result = "final" ->
               /\ ended' = "completed" /\ locked' = FALSE
               /\ UNCHANGED <<idle, runAt>>
          [] result = "retry" ->
               /\ locked' = FALSE /\ idle' = FALSE /\ runAt' = snapNow
               /\ UNCHANGED ended
          [] result = "failed" ->
               /\ ended' = "failed" /\ locked' = FALSE
               /\ UNCHANGED <<idle, runAt>>
  /\ completeSettled' = (completeSettled \/ result = "final")
  /\ phase' = "none" /\ inbox' = {} /\ handled' = {} /\ handler' = None /\ result' = None
  /\ UNCHANGED <<now, faults, stored, seq, deliverAt, delivered, alarm, SnapVars>>

\* The worker process dies, also with a handler that ran but was not acknowledged, or after a
\* claim or settlement whose response was lost. The row stays locked by the dead orchestrator.
Crash ==
  /\ phase /= "none" /\ faults < MaxFaults
  /\ faults' = faults + 1
  /\ phase' = "none" /\ inbox' = {} /\ handled' = {} /\ handler' = None /\ result' = None
  /\ UNCHANGED <<now, ended, locked, idle, runAt, stored, seq, deliverAt, delivered,
                 alarm, SnapVars, completeSettled>>

\* _private_remove_orchestrators() (stale recovery), or released_orphans of the next claim:
\* locked_by = null, run_at unchanged.
Release ==
  /\ locked /\ ~Holds
  /\ locked' = FALSE
  /\ UNCHANGED <<now, faults, ended, idle, runAt, stored, seq, deliverAt, delivered,
                 WorkerVars, SnapVars, completeSettled>>

Next ==
  \/ Tick \/ ClaimBegin \/ ClaimLock \/ Poll \/ Ack \/ Return \/ Complete \/ Fail
  \/ SettleBegin \/ Settle \/ Crash \/ Release
  \/ \E s \in Signals : Send(s) \/ StartHandler(s) \/ Skip(s)

\* Senders, ctx.complete(), failures and crashes are the environment: not fair. An activation
\* may run for as long as it likes unless FairReturn.
Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Tick) /\ WF_vars(ClaimBegin) /\ WF_vars(ClaimLock) /\ WF_vars(Poll)
  /\ WF_vars(Ack) /\ WF_vars(SettleBegin) /\ WF_vars(Settle) /\ WF_vars(Release)
  /\ \A s \in Signals : WF_vars(StartHandler(s)) /\ WF_vars(Skip(s))
  /\ (IF FairReturn THEN WF_vars(Return) ELSE TRUE)

\* 3. ctx.complete() is final
CompleteIsFinal == completeSettled => ended = "completed"

\* A worker holds only a locked, open row
Consistent == Holds => locked /\ ended = "open"

\* 1. Every stored signal for a handled name reaches a handler, unless the actor ended
NoLostSignal ==
  \A s \in Signals :
    (s \in stored /\ Name[s] \in Handled) ~> (s \in delivered \/ ended /= "open")

\* 2. An idle actor with an undelivered due signal for a handled name wakes
IdleWakes ==
  (ended = "open" /\ ~locked /\ idle
     /\ \E s \in stored \ delivered : Due(s) /\ Name[s] \in Handled)
    ~> (~idle \/ ended /= "open")

\* With activations that return: the actor goes quiet (no endless activations for a signal
\* without a handler, an alarm or a delayed signal)
Quiet == <>[](phase = "none" /\ ~locked)
=============================================================================
