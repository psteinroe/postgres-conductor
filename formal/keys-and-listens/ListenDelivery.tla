------------------------------ MODULE ListenDelivery ------------------------------
(***************************************************************************)
(* The promise: an event created after a listen of an open execution is    *)
(* stored as a signal in that execution, a task trigger with `unlistened`  *)
(* gets no delivery for an event that matched a listen of an open          *)
(* execution, and every event reaches its listeners or its `unlistened`    *)
(* triggers, never both.                                                   *)
(* (AGENTS.md, Custom Events: "Dispatch matches them like waits, only for  *)
(* events created after the listen and executions still open ...;          *)
(* `dispatchCustomEvents` stores them as signals ... with                  *)
(* `_private_deliver_listens()` in a second statement ..."; docs:          *)
(* `unlistened` routes "the rest to a default handler".)                   *)
(*                                                                         *)
(* One event, two executions that may listen for it, one task trigger with *)
(* `unlistened`. The dispatch is two statements (buildDispatchCustomEvents, *)
(* then buildDeliverListens). The dispatch execution may crash or lose a   *)
(* response after either and be retried from the first, and a lost         *)
(* response of the second is retried by query() alone.                     *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
  MaxRetries,        \* retries of a statement after a crash or lost response
  CheckUnlistened,   \* TRUE: the candidates CTE defers unlistened triggers when listens matched
  CheckCreatedAt,    \* TRUE: listens match only events created after them
  DeferToDelivery,   \* TRUE: _private_deliver_listens() fires deferred triggers when every
                     \*       matched listener ended (the code)
  RecordListened     \* TRUE: delivering to an open listener stores the pgconductor.listened
                     \*       step, which skips unlistened triggers on retries (the code)

Listeners == {"x1", "x2"}

VARIABLES
  open,        \* per listener execution: not completed, failed or cancelled
  listening,   \* per listener: its execution_listen subscription exists
  early,       \* per listener: its listen was created before the event
  dispatch,    \* "none" (not emitted) | "d1" | "d2" | "settle" | "done"
  retries,
  matched,     \* listens the first statement returned for the second
  deferred,    \* the first statement returned the unlistened trigger for the second
  listened,    \* the dispatch execution's pgconductor.listened step
  signalled,   \* listeners that stored the event as a signal
  triggered,   \* the unlistened trigger's delivery execution was inserted
  firedOverListener \* history: a delivery was inserted while a listen of an open execution matched

vars == <<open, listening, early, dispatch, retries, matched, deferred, listened, signalled,
          triggered, firedOverListener>>

TypeOK ==
  /\ open \in [Listeners -> BOOLEAN]
  /\ listening \in [Listeners -> BOOLEAN]
  /\ early \in [Listeners -> BOOLEAN]
  /\ dispatch \in {"none", "d1", "d2", "settle", "done"}
  /\ retries \in 0..MaxRetries
  /\ matched \subseteq Listeners
  /\ deferred \in BOOLEAN
  /\ listened \in BOOLEAN
  /\ signalled \subseteq Listeners
  /\ triggered \in BOOLEAN
  /\ firedOverListener \in BOOLEAN

Init ==
  /\ open = [x \in Listeners |-> TRUE]
  /\ listening = [x \in Listeners |-> FALSE]
  /\ early = [x \in Listeners |-> FALSE]
  /\ dispatch = "none"
  /\ retries = 0
  /\ matched = {}
  /\ deferred = FALSE
  /\ listened = FALSE
  /\ signalled = {}
  /\ triggered = FALSE
  /\ firedOverListener = FALSE

\* the listens of open executions the event matches
Matching == {x \in Listeners : listening[x] /\ open[x] /\ (early[x] \/ ~CheckCreatedAt)}

\* ctx.listen() (_private_set_listens()) or signalWithStart({ listen }): the listen's created_at
\* is before the event's when the event is not emitted yet
Listen(x) ==
  /\ open[x] /\ ~listening[x]
  /\ listening' = [listening EXCEPT ![x] = TRUE]
  /\ early' = [early EXCEPT ![x] = (dispatch = "none")]
  /\ UNCHANGED <<open, dispatch, retries, matched, deferred, listened, signalled, triggered,
                 firedOverListener>>

\* settlement or cancel_execution() ends the listener and deletes its subscriptions
End(x) ==
  /\ open[x]
  /\ open' = [open EXCEPT ![x] = FALSE]
  /\ listening' = [listening EXCEPT ![x] = FALSE]
  /\ UNCHANGED <<early, dispatch, retries, matched, deferred, listened, signalled, triggered,
                 firedOverListener>>

\* emit_event(): the dispatch execution is inserted
Emit ==
  /\ dispatch = "none"
  /\ dispatch' = "d1"
  /\ UNCHANGED <<open, listening, early, retries, matched, deferred, listened, signalled,
                 triggered, firedOverListener>>

\* buildDispatchCustomEvents, one statement on one snapshot: the listens CTE (source.created_at >
\* subscription.created_at, the execution open); candidates skips the unlistened trigger when an
\* earlier attempt delivered to a listener (the pgconductor.listened step) and defers it when
\* listens matched; inserted_destinations inserts the rest (on conflict do nothing: one delivery
\* per event). It returns the listens and deferred triggers and locks no listening execution
Dispatch ==
  /\ dispatch = "d1"
  /\ LET m == Matching
         skip == RecordListened /\ listened
         defer == m /= {} /\ CheckUnlistened
         fire == ~skip /\ ~defer
     IN /\ matched' = m
        /\ deferred' = (~skip /\ defer)
        /\ triggered' = (triggered \/ fire)
        /\ firedOverListener' = (firedOverListener \/ (fire /\ m /= {}))
  /\ dispatch' = "d2"
  /\ UNCHANGED <<open, listening, early, retries, listened, signalled>>

\* buildDeliverListens -> _private_deliver_listens(): locks the listening executions, stores the
\* event as a signal (id = event id) in each one still open and the pgconductor.listened step if
\* there was one, and inserts the deferred triggers when none was open and no listened step exists
DeliverListens ==
  /\ dispatch = "d2"
  /\ LET reached == {x \in matched : open[x]}
         fire == DeferToDelivery /\ deferred /\ reached = {}
                   /\ ~(RecordListened /\ listened)
     IN /\ signalled' = signalled \cup reached
        /\ listened' = (listened \/ reached /= {})
        /\ triggered' = (triggered \/ fire)
        /\ firedOverListener' = (firedOverListener \/ (fire /\ Matching /= {}))
  /\ dispatch' = "settle"
  /\ UNCHANGED <<open, listening, early, retries, matched, deferred>>

\* the handler returned; buildReturnExecutions completes the dispatch execution
Settle ==
  /\ dispatch = "settle"
  /\ dispatch' = "done"
  /\ UNCHANGED <<open, listening, early, retries, matched, deferred, listened, signalled,
                 triggered, firedOverListener>>

\* the worker crashes, or a response is lost, after the first or second statement: the dispatch
\* execution is released and retried from the first statement
Retry ==
  /\ dispatch \in {"d2", "settle"}
  /\ retries < MaxRetries
  /\ retries' = retries + 1
  /\ dispatch' = "d1"
  /\ UNCHANGED <<open, listening, early, matched, deferred, listened, signalled, triggered,
                 firedOverListener>>

\* the response of the second statement is lost: query() runs it again with the same arguments
RetryDeliver ==
  /\ dispatch = "settle"
  /\ retries < MaxRetries
  /\ retries' = retries + 1
  /\ dispatch' = "d2"
  /\ UNCHANGED <<open, listening, early, matched, deferred, listened, signalled, triggered,
                 firedOverListener>>

Done == dispatch = "done" /\ UNCHANGED vars

Next ==
  \/ \E x \in Listeners : Listen(x) \/ End(x)
  \/ Emit \/ Dispatch \/ DeliverListens \/ Settle \/ Retry \/ RetryDeliver \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Emit) /\ WF_vars(Dispatch) /\ WF_vars(DeliverListens)
          /\ WF_vars(Settle)

\* an execution that listened before the event and is still open got it once dispatch is done
DeliveredToOpenListener ==
  dispatch = "done" => \A x \in Listeners : (early[x] /\ open[x]) => x \in signalled

\* only events created after the listen are delivered to it
NoEarlyDelivery == \A x \in signalled : early[x]

\* no unlistened delivery is inserted for an event that matches a listen of an open execution
UnlistenedOnlyIfNoListener == ~firedOverListener

\* every dispatched event reaches a listener or the trigger
EventRouted == dispatch = "done" => (signalled /= {} \/ triggered)

\* no event reaches both a listener and the trigger
NotRoutedTwice == ~(signalled /= {} /\ triggered)

\* the dispatch completes
DispatchCompletes == <>(dispatch = "done")
=============================================================================
