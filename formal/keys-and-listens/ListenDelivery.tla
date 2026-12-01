------------------------------ MODULE ListenDelivery ------------------------------
(***************************************************************************)
(* The promise: an event created after a listen of an open execution is    *)
(* stored as a signal in that execution, and a task trigger with           *)
(* `unlistened` gets no delivery for an event that matched a listen of an  *)
(* open execution.                                                         *)
(* (AGENTS.md, Custom Events: "Dispatch matches them like waits, only for  *)
(* events created after the listen and executions still open ...;          *)
(* `dispatchCustomEvents` stores them as signals ... with                  *)
(* `_private_deliver_listens()` in a second statement ... A task trigger   *)
(* with `unlistened` gets no delivery for an event that matched a listen   *)
(* of an open execution.")                                                 *)
(*                                                                         *)
(* One event, two executions that may listen for it, one task trigger with *)
(* `unlistened`. The dispatch is two statements (buildDispatchCustomEvents, *)
(* then buildDeliverListens), and the dispatch execution may crash or lose *)
(* a response after either and be retried from the first.                  *)
(*                                                                         *)
(* EventRouted and NotRoutedTwice state what the docs suggest of           *)
(* `unlistened` ("route an event to whoever handles it, and the rest to a  *)
(* default handler"): every event reaches a listener or the trigger, not   *)
(* both. They do not hold; see README.md.                                  *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
  MaxRetries,        \* retries of the dispatch after a crash or lost response
  CheckUnlistened,   \* TRUE: the candidates CTE skips unlistened triggers when listens matched
  CheckCreatedAt     \* TRUE: listens match only events created after them

Listeners == {"x1", "x2"}

VARIABLES
  open,        \* per listener execution: not completed, failed or cancelled
  listening,   \* per listener: its execution_listen subscription exists
  early,       \* per listener: its listen was created before the event
  dispatch,    \* "none" (not emitted) | "d1" | "d2" | "settle" | "done"
  retries,
  matched,     \* listens the first statement returned for the second
  signalled,   \* listeners that stored the event as a signal
  triggered,   \* the unlistened trigger's delivery execution was inserted
  firedOverListener \* history: a first statement inserted the delivery while it matched a listen

vars == <<open, listening, early, dispatch, retries, matched, signalled, triggered,
          firedOverListener>>

TypeOK ==
  /\ open \in [Listeners -> BOOLEAN]
  /\ listening \in [Listeners -> BOOLEAN]
  /\ early \in [Listeners -> BOOLEAN]
  /\ dispatch \in {"none", "d1", "d2", "settle", "done"}
  /\ retries \in 0..MaxRetries
  /\ matched \subseteq Listeners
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
  /\ signalled = {}
  /\ triggered = FALSE
  /\ firedOverListener = FALSE

\* ctx.listen() (_private_set_listens()) or signalWithStart({ listen }): the listen's created_at
\* is before the event's when the event is not emitted yet
Listen(x) ==
  /\ open[x] /\ ~listening[x]
  /\ listening' = [listening EXCEPT ![x] = TRUE]
  /\ early' = [early EXCEPT ![x] = (dispatch = "none")]
  /\ UNCHANGED <<open, dispatch, retries, matched, signalled, triggered, firedOverListener>>

\* settlement or cancel_execution() ends the listener and deletes its subscriptions
End(x) ==
  /\ open[x]
  /\ open' = [open EXCEPT ![x] = FALSE]
  /\ listening' = [listening EXCEPT ![x] = FALSE]
  /\ UNCHANGED <<early, dispatch, retries, matched, signalled, triggered, firedOverListener>>

\* emit_event(): the dispatch execution is inserted
Emit ==
  /\ dispatch = "none"
  /\ dispatch' = "d1"
  /\ UNCHANGED <<open, listening, early, retries, matched, signalled, triggered,
                 firedOverListener>>

\* buildDispatchCustomEvents, one statement on one snapshot: the listens CTE (source.created_at >
\* subscription.created_at, the execution open), candidates (an unlistened trigger only when no
\* listen matched) and inserted_destinations (on conflict do nothing: one delivery per event).
\* It returns the listens and locks no listening execution
Dispatch ==
  /\ dispatch = "d1"
  /\ LET m == {x \in Listeners : listening[x] /\ open[x] /\ (early[x] \/ ~CheckCreatedAt)}
         fire == m = {} \/ ~CheckUnlistened
     IN /\ matched' = m
        /\ triggered' = (triggered \/ fire)
        /\ firedOverListener' = (firedOverListener \/ (fire /\ m /= {}))
  /\ dispatch' = "d2"
  /\ UNCHANGED <<open, listening, early, retries, signalled>>

\* buildDeliverListens -> _private_deliver_listens(): locks the listening executions, then stores
\* the event as a signal (id = event id) in each one still open; executions that ended get nothing
DeliverListens ==
  /\ dispatch = "d2"
  /\ signalled' = signalled \cup {x \in matched : open[x]}
  /\ dispatch' = "settle"
  /\ UNCHANGED <<open, listening, early, retries, matched, triggered, firedOverListener>>

\* the handler returned; buildReturnExecutions completes the dispatch execution
Settle ==
  /\ dispatch = "settle"
  /\ dispatch' = "done"
  /\ UNCHANGED <<open, listening, early, retries, matched, signalled, triggered,
                 firedOverListener>>

\* the worker crashes, or a statement's response is lost, after the first or second statement:
\* the dispatch execution is released and retried from the first statement
Retry ==
  /\ dispatch \in {"d2", "settle"}
  /\ retries < MaxRetries
  /\ retries' = retries + 1
  /\ dispatch' = "d1"
  /\ UNCHANGED <<open, listening, early, matched, signalled, triggered, firedOverListener>>

Done == dispatch = "done" /\ UNCHANGED vars

Next ==
  \/ \E x \in Listeners : Listen(x) \/ End(x)
  \/ Emit \/ Dispatch \/ DeliverListens \/ Settle \/ Retry \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Emit) /\ WF_vars(Dispatch) /\ WF_vars(DeliverListens)
          /\ WF_vars(Settle)

\* an execution that listened before the event and is still open got it once dispatch is done
DeliveredToOpenListener ==
  dispatch = "done" => \A x \in Listeners : (early[x] /\ open[x]) => x \in signalled

\* only events created after the listen are delivered to it
NoEarlyDelivery == \A x \in signalled : early[x]

\* no unlistened delivery is inserted for an event that matched a listen of an open execution
UnlistenedOnlyIfNoListener == ~firedOverListener

\* the dispatch completes
DispatchCompletes == <>(dispatch = "done")

\* the routing the docs describe: every dispatched event reaches a listener or the trigger
EventRouted == dispatch = "done" => (signalled /= {} \/ triggered)

\* the routing the docs describe: no event reaches both a listener and the trigger
NotRoutedTwice == ~(signalled /= {} /\ triggered)
=============================================================================
