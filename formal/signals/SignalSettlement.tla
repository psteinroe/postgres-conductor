---------------------------- MODULE SignalSettlement ----------------------------
(***************************************************************************)
(* The promise: a completion never drops a signal the handler did not get. *)
(* (AGENTS.md, Signals: "a completion whose count exceeds the signals it   *)
(* can see ... is re-queued instead of completed.")                        *)
(*                                                                         *)
(* One execution of a non-actor task, one worker, senders storing signals  *)
(* concurrently. Every signal has a registered handler (signal_names       *)
(* covers it). Not modelled: delayed signals, actors, crashes and retries, *)
(* claim tokens (one worker), ctx.complete() (final results).              *)
(*                                                                         *)
(* Settlement is one statement, but not one step: its snapshot is taken    *)
(* when it starts, and it reads signal_count from the row it locks         *)
(* (for update), which a sender may have changed in between.               *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Signals,          \* signal ids that senders may store, e.g. {s1, s2}
  UseLockedCount    \* TRUE: compare the locked count with the snapshot's (the code)

VARIABLES
  status,       \* _private_executions: "pending" | "running" | "completed"
  stored,       \* _private_execution_signals rows
  delivered,    \* rows with delivered_at set
  count,        \* _private_executions.signal_count
  inbox,        \* SignalInbox: signals the worker read for this attempt
  phase,        \* worker: "none" | "running" | "settling"
  snapCount,    \* settlement snapshot: signal_count
  snapUndelivered \* settlement snapshot: undelivered signals

vars == <<status, stored, delivered, count, inbox, phase, snapCount, snapUndelivered>>

TypeOK ==
  /\ status \in {"pending", "running", "completed"}
  /\ stored \subseteq Signals /\ delivered \subseteq stored
  /\ count \in 0..Cardinality(Signals)
  /\ inbox \subseteq stored
  /\ phase \in {"none", "running", "settling"}
  /\ snapCount \in 0..Cardinality(Signals)
  /\ snapUndelivered \subseteq Signals

Init ==
  /\ status = "pending"
  /\ stored = {} /\ delivered = {} /\ count = 0
  /\ inbox = {} /\ phase = "none"
  /\ snapCount = 0 /\ snapUndelivered = {}

\* signal_execution() -> _private_store_signal(): under the row lock, store the
\* signal and increment signal_count in one transaction. Refused once completed.
Send(s) ==
  /\ s \notin stored
  /\ status /= "completed"
  /\ stored' = stored \cup {s}
  /\ count' = count + 1
  /\ UNCHANGED <<status, delivered, inbox, phase, snapCount, snapUndelivered>>

\* buildGetExecutions: claim the row and read its undelivered signals.
Claim ==
  /\ status = "pending" /\ phase = "none"
  /\ status' = "running" /\ phase' = "running"
  /\ inbox' = stored \ delivered
  /\ UNCHANGED <<stored, delivered, count, snapCount, snapUndelivered>>

\* the running poll (`running` in getExecutions): read newer signals.
Poll ==
  /\ phase = "running"
  /\ inbox' = inbox \cup (stored \ delivered)
  /\ UNCHANGED <<status, stored, delivered, count, phase, snapCount, snapUndelivered>>

\* SignalInbox runs the ctx.onSignal handler and acknowledges (delivered_at).
Deliver(s) ==
  /\ phase = "running"
  /\ s \in inbox \ delivered
  /\ delivered' = delivered \cup {s}
  /\ UNCHANGED <<status, stored, count, inbox, phase, snapCount, snapUndelivered>>

\* The handler returned; the worker drained the inbox (close({ drain: true }))
\* and sends the completion. buildReturnExecutions starts: its snapshot.
BeginSettle ==
  /\ phase = "running"
  /\ inbox \subseteq delivered
  /\ phase' = "settling"
  /\ snapCount' = count
  /\ snapUndelivered' = stored \ delivered
  /\ UNCHANGED <<status, stored, delivered, count, inbox>>

\* valid_results locks the row (for update) and reads the current
\* signal_count; signal_requeued compares it with the snapshot's.
Settle ==
  /\ phase = "settling"
  /\ LET lockedCount == IF UseLockedCount THEN count ELSE snapCount
         requeue == lockedCount > snapCount \/ snapUndelivered /= {}
     IN status' = IF requeue THEN "pending" ELSE "completed"
  /\ phase' = "none" /\ inbox' = {}
  /\ UNCHANGED <<stored, delivered, count, snapCount, snapUndelivered>>

Next ==
  \/ \E s \in Signals : Send(s) \/ Deliver(s)
  \/ Claim \/ Poll \/ BeginSettle \/ Settle

Spec == Init /\ [][Next]_vars /\ WF_vars(Claim) /\ WF_vars(BeginSettle)
          /\ WF_vars(Settle) /\ WF_vars(Poll) /\ \A s \in Signals : WF_vars(Deliver(s))

\* The promise.
NoLostSignal == status = "completed" => stored \subseteq delivered

\* Liveness: the execution completes, so every stored signal was delivered.
EventuallyCompleted == <>(status = "completed")
=============================================================================
