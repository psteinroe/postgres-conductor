----------------------------- MODULE ExclusiveListens -----------------------------
(***************************************************************************)
(* The promise: at most one open execution of a task holds an exclusive    *)
(* listen name; a call that puts exclusive listens either holds every name *)
(* it asked for, or is refused (PGC02) because an open execution holds one *)
(* and writes nothing; and two calls never deadlock.                       *)
(* (AGENTS.md, Custom Events: "An exclusive listen ... holds its name      *)
(* among the open executions of the task through the partial unique index  *)
(* ... `_private_put_listens()` inserts with `on conflict do nothing` on   *)
(* it, ... raises `PGC02` ... when the name is held (it inserts again if   *)
(* the holder ended meanwhile). ... It puts listens in name order, so two  *)
(* calls waiting on each other's names cannot deadlock.")                  *)
(*                                                                         *)
(* Two executions of one task make calls (ctx.listen() through            *)
(* _private_set_listens(), or signalWithStart({ listen }) on insert) that  *)
(* puts exclusive listens under both names. A call is one transaction that *)
(* holds its execution's row lock, so its execution cannot end during it.  *)
(* An execution ends (settlement, cancel_execution()) between calls, which *)
(* deletes its subscriptions.                                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
  SortedNames,   \* TRUE: put listens in name order (the code); FALSE: in the caller's order
  RetryIfEnded   \* TRUE: insert again when the holder ended meanwhile (the code)

Execs == {"x1", "x2"}
Names == {"n1", "n2"}
None == "none"

\* the names a call puts, in the order it puts them
Order(x) == IF SortedNames \/ x = "x1" THEN <<"n1", "n2">> ELSE <<"n2", "n1">>

VARIABLES
  open,      \* per execution: not completed, failed or cancelled
  held,      \* committed exclusive execution_listen rows: Names -> execution or None
  pending,   \* uncommitted inserts into the unique index: Names -> execution or None
  pc,        \* per execution: "idle" | "insert" | "holder" | "commit" | "ok" | "refused"
  i,         \* per execution: index of the name being put
  refusedOn, \* per execution: the name PGC02 named (detail.listen) in its last refusal, or None
  refusedFree \* history: a call was refused although no open execution held the name

vars == <<open, held, pending, pc, i, refusedOn, refusedFree>>

Name(x) == Order(x)[i[x]]

TypeOK ==
  /\ open \in [Execs -> BOOLEAN]
  /\ held \in [Names -> Execs \cup {None}]
  /\ pending \in [Names -> Execs \cup {None}]
  /\ pc \in [Execs -> {"idle", "insert", "holder", "commit", "ok", "refused"}]
  /\ i \in [Execs -> 1..2]
  /\ refusedOn \in [Execs -> Names \cup {None}]
  /\ refusedFree \in BOOLEAN

Init ==
  /\ open = [x \in Execs |-> TRUE]
  /\ held = [n \in Names |-> None]
  /\ pending = [n \in Names |-> None]
  /\ pc = [x \in Execs |-> "idle"]
  /\ i = [x \in Execs |-> 1]
  /\ refusedOn = [x \in Execs |-> None]
  /\ refusedFree = FALSE

\* _private_set_listens() locks the execution row, then calls _private_put_listens(). An
\* execution may call again, after a refusal or to listen again under the names it holds
Call(x) ==
  /\ pc[x] \in {"idle", "ok", "refused"} /\ open[x]
  /\ pc' = [pc EXCEPT ![x] = "insert"]
  /\ i' = [i EXCEPT ![x] = 1]
  /\ refusedOn' = [refusedOn EXCEPT ![x] = None]
  /\ UNCHANGED <<open, held, pending, refusedFree>>

\* the next name, or commit after the last
Advance(x) ==
  IF i[x] = Len(Order(x))
    THEN pc' = [pc EXCEPT ![x] = "commit"] /\ UNCHANGED i
    ELSE i' = [i EXCEPT ![x] = @ + 1] /\ pc' = [pc EXCEPT ![x] = "insert"]

\* insert ... on conflict (task_key, queue, step_key) where kind = 'execution_listen' and exclusive
\* do nothing: waits for another transaction's uncommitted insert of the name; inserts nothing
\* when a committed row holds it
Insert(x) ==
  /\ pc[x] = "insert"
  /\ LET n == Name(x) IN
       /\ pending[n] \in {None, x}
       /\ IF held[n] = x
            \* continue when found: the listen it holds is kept
            THEN /\ Advance(x)
                 /\ UNCHANGED pending
          ELSE IF held[n] /= None
            THEN /\ pc' = [pc EXCEPT ![x] = "holder"]
                 /\ UNCHANGED <<pending, i>>
            ELSE /\ pending' = [pending EXCEPT ![n] = x]
                 /\ Advance(x)
  /\ UNCHANGED <<open, held, refusedOn, refusedFree>>

\* exit when found; otherwise select the holder (a new statement, a new snapshot): raise PGC02
\* when one holds the name, which rolls back the whole call; when the holder ended meanwhile,
\* loop and insert again
Holder(x) ==
  /\ pc[x] = "holder"
  /\ LET n == Name(x) IN
       IF held[n] /= None
         THEN /\ pc' = [pc EXCEPT ![x] = "refused"]
              /\ pending' = [m \in Names |-> IF pending[m] = x THEN None ELSE pending[m]]
              /\ refusedFree' = (refusedFree \/ ~open[held[n]])
              /\ refusedOn' = [refusedOn EXCEPT ![x] = n]
              /\ UNCHANGED i
         ELSE IF RetryIfEnded
           THEN /\ pc' = [pc EXCEPT ![x] = "insert"]
                /\ UNCHANGED <<pending, i, refusedOn, refusedFree>>
           ELSE \* the mutation: leave the loop as if the insert had found a row
                /\ Advance(x)
                /\ UNCHANGED <<pending, refusedOn, refusedFree>>
  /\ UNCHANGED <<open, held>>

\* the transaction commits: its inserts become the committed rows
Commit(x) ==
  /\ pc[x] = "commit"
  /\ held' = [n \in Names |-> IF pending[n] = x THEN x ELSE held[n]]
  /\ pending' = [n \in Names |-> IF pending[n] = x THEN None ELSE pending[n]]
  /\ pc' = [pc EXCEPT ![x] = "ok"]
  /\ UNCHANGED <<open, i, refusedOn, refusedFree>>

\* settlement or cancel_execution() ends the execution and deletes its subscriptions
\* (cleaned_terminal_subscriptions); it needs the row lock a running call holds
End(x) ==
  /\ open[x] /\ pc[x] \notin {"insert", "holder", "commit"}
  /\ open' = [open EXCEPT ![x] = FALSE]
  /\ held' = [n \in Names |-> IF held[n] = x THEN None ELSE held[n]]
  /\ UNCHANGED <<pending, pc, i, refusedOn, refusedFree>>

CallStep(x) == Insert(x) \/ Holder(x) \/ Commit(x)

\* every call has ended (kept from being reported as a deadlock)
Finished ==
  /\ \A x \in Execs : pc[x] \notin {"insert", "holder", "commit"}
  /\ UNCHANGED vars

Next ==
  \/ \E x \in Execs : Call(x) \/ CallStep(x) \/ End(x)
  \/ Finished

Spec == Init /\ [][Next]_vars /\ \A x \in Execs : WF_vars(CallStep(x))

\* at most one open execution holds a name: the unique index keeps one row per name, and an
\* execution that returned from its call holds every name it asked for while it is open
CallerHoldsNames ==
  \A x \in Execs : (pc[x] = "ok" /\ open[x]) => \A n \in Names : held[n] = x

\* only open executions hold names
OnlyOpenHold == \A n \in Names : held[n] /= None => open[held[n]]

\* a refused call wrote nothing
RefusedWritesNothing ==
  \A x \in Execs : pc[x] = "refused" => \A n \in Names : held[n] /= x /\ pending[n] /= x

\* PGC02 names an execution that holds the name
RefusedOnlyIfHeld == ~refusedFree

\* every call ends: ok or refused
CallsEnd == \A x \in Execs : pc[x] = "insert" ~> pc[x] \in {"ok", "refused"}
=============================================================================
