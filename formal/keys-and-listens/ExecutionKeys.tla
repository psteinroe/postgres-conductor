------------------------------ MODULE ExecutionKeys ------------------------------
(***************************************************************************)
(* The promise: at most one open (non-terminal, non-cancelled) execution   *)
(* holds a (task, key, queue), and signal_with_start() either signals the  *)
(* open holder or starts exactly one, never failing on a concurrent start. *)
(* A signal sent by key (signal_execution_by_key()) is never lost when it  *)
(* races an insert: it reaches the open execution, or returns false when   *)
(* none is open.                                                           *)
(* (AGENTS.md, Signals: "`key` on `_private_executions` with a partial     *)
(* unique index ...; `signal_with_start()` takes a transaction advisory    *)
(* lock on the key (`_private_lock_key()`), then signals the existing      *)
(* execution or inserts one. `signal_execution_by_key()` ... takes the     *)
(* same lock".)                                                            *)
(*                                                                         *)
(* One (task, key, queue). Each sender makes one call, signal_with_start() *)
(* or signal_execution_by_key(). Settlement and cancellation end the       *)
(* holder at any time it is not row-locked by a sender. A call is a        *)
(* transaction of several statements: the key lock, the select's snapshot, *)
(* the row lock it takes (for update re-checks the newest row version,     *)
(* READ COMMITTED), the insert into the partial unique index, and commit.  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Senders,       \* e.g. {p1, p2}
  Execs,         \* execution ids an insert may take, e.g. {e1, e2}
  UseKeyLock     \* TRUE: _private_lock_key() before the select (the code)

None == "none"

VARIABLES
  status,     \* _private_executions, committed: "none" | "inserting" | "open" | "cancelled" | "ended"
  inserter,   \* the sender whose uncommitted insert holds an id
  signals,    \* _private_execution_signals: senders whose signal an execution stored (committed)
  keyLock,    \* the transaction advisory lock of the key: a sender or None
  rowLock,    \* for update row locks: Execs -> sender or None
  pc,         \* per sender
  op,         \* per sender: "sws" | "byKey"
  snap,       \* per sender: open executions in the select's snapshot
  target,     \* per sender: the row it locked, or None
  result,     \* per sender: "none" | "signalled" | "started" | "true" | "false" | "error"
  lostByKey   \* history: a by-key call returned false while an execution was open

vars == <<status, inserter, signals, keyLock, rowLock, pc, op, snap, target, result, lostByKey>>

Open == {e \in Execs : status[e] = "open"}

TypeOK ==
  /\ status \in [Execs -> {"none", "inserting", "open", "cancelled", "ended"}]
  /\ inserter \in [Execs -> Senders \cup {None}]
  /\ signals \in [Execs -> SUBSET Senders]
  /\ keyLock \in Senders \cup {None}
  /\ rowLock \in [Execs -> Senders \cup {None}]
  /\ pc \in [Senders -> {"idle", "lockKey", "select", "lockRow", "act", "commit", "done"}]
  /\ op \in [Senders -> {"none", "sws", "byKey"}]
  /\ snap \in [Senders -> SUBSET Execs]
  /\ target \in [Senders -> Execs \cup {None}]
  /\ result \in [Senders -> {"none", "signalled", "started", "true", "false", "error"}]
  /\ lostByKey \in BOOLEAN

Init ==
  /\ status = [e \in Execs |-> "none"]
  /\ inserter = [e \in Execs |-> None]
  /\ signals = [e \in Execs |-> {}]
  /\ keyLock = None
  /\ rowLock = [e \in Execs |-> None]
  /\ pc = [p \in Senders |-> "idle"]
  /\ op = [p \in Senders |-> "none"]
  /\ snap = [p \in Senders |-> {}]
  /\ target = [p \in Senders |-> None]
  /\ result = [p \in Senders |-> "none"]
  /\ lostByKey = FALSE

\* the transaction ends: commit or rollback releases the key and row locks
Release(p) ==
  /\ keyLock' = IF keyLock = p THEN None ELSE keyLock
  /\ rowLock' = [e \in Execs |-> IF rowLock[e] = p THEN None ELSE rowLock[e]]

\* conductor.signalWithStart() / ctx.signalWithStart() -> signal_with_start(), or
\* conductor.signal({ task, key }) / ctx.sendSignal({ task, key }) -> signal_execution_by_key()
Call(p, o) ==
  /\ pc[p] = "idle"
  /\ op' = [op EXCEPT ![p] = o]
  /\ pc' = [pc EXCEPT ![p] = "lockKey"]
  /\ UNCHANGED <<status, inserter, signals, keyLock, rowLock, snap, target, result, lostByKey>>

\* _private_lock_key(): pg_advisory_xact_lock, held until the transaction ends
LockKey(p) ==
  /\ pc[p] = "lockKey"
  /\ IF UseKeyLock
       THEN keyLock = None /\ keyLock' = p
       ELSE UNCHANGED keyLock
  /\ pc' = [pc EXCEPT ![p] = "select"]
  /\ UNCHANGED <<status, inserter, signals, rowLock, op, snap, target, result, lostByKey>>

\* select ... where key = p_key and completed_at is null and failed_at is null and not cancelled:
\* the statement's snapshot sees the committed rows (an uncommitted insert is invisible)
Select(p) ==
  /\ pc[p] = "select"
  /\ snap' = [snap EXCEPT ![p] = Open]
  /\ pc' = [pc EXCEPT ![p] = "lockRow"]
  /\ UNCHANGED <<status, inserter, signals, keyLock, rowLock, op, target, result, lostByKey>>

\* ... for update: waits for a row lock held by another transaction, then re-checks the newest
\* version of the row; a row that ended or was cancelled meanwhile no longer matches
LockRow(p) ==
  /\ pc[p] = "lockRow"
  /\ \A e \in snap[p] : rowLock[e] \in {None, p}
  /\ LET still == {e \in snap[p] : status[e] = "open"}
     IN IF still = {}
          THEN /\ target' = [target EXCEPT ![p] = None]
               /\ UNCHANGED rowLock
          ELSE \E e \in still :
                 /\ target' = [target EXCEPT ![p] = e]
                 /\ rowLock' = [rowLock EXCEPT ![e] = p]
  /\ pc' = [pc EXCEPT ![p] = "act"]
  /\ UNCHANGED <<status, inserter, signals, keyLock, op, snap, result, lostByKey>>

\* found: _private_store_signal() into the locked row, then commit
SignalHolder(p) ==
  /\ pc[p] = "act"
  /\ target[p] /= None
  /\ signals' = [signals EXCEPT ![target[p]] = @ \cup {p}]
  /\ result' = [result EXCEPT ![p] = IF op[p] = "sws" THEN "signalled" ELSE "true"]
  /\ Release(p)
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ UNCHANGED <<status, inserter, op, snap, target, lostByKey>>

\* signal_execution_by_key(), not found: return false
ReturnFalse(p) ==
  /\ pc[p] = "act"
  /\ target[p] = None
  /\ op[p] = "byKey"
  /\ result' = [result EXCEPT ![p] = "false"]
  /\ lostByKey' = (lostByKey \/ Open /= {})
  /\ Release(p)
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ UNCHANGED <<status, inserter, signals, op, snap, target>>

\* signal_with_start(), not found: insert into _private_executions. The partial unique index on
\* (task_key, key, queue) waits for another transaction's uncommitted insert of the key, and
\* raises unique_violation when a committed open row holds it
Insert(p) ==
  /\ pc[p] = "act"
  /\ target[p] = None
  /\ op[p] = "sws"
  /\ \A e \in Execs : status[e] /= "inserting"
  /\ IF Open /= {}
       THEN /\ result' = [result EXCEPT ![p] = "error"]
            /\ Release(p)
            /\ pc' = [pc EXCEPT ![p] = "done"]
            /\ UNCHANGED <<status, inserter>>
       ELSE \E e \in Execs :
              /\ status[e] = "none"
              /\ status' = [status EXCEPT ![e] = "inserting"]
              /\ inserter' = [inserter EXCEPT ![e] = p]
              /\ pc' = [pc EXCEPT ![p] = "commit"]
              /\ UNCHANGED <<result, keyLock, rowLock>>
  /\ UNCHANGED <<signals, op, snap, target, lostByKey>>

\* _private_store_signal() into the new row, then commit: the row becomes visible
CommitInsert(p) ==
  /\ pc[p] = "commit"
  /\ \E e \in Execs :
       /\ status[e] = "inserting" /\ inserter[e] = p
       /\ status' = [status EXCEPT ![e] = "open"]
       /\ inserter' = [inserter EXCEPT ![e] = None]
       /\ signals' = [signals EXCEPT ![e] = @ \cup {p}]
  /\ result' = [result EXCEPT ![p] = "started"]
  /\ Release(p)
  /\ pc' = [pc EXCEPT ![p] = "done"]
  /\ UNCHANGED <<op, snap, target, lostByKey>>

\* buildReturnExecutions completing or failing the holder (it locks the row, so it waits for a
\* sender holding it); it takes no key lock
Settle(e) ==
  /\ status[e] = "open" /\ rowLock[e] = None
  /\ status' = [status EXCEPT ![e] = "ended"]
  /\ UNCHANGED <<inserter, signals, keyLock, rowLock, pc, op, snap, target, result, lostByKey>>

\* cancel_execution(): a running execution gets the flag, which frees the key at once
Cancel(e) ==
  /\ status[e] = "open" /\ rowLock[e] = None
  /\ status' = [status EXCEPT ![e] = "cancelled"]
  /\ UNCHANGED <<inserter, signals, keyLock, rowLock, pc, op, snap, target, result, lostByKey>>

SenderStep(p) ==
  \/ LockKey(p) \/ Select(p) \/ LockRow(p)
  \/ SignalHolder(p) \/ ReturnFalse(p) \/ Insert(p) \/ CommitInsert(p)

Next ==
  \/ \E p \in Senders : \E o \in {"sws", "byKey"} : Call(p, o)
  \/ \E p \in Senders : SenderStep(p)
  \/ \E e \in Execs : Settle(e) \/ Cancel(e)

Spec == Init /\ [][Next]_vars /\ \A p \in Senders : WF_vars(SenderStep(p))

\* at most one open execution holds the key
AtMostOneOpen == Cardinality(Open) <= 1

\* signal_with_start() signals the holder or starts one; it never fails on a concurrent start
NoStartError == \A p \in Senders : result[p] /= "error"

\* a by-key signal returns false only when no execution is open
NoLostByKeySignal == ~lostByKey

\* every started execution was started by exactly one call
StartedOnce ==
  \A e \in Execs : status[e] \in {"open", "cancelled", "ended"} =>
    Cardinality({p \in Senders : result[p] = "started" /\ p \in signals[e]}) = 1

\* every call ends (no call waits forever on a lock)
AllCallsEnd == \A p \in Senders : pc[p] = "lockKey" ~> pc[p] = "done"
=============================================================================
