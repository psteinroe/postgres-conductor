------------------------------ MODULE ResultWaits ------------------------------
(***************************************************************************)
(* The promise: a ctx.waitForResult() / { execution: id } branch of        *)
(* ctx.waitForAny() is resolved with the awaited execution's outcome or    *)
(* times out, it is never lost, and the waiter is woken. An outcome that   *)
(* settles after the deadline is not stored, so the wait times out. A race *)
(* settles one winner, and a replay returns the same one. (AGENTS.md,      *)
(* Result Waits.)                                                          *)
(*                                                                         *)
(* One waiter W races its branches over the awaited executions in Awaited *)
(* (with a deadline when HasTimeout). The awaited executions are claimed,  *)
(* settled (completed, failed with retries, cancelled when flagged), and   *)
(* ended by cancel_execution() (CancelSet) and invoke() superseding them   *)
(* (SupersedeSet) concurrently with W's registration and its replays.      *)
(* Workers crash (CrashBudget): the transaction in flight rolls back and   *)
(* stale recovery releases the execution.                                  *)
(*                                                                         *)
(* Row locks are explicit (lockA, lockW) because the promise depends on    *)
(* their order. A statement that ends an awaited execution takes its       *)
(* snapshot, then locks the row together with the waiters in its           *)
(* result_waiters, all at once (_private_lock_notifying in settlement,     *)
(* cancel_execution's lock set), never holding part while it waits. Only   *)
(* when settlement's snapshot showed no waiters (the race registered after *)
(* it), and for invoke() superseding, does it lock the row and then the    *)
(* waiter in _private_resolve_result_waits. These are separate steps; a    *)
(* step that holds every lock it needs is atomic.                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Awaited,           \* the executions W races, numbered in branch order, e.g. {1, 2}
  CancelSet,         \* awaited executions cancel_execution() is called on (once each)
  SupersedeSet,      \* awaited executions an invoke() with their dedupe key supersedes
  MaxAttempts,       \* max_attempts of the awaited task
  CrashBudget,       \* worker crashes in a behaviour
  HasTimeout,        \* the race has a timeout
  \* the design; FALSE is a mutation
  UseLockedRow,      \* read result_waiters from the locked row, not the snapshot
  LockNotifying,     \* lock an ending awaited row with its waiters at once (FALSE: row, then waiter)
  LockAwaitedFirst,  \* _private_register_event_race locks awaited executions before the waiter
  CheckExpiry,       \* _private_resolve_result_waits stores nothing after expires_at
  CleanupWaiters     \* a settled race removes its entries from result_waiters

Outcomes == {"completed", "failed", "cancelled"}
\* values of winner: none yet, the timeout, or an awaited execution (branch)
NoWinner == 0
TimedOut == 100
Holders == {"none", "settle", "cancel", "supersede", "race"}

VARIABLES
  aStatus,     \* awaited row: "pending" | "running" | an outcome (completed_at / failed_at, cancelled)
  attempts,    \* awaited row: attempts (claims)
  exhausted,   \* awaited row: attempts_exhausted (stale recovery found no attempt left)
  cancelFlag,  \* awaited row: cancelled set on a running execution
  waiting,     \* awaited row: result_waiters holds W's entry for this branch
  settledAt,   \* "open" | "before" | "after": whether it ended before W's deadline
  settle,      \* settlement of the awaited's worker: "idle" | "snap" | "locked"
  setSnap,     \* settlement snapshot: result_waiters
  setRead,     \* result_waiters settlement passes to _private_resolve_result_waits
  cancelPh,    \* cancel_execution(): "idle" | "locked" | "done"
  supPh,       \* invoke() superseding: "idle" | "snap" | "locked" | "done"
  supSnap,     \* superseding statement's snapshot: result_waiters
  supRead,     \* result_waiters it passes to _private_resolve_result_waits
  lockA,       \* row lock holder of each awaited row
  lockW,       \* row lock holder of W's row: "none" | "race" | "settle" | "cancel"
  lockWFor,    \* the awaited execution whose settlement or cancel holds W's row, 0 for none
  sub,         \* W's execution_wait subscription of each branch
  step,        \* W's step of each branch (<stepKey>:<branch>): "none" | an outcome | "closed"
  rank,        \* order in which branch steps were stored (step.created_at), 0 = none
  wStatus,     \* W: "running" | "suspended" | "ready" | "done" (the race returned to the handler)
  race,        \* W's _private_register_event_race transaction: "idle" | "awaited" | "waiter" (locks held)
  deadlineSet, \* the branch subscriptions' expires_at is set
  expired,     \* the deadline passed
  winner,      \* W's step under the race's step key: NoWinner | TimedOut | an awaited execution
  returned,    \* what waitForAny() returned to the handler, over every replay
  raised,      \* the race raised 'has no open branch'
  crashes

vars == <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
          cancelPh, supPh, supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, wStatus, race,
          deadlineSet, expired, winner, returned, raised, crashes>>

Ended(a) == aStatus[a] \in Outcomes
Open(a) == aStatus[a] \in {"pending", "running"}
Rank == 0..Cardinality(Awaited)
Stored(a) == step[a] \in Outcomes

TypeOK ==
  /\ aStatus \in [Awaited -> {"pending", "running"} \cup Outcomes]
  /\ attempts \in [Awaited -> 0..MaxAttempts + CrashBudget]
  /\ exhausted \in [Awaited -> BOOLEAN]
  /\ cancelFlag \in [Awaited -> BOOLEAN]
  /\ waiting \in [Awaited -> BOOLEAN]
  /\ settledAt \in [Awaited -> {"open", "before", "after"}]
  /\ settle \in [Awaited -> {"idle", "snap", "locked"}]
  /\ setSnap \in [Awaited -> BOOLEAN] /\ setRead \in [Awaited -> BOOLEAN]
  /\ cancelPh \in [Awaited -> {"idle", "locked", "done"}]
  /\ supPh \in [Awaited -> {"idle", "snap", "locked", "done"}]
  /\ supSnap \in [Awaited -> BOOLEAN] /\ supRead \in [Awaited -> BOOLEAN]
  /\ lockA \in [Awaited -> Holders]
  /\ lockW \in {"none", "race", "settle", "cancel"}
  /\ lockWFor \in Awaited \cup {0}
  /\ sub \in [Awaited -> BOOLEAN]
  /\ step \in [Awaited -> {"none", "closed"} \cup Outcomes]
  /\ rank \in [Awaited -> Rank]
  /\ wStatus \in {"running", "suspended", "ready", "done"}
  /\ race \in {"idle", "awaited", "waiter"}
  /\ deadlineSet \in BOOLEAN /\ expired \in BOOLEAN
  /\ winner \in {NoWinner, TimedOut} \cup Awaited
  /\ returned \subseteq ({TimedOut} \cup Awaited)
  /\ raised \in BOOLEAN
  /\ crashes \in 0..CrashBudget

Init ==
  /\ aStatus = [a \in Awaited |-> "pending"]
  /\ attempts = [a \in Awaited |-> 0]
  /\ exhausted = [a \in Awaited |-> FALSE]
  /\ cancelFlag = [a \in Awaited |-> FALSE]
  /\ waiting = [a \in Awaited |-> FALSE]
  /\ settledAt = [a \in Awaited |-> "open"]
  /\ settle = [a \in Awaited |-> "idle"]
  /\ setSnap = [a \in Awaited |-> FALSE] /\ setRead = [a \in Awaited |-> FALSE]
  /\ cancelPh = [a \in Awaited |-> IF a \in CancelSet THEN "idle" ELSE "done"]
  /\ supPh = [a \in Awaited |-> IF a \in SupersedeSet THEN "idle" ELSE "done"]
  /\ supSnap = [a \in Awaited |-> FALSE] /\ supRead = [a \in Awaited |-> FALSE]
  /\ lockA = [a \in Awaited |-> "none"]
  /\ lockW = "none" /\ lockWFor = 0
  /\ sub = [a \in Awaited |-> FALSE]
  /\ step = [a \in Awaited |-> "none"]
  /\ rank = [a \in Awaited |-> 0]
  /\ wStatus = "running"
  /\ race = "idle"
  /\ deadlineSet = FALSE /\ expired = FALSE
  /\ winner = NoWinner /\ returned = {} /\ raised = FALSE
  /\ crashes = 0

-----------------------------------------------------------------------------
(* _private_resolve_result_waits for W's entry of branch a, with outcome o.  *)
(* The caller holds a's row lock and takes W's (locked_waiters, for update).  *)
(* It stores the outcome only while the branch subscription exists and has   *)
(* not expired (stored_steps joins the subscription), deletes it             *)
(* (deleted_waits), and wakes W if it is suspended at a wait (woken).        *)
Storable(a) == sub[a] /\ (~CheckExpiry \/ ~expired)
ResolveVars(a, o) ==
  IF Storable(a)
  THEN /\ step' = [step EXCEPT ![a] = o]
       /\ rank' = [rank EXCEPT ![a] = Cardinality({x \in Awaited : rank[x] > 0}) + 1]
       /\ sub' = [sub EXCEPT ![a] = FALSE]
       /\ wStatus' = IF wStatus = "suspended" THEN "ready" ELSE wStatus
  ELSE UNCHANGED <<step, rank, sub, wStatus>>

\* a statement ending a commits or rolls back: it releases W's row if it held it
ReleaseW(kind, a) ==
  /\ lockW' = IF HoldsW(kind, a) THEN "none" ELSE lockW
  /\ lockWFor' = IF HoldsW(kind, a) THEN 0 ELSE lockWFor

\* the time the awaited execution ends at, relative to W's deadline
EndAt(a) == settledAt' = [settledAt EXCEPT ![a] = IF expired THEN "after" ELSE "before"]

-----------------------------------------------------------------------------
(* The awaited executions *)

\* buildGetExecutions claims a pending row (for update skip locked): attempts + 1.
ClaimAwaited(a) ==
  /\ aStatus[a] = "pending" /\ lockA[a] = "none"
  /\ aStatus' = [aStatus EXCEPT ![a] = "running"]
  /\ attempts' = [attempts EXCEPT ![a] = @ + 1]
  /\ UNCHANGED <<exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead, cancelPh,
                 supPh, supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, wStatus, race,
                 deadlineSet, expired, winner, returned, raised, crashes>>

\* buildReturnExecutions starts: the statement's snapshot of result_waiters.
SettleSnapshot(a) ==
  /\ aStatus[a] = "running" /\ settle[a] = "idle"
  /\ settle' = [settle EXCEPT ![a] = "snap"]
  /\ setSnap' = [setSnap EXCEPT ![a] = waiting[a]]
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, setRead, cancelPh, supPh,
                 supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, wStatus, race, deadlineSet,
                 expired, winner, returned, raised, crashes>>

\* notifying: a row whose snapshot shows result waiters goes to _private_lock_notifying, which
\* locks it with the waiters it reads now (_private_notified_executions), all at once; then
\* valid_results: for update of e, which re-reads the newest row (a row the snapshot showed
\* without waiters is locked here alone). A row no longer claimed by this worker (superseded)
\* drops out and nothing happens.
HoldsW(kind, a) == lockW = kind /\ lockWFor = a
SettleTakesW(a) == LockNotifying /\ setSnap[a] /\ waiting[a]
SettleLock(a) ==
  /\ settle[a] = "snap" /\ lockA[a] = "none"
  /\ SettleTakesW(a) => lockW = "none"
  /\ IF aStatus[a] = "running"
     THEN /\ settle' = [settle EXCEPT ![a] = "locked"]
          /\ lockA' = [lockA EXCEPT ![a] = "settle"]
          /\ setRead' = [setRead EXCEPT ![a] = IF UseLockedRow THEN waiting[a] ELSE setSnap[a]]
          /\ lockW' = IF SettleTakesW(a) THEN "settle" ELSE lockW
          /\ lockWFor' = IF SettleTakesW(a) THEN a ELSE lockWFor
     ELSE /\ settle' = [settle EXCEPT ![a] = "idle"]
          /\ UNCHANGED <<lockA, setRead, lockW, lockWFor>>
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, setSnap, cancelPh, supPh,
                 supSnap, supRead, sub, step, rank, wStatus, race, deadlineSet, expired,
                 winner, returned, raised, crashes>>

\* The rest of the statement: completed_results / permanently_failed_children (cancelled when
\* flagged) or retried (attempts < max_attempts), and resolved_result_waits with the
\* result_waiters read above, which locks W unless the statement holds it already. Commits and
\* releases the locks. An exhausted execution is not run: the worker settles it as
\* permanently_failed.
SettleNeedsW(a) == setRead[a] /\ ~HoldsW("settle", a)
SettleCommit(a, result) ==
  /\ settle[a] = "locked"
  /\ exhausted[a] => result = "failed"
  /\ SettleNeedsW(a) => lockW = "none"
  /\ LET o == IF cancelFlag[a] THEN "cancelled"
              ELSE IF exhausted[a] THEN "failed"
              ELSE IF result = "completed" THEN "completed"
              ELSE IF attempts[a] >= MaxAttempts THEN "failed"
              ELSE "retry"
     IN IF o = "retry"
        THEN /\ aStatus' = [aStatus EXCEPT ![a] = "pending"]
             /\ UNCHANGED <<settledAt, step, rank, sub, wStatus>>
        ELSE /\ aStatus' = [aStatus EXCEPT ![a] = o]
             /\ EndAt(a)
             /\ IF setRead[a] THEN ResolveVars(a, o) ELSE UNCHANGED <<step, rank, sub, wStatus>>
  /\ settle' = [settle EXCEPT ![a] = "idle"]
  /\ lockA' = [lockA EXCEPT ![a] = "none"]
  /\ ReleaseW("settle", a)
  /\ UNCHANGED <<attempts, exhausted, cancelFlag, waiting, setSnap, setRead, cancelPh, supPh, supSnap, supRead,
                 race, deadlineSet, expired, winner, returned, raised, crashes>>

\* The worker crashes: its settlement rolls back, and stale recovery
\* (_private_remove_orchestrators) releases the row; the attempt counts, so with none left the
\* row is marked attempts_exhausted. Its update waits for a lock another statement holds (a
\* race, cancel or supersede), so the release follows that statement's commit.
CrashAwaited(a) ==
  /\ crashes < CrashBudget
  /\ aStatus[a] = "running"
  /\ lockA[a] \in {"none", "settle"}
  /\ aStatus' = [aStatus EXCEPT ![a] = "pending"]
  /\ exhausted' = [exhausted EXCEPT ![a] = attempts[a] >= MaxAttempts]
  /\ settle' = [settle EXCEPT ![a] = "idle"]
  /\ lockA' = [lockA EXCEPT ![a] = IF @ = "settle" THEN "none" ELSE @]
  /\ ReleaseW("settle", a)
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<attempts, cancelFlag, waiting, settledAt, setSnap, setRead, cancelPh, supPh,
                 supSnap, supRead, sub, step, rank, wStatus, race, deadlineSet, expired,
                 winner, returned, raised>>

\* cancel_execution(): _private_lock_executions locks the row (with its graph) and the executions
\* it notifies (_private_notified_executions: W when it is in result_waiters) all at once; the
\* statements after it read the row with snapshots taken under the lock. Also stands for
\* clearWaitingState, which cancels a timed-out invokeAndWait child with it.
CancelTakesW(a) == LockNotifying /\ waiting[a]
CancelLock(a) ==
  /\ cancelPh[a] = "idle" /\ lockA[a] = "none"
  /\ CancelTakesW(a) => lockW = "none"
  /\ cancelPh' = [cancelPh EXCEPT ![a] = "locked"]
  /\ lockA' = [lockA EXCEPT ![a] = "cancel"]
  /\ lockW' = IF CancelTakesW(a) THEN "cancel" ELSE lockW
  /\ lockWFor' = IF CancelTakesW(a) THEN a ELSE lockWFor
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 supPh, supSnap, supRead, sub, step, rank, wStatus, race, deadlineSet,
                 expired, winner, returned, raised, crashes>>

\* A running execution only gets the flag; its settlement ends it. A pending one fails as
\* cancelled (pending CTE), and _private_resolve_result_waits gets its result_waiters.
CancelNeedsW(a) == aStatus[a] = "pending" /\ waiting[a] /\ ~HoldsW("cancel", a)
CancelBody(a) ==
  /\ cancelPh[a] = "locked"
  /\ CancelNeedsW(a) => lockW = "none"
  /\ CASE aStatus[a] = "running" ->
            /\ cancelFlag' = [cancelFlag EXCEPT ![a] = TRUE]
            /\ UNCHANGED <<aStatus, settledAt, step, rank, sub, wStatus>>
       [] aStatus[a] = "pending" ->
            /\ aStatus' = [aStatus EXCEPT ![a] = "cancelled"]
            /\ EndAt(a)
            /\ IF waiting[a] THEN ResolveVars(a, "cancelled")
               ELSE UNCHANGED <<step, rank, sub, wStatus>>
            /\ UNCHANGED cancelFlag
       [] OTHER -> UNCHANGED <<aStatus, cancelFlag, settledAt, step, rank, sub, wStatus>>
  /\ cancelPh' = [cancelPh EXCEPT ![a] = "done"]
  /\ lockA' = [lockA EXCEPT ![a] = "none"]
  /\ ReleaseW("cancel", a)
  /\ UNCHANGED <<attempts, exhausted, waiting, settle, setSnap, setRead, supPh, supSnap, supRead,
                 race, deadlineSet, expired, winner, returned, raised, crashes>>

\* invoke() with the awaited's dedupe key: the superseded CTE (locked_at is not null, for
\* update) takes its snapshot, then locks the running row and re-reads it.
SupersedeSnapshot(a) ==
  /\ supPh[a] = "idle" /\ aStatus[a] = "running"
  /\ supPh' = [supPh EXCEPT ![a] = "snap"]
  /\ supSnap' = [supSnap EXCEPT ![a] = waiting[a]]
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supRead, lockA, lockW, lockWFor, sub, step, rank, wStatus, race, deadlineSet,
                 expired, winner, returned, raised, crashes>>

SupersedeLock(a) ==
  /\ supPh[a] = "snap" /\ lockA[a] = "none"
  /\ IF aStatus[a] = "running"
     THEN /\ supPh' = [supPh EXCEPT ![a] = "locked"]
          /\ lockA' = [lockA EXCEPT ![a] = "supersede"]
          /\ supRead' = [supRead EXCEPT ![a] = IF UseLockedRow THEN waiting[a] ELSE supSnap[a]]
     ELSE /\ supPh' = [supPh EXCEPT ![a] = "done"]
          /\ UNCHANGED <<lockA, supRead>>
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supSnap, lockW, lockWFor, sub, step, rank, wStatus, race, deadlineSet, expired,
                 winner, returned, raised, crashes>>

\* failed ('superseded by reinvoke') and resolved; the old worker's settlement then finds the
\* row no longer claimed.
SupersedeCommit(a) ==
  /\ supPh[a] = "locked"
  /\ supRead[a] => lockW = "none"
  /\ aStatus' = [aStatus EXCEPT ![a] = "failed"]
  /\ EndAt(a)
  /\ IF supRead[a] THEN ResolveVars(a, "failed") ELSE UNCHANGED <<step, rank, sub, wStatus>>
  /\ supPh' = [supPh EXCEPT ![a] = "done"]
  /\ lockA' = [lockA EXCEPT ![a] = "none"]
  /\ UNCHANGED <<attempts, exhausted, cancelFlag, waiting, settle, setSnap, setRead, cancelPh, supSnap,
                 supRead, lockW, lockWFor, race, deadlineSet, expired, winner, returned, raised, crashes>>

-----------------------------------------------------------------------------
(* The waiter *)

\* buildGetExecutions claims W when woken, or when its run_at (the deadline) passed.
ClaimWaiter ==
  /\ wStatus = "ready" \/ (wStatus = "suspended" /\ expired)
  /\ lockW = "none"
  /\ wStatus' = "running"
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, race,
                 deadlineSet, expired, winner, returned, raised, crashes>>

\* waitForAny: loadStep finds the memoized winner and returns it (a replay).
LoadStep ==
  /\ wStatus = "running" /\ race = "idle" /\ winner /= NoWinner
  /\ wStatus' = "done"
  /\ returned' = returned \cup {winner}
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, race,
                 deadlineSet, expired, winner, raised, crashes>>

AllAwaitedFree == \A a \in Awaited : lockA[a] = "none"

\* _private_register_event_race: _private_lock_executions locks the awaited rows all at once
\* (nowait; it never holds part of the set while waiting).
RaceLockAwaited ==
  /\ LockAwaitedFirst
  /\ wStatus = "running" /\ race = "idle" /\ winner = NoWinner
  /\ AllAwaitedFree
  /\ race' = "awaited"
  /\ lockA' = [a \in Awaited |-> "race"]
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockW, lockWFor, sub, step, rank, wStatus,
                 deadlineSet, expired, winner, returned, raised, crashes>>

\* mutation: lock the waiter's row first
RaceLockWaiter ==
  /\ ~LockAwaitedFirst
  /\ wStatus = "running" /\ race = "idle" /\ winner = NoWinner
  /\ lockW = "none"
  /\ race' = "waiter"
  /\ lockW' = "race"
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockA, lockWFor, sub, step, rank, wStatus,
                 deadlineSet, expired, winner, returned, raised, crashes>>

\* The rest of _private_register_event_race, under both locks, then commit.
\* New branches (no step, no subscription) store the outcome of an ended execution at once
\* (settled) or subscribe and append to result_waiters (registered). The winner is the
\* resolved branch stored first (step.created_at, then branch order); otherwise the first
\* call sets the deadline, a later one after it times out, and else W suspends. A settled race
\* stores the winner and closes the branches, deletes their subscriptions and removes its
\* entries from the result_waiters of awaited executions still open.
RaceBodyEnabled ==
  \/ race = "awaited" /\ lockW = "none"
  \/ race = "waiter" /\ AllAwaitedFree
RaceBody ==
  /\ RaceBodyEnabled
  /\ LET new == {a \in Awaited : step[a] = "none" /\ ~sub[a]}
         settledNow == {a \in new : Ended(a)}
         base == Cardinality({x \in Awaited : rank[x] > 0})
         step1 == [a \in Awaited |-> IF a \in settledNow THEN aStatus[a] ELSE step[a]]
         rank1 == [a \in Awaited |->
                     IF a \in settledNow
                     THEN base + Cardinality({b \in settledNow : b <= a})
                     ELSE rank[a]]
         sub1 == [a \in Awaited |-> sub[a] \/ (a \in new /\ ~Ended(a))]
         waiting1 == [a \in Awaited |-> waiting[a] \/ (a \in new /\ ~Ended(a))]
         resolved == {a \in Awaited : step1[a] \in Outcomes}
         first == IF resolved = {} THEN NoWinner
                  ELSE CHOOSE a \in resolved : \A b \in resolved : rank1[a] <= rank1[b]
         noBranch == resolved = {} /\ \A a \in Awaited : ~sub1[a]
         w == IF first /= NoWinner THEN first
              ELSE IF HasTimeout /\ deadlineSet /\ expired THEN TimedOut
              ELSE NoWinner
     IN /\ raised' = (raised \/ noBranch)
        /\ rank' = rank1
        /\ IF w = NoWinner
           THEN /\ step' = step1 /\ sub' = sub1 /\ waiting' = waiting1
                /\ deadlineSet' = (deadlineSet \/ HasTimeout)
                /\ wStatus' = "suspended"
                /\ UNCHANGED <<winner, returned>>
           ELSE /\ winner' = w
                /\ step' = [a \in Awaited |-> IF step1[a] = "none" THEN "closed" ELSE step1[a]]
                /\ sub' = [a \in Awaited |-> FALSE]
                /\ waiting' = [a \in Awaited |->
                                 IF CleanupWaiters /\ Open(a) THEN FALSE ELSE waiting1[a]]
                /\ wStatus' = "done"
                /\ returned' = returned \cup {w}
                /\ UNCHANGED deadlineSet
  /\ race' = "idle"
  /\ lockA' = [a \in Awaited |-> IF lockA[a] = "race" THEN "none" ELSE lockA[a]]
  /\ lockW' = "none"
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, settledAt, settle, setSnap, setRead, cancelPh,
                 supPh, supSnap, supRead, lockWFor, expired, crashes>>

\* W's worker crashes (or its statement fails): the race rolls back and stale recovery
\* releases W, which replays from the start.
CrashWaiter ==
  /\ crashes < CrashBudget
  /\ wStatus \in {"running", "done"}
  /\ wStatus' = "ready"
  /\ race' = "idle"
  /\ lockA' = [a \in Awaited |-> IF lockA[a] = "race" THEN "none" ELSE lockA[a]]
  /\ lockW' = IF lockW = "race" THEN "none" ELSE lockW
  /\ crashes' = crashes + 1
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockWFor, sub, step, rank, deadlineSet, expired,
                 winner, returned, raised>>

\* Time passes W's deadline.
Tick ==
  /\ HasTimeout /\ deadlineSet /\ ~expired
  /\ expired' = TRUE
  /\ UNCHANGED <<aStatus, attempts, exhausted, cancelFlag, waiting, settledAt, settle, setSnap, setRead,
                 cancelPh, supPh, supSnap, supRead, lockA, lockW, lockWFor, sub, step, rank, wStatus, race,
                 deadlineSet, winner, returned, raised, crashes>>

-----------------------------------------------------------------------------
Next ==
  \/ \E a \in Awaited :
       \/ ClaimAwaited(a) \/ SettleSnapshot(a) \/ SettleLock(a)
       \/ \E r \in {"completed", "failed"} : SettleCommit(a, r)
       \/ CrashAwaited(a)
       \/ CancelLock(a) \/ CancelBody(a)
       \/ SupersedeSnapshot(a) \/ SupersedeLock(a) \/ SupersedeCommit(a)
  \/ ClaimWaiter \/ LoadStep \/ RaceLockAwaited \/ RaceLockWaiter \/ RaceBody
  \/ CrashWaiter \/ Tick

\* Workers keep polling and settling, and time passes. Weak fairness suffices for the lock
\* waits: every lock holder finishes in a bounded number of its own steps, so a lock is
\* eventually free for good. Starting a cancel or a supersede, and crashing, are optional.
Fairness ==
  /\ \A a \in Awaited :
       /\ WF_vars(ClaimAwaited(a)) /\ WF_vars(SettleSnapshot(a)) /\ WF_vars(SettleLock(a))
       /\ WF_vars(\E r \in {"completed", "failed"} : SettleCommit(a, r))
       /\ WF_vars(CancelBody(a)) /\ WF_vars(SupersedeLock(a)) /\ WF_vars(SupersedeCommit(a))
  /\ WF_vars(ClaimWaiter) /\ WF_vars(LoadStep) /\ WF_vars(RaceLockAwaited)
  /\ WF_vars(RaceLockWaiter) /\ WF_vars(RaceBody) /\ WF_vars(Tick)

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* The promise *)

\* A branch holds an outcome only if it is the awaited execution's and it settled before the
\* deadline (resolved with the outcome, or the wait times out).
OutcomeBeforeDeadline ==
  \A a \in Awaited : Stored(a) => (step[a] = aStatus[a] /\ settledAt[a] = "before")

\* A race times out only after its deadline, and only if no awaited execution ended before it.
TimeoutOnlyIfNoOutcome ==
  winner = TimedOut => (expired /\ \A a \in Awaited : settledAt[a] /= "before")

\* One winner, the branch stored first, and every replay returns it.
OneStableWinner ==
  /\ returned \subseteq {winner}
  /\ winner \in Awaited =>
       /\ Stored(winner)
       /\ \A a \in Awaited : Stored(a) => rank[winner] <= rank[a]

\* A settled race leaves no entry in the result_waiters of executions still open.
NoStaleWaiters == winner /= NoWinner => \A a \in Awaited : Open(a) => ~waiting[a]

\* The race never raises for want of a branch.
NeverRaises == ~raised

\* No lock cycle between the race and a statement ending an awaited execution: one holds an
\* awaited row and needs W's row for _private_resolve_result_waits while the race holds W's row
\* and needs the awaited rows. Postgres would abort one of them with a deadlock error.
NeedsWaiter(a) ==
  \/ lockA[a] = "settle" /\ settle[a] = "locked" /\ SettleNeedsW(a)
  \/ lockA[a] = "cancel" /\ CancelNeedsW(a)
  \/ lockA[a] = "supersede" /\ supRead[a]
NoDeadlock == ~(race = "waiter" /\ \E a \in Awaited : NeedsWaiter(a))

\* Liveness: the wait settles and W is woken and returns, for good.
EventuallyReturns == <>[](wStatus = "done" /\ winner /= NoWinner)
=============================================================================
