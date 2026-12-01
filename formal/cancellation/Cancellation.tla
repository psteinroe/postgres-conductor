---------------------------- MODULE Cancellation ----------------------------
(***************************************************************************)
(* The promises (AGENTS.md, "Cancel With Parent", "Cascade Failures" and    *)
(* "Lock Order"):                                                          *)
(*  1. no deadlock: cancel_execution(), settlement, clearWaitingState and  *)
(*     _private_register_event_race never wait for each other in a cycle;  *)
(*  2. when an execution ends by permanent failure or cancellation, every  *)
(*     cancelWithParent child and every waiting ancestor ends too, also a  *)
(*     child started while the cancel waited for a lock, and a child       *)
(*     completed in the same settlement batch stays completed;             *)
(*  3. a cancelled running execution is only flagged, and its settlement   *)
(*     cascades.                                                           *)
(*                                                                         *)
(* Executions: g waits on p (invokeAndWait without timeout); p waits on w  *)
(* (invokeAndWait with a timeout) when WithAwaited; c1 (and c2) are linked *)
(* children of p (cancel_with_parent). c2 is started by p's ctx.invoke()   *)
(* while p runs when LateChild.                                            *)
(*                                                                         *)
(* Row locks are explicit: owner[r] is the transaction holding r's row    *)
(* lock, want[t] the row t is blocked on. A transaction holds its locks    *)
(* until it commits. Statements that lock a single row and hold nothing    *)
(* else (claims with skip locked, startExecution) are atomic steps.        *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  NumChildren,       \* 1 or 2 linked children of p
  LateChild,         \* the last child is started by p's ctx.invoke() while p runs
  WithAwaited,       \* p waits on w (invokeAndWait with a timeout): clearWaitingState
  WithBatch,         \* p (failing) and c1 (completing) can settle in one statement
  RaceOn,            \* the execution p awaits with ctx.waitForResult(): "w", "c1" or "none"
  OnSettledToParent, \* linked children carry onSettled: { signal } with p's key
  CancelTargets,     \* executions a user cancels with cancel_execution(), e.g. {"p", "g"}
  MaxTx,             \* transactions in flight at once
  HoldAndWait,       \* mutation: lock the set one row at a time, holding the rows locked so far
  StaleSnapshot,     \* mutation: the cascade uses the children of the caller's first snapshot
  LockNotified,      \* TRUE (the code): an execution is locked at once with the ones it notifies
                     \* when it ends (_private_lock_notifying); FALSE locks them after it
  WithH,             \* g is a linked child of h (h -> g -> p: g waits on p)
  GNotifiesH,        \* g carries onSettled: { signal } with h's key
  LockAncestors      \* TRUE (the code): settlement also locks, at once, the waiting ancestors its
                     \* failure fails and the executions they notify; FALSE locks them after it

None == "none"
AllChildren == <<"c1", "c2">>
Children == {AllChildren[i] : i \in 1..NumChildren}
Late == IF LateChild THEN {AllChildren[NumChildren]} ELSE {}
Rows == {"g", "p", "w"} \cup Children \cup (IF WithH THEN {"h"} ELSE {})
\* executions with cancel_with_parent, and their parent
LinkedKids == Children \cup (IF WithH THEN {"g"} ELSE {})
LinkParentOf(c) == IF c = "g" THEN "h" ELSE "p"
\* parent_execution_id: invokeAndWait children (p of g, w of p) and linked children
ParentOf(r) == IF r \in Children \/ r = "w" THEN "p" ELSE IF r = "p" THEN "g"
               ELSE IF r = "g" /\ WithH THEN "h" ELSE None
\* the order of cancel_execution's array: linked (by id) || descendants || target || ancestors
OrderSeq == <<"c1", "c2", "w", "p", "g", "h">>

Txs == {"settle_g", "settle_p", "settle_w", "settle_c1", "settle_c2", "settle_h", "batch",
        "cancel_p", "cancel_g", "cancel_c1", "cancel_h", "clear", "race"}
SettleTx(r) == "settle_" \o r
CancelTx(x) == "cancel_" \o x
Outcomes == {"complete", "fail", "release"}
NoSaved == <<"absent", "none", FALSE>>

VARIABLES
  status,        \* r -> "absent" | "pending" (unclaimed, incl. suspended) | "running" (claimed)
                 \*      | "completed" | "failed" (failed or cancelled)
  cancelled,     \* r -> the cancelled flag
  waitOn,        \* r -> waiting_on_execution_id
  waiters,       \* r -> result_waiters (executions)
  owner,         \* r -> transaction holding the row lock, or None
  saved,         \* r -> <<status, waitOn, cancelled>> last committed, while another transaction holds r
  released,      \* r -> the child already released once (bounds release/claim loops)
  lateCompleted, \* history: a linked child completed after p's failure committed
  pFail,         \* None, the transaction that failed p (not committed yet), or "committed"
  used,          \* one-shot transactions already run (user cancels, race, clear, batch)
  pc,            \* t -> program counter, "idle" when not in flight
  want,          \* t -> row t is blocked on, or None
  fx,            \* t -> target of the current cancel_execution frame
  fset,          \* t -> the set the frame locks (v_locked_ids)
  outer,         \* t -> rows t held when the frame started (kept on a frame retry)
  ret,           \* t -> where a frame continues after it acted
  cont,          \* t -> where the cascade loop continues once it is empty
  cq,            \* t -> linked children still to cancel (_private_cancel_linked_children)
  snapK,         \* t -> linked children in the caller's first snapshot (StaleSnapshot)
  rows,          \* t -> executions a settlement settles
  outc,          \* t -> r -> the result the worker reports
  todo           \* t -> rows a settlement still has to lock, in order

vars == <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, used,
          pc, want, fx, fset, outer, ret, cont, cq, snapK, rows, outc, todo>>
rowVars == <<status, cancelled, waitOn, waiters, released, lateCompleted, pFail>>
txVars == <<fx, fset, outer, ret, cont, cq, snapK, rows, outc, todo>>

Open(r) == status[r] \in {"pending", "running"}
Claimed(r) == status[r] = "running"
Active == {t \in Txs : pc[t] /= "idle"}
Held(t) == {r \in Rows : owner[r] = t}
FirstIn(S) == OrderSeq[CHOOSE i \in 1..Len(OrderSeq) :
                         OrderSeq[i] \in S /\ \A j \in 1..(i - 1) : OrderSeq[j] \notin S]
SetOf(s) == {s[i] : i \in 1..Len(s)}
\* a set of at most two executions as a sequence in array order
SeqOf(S) == IF S = {} THEN <<>>
            ELSE IF S = {FirstIn(S)} THEN <<FirstIn(S)>>
            ELSE <<FirstIn(S), FirstIn(S \ {FirstIn(S)})>>

\* What transaction t reads (READ COMMITTED): a row another transaction holds is seen as it was
\* last committed, so a statement that filters before locking still finds it and waits for it,
\* then re-checks the new version once it holds the lock.
VS(t, r) == IF owner[r] \in {None, t} THEN status[r] ELSE saved[r][1]
VW(t, r) == IF owner[r] \in {None, t} THEN waitOn[r] ELSE saved[r][2]
VC(t, r) == IF owner[r] \in {None, t} THEN cancelled[r] ELSE saved[r][3]
OpenV(t, r) == VS(t, r) \in {"pending", "running"}
ClaimedV(t, r) == VS(t, r) = "running"

\* the execution waiting on x that _private_fail_waiting_parents and _private_complete_children
\* lock: open and not claimed
Up(t, x) == IF \E e \in Rows : VW(t, e) = x /\ OpenV(t, e) /\ ~ClaimedV(t, e)
            THEN CHOOSE e \in Rows : VW(t, e) = x /\ OpenV(t, e) /\ ~ClaimedV(t, e) ELSE None
Chain(t, r) == IF Up(t, r) = None THEN <<>>
               ELSE IF Up(t, Up(t, r)) = None THEN <<Up(t, r)>> ELSE <<Up(t, r), Up(t, Up(t, r))>>

\* cancel_execution's graph: descendants (waiting_on chain), ancestors (unclaimed waiters)
W1(t, x) == IF VW(t, x) /= None THEN {VW(t, x)} ELSE {}
Desc(t, x) == LET a == W1(t, x) b == UNION {W1(t, r) : r \in a}
              IN a \cup b \cup UNION {W1(t, r) : r \in b}
U1(t, x) == {e \in Rows : VW(t, e) = x /\ ~ClaimedV(t, e)}
Anc(t, x) == LET a == U1(t, x) b == UNION {U1(t, r) : r \in a}
             IN a \cup b \cup UNION {U1(t, r) : r \in b}
LinkedOf(t, S) == {c \in LinkedKids : LinkParentOf(c) \in S /\ OpenV(t, c)}
\* the recursive `linked` CTE: linked children, and the children those wait on, and so on
LinkStep(t, L) ==
  L \cup LinkedOf(t, L)
  \cup {VW(t, l) : l \in {m \in L : VW(t, m) /= None /\ ParentOf(VW(t, m)) = m /\ OpenV(t, VW(t, m))}}
LinkClosure(t, L) == LinkStep(t, LinkStep(t, LinkStep(t, LinkStep(t, L))))
\* "a running execution is only flagged; its settlement cancels its linked children"
LinkParents(t, x) == Desc(t, x) \cup Anc(t, x) \cup (IF ClaimedV(t, x) THEN {} ELSE {x})
Graph(t, x) == LinkClosure(t, LinkedOf(t, LinkParents(t, x))) \cup Desc(t, x) \cup {x} \cup Anc(t, x)
CascadeKids(t, x) == IF ClaimedV(t, x) THEN {} ELSE LinkedOf(t, Desc(t, x) \cup {x} \cup Anc(t, x))

\* _private_notified_executions: the executions S notifies when they end, their result waiters and
\* the open execution holding their onSettled key (p, or h for g)
Notified(t, S) ==
  (UNION {waiters[r] : r \in S})
  \cup (IF OnSettledToParent /\ S \cap Children /= {} /\ OpenV(t, "p") /\ ~VC(t, "p")
        THEN {"p"} ELSE {})
  \cup (IF GNotifiesH /\ "g" \in S /\ OpenV(t, "h") /\ ~VC(t, "h") THEN {"h"} ELSE {})
\* the waiting ancestors that settlement's failure of the rows S fails
FailingAncestors(t, S) == UNION {SetOf(Chain(t, r)) : r \in S}
\* the rows of settlement t that fail: reported as failures, or flagged
Failing(t) == {r \in rows[t] : outc[t][r] = "fail" \/ VC(t, r)}
\* the set a cancel_execution frame locks at once; "settle" is settlement's _private_lock_notifying
LockSet(t) ==
  IF fx[t] = "settle"
  THEN LET A == IF LockAncestors THEN FailingAncestors(t, Failing(t)) ELSE {}
       IN rows[t] \cup A \cup Notified(t, rows[t] \cup A)
  ELSE Graph(t, fx[t]) \cup (IF LockNotified THEN Notified(t, Graph(t, fx[t])) ELSE {})
\* settlement calls _private_lock_notifying when its snapshot shows a linked child, a row with an
\* onSettled signal or result waiters, or (LockAncestors) a child (parent_execution_id)
Notifies(S) ==
  LockNotified
  /\ \/ S \cap LinkedKids /= {}
     \/ \E r \in S : waiters[r] /= {}
     \/ LockAncestors /\ \E r \in S : ParentOf(r) /= None

AttemptBusy(r) ==
  \/ pc[SettleTx(r)] /= "idle"
  \/ r \in {"p", "c1"} /\ pc["batch"] /= "idle"
  \/ r = "p" /\ (pc["clear"] /= "idle" \/ pc["race"] /= "idle")

TypeOK ==
  /\ status \in [Rows -> {"absent", "pending", "running", "completed", "failed"}]
  /\ cancelled \in [Rows -> BOOLEAN]
  /\ waitOn \in [Rows -> Rows \cup {None}]
  /\ waiters \in [Rows -> SUBSET Rows]
  /\ owner \in [Rows -> Txs \cup {None}]
  /\ pc \in [Txs -> STRING]
  /\ want \in [Txs -> Rows \cup {None}]
  /\ Cardinality(Active) <= MaxTx

-----------------------------------------------------------------------------
Init ==
  /\ status = [r \in Rows |->
       IF r = "w" THEN (IF WithAwaited THEN "pending" ELSE "absent")
       ELSE IF r \in Late THEN "absent" ELSE "pending"]
  /\ cancelled = [r \in Rows |-> FALSE]
  /\ waitOn = [r \in Rows |->
       IF r = "g" THEN "p" ELSE IF r = "p" /\ WithAwaited THEN "w" ELSE None]
  /\ waiters = [r \in Rows |-> {}]
  /\ owner = [r \in Rows |-> None]
  /\ saved = [r \in Rows |-> NoSaved]
  /\ released = [r \in Rows |-> FALSE]
  /\ lateCompleted = FALSE
  /\ pFail = None
  /\ used = {}
  /\ pc = [t \in Txs |-> "idle"]
  /\ want = [t \in Txs |-> None]
  /\ fx = [t \in Txs |-> None]
  /\ fset = [t \in Txs |-> {}]
  /\ outer = [t \in Txs |-> {}]
  /\ ret = [t \in Txs |-> "idle"]
  /\ cont = [t \in Txs |-> "idle"]
  /\ cq = [t \in Txs |-> {}]
  /\ snapK = [t \in Txs |-> {}]
  /\ rows = [t \in Txs |-> {}]
  /\ outc = [t \in Txs |-> [r \in Rows |-> "none"]]
  /\ todo = [t \in Txs |-> <<>>]

-----------------------------------------------------------------------------
(* Worker steps that hold no lock while they wait.                         *)

\* buildGetExecutions: claim with `for update skip locked`. g is only due once woken.
Claim(r) ==
  /\ status[r] = "pending" /\ owner[r] = None
  /\ r = "g" => waitOn["g"] = None
  /\ status' = [status EXCEPT ![r] = "running"]
  /\ UNCHANGED <<cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, used, pc, want>>
  /\ UNCHANGED txVars

\* ctx.invoke() with cancelWithParent (startExecution): locks the claimed row of p and inserts
\* the child. It does not check the cancelled flag, so it can commit while p's cancelled attempt
\* is being settled.
Invoke(c) ==
  /\ c \in Late /\ status[c] = "absent"
  /\ Claimed("p") /\ owner["p"] = None
  /\ status' = [status EXCEPT ![c] = "pending"]
  /\ UNCHANGED <<cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, used, pc, want>>
  /\ UNCHANGED txVars

-----------------------------------------------------------------------------
(* Starting transactions.                                                  *)

CanStart(t) == pc[t] = "idle" /\ Cardinality(Active) < MaxTx

\* the `notifying` CTE: when a claimed row notifies, _private_lock_notifying locks the rows with
\* the executions they notify (a frame with fx = "settle") before valid_results
BeginLock(t, S) ==
  IF Notifies(S)
  THEN /\ pc' = [pc EXCEPT ![t] = "f_read"]
       /\ fx' = [fx EXCEPT ![t] = "settle"]
       /\ ret' = [ret EXCEPT ![t] = "s_lock"]
  ELSE /\ pc' = [pc EXCEPT ![t] = "s_lock"]
       /\ UNCHANGED <<fx, ret>>

\* the worker flushes the result of r's attempt: buildReturnExecutions. The snapshot of the
\* statement (snapK) is taken here; the rows are locked afterwards (valid_results).
StartSettle(r) ==
  /\ CanStart(SettleTx(r)) /\ Claimed(r) /\ ~AttemptBusy(r)
  /\ \E o \in Outcomes :
       /\ o = "release" => r \in Children /\ ~released[r]
       /\ o /= "fail" => waitOn[r] = None
       /\ outc' = [outc EXCEPT ![SettleTx(r)] = [x \in Rows |-> IF x = r THEN o ELSE "none"]]
  /\ rows' = [rows EXCEPT ![SettleTx(r)] = {r}]
  /\ snapK' = [snapK EXCEPT ![SettleTx(r)] = LinkedOf(SettleTx(r), {r})]
  /\ BeginLock(SettleTx(r), {r})
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, used, want>>
  /\ UNCHANGED <<fset, outer, cont, cq, todo>>

\* p (failing permanently) and c1 (completing) in one flush
StartBatch ==
  /\ WithBatch /\ "batch" \notin used /\ CanStart("batch")
  /\ Claimed("p") /\ Claimed("c1") /\ ~AttemptBusy("p") /\ ~AttemptBusy("c1")
  /\ outc' = [outc EXCEPT !["batch"] = [x \in Rows |->
       IF x = "p" THEN "fail" ELSE IF x = "c1" THEN "complete" ELSE "none"]]
  /\ rows' = [rows EXCEPT !["batch"] = {"p", "c1"}]
  /\ snapK' = [snapK EXCEPT !["batch"] = LinkedOf("batch", {"p"})]
  /\ BeginLock("batch", {"p", "c1"})
  /\ used' = used \cup {"batch"}
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, want>>
  /\ UNCHANGED <<fset, outer, cont, cq, todo>>

\* cancel_execution(x) called by a user
StartCancel(x) ==
  /\ x \in CancelTargets /\ CancelTx(x) \notin used /\ CanStart(CancelTx(x))
  /\ used' = used \cup {CancelTx(x)}
  /\ fx' = [fx EXCEPT ![CancelTx(x)] = x]
  /\ outer' = [outer EXCEPT ![CancelTx(x)] = {}]
  /\ ret' = [ret EXCEPT ![CancelTx(x)] = "cascade"]
  /\ cont' = [cont EXCEPT ![CancelTx(x)] = "commit"]
  /\ pc' = [pc EXCEPT ![CancelTx(x)] = "f_read"]
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, want>>
  /\ UNCHANGED <<fset, cq, snapK, rows, outc, todo>>

\* clearWaitingState: p's invokeAndWait timed out; timed_out reads p's waiting_on_execution_id
\* (no lock), cancelled_child calls cancel_execution(w), then the update locks p.
StartClear ==
  /\ WithAwaited /\ "clear" \notin used /\ CanStart("clear")
  /\ Claimed("p") /\ waitOn["p"] = "w" /\ ~AttemptBusy("p")
  /\ used' = used \cup {"clear"}
  /\ fx' = [fx EXCEPT !["clear"] = "w"]
  /\ outer' = [outer EXCEPT !["clear"] = {}]
  /\ ret' = [ret EXCEPT !["clear"] = "cascade"]
  /\ cont' = [cont EXCEPT !["clear"] = "cl_lockp"]
  /\ pc' = [pc EXCEPT !["clear"] = "f_read"]
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, want>>
  /\ UNCHANGED <<fset, cq, snapK, rows, outc, todo>>

\* _private_register_event_race for ctx.waitForResult(RaceOn) in p's attempt
StartRace ==
  /\ RaceOn /= "none" /\ "race" \notin used /\ CanStart("race")
  /\ Claimed("p") /\ ~AttemptBusy("p") /\ Open(RaceOn)
  /\ used' = used \cup {"race"}
  /\ pc' = [pc EXCEPT !["race"] = "r_lock1"]
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, owner, saved, released, lateCompleted, pFail, want>>
  /\ UNCHANGED txVars

-----------------------------------------------------------------------------
(* Locking. Acquire(t, r) takes r when it is free or t's; otherwise t      *)
(* blocks on r (want), and the step is enabled again once r is free.       *)

CanAcquire(t, r) == owner[r] \in {None, t}
Block(t, r) ==
  /\ owner[r] \notin {None, t} /\ want[t] = None
  /\ want' = [want EXCEPT ![t] = r]
  /\ UNCHANGED <<rowVars, owner, saved, used, pc, txVars>>
Take(t, r) ==
  /\ owner' = [owner EXCEPT ![r] = t]
  /\ saved' = [saved EXCEPT ![r] = IF owner[r] = t THEN @ ELSE <<status[r], waitOn[r], cancelled[r]>>]
  /\ want' = [want EXCEPT ![t] = None]
\* releasing the rows in R that t holds
Release(t, R) ==
  /\ owner' = [r \in Rows |-> IF owner[r] = t /\ r \in R THEN None ELSE owner[r]]
  /\ saved' = [r \in Rows |-> IF owner[r] = t /\ r \in R THEN NoSaved ELSE saved[r]]

Commit(t) ==
  /\ pc[t] = "commit"
  /\ Release(t, Rows)
  /\ pc' = [pc EXCEPT ![t] = "idle"]
  /\ fx' = [fx EXCEPT ![t] = None]
  /\ fset' = [fset EXCEPT ![t] = {}]
  /\ outer' = [outer EXCEPT ![t] = {}]
  /\ ret' = [ret EXCEPT ![t] = "idle"]
  /\ cont' = [cont EXCEPT ![t] = "idle"]
  /\ cq' = [cq EXCEPT ![t] = {}]
  /\ snapK' = [snapK EXCEPT ![t] = {}]
  /\ rows' = [rows EXCEPT ![t] = {}]
  /\ outc' = [outc EXCEPT ![t] = [r \in Rows |-> "none"]]
  /\ todo' = [todo EXCEPT ![t] = <<>>]
  /\ pFail' = IF pFail = t THEN "committed" ELSE pFail
  /\ UNCHANGED <<status, cancelled, waitOn, waiters, released, lateCompleted, used, want>>

-----------------------------------------------------------------------------
(* cancel_execution(fx[t]): the loop that locks its graph.                 *)

\* the first iteration locks nothing (v_locked_ids is null) and reads the graph
FRead(t) ==
  /\ pc[t] = "f_read"
  /\ fset' = [fset EXCEPT ![t] = LockSet(t)]
  /\ snapK' = [snapK EXCEPT ![t] = IF fx[t] = "settle" THEN snapK[t] ELSE CascadeKids(t, fx[t])]
  /\ pc' = [pc EXCEPT ![t] = "f_lock"]
  /\ UNCHANGED <<rowVars, owner, saved, used, want, fx, outer, ret, cont, cq, rows, outc, todo>>

\* _private_lock_executions(v_locked_ids): `for update nowait` on the whole set; when a row is
\* busy it locks nothing and goes to wait for a busy row alone (f_wait).
\* HoldAndWait (mutation): lock the set one row at a time in array order, holding each.
FLock(t) ==
  /\ pc[t] = "f_lock"
  /\ IF HoldAndWait
     THEN IF \A r \in fset[t] : owner[r] = t
          THEN /\ pc' = [pc EXCEPT ![t] = "f_check"]
               /\ UNCHANGED <<owner, saved, want>>
          ELSE LET r == FirstIn({x \in fset[t] : owner[x] /= t}) IN
               \/ CanAcquire(t, r) /\ Take(t, r) /\ UNCHANGED pc
               \/ Block(t, r)
     ELSE IF \A r \in fset[t] : CanAcquire(t, r)
          THEN /\ owner' = [r \in Rows |-> IF r \in fset[t] THEN t ELSE owner[r]]
               /\ saved' = [r \in Rows |-> IF r \in fset[t] /\ owner[r] /= t
                                           THEN <<status[r], waitOn[r], cancelled[r]>> ELSE saved[r]]
               /\ pc' = [pc EXCEPT ![t] = "f_check"]
               /\ UNCHANGED want
          ELSE /\ want' = [want EXCEPT ![t] = FirstIn({r \in fset[t] : ~CanAcquire(t, r)})]
               /\ pc' = [pc EXCEPT ![t] = "f_wait"]
               /\ UNCHANGED <<owner, saved>>
  /\ UNCHANGED <<rowVars, used, txVars>>

\* waits for the busy row alone, in a subtransaction it rolls back, then tries the set again
FWait(t) ==
  /\ pc[t] = "f_wait" /\ owner[want[t]] = None
  /\ want' = [want EXCEPT ![t] = None]
  /\ pc' = [pc EXCEPT ![t] = "f_lock"]
  /\ UNCHANGED <<rowVars, owner, saved, used, txVars>>

\* the graph is read again on the locked rows; a changed graph releases the frame's locks
\* (raise PGC01 rolls the subtransaction back) and locks the new one
FrameAct(t) ==
  LET x == fx[t]
      D == Desc(t, x)
      A == Anc(t, x)
      fail == D \cup {x} \cup A
      kids == IF StaleSnapshot THEN snapK[t] ELSE CascadeKids(t, x)
  IN
  IF ~Open(x) THEN
    \* `if not found then return false`
    /\ UNCHANGED <<rowVars, cq>>
  ELSE IF Claimed(x) THEN
    \* running: only the cancelled flag; its settlement cascades
    /\ cancelled' = [cancelled EXCEPT ![x] = TRUE]
    /\ UNCHANGED <<status, waitOn, waiters, released, lateCompleted, pFail, cq>>
  ELSE
    \* running descendants are flagged; pending rows of the graph fail; then
    \* _private_cancel_linked_children for the failed rows, read with a fresh snapshot
    /\ cancelled' = [r \in Rows |-> IF r \in D /\ Claimed(r) THEN TRUE ELSE cancelled[r]]
    /\ status' = [r \in Rows |-> IF r \in fail /\ status[r] = "pending" THEN "failed" ELSE status[r]]
    /\ waitOn' = [r \in Rows |-> IF r \in fail /\ status[r] = "pending" THEN None ELSE waitOn[r]]
    /\ cq' = [cq EXCEPT ![t] = cq[t] \cup kids]
    /\ pFail' = IF "p" \in fail /\ status["p"] = "pending" THEN t ELSE pFail
    /\ UNCHANGED <<waiters, released, lateCompleted>>

\* the executions the rows a frame fails notify (_private_resolve_result_waits, then
\* _private_signal_settled): locked after the writes, already held when LockNotified
FrameNotified(t) ==
  LET x == fx[t]
      failing == IF ~Open(x) \/ Claimed(x) THEN {}
                 ELSE {r \in Desc(t, x) \cup {x} \cup Anc(t, x) : status[r] = "pending"}
      tg == {e \in Notified(t, failing) \ failing : OpenV(t, e)}
  IN SeqOf(tg)

FCheck(t) ==
  /\ pc[t] = "f_check"
  /\ LET g == LockSet(t) IN
     IF g = fset[t]
     THEN /\ UNCHANGED <<owner, saved, fset>>
          /\ IF fx[t] = "settle"
             THEN /\ pc' = [pc EXCEPT ![t] = ret[t]]
                  /\ UNCHANGED <<rowVars, cq, todo>>
             ELSE /\ FrameAct(t)
                  /\ todo' = [todo EXCEPT ![t] = FrameNotified(t)]
                  /\ pc' = [pc EXCEPT ![t] = "f_notify"]
     ELSE /\ Release(t, fset[t] \ outer[t])
          /\ fset' = [fset EXCEPT ![t] = g]
          /\ pc' = [pc EXCEPT ![t] = "f_lock"]
          /\ UNCHANGED <<rowVars, cq, todo>>
  /\ UNCHANGED <<used, want, fx, outer, ret, cont, snapK, rows, outc>>

\* cancel_execution notifying the executions waiting for the rows it failed and their onSettled
\* targets: locks them while holding the graph
FNotify(t) ==
  /\ pc[t] = "f_notify"
  /\ IF todo[t] = <<>>
     THEN /\ pc' = [pc EXCEPT ![t] = ret[t]]
          /\ UNCHANGED <<owner, saved, want, todo>>
     ELSE LET r == Head(todo[t]) IN
          \/ /\ CanAcquire(t, r) /\ Take(t, r)
             /\ todo' = [todo EXCEPT ![t] = Tail(todo[t])]
             /\ UNCHANGED pc
          \/ Block(t, r)
  /\ UNCHANGED <<rowVars, used, fx, fset, outer, ret, cont, cq, snapK, rows, outc>>

\* _private_cancel_linked_children: cancel_execution(child) for each child, in any order
Cascade(t) ==
  /\ pc[t] = "cascade"
  /\ IF cq[t] = {}
     THEN /\ pc' = [pc EXCEPT ![t] = cont[t]]
          /\ UNCHANGED <<fx, outer, ret, cq, fset>>
     ELSE \E c \in cq[t] :
            /\ cq' = [cq EXCEPT ![t] = cq[t] \ {c}]
            /\ fx' = [fx EXCEPT ![t] = c]
            /\ outer' = [outer EXCEPT ![t] = Held(t)]
            /\ ret' = [ret EXCEPT ![t] = "cascade"]
            /\ fset' = [fset EXCEPT ![t] = {}]
            /\ pc' = [pc EXCEPT ![t] = "f_read"]
  /\ UNCHANGED <<rowVars, owner, saved, used, want, cont, snapK, rows, outc, todo>>

-----------------------------------------------------------------------------
(* Settlement: buildReturnExecutions.                                      *)

\* valid_results: `for update of e` on the claimed rows, one at a time
SLock(t) ==
  /\ pc[t] = "s_lock"
  /\ IF \A r \in rows[t] : owner[r] = t
     THEN LET eff(r) == IF cancelled[r] THEN "fail" ELSE outc[t][r]
              \* _private_complete_children locks the waiting parent of a completed child;
              \* _private_fail_waiting_parents the waiting ancestors, child first
              wake == {Up(t, r) : r \in {x \in rows[t] : eff(x) = "complete"}} \ {None}
              chain(r) == IF eff(r) = "fail" THEN Chain(t, r) ELSE <<>>
              ancs == IF "p" \in rows[t] THEN chain("p") \o (IF "c1" \in rows[t] THEN chain("c1") ELSE <<>>)
                      ELSE chain(CHOOSE r \in rows[t] : TRUE)
          IN /\ outc' = [outc EXCEPT ![t] = [r \in Rows |-> IF r \in rows[t] THEN eff(r) ELSE "none"]]
             /\ todo' = [todo EXCEPT ![t] = SeqOf(wake) \o ancs]
             /\ pc' = [pc EXCEPT ![t] = "s_locks"]
             /\ UNCHANGED <<owner, saved, want>>
     ELSE LET r == FirstIn({x \in rows[t] : owner[x] /= t}) IN
          \/ CanAcquire(t, r) /\ Take(t, r) /\ UNCHANGED <<pc, outc, todo>>
          \/ Block(t, r)
  /\ UNCHANGED <<rowVars, used, fx, fset, outer, ret, cont, cq, snapK, rows>>

SLocks(t) ==
  /\ pc[t] = "s_locks"
  /\ IF todo[t] = <<>>
     THEN /\ pc' = [pc EXCEPT ![t] = "s_write"]
          /\ UNCHANGED <<owner, saved, want, todo>>
     ELSE LET r == Head(todo[t]) IN
          \/ /\ CanAcquire(t, r) /\ Take(t, r)
             /\ todo' = [todo EXCEPT ![t] = Tail(todo[t])]
             /\ UNCHANGED pc
          \/ Block(t, r)
  /\ UNCHANGED <<rowVars, used, fx, fset, outer, ret, cont, cq, snapK, rows, outc>>

\* the writes of the statement, on the locked rows
SWrite(t) ==
  /\ pc[t] = "s_write"
  /\ LET S == rows[t]
         eff(r) == outc[t][r]
         waited(r) == \E e \in Rows : VW(t, e) = r /\ OpenV(t, e)
         \* a completed child that has a parent but no waiter and no cancel_with_parent fails
         newSt(r) == IF eff(r) = "release" THEN "pending"
                     ELSE IF eff(r) = "fail" THEN "failed"
                     ELSE IF r \in {"p", "w"} /\ ~waited(r) THEN "failed"
                     ELSE "completed"
         woken == {e \in Rows : owner[e] = t /\ e \notin S /\ Open(e) /\ ~Claimed(e)
                               /\ waitOn[e] \in {r \in S : eff(r) = "complete"}}
         ancs == {a \in Rows : owner[a] = t /\ a \notin S /\ Open(a) /\ ~Claimed(a)
                               /\ \E r \in S : eff(r) = "fail" /\ a \in SetOf(Chain(t, r))}
         ns == [r \in Rows |-> IF r \in S THEN newSt(r)
                               ELSE IF r \in ancs THEN "failed" ELSE status[r]]
         \* failed rows, orphans (completed, but no parent waits) and failed ancestors cascade
         terminal == {r \in S : ns[r] = "failed"} \cup ancs
         kids == IF StaleSnapshot /\ "p" \in terminal THEN snapK[t]
                 ELSE {c \in LinkedKids : LinkParentOf(c) \in terminal
                         /\ (IF c \in S \cup ancs THEN ns[c] ELSE VS(t, c)) \in {"pending", "running"}}
         \* the executions the ended rows notify: _private_resolve_result_waits (in writes) and
         \* _private_signal_settled (after writes), for completed, failed and failed ancestor rows
         ended == {r \in S : ns[r] \in {"completed", "failed"}} \cup ancs
         notify == {e \in Notified(t, ended) \ ended : OpenV(t, e)}
     IN /\ status' = ns
        /\ todo' = [todo EXCEPT ![t] = SeqOf(notify)]
        /\ waitOn' = [r \in Rows |-> IF r \in woken \/ r \in ancs \/ (r \in S /\ eff(r) = "fail")
                                     THEN None ELSE waitOn[r]]
        /\ released' = [r \in Rows |-> IF r \in S /\ eff(r) = "release" THEN TRUE ELSE released[r]]
        /\ lateCompleted' = (lateCompleted \/
              \E c \in S \cap Children : ns[c] = "completed" /\ pFail = "committed")
        /\ pFail' = IF status["p"] /= "failed" /\ ns["p"] = "failed" THEN t ELSE pFail
        /\ cq' = [cq EXCEPT ![t] = kids]
        /\ pc' = [pc EXCEPT ![t] = IF \E r \in S : eff(r) = "release" THEN "commit" ELSE "s_notify"]
  /\ UNCHANGED <<cancelled, waiters, owner, saved, used, want, fx, fset, outer, ret, cont, snapK, rows, outc>>

\* locks the executions the ended rows notify, one at a time
SNotify(t) ==
  /\ pc[t] = "s_notify"
  /\ IF todo[t] /= <<>>
     THEN LET r == Head(todo[t]) IN
          \/ /\ CanAcquire(t, r) /\ Take(t, r)
             /\ todo' = [todo EXCEPT ![t] = Tail(todo[t])]
             /\ UNCHANGED <<pc, cont>>
          \/ Block(t, r)
     ELSE /\ pc' = [pc EXCEPT ![t] = "cascade"]
          /\ cont' = [cont EXCEPT ![t] = "commit"]
          /\ UNCHANGED <<owner, saved, want, todo>>
  /\ UNCHANGED <<rowVars, used, fx, fset, outer, ret, cq, snapK, rows, outc>>

-----------------------------------------------------------------------------
(* clearWaitingState after cancel_execution(w); register_event_race.       *)

ClLockP(t) ==
  /\ pc[t] = "cl_lockp"
  /\ \/ /\ CanAcquire(t, "p") /\ Take(t, "p")
        /\ waitOn' = [waitOn EXCEPT !["p"] = IF Claimed("p") THEN None ELSE waitOn["p"]]
        /\ pc' = [pc EXCEPT ![t] = "commit"]
        /\ UNCHANGED <<status, cancelled, waiters, released, lateCompleted, pFail>>
     \/ Block(t, "p")
  /\ UNCHANGED <<used, txVars>>

\* locks the awaited execution (_private_lock_executions), then the waiter p
RLock1(t) ==
  /\ pc[t] = "r_lock1"
  /\ \/ CanAcquire(t, RaceOn) /\ Take(t, RaceOn) /\ pc' = [pc EXCEPT ![t] = "r_lock2"]
     \/ Block(t, RaceOn)
  /\ UNCHANGED <<rowVars, used, txVars>>

RLock2(t) ==
  /\ pc[t] = "r_lock2"
  /\ \/ /\ CanAcquire(t, "p") /\ Take(t, "p")
        /\ waiters' = [waiters EXCEPT ![RaceOn] =
                         IF Open(RaceOn) /\ Claimed("p") THEN @ \cup {"p"} ELSE @]
        /\ pc' = [pc EXCEPT ![t] = "commit"]
        /\ UNCHANGED <<status, cancelled, waitOn, released, lateCompleted, pFail>>
     \/ Block(t, "p")
  /\ UNCHANGED <<used, txVars>>

-----------------------------------------------------------------------------
TxStep(t) ==
  \/ FRead(t) \/ FLock(t) \/ FWait(t) \/ FCheck(t) \/ FNotify(t) \/ Cascade(t) \/ Commit(t)
  \/ SLock(t) \/ SLocks(t) \/ SWrite(t) \/ SNotify(t)
  \/ ClLockP(t) \/ RLock1(t) \/ RLock2(t)

Start ==
  \/ \E r \in Rows : StartSettle(r)
  \/ StartBatch \/ StartClear \/ StartRace
  \/ \E x \in CancelTargets : StartCancel(x)

\* everything ended: nothing left to do
Terminated ==
  /\ \A t \in Txs : pc[t] = "idle"
  /\ \A r \in Rows : ~Open(r)
  /\ UNCHANGED vars

Next ==
  \/ \E t \in Txs : TxStep(t)
  \/ \E r \in Rows : Claim(r)
  \/ \E c \in Children : Invoke(c)
  \/ Start
  \/ Terminated

Fairness ==
  /\ \A t \in Txs : WF_vars(TxStep(t))
  /\ \A r \in Rows : SF_vars(Claim(r)) /\ SF_vars(StartSettle(r))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Properties                                                              *)

WaitsFor(t1, t2) == want[t1] /= None /\ owner[want[t1]] = t2
\* (1) no two transactions wait for each other (MaxTx = 2 bounds cycles to length 2)
NoWaitCycle == \A t1, t2 \in Txs : ~(t1 /= t2 /\ WaitsFor(t1, t2) /\ WaitsFor(t2, t1))

\* (2) a linked child never completes after p failed; (3) a flagged execution never completes
NoLateCompletion == ~lateCompleted
FlaggedNeverCompletes == \A r \in Rows : cancelled[r] => status[r] /= "completed"

\* (2) a completed execution stays completed (also one completed in the batch that fails p)
CompletedStays == [][\A r \in Rows : status[r] = "completed" => status'[r] = "completed"]_vars

\* (2) the cascade ends every linked child and the waiting ancestor
CascadeComplete == \A c \in Children :
  (status["p"] = "failed") ~> (status[c] \in {"absent", "completed", "failed"})
AncestorFails == (status["p"] = "failed") ~> (status["g"] = "failed")
\* (3) a flagged running execution is failed by its settlement
FlaggedSettles == \A r \in Rows : (cancelled[r] /\ Claimed(r)) ~> (status[r] = "failed")
=============================================================================
