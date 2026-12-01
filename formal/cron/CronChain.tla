------------------------------ MODULE CronChain ------------------------------
(***************************************************************************)
(* The promises (AGENTS.md, Cron Schedules):                               *)
(*  1. A schedule that is not removed always has a live occurrence, and    *)
(*     at most one occurrence that has not run yet: a claimed occurrence   *)
(*     inserts its successor before the handler runs, memoized under the   *)
(*     pgconductor.next-occurrence step, so retries, lost responses and    *)
(*     crashes neither break nor fork the chain.                           *)
(*  2. After a schedule is removed (registration dropping a static cron,   *)
(*     _private_unschedule()) or replaced (_private_schedule(), i.e.       *)
(*     ctx.schedule()), no occurrence of the old definition starts a       *)
(*     successor, no occurrence that ran is deleted, and on removal every  *)
(*     occurrence that ran is cancelled (suspended) or flagged (running).  *)
(*                                                                         *)
(* One schedule. Its occurrences are keyed by their time slot, like the    *)
(* dedupe key {scheduled|dynamic}::<name>::<timestamp>, which the unique   *)
(* index makes one row per slot. Slots 1..MaxSlot are reached by the       *)
(* clock; MaxSlot + 1 (the horizon) is inserted but never due. A          *)
(* successor goes to slot now + 1 (nextCronOccurrence of the clock). The   *)
(* new definition starts at the slot the caller computed before its        *)
(* statement ran (nslot).                                                  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Workers,         \* e.g. {w1, w2}, each running one attempt at a time
  MaxSlot,         \* last slot the clock reaches
  Kinds,           \* removals explored, a subset of {"unschedule", "register", "replace"}
  UseQueueLock,    \* TRUE: _private_schedule_next_occurrence takes the queue row for share (the code)
  UseLaterGuard,   \* TRUE: it inserts nothing when a later occurrence is live (the code)
  SuccessorFirst,  \* TRUE: the worker inserts the successor before the handler runs (the code)
  ClockRace,       \* TRUE: the clock may pass nslot before the remover's insert runs
  CancelInOne,     \* TRUE: one cancel_execution() statement for every live old occurrence (the code)
  RetryTakenSlot   \* TRUE: a claimed or ended occurrence at nslot changes nothing and the caller
                   \*   retries with the next slot (the code)

None == "none"
Slots == 1..(MaxSlot + 1)
Horizon == MaxSlot + 1
States == {"none", "pending", "running", "done", "failed"}

VARIABLES
  now,          \* the database clock, a slot
  st,           \* per slot: "none" (no row) | "pending" (is_available) | "running" (locked) | "done" | "failed"
  def,          \* per slot: "old" | "new", the definition (cron, payload) the row carries
  step,         \* per slot: the pgconductor.next-occurrence step is stored
  ran,          \* per slot (history): a handler of the occurrence started
  cancelled,    \* per slot: _private_executions.cancelled
  owner,        \* per slot: locked_by
  att,          \* per slot: attempts (claims)
  wph,          \* per worker: "idle" | "claimed" | "handling" | "finishing"
  wslot,        \* per worker: the slot of the occurrence it holds
  crashed,      \* workers that crashed (at most one)
  rem,          \* the remover: "none" | "computed" | "locked" | "deleting" | "deleted"
                \*   | "cancelling" | "cancelled" | "flagging" | "committed"
  rkind,        \* "none" | "unschedule" | "register" | "replace"
  nslot,        \* the slot of the new definition's first occurrence (0 for unschedule)
  snap,         \* the snapshot of the remover's current statement
  rins,         \* rows the remover inserted, invisible until it commits
  rlocked,      \* rows the remover inserted or updated, which claims skip until it commits
  ranDeleted    \* history: a delete removed an occurrence that ran

vars == <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed,
          rem, rkind, nslot, snap, rins, rlocked, ranDeleted>>

TypeOK ==
  /\ now \in 0..MaxSlot
  /\ st \in [Slots -> States]
  /\ def \in [Slots -> {"old", "new"}]
  /\ step \in [Slots -> BOOLEAN] /\ ran \in [Slots -> BOOLEAN]
  /\ cancelled \in [Slots -> BOOLEAN]
  /\ owner \in [Slots -> Workers \cup {None}]
  /\ att \in [Slots -> 0..3]
  /\ wph \in [Workers -> {"idle", "claimed", "handling", "finishing"}]
  /\ wslot \in [Workers -> 0..Horizon]
  /\ crashed \subseteq Workers /\ Cardinality(crashed) <= 1
  /\ rem \in {"none", "computed", "locked", "deleting", "deleted", "cancelling", "cancelled",
              "flagging", "committed"}
  /\ rkind \in {"none", "unschedule", "register", "replace"}
  /\ nslot \in 0..Horizon
  /\ snap \subseteq Slots /\ rins \subseteq Slots /\ rlocked \subseteq Slots
  /\ ranDeleted \in BOOLEAN

Init ==
  /\ now = 0
  \* registration inserted the first occurrence
  /\ st = [s \in Slots |-> IF s = 1 THEN "pending" ELSE "none"]
  /\ def = [s \in Slots |-> "old"]
  /\ step = [s \in Slots |-> FALSE] /\ ran = [s \in Slots |-> FALSE]
  /\ cancelled = [s \in Slots |-> FALSE]
  /\ owner = [s \in Slots |-> None] /\ att = [s \in Slots |-> 0]
  /\ wph = [w \in Workers |-> "idle"] /\ wslot = [w \in Workers |-> 0]
  /\ crashed = {}
  /\ rem = "none" /\ rkind = "none" /\ nslot = 0
  /\ snap = {} /\ rins = {} /\ rlocked = {}
  /\ ranDeleted = FALSE

Live(s) == st[s] \in {"pending", "running"}

\* The remover holds the queue row (for update) from its first statement to its commit.
QueueLocked == rem \in {"locked", "deleting", "deleted", "cancelling", "cancelled", "flagging"}

\* The remover's insert of the new definition has not run yet.
BeforeUpsert ==
  \/ rkind = "register" /\ rem = "computed"
  \/ rkind = "replace" /\ rem \in {"computed", "locked", "deleting", "deleted"}

\* The clock. Without ClockRace the remover's statement runs before the slot it computed.
Tick ==
  /\ now < MaxSlot
  /\ ClockRace \/ ~(BeforeUpsert /\ nslot <= now + 1)
  /\ now' = now + 1
  /\ UNCHANGED <<st, def, step, ran, cancelled, owner, att, wph, wslot, crashed,
                 rem, rkind, nslot, snap, rins, rlocked, ranDeleted>>

-----------------------------------------------------------------------------
(* Workers *)

\* buildGetExecutions: claim a due, available occurrence (for update skip locked).
Claim(w, s) ==
  /\ w \notin crashed /\ wph[w] = "idle"
  /\ st[s] = "pending" /\ s <= now /\ s \notin rlocked
  /\ st' = [st EXCEPT ![s] = "running"]
  /\ owner' = [owner EXCEPT ![s] = w]
  /\ att' = [att EXCEPT ![s] = @ + 1]
  /\ wph' = [wph EXCEPT ![w] = "claimed"] /\ wslot' = [wslot EXCEPT ![w] = s]
  /\ UNCHANGED <<now, def, step, ran, cancelled, crashed, rem, rkind, nslot, snap, rins,
                 rlocked, ranDeleted>>

\* _private_schedule_next_occurrence(), one transaction: the queue row for share, the claimed
\* row for update if still claimed, not cancelled and without the step; then the "later live
\* occurrence" check, the insert (on conflict: the existing row) and the step.
ScheduleNextTx(w) ==
  LET s == wslot[w]
      n == now + 1
      found == owner[s] = w /\ st[s] = "running" /\ ~cancelled[s] /\ ~step[s]
      later == \E l \in Slots : l > s /\ Live(l) /\ ~cancelled[l] /\ l \notin rins
      inserts == found /\ ~(UseLaterGuard /\ later)
  IN
  /\ UseQueueLock => ~QueueLocked
  \* an insert into a slot the remover inserted waits for its commit (only without the lock)
  /\ inserts => n \notin rins
  /\ IF inserts /\ st[n] = "none"
       THEN /\ st' = [st EXCEPT ![n] = "pending"]
            /\ def' = [def EXCEPT ![n] = def[s]]
       ELSE UNCHANGED <<st, def>>
  /\ step' = IF found THEN [step EXCEPT ![s] = TRUE] ELSE step

\* The worker inserts the successor, then runs the handler (worker.ts scheduleNextExecution).
\* The handler runs whether or not the function found the claim.
ScheduleNext(w) ==
  /\ w \notin crashed /\ wph[w] = "claimed" /\ SuccessorFirst
  /\ ScheduleNextTx(w)
  /\ wph' = [wph EXCEPT ![w] = "handling"]
  /\ ran' = [ran EXCEPT ![wslot[w]] = TRUE]
  /\ UNCHANGED <<now, cancelled, owner, att, wslot, crashed, rem, rkind, nslot, snap, rins,
                 rlocked, ranDeleted>>

\* The function committed but its response was lost: the worker retries the same call.
ScheduleNextLost(w) ==
  /\ w \notin crashed /\ wph[w] = "claimed" /\ SuccessorFirst
  /\ ScheduleNextTx(w)
  /\ UNCHANGED <<now, ran, cancelled, owner, att, wph, wslot, crashed, rem, rkind, nslot, snap,
                 rins, rlocked, ranDeleted>>

\* Mutation: the handler runs first.
StartHandler(w) ==
  /\ w \notin crashed /\ wph[w] = "claimed" /\ ~SuccessorFirst
  /\ wph' = [wph EXCEPT ![w] = "handling"]
  /\ ran' = [ran EXCEPT ![wslot[w]] = TRUE]
  /\ UNCHANGED <<now, st, def, step, cancelled, owner, att, wslot, crashed, rem, rkind, nslot,
                 snap, rins, rlocked, ranDeleted>>

\* Mutation: the handler returned; the successor is inserted before settling the completion.
ScheduleNextAfter(w) ==
  /\ w \notin crashed /\ wph[w] = "handling" /\ ~SuccessorFirst
  /\ ScheduleNextTx(w)
  /\ wph' = [wph EXCEPT ![w] = "finishing"]
  /\ UNCHANGED <<now, ran, cancelled, owner, att, wslot, crashed, rem, rkind, nslot, snap, rins,
                 rlocked, ranDeleted>>

\* buildReturnExecutions: the claimed row for update; a cancelled one fails whatever the result.
\* "suspended" stands for a sleep, a wait or a retryable failure: available again, with its steps.
SettleTx(w, outcome) ==
  LET s == wslot[w] IN
  /\ IF owner[s] = w /\ st[s] = "running"
       THEN /\ st' = [st EXCEPT ![s] =
                 IF cancelled[s] \/ outcome = "failed" THEN "failed"
                 ELSE IF outcome = "completed" THEN "done" ELSE "pending"]
            /\ owner' = [owner EXCEPT ![s] = None]
       ELSE UNCHANGED <<st, owner>>
  /\ wph' = [wph EXCEPT ![w] = "idle"]

Settle(w, outcome) ==
  /\ w \notin crashed /\ wph[w] = "handling"
  /\ outcome = "completed" => SuccessorFirst
  \* each occurrence suspends at most once (keeps the model finite)
  /\ outcome = "suspended" => att[wslot[w]] = 1
  /\ SettleTx(w, outcome)
  /\ UNCHANGED <<now, def, step, ran, cancelled, att, wslot, crashed, rem, rkind, nslot, snap,
                 rins, rlocked, ranDeleted>>

SettleFinished(w) ==
  /\ w \notin crashed /\ wph[w] = "finishing"
  /\ SettleTx(w, "completed")
  /\ UNCHANGED <<now, def, step, ran, cancelled, att, wslot, crashed, rem, rkind, nslot, snap,
                 rins, rlocked, ranDeleted>>

\* A worker crashes (at any point of its attempt) and never runs again.
Crash(w) ==
  /\ crashed = {}
  /\ crashed' = {w}
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, rem, rkind, nslot,
                 snap, rins, rlocked, ranDeleted>>

\* _private_remove_orchestrators(): releases the executions of a stale orchestrator.
Recover ==
  /\ \E s \in Slots : owner[s] \in crashed /\ st[s] = "running"
  /\ st' = [s \in Slots |-> IF owner[s] \in crashed /\ st[s] = "running" THEN "pending" ELSE st[s]]
  /\ owner' = [s \in Slots |-> IF owner[s] \in crashed THEN None ELSE owner[s]]
  /\ UNCHANGED <<now, def, step, ran, cancelled, att, wph, wslot, crashed, rem, rkind, nslot,
                 snap, rins, rlocked, ranDeleted>>

-----------------------------------------------------------------------------
(* The remover: one removal or replacement *)

\* The caller computes the new run_at with nextCronOccurrence() before the statement runs:
\* registerWorker (static crons), ctx.schedule(), or nothing for ctx.unschedule().
Start(k) ==
  /\ rem = "none" /\ k \in Kinds
  /\ rkind' = k /\ rem' = "computed"
  /\ \E n \in (now + 1)..Horizon : nslot' = IF k = "unschedule" THEN 0 ELSE n
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed, snap,
                 rins, rlocked, ranDeleted>>

\* An occurrence that was claimed, ended, or ran (it stored its successor) and is suspended.
Used(s) == st[s] /= "none" /\ ~(st[s] = "pending" /\ ~step[s])

\* Registration: the occurrence of nslot was used. A replacement: an occurrence at nslot or later
\* was used, so the slot is not later than every occurrence of the old chain that may still insert
\* a successor.
Taken ==
  IF rkind = "replace" THEN \E l \in Slots : l >= nslot /\ Used(l) ELSE Used(nslot)

\* The queue row for update. Registration then upserts the new definition's occurrence:
\* on conflict it updates the existing row whatever its state.
Lock ==
  /\ rem = "computed"
  /\ ~(RetryTakenSlot /\ rkind \in {"register", "replace"} /\ Taken)
  /\ rem' = "locked"
  /\ CASE rkind = "register" ->
            /\ def' = [def EXCEPT ![nslot] = "new"]
            /\ rlocked' = {nslot}
            /\ IF st[nslot] = "none"
                 THEN /\ st' = [st EXCEPT ![nslot] = "pending"]
                      /\ rins' = {nslot}
                 ELSE UNCHANGED <<st, rins>>
       [] rkind = "replace" /\ RetryTakenSlot ->
            \* every occurrence of the schedule is locked; claims skip the available ones
            /\ rlocked' = {s \in Slots : st[s] = "pending"}
            /\ UNCHANGED <<st, def, rins>>
       [] OTHER -> UNCHANGED <<st, def, rins, rlocked>>
  /\ UNCHANGED <<now, step, ran, cancelled, owner, att, wph, wslot, crashed, rkind, nslot, snap,
                 ranDeleted>>

\* With RetryTakenSlot, registration and _private_schedule() lock the row of nslot (for update)
\* after the queue row, and a claimed or ended one changes nothing: the function returns the taken
\* slot (registerWorker's text[], _private_schedule()'s false) and the caller (worker.ts register,
\* ctx.schedule()) computes the next slot and calls again.
RetrySlot ==
  /\ rem = "computed" /\ rkind \in {"register", "replace"}
  /\ RetryTakenSlot /\ Taken
  /\ nslot' = nslot + 1
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed, rem, rkind,
                 snap, rins, rlocked, ranDeleted>>

\* The old definition's rows, as the remover's statements select them.
Old(s) == IF rkind = "replace" THEN s /= nslot ELSE def[s] = "old"

\* The delete of pending occurrences that never ran: its snapshot ...
DeleteSnap ==
  /\ rem = "locked"
  /\ rem' = "deleting"
  /\ snap' = {s \in Slots : st[s] = "pending" /\ Old(s) /\ ~step[s] /\ s \notin rins}
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed, rkind,
                 nslot, rins, rlocked, ranDeleted>>

\* ... and the rows it deletes: a row claimed meanwhile fails the is_available recheck.
DeleteApply ==
  /\ rem = "deleting"
  /\ rem' = "deleted"
  /\ LET gone == {s \in snap : st[s] = "pending"} IN
     /\ st' = [s \in Slots |-> IF s \in gone THEN "none" ELSE st[s]]
     /\ def' = [s \in Slots |-> IF s \in gone THEN "old" ELSE def[s]]
     /\ ran' = [s \in Slots |-> IF s \in gone THEN FALSE ELSE ran[s]]
     /\ cancelled' = [s \in Slots |-> IF s \in gone THEN FALSE ELSE cancelled[s]]
     /\ att' = [s \in Slots |-> IF s \in gone THEN 0 ELSE att[s]]
     /\ ranDeleted' = (ranDeleted \/ \E s \in gone : ran[s])
  /\ snap' = {}
  /\ UNCHANGED <<now, step, owner, wph, wslot, crashed, rkind, nslot, rins, rlocked>>

\* _private_schedule() ends here: the upsert of the new occurrence (do update ... where
\* e.is_available), then the commit.
ReplaceInsert ==
  /\ rem = "deleted" /\ rkind = "replace"
  /\ rem' = "committed"
  /\ CASE st[nslot] = "none" ->
            /\ st' = [st EXCEPT ![nslot] = "pending"]
            /\ def' = [def EXCEPT ![nslot] = "new"]
       [] st[nslot] = "pending" ->
            /\ def' = [def EXCEPT ![nslot] = "new"] /\ st' = st
       [] OTHER -> UNCHANGED <<st, def>>
  /\ rins' = {} /\ rlocked' = {}
  /\ UNCHANGED <<now, step, ran, cancelled, owner, att, wph, wslot, crashed, rkind, nslot, snap,
                 ranDeleted>>

\* Removal: perform cancel_execution(e.id) for the old rows that are available in its
\* snapshot (with CancelInOne: every live old row) ...
CancelSnap ==
  /\ rem = "deleted" /\ rkind /= "replace"
  /\ rem' = "cancelling"
  /\ snap' = {s \in Slots : Old(s) /\ IF CancelInOne THEN Live(s) ELSE st[s] = "pending"}
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed, rkind,
                 nslot, rins, rlocked, ranDeleted>>

\* ... and cancel_execution() locks each row and reads it again: a pending one fails, a
\* running one is flagged, an ended one is left alone.
CancelApply ==
  /\ rem = "cancelling"
  /\ rem' = IF CancelInOne THEN "committed" ELSE "cancelled"
  /\ st' = [s \in Slots |-> IF s \in snap /\ st[s] = "pending" THEN "failed" ELSE st[s]]
  /\ cancelled' = [s \in Slots |-> IF s \in snap /\ Live(s) THEN TRUE ELSE cancelled[s]]
  /\ snap' = {}
  /\ rins' = IF CancelInOne THEN {} ELSE rins
  /\ rlocked' = IF CancelInOne THEN {} ELSE rlocked
  /\ UNCHANGED <<now, def, step, ran, owner, att, wph, wslot, crashed, rkind, nslot, ranDeleted>>

\* Removal: update ... set cancelled = true where locked_by is not null: its snapshot ...
FlagSnap ==
  /\ rem = "cancelled"
  /\ rem' = "flagging"
  /\ snap' = {s \in Slots : Old(s) /\ st[s] = "running" /\ ~cancelled[s]}
  /\ UNCHANGED <<now, st, def, step, ran, cancelled, owner, att, wph, wslot, crashed, rkind,
                 nslot, rins, rlocked, ranDeleted>>

\* ... the rows still locked when it updates them, then the commit.
FlagApply ==
  /\ rem = "flagging"
  /\ rem' = "committed"
  /\ cancelled' = [s \in Slots |-> IF s \in snap /\ st[s] = "running" THEN TRUE ELSE cancelled[s]]
  /\ snap' = {} /\ rins' = {} /\ rlocked' = {}
  /\ UNCHANGED <<now, st, def, step, ran, owner, att, wph, wslot, crashed, rkind, nslot,
                 ranDeleted>>

RemoverStep ==
  RetrySlot \/ Lock \/ DeleteSnap \/ DeleteApply \/ ReplaceInsert \/ CancelSnap \/ CancelApply
  \/ FlagSnap \/ FlagApply

-----------------------------------------------------------------------------

Progress(w) ==
  \/ \E s \in Slots : Claim(w, s)
  \/ ScheduleNext(w) \/ StartHandler(w) \/ ScheduleNextAfter(w)
  \/ \E o \in {"completed", "suspended", "failed"} : Settle(w, o)
  \/ SettleFinished(w)

Next ==
  \/ Tick \/ Recover \/ RemoverStep
  \/ \E k \in Kinds : Start(k)
  \/ \E w \in Workers : Progress(w) \/ ScheduleNextLost(w) \/ Crash(w)

Spec ==
  /\ Init /\ [][Next]_vars
  /\ WF_vars(Tick) /\ WF_vars(Recover) /\ WF_vars(RemoverStep)
  /\ \A w \in Workers : WF_vars(Progress(w))

-----------------------------------------------------------------------------
(* Properties *)

\* The definition the schedule runs: the new one once a replacement committed.
CurDef == IF rem = "committed" /\ rkind \in {"register", "replace"} THEN "new" ELSE "old"
Unscheduled == rem = "committed" /\ rkind = "unschedule"
Idle == rem \in {"none", "computed", "committed"}

\* 1. A schedule that is not removed has a live occurrence of its definition.
ChainIntact ==
  (Idle /\ ~Unscheduled) =>
    \E s \in Slots : Live(s) /\ ~cancelled[s] /\ def[s] = CurDef /\ s \notin rins

\* 1. At most one occurrence that was never claimed (the chain never forks).
AtMostOnePending ==
  Cardinality({s \in Slots : st[s] = "pending" /\ att[s] = 0 /\ ~cancelled[s] /\ s \notin rins}) <= 1

\* 2. No occurrence that ran is deleted.
NoRanDeleted == ~ranDeleted

\* 2. No successor of the old definition outlives the removal or replacement: every old
\* occurrence that was never claimed is gone.
NoOldSuccessor ==
  rem = "committed" =>
    ~\E s \in Slots : st[s] = "pending" /\ def[s] = "old" /\ att[s] = 0 /\ ~cancelled[s]

\* 2. On removal every old occurrence that is still live is cancelled or flagged.
OldCancelled ==
  (rem = "committed" /\ rkind \in {"unschedule", "register"}) =>
    \A s \in Slots : (Live(s) /\ def[s] = "old") => cancelled[s]

\* Liveness: the chain of the schedule's definition reaches the horizon, unless it was removed.
ReachesHorizon ==
  <>[](Unscheduled \/ (Idle /\ st[Horizon] = "pending" /\ def[Horizon] = CurDef))
=============================================================================
