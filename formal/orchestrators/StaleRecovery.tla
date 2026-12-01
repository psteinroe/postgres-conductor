---------------------------- MODULE StaleRecovery ----------------------------
(***************************************************************************)
(* The promises (AGENTS.md, Orchestrator):                                 *)
(*  1. A live orchestrator whose heartbeat cycles (from sending a          *)
(*     heartbeat to the reply of the next one) take at most MaxCycle is    *)
(*     never recovered as stale, also through database outages and right   *)
(*     after it or another orchestrator started.                           *)
(*  2. A crashed orchestrator's row is eventually deleted, which releases  *)
(*     its executions (_private_remove_orchestrators).                     *)
(*                                                                         *)
(* Time is discrete: Tick moves real time (clock_timestamp() and Date.now()*)
(* alike) by one unit. Every other step takes no time; a step that may     *)
(* happen "later" happens after some Ticks. Intervals are in ticks:        *)
(* heartbeatIntervalMs = Interval, staleAfterMs = StaleAfter. Every        *)
(* statement answers within MaxLatency ticks; MaxLatency = StaleAfter      *)
(* covers round trips up to the heartbeat's deadline. Ages and timers are  *)
(* capped where larger values compare the same, so time is unbounded and   *)
(* the state space finite.                                                 *)
(*                                                                         *)
(* Rule = "cycle" is the code: a cycle longer than StaleAfter / 3 starts   *)
(* the stale age anew, and the recovery after a heartbeat is cancelled a   *)
(* third of the stale age after that heartbeat was sent. Rule = "trip" is  *)
(* the earlier code: only a heartbeat round trip longer than Interval      *)
(* starts it anew, and the recovery has no deadline. Rule = "nodeadline"   *)
(* is the cycle rule with a recovery without deadline (a mutation).        *)
(***************************************************************************)
EXTENDS Integers, FiniteSets

CONSTANTS
  Orchs,          \* orchestrators, e.g. {a, b, c}
  Running,        \* registered at the start; the others start later
  Crashers,       \* those that may crash
  Interval,       \* heartbeatIntervalMs, in ticks
  StaleAfter,     \* staleAfterMs, in ticks
  MaxLatency,     \* the longest round trip of a statement, in ticks
  MaxOutages,     \* database outages
  MaxCycle,       \* promise 1 protects orchestrators whose cycles take at most this
  Rule,           \* "cycle" (the code), "nodeadline" or "trip" (the earlier code)
  RecoverAtStart  \* TRUE: liveSince counts as the stale age old at registration (mutation)

ASSUME Running \subseteq Orchs /\ Crashers \subseteq Orchs
ASSUME Interval > 0 /\ StaleAfter > 0 /\ MaxLatency \in 0..StaleAfter
ASSUME Rule \in {"cycle", "nodeadline", "trip"}

\* The longest cycle that keeps the stale age running, in whole ticks: a cycle
\* of c ticks is longer than StaleAfter / 3 exactly when c > StaleAfter \div 3.
CycleLimit == StaleAfter \div 3

VARIABLES
  st,        \* per orchestrator: "idle" (not started), "wait" (waitFor interval),
             \* "hb" (heartbeat in flight), "rec" (recovery in flight),
             \* "stopped" (found its row gone), "crashed"
  t,         \* ticks spent in the current wait or statement
  cur,       \* ticks since the last heartbeat (or registration) was sent
  prev,      \* "hb": ticks since the heartbeat before it was sent (the cycle so far)
  done,      \* "hb": "no" | "row" | "norow" (committed, and what it returned) | "err"
  live,      \* now - liveSince in ticks, capped at StaleAfter; -1 is null
  healthy,   \* every cycle the orchestrator completed took at most MaxCycle
  row,       \* the _private_orchestrators row exists
  age,       \* clock_timestamp() - last_heartbeat_at in ticks, capped at StaleAfter + 1
  dbUp, outages

vars == <<st, t, cur, prev, done, live, healthy, row, age, dbUp, outages>>

Cap == StaleAfter + 1
Alive(o) == st[o] \in {"wait", "hb", "rec"}

TypeOK ==
  /\ st \in [Orchs -> {"idle", "wait", "hb", "rec", "stopped", "crashed"}]
  /\ t \in [Orchs -> 0..Cap] /\ cur \in [Orchs -> 0..Cap] /\ prev \in [Orchs -> 0..Cap]
  /\ done \in [Orchs -> {"no", "row", "norow", "err"}]
  /\ live \in [Orchs -> -1..StaleAfter]
  /\ healthy \in [Orchs -> BOOLEAN]
  /\ row \in [Orchs -> BOOLEAN] /\ age \in [Orchs -> 0..Cap]
  /\ dbUp \in BOOLEAN /\ outages \in 0..MaxOutages

Init ==
  /\ st = [o \in Orchs |-> IF o \in Running THEN "wait" ELSE "idle"]
  /\ t = [o \in Orchs |-> 0] /\ cur = [o \in Orchs |-> 0] /\ prev = [o \in Orchs |-> 0]
  /\ done = [o \in Orchs |-> "no"]
  /\ live = [o \in Orchs |-> IF o \in Running THEN 0 ELSE -1]
  /\ healthy = [o \in Orchs |-> TRUE]
  /\ row = [o \in Orchs |-> o \in Running]
  /\ age = [o \in Orchs |-> 0]
  /\ dbUp = TRUE /\ outages = 0

Min(x, y) == IF x < y THEN x ELSE y

\* Time passes. A timer that is due blocks it until its step ran: the wait
\* ends after Interval, a statement answers within MaxLatency, and with the
\* cycle rule the recovery is cancelled CycleLimit after its heartbeat was sent.
CanTick(o) ==
  CASE st[o] = "wait" -> t[o] < Interval
    [] st[o] = "hb" -> t[o] < MaxLatency
    [] st[o] = "rec" -> t[o] < MaxLatency /\ (Rule = "cycle" => cur[o] < CycleLimit)
    [] OTHER -> TRUE

Tick ==
  /\ \A o \in Orchs : CanTick(o)
  /\ t' = [o \in Orchs |-> IF Alive(o) THEN Min(t[o] + 1, Cap) ELSE t[o]]
  /\ cur' = [o \in Orchs |-> IF Alive(o) THEN Min(cur[o] + 1, Cap) ELSE cur[o]]
  /\ prev' = [o \in Orchs |-> IF Alive(o) THEN Min(prev[o] + 1, Cap) ELSE prev[o]]
  /\ live' = [o \in Orchs |-> IF Alive(o) /\ live[o] >= 0
                              THEN Min(live[o] + 1, StaleAfter) ELSE live[o]]
  /\ age' = [o \in Orchs |-> IF row[o] THEN Min(age[o] + 1, Cap) ELSE age[o]]
  /\ UNCHANGED <<st, done, healthy, row, dbUp, outages>>

\* registerOrchestrator at startup (after ensureLatest), retried until the
\* database answers: inserts the row with clock_timestamp(). The first cycle
\* starts when registration is sent (registrationSentAt), and runHeartbeats
\* starts with liveSince = Date.now(); the mutation starts it StaleAfter ago.
Register(o) ==
  /\ st[o] = "idle" /\ dbUp
  /\ row' = [row EXCEPT ![o] = TRUE] /\ age' = [age EXCEPT ![o] = 0]
  /\ live' = [live EXCEPT ![o] = IF RecoverAtStart THEN StaleAfter ELSE 0]
  /\ st' = [st EXCEPT ![o] = "wait"] /\ t' = [t EXCEPT ![o] = 0]
  /\ cur' = [cur EXCEPT ![o] = 0]
  /\ UNCHANGED <<prev, done, healthy, dbUp, outages>>

\* waitFor(heartbeatIntervalMs) ended: orchestratorHeartbeat is sent (sentAt);
\* the cycle it ends started when the one before it was sent (cycleStartedAt).
SendHeartbeat(o) ==
  /\ st[o] = "wait" /\ t[o] = Interval
  /\ st' = [st EXCEPT ![o] = "hb"] /\ t' = [t EXCEPT ![o] = 0]
  /\ prev' = [prev EXCEPT ![o] = cur[o]] /\ cur' = [cur EXCEPT ![o] = 0]
  /\ done' = [done EXCEPT ![o] = "no"]
  /\ UNCHANGED <<live, healthy, row, age, dbUp, outages>>

\* The update commits: last_heartbeat_at = clock_timestamp(), returning a row
\* only if the row still exists.
CommitHeartbeat(o) ==
  /\ st[o] = "hb" /\ done[o] = "no" /\ dbUp
  /\ done' = [done EXCEPT ![o] = IF row[o] THEN "row" ELSE "norow"]
  /\ age' = [age EXCEPT ![o] = IF row[o] THEN 0 ELSE age[o]]
  /\ UNCHANGED <<st, t, cur, prev, live, healthy, row, dbUp, outages>>

\* The heartbeat fails while the database is down; nothing was written.
FailHeartbeat(o) ==
  /\ st[o] = "hb" /\ done[o] = "no" /\ ~dbUp
  /\ done' = [done EXCEPT ![o] = "err"]
  /\ UNCHANGED <<st, t, cur, prev, live, healthy, row, age, dbUp, outages>>

\* The heartbeat's deadline (AbortSignal.timeout(staleAfterMs)) cancels it.
CancelHeartbeat(o) ==
  /\ st[o] = "hb" /\ done[o] = "no" /\ t[o] >= StaleAfter
  /\ done' = [done EXCEPT ![o] = "err"]
  /\ UNCHANGED <<st, t, cur, prev, live, healthy, row, age, dbUp, outages>>

\* Whether the heartbeat that just answered starts the stale age anew.
Slow(o) ==
  IF Rule /= "trip" THEN prev[o] > CycleLimit  \* now - cycleStartedAt > staleAfterMs / 3
  ELSE t[o] > Interval                          \* now - sentAt > heartbeatIntervalMs

\* The response arrives (runHeartbeats after the await):
\*  - error: liveSince = null, wait again;
\*  - no row: recovered as stale, abort and stop;
\*  - a row: liveSince = now after a slow one, else liveSince || now;
\*    recover when now - liveSince >= staleAfterMs.
HeartbeatReply(o) ==
  /\ st[o] = "hb" /\ done[o] /= "no"
  /\ healthy' = [healthy EXCEPT ![o] = healthy[o] /\ prev[o] <= MaxCycle]
  /\ CASE done[o] = "err" ->
            /\ live' = [live EXCEPT ![o] = -1]
            /\ st' = [st EXCEPT ![o] = "wait"]
       [] done[o] = "norow" ->
            /\ st' = [st EXCEPT ![o] = "stopped"]
            /\ UNCHANGED live
       [] OTHER ->
            LET l == IF Slow(o) \/ live[o] = -1 THEN 0 ELSE live[o]
            IN /\ live' = [live EXCEPT ![o] = l]
               /\ st' = [st EXCEPT ![o] = IF l >= StaleAfter THEN "rec" ELSE "wait"]
  /\ t' = [t EXCEPT ![o] = 0]
  /\ UNCHANGED <<cur, prev, done, row, age, dbUp, outages>>

\* recoverStaleOrchestrators -> _private_remove_orchestrators(p_max_age):
\* deletes rows with last_heartbeat_at < clock_timestamp() - staleAfterMs and
\* releases their executions, at the time the statement runs (before its deadline).
Recover(o) ==
  /\ st[o] = "rec" /\ dbUp
  /\ Rule = "cycle" => cur[o] <= CycleLimit
  /\ row' = [p \in Orchs |-> row[p] /\ age[p] <= StaleAfter]
  /\ st' = [st EXCEPT ![o] = "wait"] /\ t' = [t EXCEPT ![o] = 0]
  /\ UNCHANGED <<cur, prev, done, live, healthy, age, dbUp, outages>>

\* The recovery fails (outage) or its deadline cancels it: the catch sets
\* liveSince = null.
FailRecover(o) ==
  /\ st[o] = "rec"
  /\ ~dbUp \/ (Rule = "cycle" /\ cur[o] >= CycleLimit)
  /\ live' = [live EXCEPT ![o] = -1]
  /\ st' = [st EXCEPT ![o] = "wait"] /\ t' = [t EXCEPT ![o] = 0]
  /\ UNCHANGED <<cur, prev, done, healthy, row, age, dbUp, outages>>

\* The process dies; its row stays.
Crash(o) ==
  /\ o \in Crashers /\ Alive(o)
  /\ st' = [st EXCEPT ![o] = "crashed"]
  /\ UNCHANGED <<t, cur, prev, done, live, healthy, row, age, dbUp, outages>>

DbDown ==
  /\ dbUp /\ outages < MaxOutages
  /\ dbUp' = FALSE /\ outages' = outages + 1
  /\ UNCHANGED <<st, t, cur, prev, done, live, healthy, row, age>>

DbUp ==
  /\ ~dbUp /\ dbUp' = TRUE
  /\ UNCHANGED <<st, t, cur, prev, done, live, healthy, row, age, outages>>

Next ==
  \/ Tick \/ DbDown \/ DbUp
  \/ \E o \in Orchs :
       \/ Register(o) \/ SendHeartbeat(o) \/ CommitHeartbeat(o) \/ FailHeartbeat(o)
       \/ CancelHeartbeat(o) \/ HeartbeatReply(o) \/ Recover(o) \/ FailRecover(o)
       \/ Crash(o)

Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(DbUp)
          /\ \A o \in Orchs :
               /\ WF_vars(Register(o)) /\ WF_vars(SendHeartbeat(o))
               /\ WF_vars(CommitHeartbeat(o)) /\ WF_vars(FailHeartbeat(o))
               /\ WF_vars(CancelHeartbeat(o)) /\ WF_vars(HeartbeatReply(o))
               /\ WF_vars(Recover(o)) /\ WF_vars(FailRecover(o))

\* The cycle in progress: since the heartbeat before the one in flight was
\* sent, or since the last one was sent.
Cycle(o) == IF st[o] = "hb" THEN prev[o] ELSE cur[o]

\* Promise 1: only stale recovery deletes a row, so a running orchestrator
\* without a row was recovered. Protected are those whose cycles, including
\* the one in progress, take at most MaxCycle.
HealthyKeepsRow ==
  \A o \in Orchs : Alive(o) /\ healthy[o] /\ Cycle(o) <= MaxCycle => row[o]

\* Promise 2: a crashed orchestrator's executions are eventually released.
CrashedReleased == \A o \in Orchs : (st[o] = "crashed") ~> ~row[o]
=============================================================================
