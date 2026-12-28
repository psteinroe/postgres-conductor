--------------------------- MODULE BreakingMigration ---------------------------
(***************************************************************************)
(* The promise: once a breaking migration commits, no orchestrator of an   *)
(* older version runs or claims. (AGENTS.md, Migrations: "A breaking       *)
(* migration ... signals older orchestrators to shut down and waits until  *)
(* none is registered ... Its transaction then locks                       *)
(* _private_orchestrators in share mode and is admitted only if still none *)
(* is registered, so an older orchestrator registering concurrently waits  *)
(* for the commit, and registerOrchestrator then reports                   *)
(* newer_migration_detected".)                                             *)
(*                                                                         *)
(* One newer orchestrator runs SchemaManager.ensureLatest() for one        *)
(* breaking migration while older orchestrators run, crash, are restarted  *)
(* by their platform and lose registration responses. Every statement is   *)
(* one step: claims lock their owner row (for key share) in the statement  *)
(* that claims, and inserts, updates and deletes of _private_orchestrators *)
(* wait for the migration's share lock.                                    *)
(*                                                                         *)
(* A row an older orchestrator inserts after the commit (its insert waited *)
(* for the share lock) exists until its cleanup deletes it: "registered"   *)
(* in the promise means registered and running, which is checked here.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
  Old,            \* older orchestrators (process slots), e.g. {o1, o2}
  MaxRestarts,    \* restarts of older orchestrators by their platform
  MaxLostReplies, \* lost registerOrchestrator responses (retried: signal given)
  UseShareLock,   \* TRUE: applyMigration locks _private_orchestrators in share mode (the code)
  SweepEveryPoll  \* TRUE: every poll of the wait sweeps before it counts (the code)

VARIABLES
  phase,      \* per older orchestrator: see Phases
  row,        \* its live incarnation has a _private_orchestrators row
  shut,       \* that row's shutdown_reason is set
  regReply,   \* registerOrchestrator returned a shutdown_reason (sent, not yet received)
  deadRows,   \* rows left by crashed incarnations (recovered as stale later)
  restarts, lostReplies,
  mphase,     \* the newer orchestrator in ensureLatest(): see MPhases
  locked,     \* the migration transaction holds the share lock
  migrated,   \* the breaking migration committed (schema_migrations row)
  lateClaim   \* history: an older orchestrator claimed after the commit

vars == <<phase, row, shut, regReply, deadRows, restarts, lostReplies,
          mphase, locked, migrated, lateClaim>>

Phases == {"down",       \* no process
           "starting",   \* ensureLatest() found nothing to apply; registration next
           "registered", \* the insert committed; its response is on the way
           "running",    \* workers claim, heartbeats run
           "draining",   \* aborted; workers stop, a claim may still be in flight
           "cleanup"}    \* workers stopped; orchestratorShutdown deletes the row
MPhases == {"sweep", "count", "lock", "check", "migrate", "done"}

TypeOK ==
  /\ phase \in [Old -> Phases]
  /\ row \in [Old -> BOOLEAN] /\ shut \in [Old -> BOOLEAN] /\ regReply \in [Old -> BOOLEAN]
  /\ deadRows \in 0..(Cardinality(Old) + MaxRestarts)
  /\ restarts \in 0..MaxRestarts /\ lostReplies \in 0..MaxLostReplies
  /\ mphase \in MPhases /\ locked \in BOOLEAN
  /\ migrated \in BOOLEAN /\ lateClaim \in BOOLEAN

\* Every older orchestrator is registered and running.
Init ==
  /\ phase = [o \in Old |-> "running"]
  /\ row = [o \in Old |-> TRUE] /\ shut = [o \in Old |-> FALSE]
  /\ regReply = [o \in Old |-> FALSE]
  /\ deadRows = 0 /\ restarts = 0 /\ lostReplies = 0
  /\ mphase = "sweep" /\ locked = FALSE
  /\ migrated = FALSE /\ lateClaim = FALSE

OldRegistered == (\E o \in Old : row[o]) \/ deadRows > 0

-----------------------------------------------------------------------------
\* The newer orchestrator: waitForOlderOrchestratorsToExit() and applyMigration().

\* sweepOrchestrators: set shutdown_reason = 'breaking_migration' on every older
\* row. An update, so it waits for a share lock (none is held here: M is sequential).
Sweep ==
  /\ mphase = "sweep" /\ ~locked
  /\ shut' = [o \in Old |-> shut[o] \/ row[o]]
  /\ mphase' = "count"
  /\ UNCHANGED <<phase, row, regReply, deadRows, restarts, lostReplies, locked, migrated, lateClaim>>

\* countActiveOrchestratorsBelow: poll again (after waitFor) while any is registered.
Count ==
  /\ mphase = "count"
  /\ mphase' = IF ~OldRegistered THEN "lock"
               ELSE IF SweepEveryPoll THEN "sweep" ELSE "count"
  /\ UNCHANGED <<phase, row, shut, regReply, deadRows, restarts, lostReplies, locked, migrated, lateClaim>>

\* applyMigration (fence): pg_try_advisory_xact_lock, ledger check, then
\* `lock table pgconductor._private_orchestrators in share mode`.
LockShare ==
  /\ mphase = "lock"
  /\ locked' = UseShareLock
  /\ mphase' = "check"
  /\ UNCHANGED <<phase, row, shut, regReply, deadRows, restarts, lostReplies, migrated, lateClaim>>

\* `select exists (... where migration_number < version)`: busy rolls back and
\* ensureLatest() loops into waitForOlderOrchestratorsToExit() again.
Check ==
  /\ mphase = "check"
  /\ IF OldRegistered
       THEN mphase' = "sweep" /\ locked' = FALSE
       ELSE mphase' = "migrate" /\ UNCHANGED locked
  /\ UNCHANGED <<phase, row, shut, regReply, deadRows, restarts, lostReplies, migrated, lateClaim>>

\* The migration SQL runs and the ledger row commits; the share lock is released.
Commit ==
  /\ mphase = "migrate"
  /\ migrated' = TRUE /\ locked' = FALSE /\ mphase' = "done"
  /\ UNCHANGED <<phase, row, shut, regReply, deadRows, restarts, lostReplies, lateClaim>>

-----------------------------------------------------------------------------
\* Older orchestrators (Orchestrator._internalStart, runHeartbeats, cleanup).

\* The platform restarts a process: ensureLatest() reads the installed version.
\* A newer schema throws before registration (shouldShutdown); otherwise the
\* older code has nothing to apply and registers next. A new process has a new id.
Start(o) ==
  /\ phase[o] = "down" /\ restarts < MaxRestarts
  /\ restarts' = restarts + 1
  /\ phase' = [phase EXCEPT ![o] = IF migrated THEN "down" ELSE "starting"]
  /\ UNCHANGED <<row, shut, regReply, deadRows, lostReplies, mphase, locked, migrated, lateClaim>>

\* registerOrchestrator: insert ... on conflict (id) do update, returning
\* coalesce(shutdown_reason, newer_migration_detected). The insert waits for the
\* share lock. A retry (same id) finds its row and keeps its shutdown_reason.
Register(o) ==
  /\ phase[o] = "starting" /\ ~locked
  /\ LET s == row[o] /\ shut[o]
     IN /\ shut' = [shut EXCEPT ![o] = s]
        /\ regReply' = [regReply EXCEPT ![o] = s \/ migrated]
  /\ row' = [row EXCEPT ![o] = TRUE]
  /\ phase' = [phase EXCEPT ![o] = "registered"]
  /\ UNCHANGED <<deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* The response arrives: a shutdown_reason throws before any worker starts.
RegisterReply(o) ==
  /\ phase[o] = "registered"
  /\ phase' = [phase EXCEPT ![o] = IF regReply[o] THEN "cleanup" ELSE "running"]
  /\ UNCHANGED <<row, shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* The response is lost after the commit; query() retries the upsert.
LoseRegisterReply(o) ==
  /\ phase[o] = "registered" /\ lostReplies < MaxLostReplies
  /\ lostReplies' = lostReplies + 1
  /\ phase' = [phase EXCEPT ![o] = "starting"]
  /\ UNCHANGED <<row, shut, regReply, deadRows, restarts, mphase, locked, migrated, lateClaim>>

\* buildGetExecutions: claim_clock locks the owner row (for key share), which
\* does not conflict with the share lock; no row, no claim. A poll with nothing to claim
\* or release takes no lock and changes nothing, so it is no step.
Claim(o) ==
  /\ phase[o] \in {"running", "draining"} /\ row[o]
  /\ lateClaim' = (lateClaim \/ migrated)
  /\ UNCHANGED <<phase, row, shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated>>

\* orchestratorHeartbeat: an update (waits for the share lock) returning
\* shutdown_reason or newer_migration_detected; no row means it was recovered as
\* stale. Either aborts. A lost response is a heartbeat without effect here: the
\* reason stays on the row, so the next heartbeat reports it again.
Heartbeat(o) ==
  /\ phase[o] = "running" /\ ~locked
  /\ (~row[o] \/ shut[o] \/ migrated)
  /\ phase' = [phase EXCEPT ![o] = "draining"]
  /\ UNCHANGED <<row, shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* stopWorkers(): the workers stop claiming.
StopWorkers(o) ==
  /\ phase[o] = "draining"
  /\ phase' = [phase EXCEPT ![o] = "cleanup"]
  /\ UNCHANGED <<row, shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* cleanup(): orchestratorShutdown deletes the row (waits for the share lock).
Cleanup(o) ==
  /\ phase[o] = "cleanup" /\ ~locked
  /\ row' = [row EXCEPT ![o] = FALSE]
  /\ phase' = [phase EXCEPT ![o] = "down"]
  /\ UNCHANGED <<shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* The process dies (or cleanup gives up after 10s): its row stays for stale recovery.
Crash(o) ==
  /\ phase[o] /= "down"
  /\ deadRows' = IF row[o] THEN deadRows + 1 ELSE deadRows
  /\ row' = [row EXCEPT ![o] = FALSE]
  /\ phase' = [phase EXCEPT ![o] = "down"]
  /\ UNCHANGED <<shut, regReply, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

\* _private_remove_orchestrators(p_max_age) run by a running orchestrator
\* (StaleRecovery.tla): deletes rows of dead processes, or of a live one whose
\* heartbeats failed for the stale age. A delete: waits for the share lock.
RecoverDead ==
  /\ deadRows > 0 /\ ~locked
  /\ deadRows' = deadRows - 1
  /\ UNCHANGED <<phase, row, shut, regReply, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

RecoverLive(o) ==
  /\ row[o] /\ ~locked
  /\ row' = [row EXCEPT ![o] = FALSE]
  /\ UNCHANGED <<phase, shut, regReply, deadRows, restarts, lostReplies, mphase, locked, migrated, lateClaim>>

Next ==
  \/ Sweep \/ Count \/ LockShare \/ Check \/ Commit \/ RecoverDead
  \/ \E o \in Old :
       \/ Start(o) \/ Register(o) \/ RegisterReply(o) \/ LoseRegisterReply(o)
       \/ Claim(o) \/ Heartbeat(o) \/ StopWorkers(o) \/ Cleanup(o)
       \/ Crash(o) \/ RecoverLive(o)

Spec == Init /\ [][Next]_vars
          /\ WF_vars(Sweep) /\ WF_vars(Count) /\ WF_vars(LockShare) /\ WF_vars(Check)
          /\ WF_vars(Commit) /\ WF_vars(RecoverDead)
          /\ \A o \in Old : /\ WF_vars(Register(o)) /\ WF_vars(RegisterReply(o))
                            /\ WF_vars(Heartbeat(o)) /\ WF_vars(StopWorkers(o))
                            /\ WF_vars(Cleanup(o))

\* The promise: no older orchestrator claims after the commit ...
NoClaimAfterMigration == ~lateClaim

\* ... or runs with a row after it.
NoneRunningAfterMigration ==
  migrated => \A o \in Old : ~(phase[o] = "running" /\ row[o])

\* Liveness: the migration commits (restarts and lost responses are bounded).
EventuallyMigrated == <>migrated
=============================================================================
