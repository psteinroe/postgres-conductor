------------------------------- MODULE ClaimFencing -------------------------------
(***************************************************************************)
(* The promise: claim fencing. (AGENTS.md, Claims and Retries.)            *)
(*  - At most one attempt of an execution can settle, save steps or        *)
(*    acknowledge signals at a time: a late or retried request from an     *)
(*    earlier claim (same orchestrator after a lost response, or a stale   *)
(*    orchestrator that was recovered but still runs) never modifies a     *)
(*    newer claim.                                                         *)
(*  - No claim statement releases a claim made by a later statement, even  *)
(*    one that commits after its worker gave up on it.                     *)
(*  - No execution stays locked by an orchestrator that is gone.           *)
(*  - An execution claimed by a worker that crashed or lost the claim's    *)
(*    response is eventually released and run to completion.              *)
(*                                                                         *)
(* Two orchestrators with one worker each on one queue. The Survivor never *)
(* crashes and is never recovered as stale (someone must stay up for       *)
(* "eventually"); the other one may crash, be recovered as stale while it  *)
(* still runs, and both lose responses. Faults are bounded by MaxFaults.   *)
(*                                                                         *)
(* Statements are sent to Postgres as messages: a write (settlement,       *)
(* saveStep / signal acknowledgement) runs at any later time, a lost       *)
(* response makes the worker send it again, and a connection error may     *)
(* leave the original running too, so a request can commit twice and late.*)
(* A claim statement takes its owner-row lock (ClaimStart) and writes its  *)
(* rows (ClaimCommit) as two steps; recovery takes its snapshot            *)
(* (RemoveBegin), deletes owners (DeleteOwner) and releases their          *)
(* executions (Release) in a second statement.                             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
  Execs,          \* execution ids, e.g. {e1}
  Orchs,          \* orchestrator ids, e.g. {p1, p2}
  Survivor,       \* the orchestrator that stays up, e.g. p2
  None,           \* no orchestrator (locked_by is null)
  MaxFaults,      \* bound on crashes, lost responses, duplicate commits and late claims
  MaxRetries,     \* bound on settlements that put an execution back (failed with retries left)
  MaxTokens,      \* claim tokens the actions range over; TypeOK fails if claims make more
  UseClaimToken,  \* TRUE: settlement and saveStep also match claim_token (the code)
  UseOwnerLock,   \* TRUE: a claim locks its owner row for key share (the code)
  GateOrphans,    \* TRUE: rows to release are work a claim locks its owner row for (the code)
  FreshRelease,   \* TRUE: recovery releases in a second statement with a new snapshot (the code)
  UseHeld,        \* TRUE: a claim releases rows of its orchestrator its worker does not hold (the code)
  UseGeneration,  \* TRUE: it releases only rows claimed by an earlier claim statement (the code)
  LateClaims      \* TRUE: a claim the worker gave up on (connection error) may still commit later

Outcomes == {"completed", "retry"}

VARIABLES
  status,      \* _private_executions: "pending" | "completed"
  lockedBy,    \* _private_executions.locked_by
  token,       \* _private_executions.claim_token (0 = none yet)
  retries,     \* settlements that put the execution back
  nextToken,   \* gen_random_uuid(): every claim gets a token never used before
  registered,  \* _private_orchestrators rows (committed or not yet deleted)
  alive,       \* processes that have not crashed
  held,        \* worker: held[o][e] = claim token it holds for e, 0 = none (Map id -> token)
  attempts,    \* worker: attempts [o, e, t, ph, out], ph "run" | "settling", out the result sent
  srv,         \* srv[o]: o's claim statements running in Postgres (holding the owner-row lock),
               \* oldest first: [held (ids sent), full (no free slot), live (the worker waits on
               \* it), newer (rows whose claim_generation is above this statement's)]
  net,         \* write statements sent and not yet run: [kind, o, e, t, out]
  replies,     \* responses of settlements that ran, not yet received
  rmPhase,     \* _private_remove_orchestrators() for o: "none" | "snap" | "deleted" | "done"
  rmSnap,      \* the executions locked by o in the delete statement's snapshot
  faults,      \* faults so far
  staleWrite   \* ghost: a write passed the fence for a claim that is not the row's current one

vars == <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
          srv, net, replies, rmPhase, rmSnap, faults, staleWrite>>

Tokens == 0..nextToken
Msg == [kind : {"settle", "step"}, o : Orchs, e : Execs, t : Nat, out : Outcomes]
Attempt == [o : Orchs, e : Execs, t : Nat, ph : {"run", "settling"}, out : Outcomes]
Claim == [held : SUBSET Execs, full : BOOLEAN, live : BOOLEAN, newer : SUBSET Execs]

TypeOK ==
  /\ status \in [Execs -> {"pending", "completed"}]
  /\ lockedBy \in [Execs -> Orchs \cup {None}]
  /\ token \in [Execs -> Tokens]
  /\ nextToken <= MaxTokens
  /\ retries \in [Execs -> Nat]
  /\ registered \subseteq Orchs /\ alive \subseteq Orchs
  /\ held \in [Orchs -> [Execs -> Tokens]]
  /\ attempts \subseteq Attempt
  /\ \A o \in Orchs : Len(srv[o]) <= MaxFaults + 1 /\ \A i \in 1..Len(srv[o]) : srv[o][i] \in Claim
  /\ net \subseteq Msg /\ replies \subseteq Msg
  /\ rmPhase \in [Orchs -> {"none", "snap", "deleted", "done"}]
  /\ rmSnap \in [Orchs -> SUBSET Execs]
  /\ faults \in 0..MaxFaults
  /\ staleWrite \in BOOLEAN

Init ==
  /\ status = [e \in Execs |-> "pending"]
  /\ lockedBy = [e \in Execs |-> None]
  /\ token = [e \in Execs |-> 0]
  /\ retries = [e \in Execs |-> 0]
  /\ nextToken = 0
  /\ registered = Orchs /\ alive = Orchs
  /\ held = [o \in Orchs |-> [e \in Execs |-> 0]]
  /\ attempts = {}
  /\ srv = [o \in Orchs |-> <<>>] /\ net = {} /\ replies = {}
  /\ rmPhase = [o \in Orchs |-> "none"]
  /\ rmSnap = [o \in Orchs |-> {}]
  /\ faults = 0
  /\ staleWrite = FALSE

Fault == faults < MaxFaults /\ faults' = faults + 1

Available(e) == status[e] = "pending" /\ lockedBy[e] = None

RemoveAt(s, i) == [j \in 1..(Len(s) - 1) |-> IF j < i THEN s[j] ELSE s[j + 1]]

-----------------------------------------------------------------------------
(* Claims: buildGetExecutions                                              *)

\* The worker waits for the response of a claim statement it sent.
Claiming(o) == \E i \in 1..Len(srv[o]) : srv[o][i].live

\* Worker.claim() sends getExecutions, one claim statement at a time, with held =
\* { ids: this.held.keys(), generation: ++this.claimGeneration }; a worker whose one slot is
\* busy still polls (batch size 0), which releases orphans but claims nothing. The statement
\* starts with claim_clock: select ... from _private_orchestrators where id = o for key share, if
\* its snapshot has something to claim or release (Work). Without any it takes no lock and writes
\* nothing, a step that changes nothing and is left out. A statement delayed until after the
\* worker gave up on it (LateClaims) takes its snapshot later, so it may be sent without work and
\* find some when it runs: while a fault is left, the guard is only that an execution is pending.
\* A delete in progress holds the row until its transaction commits (Release), so the claim waits
\* (not enabled); a row that is gone selects nothing and the statement claims and releases
\* nothing, a step that changes nothing and is left out. Without the lock (mutation) the claim
\* only reads the row, sees one whose delete has not committed, and recovery does not wait.
\* The generation is kept as the order of srv[o]: a new statement is newer than every one in
\* flight, and no row has a newer generation yet.
Work(o) ==
  \/ ~(\E a \in attempts : a.o = o /\ a.ph = "run") /\ \E e \in Execs : Available(e)
  \/ GateOrphans /\ UseHeld /\ \E e \in Execs : lockedBy[e] = o /\ held[o][e] = 0

ClaimStart(o) ==
  /\ o \in alive /\ ~Claiming(o)
  /\ \/ Work(o)
     \/ LateClaims /\ faults < MaxFaults /\ \E e \in Execs : status[e] = "pending"
  /\ IF UseOwnerLock THEN o \in registered /\ rmPhase[o] /= "deleted"
                     ELSE o \in registered \/ rmPhase[o] = "deleted"
  /\ srv' = [srv EXCEPT ![o] = Append(@, [held |-> {e \in Execs : held[o][e] /= 0},
                full |-> \E a \in attempts : a.o = o /\ a.ph = "run", live |-> TRUE,
                newer |-> {}])]
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 net, replies, rmPhase, rmSnap, faults, staleWrite>>

\* claimed: an available execution (for update skip locked), if the worker has a free slot, gets
\* locked_by = o, a fresh claim_token and the statement's claim_generation; released_orphans:
\* rows of the queue locked by o that the worker does not hold, with a lower claim_generation,
\* get locked_by = null. Both run on the statement's snapshot (a row released here is not claimed
\* here) and commit with it. The response reaches the worker if it still waits on that
\* connection (for (const exec of executions) this.held.set(exec.id, exec.claim_token), and the
\* attempts start), or is lost (getExecutions rejects and is not retried).
ClaimCommit(o, i, lost) ==
  /\ i \in 1..Len(srv[o])
  /\ LET c == srv[o][i] IN
     /\ IF lost THEN c.live /\ Fault ELSE UNCHANGED faults
     /\ LET avail == {x \in Execs : Available(x)}
        IN \E pick \in IF c.full \/ avail = {} THEN {{}} ELSE {{e} : e \in avail} :
          LET orphans == IF UseHeld
                           THEN {e \in Execs : lockedBy[e] = o /\ e \notin c.held
                                               /\ (UseGeneration => e \notin c.newer)}
                           ELSE {}
              t == nextToken + 1
              got == c.live /\ ~lost /\ o \in alive
              rest == RemoveAt(srv[o], i)
          IN /\ lockedBy' = [e \in Execs |->
                               IF e \in pick THEN o ELSE IF e \in orphans THEN None ELSE lockedBy[e]]
             /\ token' = [e \in Execs |-> IF e \in pick THEN t ELSE token[e]]
             /\ nextToken' = IF pick = {} THEN nextToken ELSE t
             /\ held' = IF got THEN [held EXCEPT ![o] = [e \in Execs |->
                                       IF e \in pick THEN t ELSE held[o][e]]]
                        ELSE held
             /\ attempts' = IF got THEN attempts \cup {[o |-> o, e |-> e, t |-> t, ph |-> "run",
                                                        out |-> "completed"] : e \in pick}
                            ELSE attempts
             \* The picked row now has this statement's generation: newer than the statements
             \* sent before it (j < i), older than those sent after it.
             /\ srv' = [srv EXCEPT ![o] = [j \in 1..Len(rest) |->
                          [rest[j] EXCEPT !.newer = IF j < i THEN @ \cup pick ELSE @ \ pick]]]
  /\ UNCHANGED <<status, retries, registered, alive, net, replies, rmPhase, rmSnap, staleWrite>>

\* A connection error before the claim committed: the worker polls again on another connection
\* while Postgres still runs the statement (it does not notice the client is gone while it waits
\* on a lock, and a query delayed in the network still runs), so it may commit after later
\* claims, with the held list and generation it was sent with.
ClaimGiveUp(o) ==
  /\ LateClaims
  /\ Claiming(o)
  /\ Fault
  /\ srv' = [srv EXCEPT ![o] = [j \in 1..Len(@) |-> [@[j] EXCEPT !.live = FALSE]]]
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 net, replies, rmPhase, rmSnap, staleWrite>>

-----------------------------------------------------------------------------
(* Attempts: worker.ts and task-context.ts                                 *)

\* ctx.step() saving its result (saveStep), or SignalInbox acknowledging a signal: a write
\* fenced by locked_by and claim_token (saveStep, acknowledgeSignals). It changes no row this
\* model tracks; Apply records whether it passed the fence for a claim that is not current.
SaveStepA(a) ==
  /\ a \in attempts /\ a.ph = "run" /\ a.o \in alive
  /\ LET m == [kind |-> "step", o |-> a.o, e |-> a.e, t |-> a.t, out |-> "completed"]
     IN /\ m \notin net
        /\ net' = net \cup {m}
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 srv, replies, rmPhase, rmSnap, faults, staleWrite>>

\* The handler ends; the flush sends the result to buildReturnExecutions. "retry" stands for a
\* failure with attempts left (or a sleep): the execution becomes available again.
FinishA(a, out) ==
  /\ a \in attempts /\ a.ph = "run" /\ a.o \in alive
  /\ out = "retry" => retries[a.e] < MaxRetries
  /\ attempts' = (attempts \ {a}) \cup {[a EXCEPT !.ph = "settling", !.out = out]}
  /\ net' = net \cup {[kind |-> "settle", o |-> a.o, e |-> a.e, t |-> a.t, out |-> out]}
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held,
                 srv, replies, rmPhase, rmSnap, faults, staleWrite>>

SettleMsg(a, m) ==
  m.kind = "settle" /\ m.o = a.o /\ m.e = a.e /\ m.t = a.t

\* query() retries a settlement whose connection failed: the same result is sent again.
ResendA(a) ==
  /\ a \in attempts /\ a.ph = "settling" /\ a.o \in alive
  /\ ~\E m \in net \cup replies : SettleMsg(a, m)
  /\ net' = net \cup {[kind |-> "settle", o |-> a.o, e |-> a.e, t |-> a.t, out |-> a.out]}
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 srv, replies, rmPhase, rmSnap, faults, staleWrite>>

\* The settlement's response arrived: this.release(id, claimToken) deletes the held entry only
\* if it is still this attempt's token (a newer claim of the same execution stays held).
ReceiveReplyM(m) ==
  /\ m \in replies
  /\ replies' = replies \ {m}
  /\ IF m.o \in alive
       THEN /\ held' = IF held[m.o][m.e] = m.t
                        THEN [held EXCEPT ![m.o][m.e] = 0] ELSE held
            /\ attempts' = {a \in attempts : ~SettleMsg(a, m)}
       ELSE UNCHANGED <<held, attempts>>
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive,
                 srv, net, rmPhase, rmSnap, faults, staleWrite>>

\* A settlement ran but its response was lost; Resend sends it again.
LoseReplyM(m) ==
  /\ m \in replies
  /\ Fault
  /\ replies' = replies \ {m}
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 srv, net, rmPhase, rmSnap, staleWrite>>

-----------------------------------------------------------------------------
(* Writes: buildReturnExecutions (valid_results) and saveStep             *)

\* valid_results ... where e.locked_by = o and e.claim_token = r.claim_token for update of e.
\* dup: a connection error left the original running beside the retry, so it runs again later.
ApplyM(m, dup) ==
  /\ m \in net
  /\ IF dup THEN Fault ELSE UNCHANGED faults
  /\ net' = IF dup THEN net ELSE net \ {m}
  /\ LET fenced == lockedBy[m.e] = m.o /\ (UseClaimToken => token[m.e] = m.t)
     IN /\ staleWrite' = (staleWrite \/ (fenced /\ token[m.e] /= m.t))
        /\ IF fenced /\ m.kind = "settle"
             THEN /\ lockedBy' = [lockedBy EXCEPT ![m.e] = None]
                  /\ status' = IF m.out = "completed" THEN [status EXCEPT ![m.e] = "completed"]
                               ELSE status
                  /\ retries' = IF m.out = "retry" THEN [retries EXCEPT ![m.e] = @ + 1]
                                ELSE retries
             ELSE UNCHANGED <<lockedBy, status, retries>>
  /\ replies' = IF m.kind = "settle" THEN replies \cup {m} ELSE replies
  /\ UNCHANGED <<token, nextToken, registered, alive, held, attempts, srv,
                 rmPhase, rmSnap>>

-----------------------------------------------------------------------------
(* Crashes and stale recovery: _private_remove_orchestrators()            *)

\* The process dies: its attempts and held map are gone; statements it sent may still run.
Crash(o) ==
  /\ o /= Survivor /\ o \in alive
  /\ Fault
  /\ alive' = alive \ {o}
  /\ attempts' = {a \in attempts : a.o /= o}
  /\ held' = [held EXCEPT ![o] = [e \in Execs |-> 0]]
  /\ srv' = [srv EXCEPT ![o] = [j \in 1..Len(@) |-> [@[j] EXCEPT !.live = FALSE]]]
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, net, replies, rmPhase,
                 rmSnap, staleWrite>>

\* Another orchestrator's heartbeat finds o stale (crashed, or alive but its heartbeats were
\* lost) and calls _private_remove_orchestrators(): the delete statement takes its snapshot.
RemoveBegin(o) ==
  /\ o /= Survivor /\ o \in registered /\ rmPhase[o] = "none"
  /\ rmPhase' = [rmPhase EXCEPT ![o] = "snap"]
  /\ rmSnap' = [rmSnap EXCEPT ![o] = {e \in Execs : lockedBy[e] = o}]
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, registered, alive, held, attempts,
                 srv, net, replies, faults, staleWrite>>

\* delete from _private_orchestrators: waits for the key share locks of claims in flight.
DeleteOwner(o) ==
  /\ rmPhase[o] = "snap"
  /\ UseOwnerLock => srv[o] = <<>>
  /\ registered' = registered \ {o}
  /\ rmPhase' = [rmPhase EXCEPT ![o] = "deleted"]
  /\ UNCHANGED <<status, lockedBy, token, retries, nextToken, alive, held, attempts,
                 srv, net, replies, rmSnap, faults, staleWrite>>

\* update _private_executions set locked_by = null where locked_by = any(v_ids): a second
\* statement, whose snapshot includes the claims the delete waited for. The function's
\* transaction commits here. Mutation: release what the delete's snapshot saw.
Release(o) ==
  /\ rmPhase[o] = "deleted"
  /\ LET seen == IF FreshRelease THEN Execs ELSE rmSnap[o]
     IN lockedBy' = [e \in Execs |-> IF e \in seen /\ lockedBy[e] = o THEN None ELSE lockedBy[e]]
  /\ rmPhase' = [rmPhase EXCEPT ![o] = "done"]
  /\ UNCHANGED <<status, token, retries, nextToken, registered, alive, held, attempts,
                 srv, net, replies, rmSnap, faults, staleWrite>>

-----------------------------------------------------------------------------
(* Actions by claim token                                                  *)
(* A claim token names one attempt, its settlement and its step save, so   *)
(* these actions take the token (a constant domain, which everystate       *)
(* conform needs to find them in Next) instead of the record.              *)

Claims == 1..MaxTokens

SaveStep(t) == \E a \in attempts : a.t = t /\ SaveStepA(a)
Finish(t, out) == \E a \in attempts : a.t = t /\ FinishA(a, out)
Resend(t) == \E a \in attempts : a.t = t /\ ResendA(a)
Apply(kind, t, dup) == \E m \in net : m.kind = kind /\ m.t = t /\ ApplyM(m, dup)
ReceiveReply(t) == \E m \in replies : m.t = t /\ ReceiveReplyM(m)
LoseReply(t) == \E m \in replies : m.t = t /\ LoseReplyM(m)

Next ==
  \/ \E o \in Orchs : ClaimStart(o) \/ ClaimGiveUp(o)
                      \/ Crash(o) \/ RemoveBegin(o) \/ DeleteOwner(o) \/ Release(o)
  \/ \E o \in Orchs, i \in 1..(MaxFaults + 1), lost \in BOOLEAN : ClaimCommit(o, i, lost)
  \/ \E t \in Claims : SaveStep(t) \/ Resend(t) \/ ReceiveReply(t) \/ LoseReply(t)
  \/ \E t \in Claims, out \in Outcomes : Finish(t, out)
  \/ \E kind \in {"settle", "step"}, t \in Claims, dup \in BOOLEAN : Apply(kind, t, dup)

\* Postgres runs every statement and grants every lock eventually; live workers keep polling,
\* finish their attempts and retry settlements; a crashed orchestrator is found stale.
Fairness ==
  /\ \A o \in Orchs : WF_vars(ClaimStart(o)) /\ SF_vars(DeleteOwner(o))
                      /\ WF_vars(Release(o)) /\ WF_vars(o \notin alive /\ RemoveBegin(o))
  /\ \A o \in Orchs, i \in 1..(MaxFaults + 1) : WF_vars(ClaimCommit(o, i, FALSE))
  /\ WF_vars(\E t \in Claims : Resend(t))
  /\ WF_vars(\E t \in Claims, out \in Outcomes : Finish(t, out))
  /\ WF_vars(\E kind \in {"settle", "step"}, t \in Claims : Apply(kind, t, FALSE))
  /\ WF_vars(\E t \in Claims : ReceiveReply(t))

Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Properties                                                              *)

\* A write passes the fence only for the claim the row currently holds.
FencedWrites == ~staleWrite

\* No execution is locked by an orchestrator whose row is gone (nothing would release it).
NoOrphanLock ==
  \A e \in Execs : lockedBy[e] /= None => (lockedBy[e] \in registered \/ rmPhase[lockedBy[e]] = "deleted")

\* An attempt still running on a registered orchestrator keeps its claim: nothing releases or
\* re-claims an execution while its worker holds it, so its handler never runs twice at once.
ClaimHeld ==
  \A a \in attempts :
    (a.ph = "run" /\ a.o \in alive /\ a.o \in registered)
      => (lockedBy[a.e] = a.o /\ token[a.e] = a.t)

\* Liveness: every execution completes, whichever worker crashed or lost a response.
AllCompleted == <>(\A e \in Execs : status[e] = "completed")
=============================================================================
