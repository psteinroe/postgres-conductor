# Formal models

TLA+ models of the concurrency promises of Postgres Conductor, checked with
[everystate](https://github.com/mattzcarey/everystate), a TLA+ model checker that runs from npm
(no Java).

```sh
just verify            # every model
just verify signals    # one model
just verify --changed  # the models changed since origin/main (or the base given after it)
```

Checks run at the same time, `VERIFY_JOBS` of them (default: one per core), and those with
`-workers auto` share the cores. On a busy machine, lower it: `VERIFY_JOBS=2 just verify signals`.

A pull request's CI job (`Formal Models`) checks only the models whose directory the PR changes
against its base. It checks every model when the PR changes a file they share (`verify.sh`,
`drift.mjs`, `pnpm-workspace.yaml`, `pnpm-lock.yaml`, the package's `package.json`, the workflow) or
when the diff cannot be read. A release and a run by hand always check every model. So a model
directory must stay self-contained: no `EXTENDS` or `INSTANCE` of a module in another directory, and
no trace or configuration outside its own.

A model checks every order of the steps in a small model of the design, at small bounds. It checks
the design, not the code: a pass says the model keeps its promise at those bounds.

## Layout

One directory per promise:

| File | |
|---|---|
| `<Name>.tla`, `<Name>.cfg` | the model and its configuration, which must pass |
| `<Mutation>.cfg` (or a constant) | the model broken the way the code could be, which must fail |
| `checks` | one line per check: `<expected exit status> <everystate arguments>` |
| `covers` | what the model stands for: `<path>` or `<path> <symbol>` (an SQL function or a TS function/method), one per line |
| `README.md` | the promise, which function each action stands for, the bounds, what is left out, and the commit the model was last checked against |

Exit statuses: 0 pass, 11 deadlock, 12 invariant, 13 liveness, 20 a trace that does not conform.

## Writing a model

1. Take one promise from the code or AGENTS.md, in one sentence.
2. One variable per piece of state that matters, one action per step that can interleave. A step is
   atomic only when a transaction and row lock make it so; a statement's snapshot and the rows it
   locks are read at different times, so model them as two steps.
3. Name actions after the SQL functions and CTEs they stand for and comment each one.
4. Bound it in the `.cfg` (2-3 executions, workers or signals) and check a type invariant first.
5. Add at least one mutation that removes a guard or reorders steps and list it in `checks` with
   the exit status that shows it is caught. A check that never failed proves nothing.
6. A counterexample on the current design is a finding: report it, do not weaken the model.

## Keeping models in step with the code

A model is checked, not run: nothing makes it match the code by itself. Three things do:

- **Drift check** (`just verify-drift`, CI job `Formal Model Drift`): a PR that changes a block listed
  in a model's `covers` must change the model too, or carry the commit trailer
  `Model-Unaffected: <model>`. An entry that no longer resolves (a renamed function) fails as well.
- **Trace conformance**: integration tests record runs of the real code as JSON lines in the
  model's terms and check them with `everystate conform`.
- **Replay**: step orders taken from the model (its counterexamples and `-simulate` runs) are forced
  on the real code, and its outcome is checked against the model's.

## Conformance and replay

Each model's integration tests live in `packages/pgconductor-js/tests/integration/formal-<model>.test.ts`
and use the helpers in `packages/pgconductor-js/tests/formal/` (everystate is a devDependency, so
`pnpm install` provides it; the helpers fall back to `npx`):

| File | |
|---|---|
| `trace.ts` | `TraceRecorder` (observations `{ action, params?, state }` in order, `write(path)`), `conform({ model, spec, config?, trace, hidden?, stutter? })` returning `{ status, output, json }`, `expectConforms()` / `expectDoesNotConform()` |
| `replay.ts` | `counterexample({ model, spec, config })` and `simulate({ model, spec, config?, num, depth?, seed })` return steps (`{ action, params, state }`); `behaviorOf({ model, spec, config?, actions })` gives a configuration's states for a sequence of actions; `replay(steps, { drivers, observe })` forces them on the code and compares; `drive()` forces steps from `stepsOf(["Init", "Send(s1)", ...])` and only records |
| `control.ts` | `Gate`/`Gates` to pause handlers, `Valve` to let calls through one at a time, `intercept(object, method, { before, around, after, filter })`, `holdRowLock(url, table, where)` and `OpenTransaction`, `waitUntilBlocked(sql, pid)`, `waitForBlockedOn(sql, blockerPid)` |
| `values.ts` | TLA+ values as everystate prints them, to and from trace JSON, and how conform matches them |

**A conformance test** runs the real code, forces the interleaving it wants with `control.ts`
(a handler waiting on a gate, a sender holding the row lock settlement needs), pushes one
observation per model step to a `TraceRecorder` and calls `expectConforms(conform(...))`. With
drivers for the model's actions (see below), `drive(stepsOf([...]), { drivers, observe })` does the
forcing and recording. Checking the
same trace against a mutation with `expectDoesNotConform()` shows the trace tells the two apart.

**A replay test** takes steps from the model instead of writing them by hand: a mutation's
`counterexample()`, re-run on the configuration the code has with `behaviorOf()` (the code must end
where the model of its design does, not where the mutation does), and seeded `simulate()`
behaviours. `replay()` calls the test's driver for each action with its parameters, the model's
state after it and the next step, then the test's `observe()`, and throws at the first variable that
differs. Its observations can be checked with `conform()` too. Drivers may make the code take only
part of the model's behaviours (e.g. `SignalInbox` delivers in order); the test filters the
behaviours it replays and says why.

**Observations must be in commit order.** Read the variables after the step committed, on a
connection of the test's own (never the code's, never in the middle of its statement), or, when the
next step commits right after it (a statement waiting on a lock the test holds), inside the
transaction that holds the lock, which sees its own writes before anyone else does. A driver returns
such a state itself instead of leaving it to `observe()`.

## Models

Each directory's README states its promise and bounds; `just verify` lists every check it runs.
