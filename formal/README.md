# Formal models

TLA+ models of the concurrency promises of Postgres Conductor, checked with
[everystate](https://github.com/mattzcarey/everystate), a TLA+ model checker that runs from npm
(no Java).

```sh
just verify            # every model
just verify signals    # one model
```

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

## Models

Each directory's README states its promise and bounds; `just verify` lists every check it runs.
