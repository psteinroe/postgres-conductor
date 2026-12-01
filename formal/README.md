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

## Models

| Directory | Promise |
|---|---|
| [signals](signals) | a completion never drops a signal its handlers did not get |
