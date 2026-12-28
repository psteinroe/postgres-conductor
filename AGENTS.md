# pgconductor

A durable task execution system built on Postgres.

> **Important**: Keep this documentation up-to-date. When making architectural changes, refactoring core components, or introducing new patterns worth mentioning, update this file accordingly.

## Project Structure

```
pgconductor/
├── justfile                          # Command runner (use `just` for all commands)
├── docs/                             # User documentation (zensical)
├── formal/                          # TLA+ models of concurrency promises (just verify)
├── migrations/
│   ├── 0000000000_migrations.sql     # The migrations ledger
│   ├── 0000000001_setup.sql          # Core schema, tables, SQL functions, as first released
│   └── 0000000002_*.sql …            # Each change since: append-only
├── tools/devenv/                    # Shared Postgres for the integration tests of all checkouts
└── packages/
    └── pgconductor-js/
        ├── cli/                      # pgconductor CLI (database type generation)
        ├── src/
        │   ├── conductor.ts          # Task registry, invoke and emit entry point
        │   ├── orchestrator.ts       # Worker lifecycle manager
        │   ├── worker.ts             # Fetch→execute→flush pipeline
        │   ├── task.ts               # Task wrapper with execute method
        │   ├── task-definition.ts    # Standard Schema / type-only task definitions (payload, returns, state, signals)
        │   ├── reads.ts              # Execution, listener and event reads of Conductor and TaskContext
        │   ├── task-context.ts       # Context API (step, sleep, invoke, invokeAndWait, waitForResult, waitForEvent, waitForAny, onSignal)
        │   ├── step-reader.ts        # Reads an attempt's saved steps, ahead while it replays
        │   ├── signal-inbox.ts       # In-process delivery of signals to ctx.onSignal handlers
        │   ├── permanent-error.ts    # PermanentError: fails an execution without retries
        │   ├── middleware.ts         # Per-attempt middleware types
        │   ├── event-definition.ts   # Custom event definitions
        │   ├── event-dispatch-task.ts # Internal event fan-out task
        │   ├── maintenance-task.ts   # Per-queue retention, cleanup and unregistered-task failures
        │   ├── telemetry.ts          # OpenTelemetry tracing
        │   ├── database-client.ts    # Postgres client wrapper
        │   ├── query-builder.ts      # SQL for claiming, settlement, registration
        │   ├── testing.ts            # pgconductor-js/testing: createTestClock (fake time)
        │   ├── lib/                  # Utilities (deferred, async-queue, etc.)
        │   └── generated/
        │       └── sql.ts            # Auto-generated from migrations
        └── tests/
            ├── unit/                 # Unit and type tests (no DB)
            ├── integration/          # End-to-end tests with real DB
            ├── fixtures/             # Test utilities (TestDatabasePool, `sql` templates for tests)
            └── mocks/                # Minimal DatabaseClient and pool mocks
```

## Development Workflow

### Command Runner

Use `just` for all project commands (defined in `justfile`):

```bash
just build-migrations              # Rebuild src/generated/sql.ts from migrations
just lint                          # type-aware oxlint + typecheck, both on tsrs
just format                        # oxfmt
just verify                        # model-check the TLA+ models in formal/
```

### Running Tests

Tests use Vitest. Run them from `packages/pgconductor-js`. **Always run typecheck with tests:**

```bash
pnpm test && pnpm typecheck                    # Run tests and type checking (ALWAYS)
pnpm test:unit                                 # Unit tests only
pnpm test:integration                          # Integration tests only
pnpm vitest run tests/integration/<file>       # One file
```

`vitest.config.ts` has a `unit` and an `integration` project. The integration project's global setup finds or starts a Postgres and provides its URL to every test file; `TestDatabasePool.create()` reads it with `inject("databaseUrl")`. Files run in parallel on 2 workers (4 in CI), each test in its own database.

**Which Postgres** (`tests/global-setup.ts`), the first that applies:

1. `DATABASE_URL`, as in CI
2. With `devenv` on the PATH: one server per machine and Postgres version, shared by every checkout. `tools/devenv/postgres.sh` starts it on first use, in `~/.local/state/pgconductor/postgres`, and it stops after 15 minutes without a client. `PGCONDUCTOR_POSTGRES=16` (or 17) picks another version than 15, `PGCONDUCTOR_SHARED_POSTGRES=0` turns it off. `psql "$(tools/devenv/postgres.sh)"` connects to it
3. A `postgres:15` container for this run alone

Each run claims an id (`claimRun()`): its databases are named `pgc_run_<id>_…`, and a session advisory lock shows that the run is alive. A new run drops the databases of runs whose lock is gone, so a killed run leaves nothing behind for long. Tests may share the server with other runs, so they never change server settings or roles and never restart it. They filter `pg_stat_activity` and `pg_locks` by the current database or a pid; a table oid is not enough, because databases cloned from one template have the same ones.

The global setup also installs the schema once into a template database, which `pool.child()` clones, so a test's database has the latest schema from the start and `ensureInstalled()` finds nothing to do. Tests of installing or migrating, or that need a database without the schema, use `pool.child({ installed: false })`. The shared server and the container run without durability (`fsync=off`); a server given by `DATABASE_URL` keeps its settings. Benchmarks (`perf/`) always start a container of their own.

`tests/integration/testing.test.ts` imports `pgconductor-js` and `pgconductor-js/testing` like a consumer (aliased to `src/` in `vitest.config.ts` and `tsconfig.json`) and reads `DATABASE_URL`, which the global setup also sets. `scripts/check-package.sh` runs it against the packed tarball, so it may only use the public API.

CI splits the integration tests of each Postgres version into 3 shards (`--shard`); the `Integration Test (Postgres …)` jobs, which the ruleset of main requires, pass when every shard did.

**Unit Tests** (`tests/unit/`)
- Test utilities and type-level APIs in isolation (no database required)
- Examples: `lib/deferred.test.ts`, `lib/map-concurrent.test.ts`, `clock.test.ts`, `task-event-types.test.ts`

**Integration Tests** (`tests/integration/`)
- Test end-to-end workflows against a real Postgres (see "Which Postgres")
- Use the `TestDatabasePool` fixture for isolated databases
- Prefer integration tests over mocks for anything that touches SQL behavior
- Wait for the state a test needs (`waitForCondition`, `waitForSettled`, `db.clock.advance()`), never a fixed sleep. A short sleep is right only to show that something does not happen
- Assert outside the handler: a failing `expect` inside one fails the attempt, not the test

```typescript
import { TestDatabasePool } from "../fixtures/test-database";

let pool: TestDatabasePool;

beforeAll(async () => {
  pool = await TestDatabasePool.create();
}, 60000);

afterAll(async () => {
  await pool?.destroy();
});

test("example", async () => {
  const db = await pool.child();  // Isolated database with the schema installed

  const conductor = Conductor.create({
    pool: db.pool,
    tasks: [taskDefinition],
    context: {},
  });

  const task = conductor.createTask(
    { name: "example-task" },
    { invocable: true },
    async (event, _ctx) => { /* handler */ },
  );

  const orchestrator = Orchestrator.create({ conductor, tasks: [task] });

  await conductor.invoke({ name: "example-task" }, {});
  await orchestrator.drain();
});
```

**Important**: With `pool.child({ installed: false })`, call `await conductor.ensureInstalled()` before invoking tasks. Without this, `conductor.invoke()` will fail with "schema pgconductor does not exist".

### Modifying Migrations

Migrations are append-only. A database that ran a migration never runs it again, so an edit to an existing file reaches fresh databases only and leaves every installed one behind (in production, missing columns and functions).

1. Add `migrations/<next number>_<name>.sql`, e.g. `0000000003_step_timeouts.sql`; never edit, rename or delete an existing one (`just check-migrations`, CI's Check Migrations, fails the PR; a deliberate rewrite carries the commit trailer `Migrations-Rewritten: <why>`)
2. Write it to upgrade the schema the migrations before it leave: `alter table … add column if not exists`, `create or replace function`, and `drop function if exists <old signature>` first when a function's arguments or return type change (`create or replace` cannot change them, and a new argument list would add an overload)
3. Start it with `--!breaking` when an orchestrator of the previous version cannot run against it (a changed signature or result it relies on): the migrating orchestrator signals older ones to shut down and waits for them to exit before it applies
4. Run `just build-migrations` (regenerates `src/generated/sql.ts` and `MIGRATION_NUMBER`), and point `formal/*/covers` entries of a function it redefines at the new file. The build fails when two migrations share a number
5. Run tests: `schema-manager.test.ts` upgrades a database installed up to every earlier migration, with an execution in it

`0000000001_setup.sql` is the schema as first released (the version operations-platform's database runs); `0000000002_claim_fencing_and_notify_locks.sql` carries what was edited into it in place afterwards.

### Releases

`pgconductor-js` is published to npm from `packages/pgconductor-js`. The version lives in the release tag (`0.2.0`), not in the repository: `package.json` and `src/versions.ts` keep a placeholder, and publishing sets both from the tag. Release notes come from the conventional commits since the last stable tag that touch the package or `migrations/` (git-cliff, `cliff.toml`); before 1.0.0, `fix` bumps the patch and `feat` or a breaking change the minor version.

1. The Release workflow (`.github/workflows/release.yml`, run by hand with an optional version) checks that no migration of the previous release changed (`check-migrations.sh --release <tag>`, no trailer excuses it), runs the pull request workflow on the commit (`workflow_call`) and creates a draft GitHub release for it with the notes
2. Publishing the draft tags the commit and runs `.github/workflows/publish.yml`: it sets the tag's version in `package.json`, regenerates `src/versions.ts`, packs the package (`prepack` builds it and copies the root `README.md` and `LICENSE`), checks the tarball with `check-package.sh <tarball>` (which also compares `PACKAGE_VERSION` and `MIGRATION_NUMBER` with `package.json` and `migrations/`), and in the `npm` environment publishes that tarball with provenance through npm trusted publishing (OIDC, no token). A prerelease (`1.2.3-rc.1`) goes to the `next` dist-tag. A version npm has is skipped, so a failed run can be re-run, or started by hand with the tag

Tables live in the `pgconductor` schema with a `_private_` prefix (`_private_executions`, `_private_tasks`, `_private_steps`, `_private_queues`, `_private_orchestrators`, ...). `_private_executions` is list-partitioned by queue.

## Architecture

### Core Components

**Worker** (`worker.ts`)
- Implements async pipeline: fetch → execute → flush
- Polls the database for ready executions of one queue, claiming only the tasks it registers; it throws at construction for a task of another queue
- Claims only tasks inside their time window (`WindowChecker`, also used by checkpoints); a window whose start is after its end spans midnight
- Executes tasks with concurrency control (via `mapConcurrent`). A claim takes at most one execution per free slot, or a whole batch per free slot when every task of the queue (the maintenance task aside) is batched, so a mixed queue never holds executions of unbatched tasks it cannot run
- `fetchBatchSize` defaults to the worker's `concurrency` and `flushBatchSize` to `concurrency`, at least 10, so a statement claims or settles many executions. When every task is batched, both default to `concurrency` times the smallest batch size (so a slot does not hoard many small batches), with batching raising them to at most 100 (`MAX_BATCHED_STATEMENT_SIZE`: larger statements save little and hold row locks longer), and a default claim takes only what completes the batches the free slots run next, less the members already waiting for theirs (`accumulating`)
- A claim whose payloads and signals exceed the 256 MB of one jsonb value fails with SQLSTATE 54000 and rolls back. The worker halves its claims (`claimLimit` in `fetchExecutions`) and retries at once; each successful claim of that size raises the limit by an eighth. A claim of one execution that still fails waits like any failed claim
- Batches and flushes results back to the database, adapting to the backlog: while claims come back full, a flush runs when `flushBatchSize` results wait, when none arrived for 200ms (`MIN_FLUSH_QUIET_MS`; a tenth of `flushIntervalMs` if longer), so results of slow handlers do not wait for a batch that fills slowly, or `flushIntervalMs` after the first. After a claim comes back short (`eagerFlush`: nothing more is ready), buffered results flush at once (`flushNow`) and each later result flushes as it arrives unless a flush is running, whose successor takes what arrived meanwhile; settling then unblocks concurrency limits, waiting parents and drains. Flushes run one at a time, so the final flush follows every earlier one; it retries with its own 10s deadline, since the worker signal is already aborted on stop, and a result it cannot settle rejects the worker's `stopped`. The deadline starts when the pipeline ends and cancels the settlement statements of the final flush and of one still in flight (`deadline` of `returnExecutions`), so a settlement waiting on a lock cannot hold up the stop
- A worker with a task or group concurrency limit (not a drain) tracks the limits its executions count against (`LimitWakes` in `lib/limit-wakes.ts`; null without a limit, so other workers only poll). A settlement that frees a slot ends the wait for the next poll when a claim after an earlier one started another execution under the same limit; every other limit shares one try, spent for `pollIntervalMs` when its claim finds nothing. So early claims that find nothing stay bounded without a backlog. While its own executions fill every task it may claim, the worker sends no claim before a settlement or the next poll. Slots freed by other processes are found by polling
- Each attempt races the handler, and then the draining of its signals, against an abort promise that resolves with `{ abort: reason }`. Abort reasons (`TaskAbortReasons`) are read only from the attempt's abort controller, never from handler or middleware output
- Claiming returns each execution's undelivered signals, which prime its `SignalInbox` before the handler runs
- The claim statement also reads the cancellation flag and newer undelivered signals of the worker's running executions (`running` in `getExecutions`), aborts cancelled ones and hands signals to their `SignalInbox`. While all slots are busy the worker still runs it every `pollIntervalMs` (counted from the last claim statement, which reads them too), with a batch size of 0, as long as an execution runs. Batch members are polled too and share the batch's controller; cancelling one releases the others without spending their attempt. A drain stops claiming after a claim that finds nothing while the worker holds nothing and nothing settled since the claim was sent; while it holds executions, it waits for a settlement (which can free a concurrency limit or wake a parent) and claims again. When everything it holds waits in partial batches, nothing can fill them any more, so it runs them at once instead of waiting for `batch.timeoutMs`. After that last empty claim the worker keeps these zero-sized polls until its pipeline ends, then joins the fetch loop before resetting
- `idlePollIntervalMs` (default and minimum: `pollIntervalMs`) replaces `pollIntervalMs` between claims of a worker that holds nothing, is not draining and has been quiet for 30s (`IDLE_AFTER_MS`; `quietSince` in `fetchExecutions`). Claimed work, a failed claim and a nudge end the quiet. `DatabaseClient.query()` nudges (`onWork()`) the workers sharing the client after each successful statement marked `makesWork`; a new method whose write can make an execution claimable must set it. A long wait is the base interval followed by the rest, and a nudge ends only the rest, so no nudge makes a worker poll sooner than `pollIntervalMs` after its last claim. Only a claim that a long wait may follow looks up the next due row (`dueWithinMs`, `due_in_ms`), and the wait ends then or when a task's window opens. The event-dispatch worker gets the `pollIntervalMs`, `idlePollIntervalMs` and `flushIntervalMs` set in `defaultWorker`
- Cached plans of every statement on a queue's partition are as old as its last vacuum or analyze. Plans made while it was empty scan all of it during a later burst, and no query shape or planner setting prevents that in every state of the statistics. So claims return `stale_statistics` when the partition (at least 512 pages) has twice the pages the planner recorded (`grown`) or next to no recorded rows for its size (`sparse`), and the worker's `StatisticsRefresher` (`lib/statistics-refresher.ts`) runs `analyze (skip_locked)` on it (`analyzePartition()`) without waiting for it, at most once a second. A burst analyzed before its insert committed counts no rows, so a full claim repeats a `grown` refresh once when the partition is `sparse`. Only a role that owns the partition gets the flag
- Handles graceful shutdown via AbortController; a stop during registration retries ends them and settles `stopped`
- After a stop the worker keeps the zero-sized polls of its running executions until the pipeline ends, so cancelling an execution ends the wait for a handler that ignores `ctx.signal`. They hand out no signals, and the end of the pipeline cancels one still running (`deadline` of `getExecutions`)
- Validates the payload of every invocation (any origin, including SQL and dead letters) and the return value against the task's Standard Schemas (`Task.schemas`, resolved from `TaskSchemas` in `createTask`) and passes their output on. Issues fail the execution as `permanently_failed`; a throwing validator fails the attempt. Batches validate per member
- A `PermanentError` (`permanent-error.ts`) settles the attempt as `permanently_failed` with its message, so it takes the normal terminal path in settlement and needs no SQL of its own. It is detected by a `Symbol.for()` brand (`isPermanentError()`), so a copy from another package instance counts. The worker checks it where an attempt's error arrives: the handler's catch (handler, `ctx.step()` callbacks, which rethrow errors unchanged and save nothing, and middleware; checked before the shutdown release), `signal-failed` aborts and drained signal failures (`SignalInbox` keeps the brand when it prefixes a handler's error), a thrown batch error (every member) and a batch handler's returned array (a `PermanentError` entry fails only its member; the batch handler types allow it)

**TaskContext** (`task-context.ts`)
- Provides API to task functions: `step()`, `sleep()`, `invoke()`, `invokeAndWait()`, `waitForResult()`, `waitForEvent()`, `subscribe()`, `waitForAny()`, `onSignal()`, `onSettled()`, `untilIdle()`, `setAlarm()`, `complete()`, `setState()`, `updateState()`, `listen()`, `unlisten()`, `sendSignal()`, `signalWithStart()`, the reads `getExecution()`, `listExecutions()`, `getSteps()`, `listListeners()`, `getEvent()`, `listEvents()` and `countEvents()`, plus `executionId`, `queue`, `createdAt` (claims return `created_at`), `state` and `listens`
- `TaskContext`'s fifth type parameter is the task's `Returns` (`ResolvedContext` passes it), which types `ctx.complete()`
- `invoke()` inserts an independent execution and memoizes its id as a step in one statement. Only with `cancelWithParent` does it set `parent_execution_id`, together with `cancel_with_parent`; settlement fails a completed child that has a parent but neither a waiter nor that flag
- `ctx.invoke()` and `signalWithStart()` (`conductor.` and `ctx.`) return `StartedExecution` (`{ id, started }`). `conductor.invoke()` returns the id, or null when `throttle` finds its slot taken (typed `string | null` only by the overloads that may throttle); a batch returns one entry per item in order, null for a throttled one, because `invoke_batch()` returns a row per spec. `startExecution` draws the new id in a CTE before the insert, so `started` is whether the upsert returned that id; `signal_with_start()` returns `table (id, started)`. Both steps store `{id, started}`, so a replay returns the same `started`
- Memoized by step key, so a replay returns the stored result: `step()`, `sleep()`, `invoke()`, `invokeAndWait()`, `waitForResult()`, `waitForEvent()`, `subscribe()`, `waitForAny()` and `signalWithStart()`. `emit()` (deduplicated only with a `dedupe_key`), `sendSignal()` (deduplicated by signal id), `schedule()` (replaces the pending occurrence), `unschedule()` and `cancel()` are not memoized and run again on every replay
- The reads are the conductor's (`reads.ts` holds both: the query types and the conversion to `DatabaseClient` arguments), typed by the same task catalog, and pass `ctx.signal`. They are not memoized: a replay reads the rows anew
- `checkpoint()` hangs up when the abort signal fired or the time window closed; it persists nothing
- Each attempt tracks its step callbacks and their saves (`TaskContextOptions.steps`). Before it reports a result, the worker waits for those still running, and then for the running `ctx.onSignal` handler (`signals.close({ drain: false })`), bounded by `timeoutMs`, so a sibling's hangup or error (or `stop()`) does not end an attempt while a concurrent step or signal handler runs. A timeout, cancellation or signal failure ends it at once
- `step()` checkpoints after reading the step, so `fn` never starts once the attempt aborted, and hangs up as suspended when the claim fence rejects its save
- Hangup pattern: abort execution and return a never-resolving promise (`hangUp()`). A callback that hangs up never returns, so whoever waits for it must know. The callbacks of `step()`, `onSignal()` and `onSettled()` therefore run through `runCallback()` with a `TaskContext` of their own: it shares the attempt's state (`Attempt`: step reader and keys, write queues) and copies what `context` and middleware added, and a hangup of it resolves the callback with `HUNG_UP`, which ends the wait for a step or signal handler. A step that hung up hangs up the `ctx` that called it, so nested callbacks all end. A new callback that anyone but its caller waits for must run the same way; `untilIdle()` and `updateState()` callbacks are awaited by their caller only
- **`AsyncLocalStorage` and other async context (`async_hooks`) are not allowed in the library's source**: pass what a callback needs as an argument
- A callback that calls the outer `ctx` cannot be told from code beside it, which may do so, for example a model run that goes on while signal handlers run. `checkCaller()` logs an error for a call before the callback's first `await` (certain to come from it), so methods that can hang up call it first; the worker logs one (`reportWait()`) when it still waits for a callback 10s after the attempt ended, or half of `timeoutMs`. After `ctx.complete()` it does not wait for signal handlers, so that call works on the outer `ctx` too
- State and listen writes run in queues the callbacks share, so a write that lost its claim hangs up outside the queue
- Resume happens automatically when database wakes execution

**Conductor** (`conductor.ts`)
- Task registry and factory
- Entry point for invoking tasks and emitting events
- `InvokeOptions` lists the public options of `conductor.invoke()`; the implementation copies them into the `ExecutionSpec` one by one, so fields for children, schedules and traces cannot be passed
- Methods that name a task of the catalog take `TaskRef<Tasks, TName, TQueue>` (or intersect `QueueRef` into an object that names it): `queue` is required unless the catalog has a task of that name on `default`, so a task of another queue is never looked up on `default`
- Owns the database client: `close()` ends a pool created from `connectionString`; stopping an orchestrator never closes it

**Orchestrator** (`orchestrator.ts`)
- Manages multiple workers, plus the internal event-dispatch worker when events are configured
- Handles startup/shutdown coordination and heartbeats
- Heartbeats keep running while workers drain after shutdown and stop in cleanup, so a slow handler is not recovered as stale
- Startup registers the orchestrator row; the periodic heartbeat only updates it. A heartbeat that finds no row means the orchestrator was recovered as stale, and it stops
- Shutdown is persistent state: a breaking migration sets `shutdown_reason` on the row, and every heartbeat reports it (or a newer installed migration) until the row is deleted, so a lost heartbeat response loses nothing
- Registration, heartbeats, stale recovery and shutdown run on a connection of the orchestrator's own (`DatabaseClient.withOwnConnection()`: `max: 1`, never closed for being idle or old), so handlers holding every pool connection cannot delay a heartbeat
- Liveness runs in real database time: registration and heartbeats write `clock_timestamp()` and `_private_remove_orchestrators()` compares against it, never `_private_current_time()`. Fake time therefore neither makes an orchestrator stale nor keeps it live, whichever connection registered it (`db.registerOrchestrator()` included)
- It heartbeats every `heartbeatIntervalMs` (default 5s) and is stale after `staleAfterMs` (default 30s, at least 4 times the interval) without a heartbeat. Stale recovery (`_private_remove_orchestrators()`, which also removes the orchestrator on shutdown and returns early when it finds no one) runs after every heartbeat once the orchestrator's heartbeats, counting registration, have succeeded for the stale age without a failed one or a slow cycle. A cycle runs from sending a heartbeat to the reply of the next one (the first starts when registration is sent) and is slow when it takes more than a third of the stale age; the recovery after a heartbeat is cancelled a third of the stale age after that heartbeat was sent. So the orchestrator's statements are at most a third of the stale age apart and any outage it misses is shorter, and another orchestrator whose cycles stay within that bound heartbeats again within the stale age (`formal/orchestrators/StaleRecovery.tla`). There is no recovery at startup: after a database outage the others get the stale age to reconnect, whether this orchestrator was running or just started. A crashed orchestrator's executions are released within about 35s by a running orchestrator, or about 35s after the first one starts
- Installs process signal listeners unless `handleSignals: false`: the first signal stops gracefully; a second SIGINT or SIGTERM removes the listeners and raises the signal again (`process.kill(process.pid, signal)`), so the process ends as without them
- A heartbeat not answered within a third of `staleAfterMs` is sent again on a new connection (`sendHeartbeat()`). When only that one is answered, and the first one is still not a second later (`LAST_CHANCE_MS`; after a pause of the database or the process its answer is there), the old connection is silent (its peer is gone without a reset), and with it probably the pool's: the orchestrator keeps the new connection and calls `DatabaseClient.closeSilentConnections()` with the time the first one was sent. Statements have no deadline of their own, since a claim or settlement may wait on a lock for long while heartbeats are answered
- A failed heartbeat logs a warning, and an error once none has succeeded for `staleAfterMs`; a failed stale recovery always logs an error, as it is not tried again for the stale age
- Provides `stopped` promise for graceful shutdown, and `info.stopReason` for why it stopped (the first reason is kept). `stop()` interrupts startup, `run()` and `drain()` alike
- An orchestrator without workers (no tasks and no events) keeps running and heartbeating until stopped; `drain()` returns at once
- A heartbeat is cancelled when it takes `staleAfterMs` (the next one then finds out whether the orchestrator was recovered) and, like stale recovery, when cleanup stops the heartbeats, so a heartbeat waiting on a lock or a lost connection cannot hold up the stop
- Cleanup retries removing the orchestrator for at most 10s, cancelling a statement still running, then gives up and leaves the rest to stale recovery; local lifecycle state and process listeners are reset in a `finally`
- Runs the internal event dispatch worker only when the conductor has `events` configured. It builds it and the default worker with `conductor.buildWorker()` (also behind `createWorker()`), so every worker gets the conductor's context, telemetry and clock; middleware does not wrap the internal queue
- One queue = one codebase: every orchestrator polling a queue runs the same task set, so worker registration owns the whole queue and replaces its cron schedules and trigger subscriptions

**Reading executions**
- `conductor.getExecution()` and `listExecutions()` return each execution's `key`, `payload`, `state` (typed by the task's state when given one), `metadata` (typed by the conductor's metadata schema), `waitingStepKey` (`waiting_step_key` of an unclaimed open execution: the wait it is suspended at, `pgconductor.idle` for an idle actor, null while it runs, sleeps or after it ended) and `listens` (`listensOf()` in the query builder: listen names in `(created_at, id)` order through the subscriptions' `(execution_id, step_key)` index; an ended execution has none, see Custom Events). `listExecutions` selects its page in a materialized CTE and reads listens only for it, so the offset skips no lookups and the page keeps the plan it has on its own. `ctx.setState()` writes `state` at once, fenced by the claim token like `saveStep`, and not memoized; `signalWithStart({ state })` sets it only on insert. `listExecutions` (`buildListExecutions`) reads one task's executions by payload (`where`) and metadata (`metadata`) containment and, with `open`, only non-terminal ones, through a partial index on `(task_key, queue, created_at, id)` where `completed_at is null and failed_at is null`; the containments filter its rows, with no index of their own
- `getSteps(executionId, { limit })` (`buildGetSteps`) returns `{ count, recent }`: how many steps the execution saved and the keys of the last `limit` (default 10), newest last. It reads all of the execution's steps through their primary key, so execution reads leave steps out
- A task definition's `state` (a Standard Schema in `defineTask()`, a type in `DefineTask`, read by `InferState`) types `ctx.state` and the state arguments and results; without one, state is `Payload`. State is validated in TypeScript where it enters, not in SQL: `ctx.setState()` and `ctx.updateState()` with `Task.schemas.state`, `signalWithStart({ state })` (`conductor.` and `ctx.`) with `validateState()` against the catalog (`Task.taskDefinitions` for a context). An invalid state throws at the call site and writes nothing; the schema's output is written. Reads are not validated
- The state writes of an attempt (`setState()`, `updateState()`) are queued on the `TaskContext` and run one after another, so an `updateState()` callback sees the previous write's result. A callback that writes the state itself waits for itself

**DatabaseClient** (`database-client.ts`)
- All database access goes through this interface
- `createPool()` opens every pool made from `connectionString`. pg reads neither `max` nor `prepare` from the URL, so it does
- Queries are built in `query-builder.ts` or call SQL functions from the migration
- Example: `db.getExecutions()`, `db.returnExecutions()`, `db.invoke()`

### SQL

**Important**: All core logic lives in Postgres. The TypeScript layer is intentionally thin - it validates input and orchestrates calls via `DatabaseClient`.

- Claiming (`buildGetExecutions`) and settlement (`buildReturnExecutions`) are single statements in `query-builder.ts`
- A claim reads one queue, whose name is inlined as a literal (`queueLiteral()`) for the same reason as in settlement: a cached plan then covers one partition
- Settlement settles executions of one queue (`returnExecutions` takes the worker's `queueName`) and narrows every reference to the executions table to its partition. The queue is inlined as a literal, because a cached generic plan prunes partitions only by constants: each queue gets its own prepared statement, planned once per connection, whatever the number of queues. Reads of executions in other queues (waiting parents) run in functions called only when a settled execution has a parent: `_private_complete_children()` wakes the parents of completed children and returns the children no parent waits on, `_private_fail_waiting_parents()` fails waiting ancestors. Their statements reach every partition, so they force generic plans, made once per connection, and look rows up by arrays of ids to stay on indexes. `_private_lock_notifying()` and `_private_notified_executions()` do the same, with sequential scans off, so a plan made while the tables were small stays on indexes as they grow; the latter is plpgsql, because Postgres before 18 plans a sql function on every call, and `stable`, because a volatile one would see rows committed after its caller's snapshot. The first two read with fresh snapshots, so they come first in `writes`. A new reference to executions in settlement must be narrowed to the queue or go into such a function
- Settlement finds its rows by id. It compares `locked_by` as `(e.locked_by = …) is true` (`owned`), which no index serves: through the `locked_by` index every write would visit all rows the orchestrator holds, and all it settled since the oldest open snapshot. The conditions `e.id = any(array(select …))` repeat a join on the id, so that the planner expects few rows and does not scan a small partition. `settlement-lookup.test.ts` counts the scans
- SQL functions in the migration: `invoke()`, `invoke_batch()`, `cancel_execution()`, `_private_signal_settled()`, `signal_execution()`, `signal_execution_by_key()`, `signal_with_start()`, `emit_event()`, `drop_queue()`, `_private_register_worker()`, `_private_current_time()`, `_private_portable_uuidv7()`, ...

### Key Design Patterns

**Hangup/Resume**
- When a task calls `ctx.sleep()`, `ctx.invokeAndWait()` or `ctx.waitForEvent()`, the worker aborts the task
- The execution remains in the database with updated `run_at` or `waiting_on_execution_id`
- Worker polls and resumes execution when ready
- Steps provide memoization across hangups

**Step Memoization**
- `ctx.step(name, fn)` checks if step exists in database before executing
- If exists, returns cached result
- If not, executes fn and saves result
- Claims return `has_steps` (whether the execution has any saved step). Without any, `ctx.step()` skips the read for keys the attempt has not saved yet; a key another writer stored meanwhile still wins, because `saveStep` returns the stored result on conflict. `ctx.invoke()` skips it too, because `startExecution` reads the step again under the row lock. `has_steps` comes from the claim's snapshot and can be stale, so a method whose write does not recheck the step (`invokeAndWait()`, `sleep()`) must read it
- `TaskContext` reads steps through `StepReader.load()` (`step-reader.ts`), one per attempt. The first 10 steps an attempt finds are read one by one. Then it lists the keys and stored sizes of the steps saved after the last one (`buildListSteps`, up to 2000) and reads those in pages by primary key (`buildLoadSteps`) as the handler asks for them. Listing scans the execution's whole history, so it is refused for more than 500 steps per step found since the last list. A page grows to 4 times what was used of the last one; at most 256 KB of json text is held for steps not asked for, and results over 64 KB are read when asked for. If listing or a page fails, the attempt reads its steps one by one
- The reader answers from memory only with results it read. A key it does not have is always read from the database, never answered from `has_steps` or the list: other writers store steps during an attempt, and `invokeAndWait()` and `sleep()` do not recheck. A key whose stored value can change must not be read through it
- A saved result is never recomputed. A step is at least once around `fn`: an attempt that ends after `fn`'s side effect but before the save runs `fn` again, so docs recommend idempotency keys for external side effects
- Handlers replay from the start on every retry and resume; only memoized operations are skipped

**Cascade Failures**
- When a child fails permanently (attempts >= max_attempts), its parent fails too
- Implemented by `_private_fail_waiting_parents()`, which settlement calls for the `permanently_failed_children` that have a parent
- Parent receives error like "Child execution failed: <child_error>"

**Claims and Retries**
- Every claim sets a fresh `claim_token`. Settlement, `saveStep`, `registerEventWait` and `clearWaitingState` require it alongside `locked_by`, so a retried or late request from an earlier claim by the same orchestrator cannot modify a newer claim
- `DatabaseClient.query()` retries connection errors only when called with a `signal`, and a connection error is ambiguous: the statement may have committed. Only methods whose statement can run again without a second effect take a signal; `invoke`, `invokeBatch`, `signalWithStart` and `scheduleCronExecution` do not. `getExecutions` and the periodic heartbeat are called without one and never retried; a failed poll or heartbeat is followed by the next one
- `Connections.closeSilent(since)` closes the pool's connections on which nothing arrived since then (`heardAt`; one never heard counts as silent). It ends running statements called with a `signal` or `repeatable` (only `getExecutions`), which fail like on a lost connection, so they run again or, for a claim, the next generation follows; the statement given up on may still commit. Other statements and the app's own on its pool are left alone. Idle connections are closed at once, and any silent one the pool still hands out, when a statement gets it. A discarded connection needs its socket destroyed: pg-pool wakes waiting callers only once it closed
- Writes from a running execution that start or signal another one are replay-safe by memoizing in the same statement: `startExecution` (`ctx.invoke()`), `signalWithStartStep` (`ctx.signalWithStart()`) and `_private_schedule_next_occurrence` (the next cron occurrence, stored under the `pgconductor.next-occurrence` step) lock the claimed row, return or skip when the step key is stored, and otherwise write and store it
- Each worker tracks the claim token of every execution it holds (claimed and not yet settled) and removes an entry only for the token of the attempt that settled or suspended, so a late acknowledgement of an earlier attempt cannot drop a newer claim
- A claim whose response was lost is released by the worker's next claim: the claim statement releases rows of its queue locked by its orchestrator that the worker does not hold (`held` in `getExecutions`) and that an earlier claim statement claimed. Every claim statement carries the worker's next `generation` and stores it in `claim_generation` of the rows it claims; it releases only rows with a lower one. A claim statement the worker gave up on (a connection error) may still commit after later ones, with the held list it was sent with, so without the generation it would release an execution the worker claimed since and still runs. The counter lives on the `Worker`, which an orchestrator keeps for its lifetime
- A claim locks its owner row (`for key share`) and claims nothing when the row is gone. It takes the lock only when its snapshot has an execution to claim or release, so an idle poll writes nothing (no transaction id, no WAL), and before it locks any execution, the order `_private_remove_orchestrators()` uses: a claim that waits for its owner row while holding executions deadlocks with a recovery. Every write of the statement needs the row of `claim_clock`, which is empty without the lock, so what a poll reads without claiming (signals of running executions, `due_in_ms`) takes the time from `clock`. `_private_remove_orchestrators()` deletes owners first, which waits for claims in flight, and releases their executions in a second statement whose snapshot includes those claims. Direct `getExecutions` callers need a registered orchestrator (`registerOrchestrator`; tests use `db.registerOrchestrator()`)
- `lib/connections.ts` is all that talks to node-postgres, on a pool or, inside a caller's transaction, on its one `client`; `lib/sql.ts` builds statements and runs nothing. A named prepared statement per text and connection keeps Postgres's plans (`prepare: false` turns that off); one a schema change or a pooler outdated runs again unprepared, and its connection is closed. A connection is also closed after an error that ends it (`endsConnection()`), and after any of pg's own errors, since its statement may still run (the app's `query_timeout`). Those about a lost or late connection have no `code` and get `CONNECTION_CLOSED` or `CONNECT_TIMEOUT`, so retries see them; others, such as a missing password, fail at once. Results are read with `lib/statement-types.ts`, whatever the app sets with `types.setTypeParser()`: list a type there before a statement returns it as anything but text. `transaction()` throws on a caller's `client`, whose transaction it would commit. The connect timeout is set on the client (`timedClient()`), because on a pool it also bounds the wait for a free connection. Every connection of the pool is listened to from its `connect` event on: Postgres can end one in the packet that opens it. `close()` ends running and waiting calls at once with `CONNECTION_ENDED`, which is not retried
- pg sends `undefined` as null, so `sql` refuses it. An array is a Postgres array: JSON goes through `sql.json()`
- `QueryMethodOptions.deadline` bounds a statement: when it aborts, `query()` rejects with its reason at once and cancels the running statement, a transaction's too, by closing its connection after a cancel request (`lib/cancel-statement.ts`), so the request cannot reach a later statement, and does not retry. `getExecutionResult()`, which `conductor.waitForResult()` polls often, cancels only a read still running a second later (`cancelAfterMs`), so a wait that times out rarely costs a connection. `signal` alone only ends retries and never cancels a running statement
- Retries back off to at most 5s plus jitter, so a flush that failed through an outage does not hold up its worker long after it; the number of connections bounds what replicas send to a database that is starting

**Middleware**
- `Conductor.create({ middleware })` wraps every attempt of non-batch, non-internal tasks in `worker.ts`
- `next(added)` merges `added` into the attempt's `TaskContext` and resolves on suspension too; the worker's outer race against the abort promise keeps a suspension from becoming a result or failure

**Cancel With Parent**
- `cancel_with_parent` on a child row links it to `parent_execution_id` without a waiting edge
- `_private_cancel_linked_children()` cancels the linked children of ended executions, each with the reason its parent ended with: `_private_cancel_simple_executions()` ends the simple ones as a set (those `cancel_execution()` would lock and end alone: waiting on no execution, awaited by none, no result waiters, no `onSettled`; its own linked children aside), and `cancel_execution()` the others one by one. It then does the same with the linked children of the pending ones it ended, level by level, so a deep tree nests no calls. The set step locks with `skip locked`, reads whether a child is simple under its lock, and releases the others before `cancel_execution()` may wait for a lock. What ends an execution in `cancel_execution()` must be repeated there, and a new way for one execution to depend on another must make it not simple. Every path that ends an execution calls it after its own writes: `cancel_execution()` for every row it failed, settlement for `terminal_failures` (permanent failures, cancellations and failed waiting ancestors) and for `orphaned_children` (a completed child no parent waits on any more: its result is discarded and it fails). A timed-out `invokeAndWait` (`clearWaitingState`) cancels the awaited child with `cancel_execution()`
- `cancel_execution()` on a pending execution fails it with the executions it waits on and cancels their linked children; a running execution only gets the flag, and its settlement cascades
- The cascade reads the graph with fresh snapshots, so it finds children started or suspended while the caller waited for a lock. Settlement calls it in the main query after the `writes` CTE, which runs every write of the statement to completion, so it sees a linked child settled in the same batch in its new state (a retried, sleeping or suspended child is cancelled; a completed one stays completed) and writes no row the statement writes later. A new write CTE in settlement must be added to `writes`

**Lock Order**
- An awaited execution is locked before the executions waiting on it (`waiting_on_execution_id` and `result_waiters`): settlement locks its claimed rows, then waiting parents, failed ancestors (child first) and result waiters; `clearWaitingState` cancels the child before it clears the parent
- A parent is locked before its linked children: the cascade runs after the writes of the path that ended the parent
- `cancel_execution()` and `_private_register_event_race()` lock their whole set at once with `_private_lock_executions()`: `for update nowait`, and when a row is busy, it waits for each row alone in a subtransaction it rolls back, then tries again. They never wait while holding part of the set, so its order does not matter. `cancel_execution()` includes the linked subtree of the rows it fails, so its calls for linked children find their locks held
- Queue configuration: registration and `drop_queue()` lock queue rows in name order before tasks and subscriptions
- A new queue's partition is created on its own and attached (`_private_manage_queue_partition()`), never with `create table … partition of`, whose access exclusive lock on `_private_executions` waits for every open transaction that touched it while all claims and invokes wait behind it. Attaching still takes a share row exclusive lock on the tables with a foreign key to `_private_executions`, which waits for open transactions that wrote to them. So the trigger locks them itself, in the order transactions write to them (signals, subscriptions, steps; a new table with such a foreign key must be added), waits at most 200 ms (`lock_timeout`, until the transaction ends), and on a timeout releases them and tries again every 0.8 s for 10 s; then the registration fails with `55P03` and `DatabaseClient` retries it. `drop_queue()` still detaches with an access exclusive lock
- A signal locks only the signalled execution: `_private_store_signal()` resolves its signal branches and wakes it under the row lock the sender holds
- A settled execution is locked before its `onSettled` target, like an awaited execution before its waiters: `_private_signal_settled()` runs after the writes of the path that ended it and locks targets one at a time in `(queue, task, key)` order. It takes no key lock (`_private_lock_key()`), since `signal_with_start()` takes the key lock before rows
- When the execution it notifies (result waiter or `onSettled` target) is its linked parent, the last two rules would cross, so an ending execution is locked together with the executions it notifies (`_private_notified_executions()`), all at once with `_private_lock_executions()`: settlement does so first (`notifying`, `_private_lock_notifying()`) for claimed rows that are children (`parent_execution_id`) or have result waiters or `onSettled`, together with the waiting ancestors a failure fails and the executions those notify, and `cancel_execution()` adds them to its set. Locking them later finds them held. Check with `formal/cancellation`

**Cron Schedules**
- A claimed occurrence inserts its successor before its payload is validated and the handler runs, so an invalid payload fails the occurrence and not the schedule, through `_private_schedule_next_occurrence()`: it takes a share lock on the queue row, then inserts only if the occurrence is still claimed and not cancelled, and no occurrence of its schedule with a later scheduled time (the dedupe key's timestamp) is still live, which means the schedule was replaced. The successor copies payload, priority, group and metadata
- Removing schedules (registration, `_private_unschedule()`) holds the queue row lock and deletes pending occurrences that never ran, then calls `cancel_execution()` for every live occurrence left in one statement, which sees occurrences claimed while the delete ran: it locks and re-reads each, so it fails a suspended or released one and flags a running one (two statements, one for available and one for claimed rows, miss an occurrence released between them). Replacing a dynamic schedule (`_private_schedule()`, `ctx.schedule()`) holds it too, locks the schedule's live occurrences and deletes pending occurrences that never ran in a later statement. An occurrence ran when it has a step: it stores its successor (`pgconductor.next-occurrence`) before the handler starts. Deleting one that ran would cascade its steps and leave its waits and `cancelWithParent` children behind
- The caller computes a schedule's first slot (`nextCronOccurrence()`) before the statement runs, so the slot may have come due and its occurrence been claimed meanwhile. Registration then changes nothing and returns the dedupe keys of slots whose occurrence was claimed, ran or ended; `_private_schedule()` returns false when an occurrence of the schedule at that slot or later was. The worker and `ctx.schedule()` retry with the next slot (`MAX_SLOT_RETRIES`). Upserting such an occurrence would move it to the new definition and delete its successor (registration), or leave the old chain running (replacement)
- Ended occurrences pile up until retention removes them, so no schedule statement may read them: live occurrences are found through the partial index on `(task_key, split_part(dedupe_key, '::', 2))` for `cron_expression is not null and completed_at is null and failed_at is null` (repeat all three; `is_available` alone does not prove it), and `_private_schedule()` finds taken slots with a range on `dedupe_key` in its unique index
- Occurrences of a dynamic schedule (`dynamic::` dedupe keys) run as `pgconductor.invoke` events with their payload, so it is validated like an invocation; static cron triggers run as an event named after the trigger, without payload

**Unregistered Tasks**
- Registration clears `unregistered_at` on the tasks it registers and sets it on the queue's other task rows (task rows are never deleted, except by `drop_queue()`)
- The maintenance task fails available executions (pending, sleeping, suspended, idle actors) whose task has `unregistered_at` older than a day, or has no row and was created more than a day ago, with `task <key> is not registered on queue <queue>`. The day covers a rolling deploy and its rollback (`UNREGISTERED_GRACE_DAYS`)
- It never claims executions of the tasks its own worker runs (`taskKeys`, the keys of the maintenance context's `tasks`): whichever registration runs last sets `unregistered_at`, so an old replica restarting during a deploy marks the new version's tasks although the new version still runs them
- `failUnregisteredExecutions` claims them for a random claimant and settles them as `permanently_failed` with `buildReturnExecutions` in one transaction, so they take the normal terminal path (dead letters, result waiters, waiting ancestors, linked children, deleting subscriptions, which ends listens and frees actor keys) and nothing else sees the claim. Settlement's `task_configs` has one row per task key of the results, left-joined to the task rows, and `_private_fail_waiting_parents()` left-joins them too, so executions and ancestors of tasks without a row fail (kept, not dead-lettered)
- Failing a suspended workflow does not end the child it waits on; when that child completes, no parent waits on it and it fails as an orphan

**Migrations**
- `SchemaManager.ensureLatest()` applies each missing migration in its own transaction under the `pgconductor:migrations` advisory lock. Migration 0 creates the ledger (`schema_migrations`), so it is repeatable and its ledger row is inserted `on conflict do nothing`; later migrations check the ledger under the lock
- A process that finds the lock busy waits (100 ms, doubling up to 2 s, from 100 ms again after progress) and reads the installed version before it tries the lock again. The read needs no lock, so processes starting together do not find it busy because of each other, and one that meanwhile became older than the database refuses to start
- A migration that locks a table running orchestrators use sets `set local lock_timeout` first: `applyMigration()` reports `busy` for `lock_not_available`, so `ensureLatest()` waits and tries again instead of holding up every statement queued behind the lock
- A database newer than the code makes `conductor.ensureInstalled()` throw and an orchestrator refuse to start
- A breaking migration (`--!breaking`) signals older orchestrators to shut down and waits until none is registered (at most 4h). It signals them on every poll of the wait (`sweepOrchestrators`), so an older orchestrator that registers meanwhile (restarted by its platform) is signalled too. `SchemaManager` logs through the conductor's logger. Its transaction then locks `_private_orchestrators` in share mode and is admitted only if still none is registered, so an older orchestrator registering concurrently waits for the commit, and `registerOrchestrator` then reports `newer_migration_detected`

**Queue Stats**
- `pgconductor.queue_stats` counts per queue from the partial indexes (open executions, active concurrency, `failed_at`), so its cost grows with unfinished executions, not history. A read of available executions that includes `run_at = 'infinity'` (this view, `buildClaimUnregisteredExecutions`) must spell out `locked_at is null and completed_at is null and failed_at is null`: the `is_available` indexes require `run_at < 'infinity'`, and the planner does not match the generated column to the open-executions index, so filtering on `is_available` scans the whole partition. It reads the time once in a materialized CTE and compares `failed_at` against a scalar subquery: a volatile `_private_current_time()` in a filter runs per row, and a joined time is no index condition
- Available executions not yet due are `idle` when they are idle actors (`waiting_step_key = 'pgconductor.idle'`, often at `run_at = 'infinity'`) and `suspended` otherwise; a due idle actor counts as `ready`. A new kind of parked execution must be split out the same way, or it inflates `suspended`

**Vacuum**
- Every claim and settlement is a non-HOT update (both change indexed columns or the `is_available` predicate), so each execution leaves at least two dead tuples; a held MVCC horizon slows claims far more than autovacuum settings do. `docs/content/scaling/database-health.md` has the monitoring queries (no views: they are plain catalog queries)

**Infinity Pattern**
- Postgres `'infinity'::timestamptz` for indefinite waiting
- Used when `ctx.invokeAndWait()` is called without timeout
- Parent waits forever until child completes

**Durations and Child Timeouts**
- Every duration argument (`ctx.sleep()`, wait and child timeouts, `conductor.waitForResult()`) is a `DurationInput` read with `parseDuration()`: numbers are milliseconds, and `0` means zero, never infinity. Config fields named `...Ms` stay numbers
- An `invokeAndWait` step stores `{status: 'completed', result}` (settlement) or `{status: 'timed_out'}` (`clearWaitingState`, which memoizes the timeout when the parent resumes at the step's `waiting_step_key` without a result), so a replay after a caught timeout throws it again

**Dedupe Keys**
- The unique index on `(task_key, dedupe_key, queue)` covers only rows with `singleton_on is null`, so its conflict targets and lookups by `dedupe_key` need `singleton_on is null` to use it
- A held `dedupe_key` never starts a second execution: an ordinary `invoke()` updates the payload and options of the execution holding it, and returns a claimed one as it is. `ctx.invoke()` (`startExecution`) changes nothing in any state
- Throttled and debounced rows set `singleton_on` to their slot and are unique per `(task_key, singleton_on, dedupe_key, queue)` while non-terminal. Ordinary invokes never update them. A debounced invoke whose slot's execution already runs starts one in the slot after it, so its payload is never lost

**Priority**
- A child of `ctx.invokeAndWait()` gets its parent's priority on any queue, unless `priority` sets its own (`inserted_children` in settlement); `ctx.invoke()` children default to `0`
- A child and a woken parent get `run_at = now`, so they queue behind older ready work of their priority. Backdating `run_at` to keep the workflow's place inflates `oldest_ready_age` and makes bursts of workflows finish later at the default poll interval: the last chains run alone, one poll per transition

**Execution Metadata**
- `metadata jsonb` on `_private_executions` follows the same paths as `trace_context`: event → triggered executions, parent → child, terminal failure → dead-letter delivery, cron occurrence → next occurrence; `trace_context` also goes to signals (see Signals)
- `TaskContext` passes its metadata explicitly to `ctx.invoke`, `ctx.invokeAndWait` and `ctx.signalWithStart` children, `ctx.emit` and `ctx.schedule`. All take a `metadata` override, resolved and validated by `childMetadata()`; `ctx.schedule` stores it on the occurrence, and each occurrence copies it to the next
- `pgconductor._private_check_metadata()` enforces the 8 KB limit where metadata enters (`invoke()`, `emit_event()`, and `ctx.invokeAndWait` overrides before hang-up, so settlement never fails on size)

**Custom Events**
- An emitted event is an execution of the internal `pgconductor.event-dispatch` task on the `pgconductor.internal` queue; its id is the event id and there is no separate event table
- `DatabaseClient.emitEvent` generates the event id once per call, so a retry after a lost response finds the stored event instead of emitting it twice
- `emit(..., { dedupe_key })` stores the json array text `["<event name>", "<dedupe_key>"]` as the dispatch execution's `dedupe_key`, so no colon in a name or key can make two pairs collide; a repeated key emits nothing and returns the original event id. Completed dispatches are kept for `Conductor.create({ eventRetention })`, one day by default (the dispatch task's `removeOnComplete`), so keys are remembered until maintenance of the internal queue removes them
- `conductor.getEvent()`, `listEvents()` and `countEvents()` read kept dispatch executions (`buildGetEvent`, `buildListEvents`, `buildCountEvents`). Two partial indexes cover only `task_key = 'pgconductor.event-dispatch'`: `(payload->>'eventKey', created_at, id)` and a `jsonb_path_ops` GIN on `payload->'payload'`; the queries inline the queue and task key as literals so a generic plan still prunes to the internal partition and proves the partial predicate. `after`/`before` cursors compare `(created_at, id)`
- The dispatcher matches subscriptions and inserts one delivery execution per matching subscription in a single statement; deliveries carry `subscription_id` and `parent_execution_id` (the event). Claims return `parent_execution_id`, and a delivery's handler gets it as `event.id`
- Worker registration syncs a queue's trigger subscriptions; ids derive from the definition, so unchanged subscriptions keep their identity. Each trigger filter is compiled once into typed rows in `_private_event_filter_terms` (fields are ANDed, alternatives within a field are ORed)
- Fan-out is at-least-once: a retried dispatch re-evaluates current subscriptions, and a unique index deduplicates existing deliveries
- Event waits are `execution_wait` subscriptions keyed by `(execution_id, step_key)`. Dispatch stores the first matching event as the step result and wakes the execution only if it is suspended at an event wait (`waiting_step_key`), which may be at another of its subscriptions; `ctx.subscribe()` registers without suspending, so events matched while the execution runs are kept for the later wait
- Listens (`ctx.listen()`) are `execution_listen` subscriptions with `step_key` `pgconductor.listen:<name>`, put by `_private_put_listens()` (also from `signal_with_start()` on insert), which keeps a listen whose event, terms and `exclusive` are unchanged so its `created_at` stays. Dispatch matches them like waits, only for events created after the listen and executions still open, and returns them; `dispatchCustomEvents` stores them as signals named after the event (signal id = event id) with `_private_deliver_listens()` in a second statement, which locks the listening executions with `_private_lock_executions()`, so dispatch never holds the waiting executions' locks while waiting for listeners. The first statement returns only the ids and listen names of a delivery; the second reads the event's key, payload and trace from the dispatch execution with a left join, so a delivery whose event row is gone fails on the signal's not-null name instead of counting its listener as ended. A task trigger with `unlistened` gets no delivery for an event that matched a listen of an open execution: dispatch returns it (`unlistened` of the result, the `deferred` candidates) and `_private_deliver_listens()` inserts it, under the listeners' locks, only when all of them ended meanwhile. Delivering to an open listener stores the `pgconductor.listened` step on the dispatch execution, and an event with that step gets no `unlistened` delivery on a retry, so an event reaches its listeners or its `unlistened` triggers, not both. Dispatch and `conductor.listListeners()` share the matching CTEs (`QueryBuilder.matchSubscriptions()`, over a `sources` CTE), so a listener the query finds is one dispatch delivers to; its entries name the matching listens `matched`, so `listens` means all of an execution's listens everywhere. Claims return each execution's listens for `ctx.listens`, and `_private_set_listens()` returns them after a change (null when the claim is not held); `TaskContext` runs its listen writes one at a time, so `ctx.listens` is the last list returned
- Waits and listens end with their execution: every path that ends one deletes all its subscriptions by `execution_id` (settlement's `cleaned_terminal_subscriptions`, also for orphaned children; `cancel_execution()`, already when it flags a running execution; `_private_fail_waiting_parents()`), and removed rows cascade. A new path that ends executions must do the same
- An exclusive listen (`exclusive` on the subscription) holds its name among the open executions of the task through the partial unique index on `(task_key, queue, step_key) where kind = 'execution_listen' and exclusive`. `_private_put_listens()` inserts with `on conflict do nothing` on it, which waits for a concurrent insert of the name, and raises `PGC02` with `{listen, execution_id}` of the holder as detail when the name is held (it inserts again if the holder ended meanwhile). The exception rolls back the whole statement, so `signal_with_start()` starts nothing and `_private_set_listens()` changes nothing. It puts listens in name order, so two calls waiting on each other's names cannot deadlock. `DatabaseClient.query()` turns `PGC02` into a `ListenHeldError` (`listen`, `heldBy`) without logging or retrying
- A delivery carries the names of the listens the event matched: the dispatch's `listens` CTE groups matches per `(event, execution)` with `array_agg` of the names, `_private_deliver_listens()` passes them to `_private_store_signal(p_listens)`, which stores them in `_private_execution_signals.listens`, and claims and polls return them, so `SignalInbox` passes `{ id, name, listens }` to handlers (`listens` is empty for other signals)
- `ctx.waitForAny()` suspends at its own step key over existing `ctx.subscribe()` subscriptions; dispatch stores branch events under their own keys as usual. `_private_register_event_race` picks the winner (earliest stored, then branch order), caches it under the waitForAny key and removes and closes all branch subscriptions

**Result Waits**
- `{ execution: id }` branches of `ctx.waitForAny()` are `execution_wait` subscriptions with `awaited_execution_id` set and no event key, so race, timeout and cleanup work as for event waits. `ctx.waitForResult()` is a `waitForAny()` with one such branch
- `_private_register_event_race` locks awaited executions, all at once, before the waiter (the order settlement uses), stores the outcome of a settled one at once, and otherwise appends `{execution_id, queue, step_key}` to the awaited row's `result_waiters`. Only the first call registers a branch: one with a subscription gets its outcome from the path that ends the execution
- Deadlines compare against the time the outcome settles: `_private_resolve_result_waits` stores no outcome after its subscription's `expires_at`, so a wait whose waiter resumes late still times out
- A race keeps its deadline on its branch subscriptions, so `_private_register_event_race` raises when it has neither a winner nor an open subscription (no branches, or only branches closed by an earlier race)
- Every path that ends an execution (settlement's `resolved_result_waits`, `cancel_execution()`, `clearWaitingState`, and removing pending schedule executions) also sends its `onSettled` signal (see On Settled), and reads `result_waiters` from the locked or deleted row, like `signal_count`, so a wait registered after its snapshot is not missed. It passes the waits with their outcomes to `_private_resolve_result_waits`, which stores `{status: 'resolved', outcome}` under each wait's step key and wakes a waiter suspended at a wait, like dispatch does. A new path that ends or removes executions must do the same; `drop_queue()` does not
- `_private_resolve_result_waits` wakes suspended waiters with its own update, which runs before the data-modifying CTEs of the calling statement. A statement that also updates or deletes a suspended execution must exclude it from the waits it passes, or the later update of that row fails or is lost
- A race that settles removes its entries from the `result_waiters` of awaited executions still running, so timeouts and lost races do not accumulate entries
- The delivery is a plpgsql function called only when a settled execution has waiters, so settlement does not plan its references to executions of other queues
- Waiting creates no parent link: a failed or cancelled execution never fails its waiter, and timeouts or cancelling the waiter leave it running. An unknown execution raises at registration

**On Settled**
- `on_settled jsonb` on `_private_executions` holds what happens when the execution settles for good, one field per kind; the only kind is `{"signal": {task_key, queue, key}}`, from `onSettled: { signal: { task, key } }` of `conductor.invoke()` (`p_on_settled` of `invoke()`, `on_settled` of `execution_spec` for `invoke_batch()`) and `ctx.invoke()` (`startExecution`). It is set only by the insert that starts the execution: upserts on an existing `dedupe_key` (and debounce) keep the row's own, like `cancel_with_parent`
- `_private_signal_settled()` takes `[{execution_id, task_key, on_settled, status, result, error, trace_context}]` and stores a `pgconductor.settled` signal (`{executionId, taskKey, status, result, error}`, status `completed`, `failed` or `cancelled`, the settled execution's trace) with id `pgconductor.settled:<execution id>` in the open execution holding the target key, under its row lock, like `signal_execution_by_key()`; a key no open execution holds gets nothing and nothing starts. The id makes it at most once per execution, whichever paths race to end it
- Every path that ends an execution sends it, with what it ends the execution with, read from the locked or deleted row like `result_waiters`: settlement (completed and orphaned `completed_results`, `permanently_failed_children`, which covers cancellations and unregistered tasks, and `failed_parents`, whose function returns `on_settled`), `cancel_execution()` for every pending row it fails, and removing pending schedule executions. Cancelling a running execution only flags it; its settlement sends it. Idle, retried, released and suspended results send nothing. A new path that ends executions must do the same; `drop_queue()` does not
- Settlement calls it in the main query after `writes`, beside the cancel cascade, in subqueries correlated to the write count: the target may be in the same batch (an actor and the run it started on one queue), so it must see that row's settlement (an actor that went idle is woken) and must not update a row a later CTE updates. Other paths call it in a statement after their own writes. The function is plpgsql and called only when an entry has `on_settled`, so settlement does not plan its reads of targets in other queues
- A signal name `pgconductor.settled` needs no declaration: `SignalPayload` types it as `SettledSignal` unless the task declares it, and receivers without a schema for it take the payload as it is
- `ctx.onSettled(handler)` is the receiving side: it registers the `pgconductor.settled` handler like `ctx.onSignal(SETTLED_SIGNAL, handler)`, but checks the payload with `parseSettledSignal()` instead of the task's schemas; a payload that is no `SettledSignal` is logged and counts as delivered. Both register the same name, so registering both throws. `SETTLED_SIGNAL` stays exported for `ctx.waitForAny({ signal })` branches

**Signals**
- `_private_execution_signals` stores one row per `(execution_id, id)`; `seq` orders delivery and `delivered_at` is set when a `ctx.onSignal` handler returned (at least once per id)
- A signal stores the trace of its sender in `trace_context`: `signal_execution()`, `signal_execution_by_key()` and `signal_with_start()` take it from `conductor.signal()`, `ctx.sendSignal()` and `signalWithStart()`, and `_private_deliver_listens()` passes the event's (the dispatch execution's `trace_context`). Claims and polls return it, and the worker runs each `ctx.onSignal` handler in a `signal <name>` span (`Telemetry.signal()`, through `SignalInboxOptions.run`) that is a child of that trace and links to the activation's process span, so the work a signal causes stays in the trace of what sent it; without one, the span is a child of the activation
- Senders lock the execution row and increment `_private_executions.signal_count`. Settlement reads `signal_count` from its locked row, which is newer than its snapshot: a completion whose count exceeds the signals it can see, or that has undelivered signals for names the attempt listened for (`signal_names` in the result), is re-queued instead of completed. A signal is stored and counted in one transaction and never deleted while its execution exists, so the signals settlement can see are the `signal_count` of an unlocked read of the same row (its snapshot value); settlement compares the two instead of counting the signal history, which grows without bound for a long-lived actor
- Claiming an execution reads its undelivered signals under the row lock senders take, so signals stored later have a higher `seq` and later claims read them with `seq > after_seq`. Signal reads and acknowledgements are fenced by the claim token. `SignalInbox` delivers in `seq` order and skips a signal whose name has no handler yet; it stays undelivered, so settlement re-queues if a handler for it registers later. On completion the worker drains the inbox (`close({ drain: true })`): signals already read are delivered before settling, and only ones stored after the last read re-queue
- A delivery failure (a throwing `ctx.onSignal` handler or a failed acknowledgement) aborts the attempt as `signal-failed`, except after the worker signal aborted: stopping ends acknowledgement retries, so the handler keeps its slot and the attempt is released once it returns
- Re-queues are unbounded by design: each needs a signal stored after the previous attempt started, which the next attempt receives at claim time, so an execution re-runs only while signals keep arriving
- `key` on `_private_executions` with a partial unique index makes at most one non-terminal, non-cancelled execution per `(task_key, key, queue)`; `signal_with_start()` takes a transaction advisory lock on the key (`_private_lock_key()`), then signals the existing execution or inserts one. `signal_execution_by_key()` (`conductor.signal({ task, key })`, `ctx.sendSignal({ task, key })`) takes the same lock, so it waits for a `signal_with_start()` inserting the execution, then signals the open execution holding the key or returns false
- `conductor.getExecution({ task, key })` and `getExecution({ task, dedupeKey })` (`QueryBuilder.executionLookup()`) repeat the predicates of the partial unique indexes on `(task_key, key, queue)` and `(task_key, dedupe_key, queue)` (`singleton_on is null`), so they read through them
- Delayed signals (`conductor.signal(..., { at })`, `ctx.sendSignal(..., { at })`; `p_deliver_at` of `signal_execution()` and `signal_execution_by_key()`) store `deliver_at`; a time not after the current one stores null, which means due. A delayed signal still increments `signal_count` (settlement's guard against signals committed after its snapshot needs it), but `_private_store_signal()` neither resolves signal branches nor wakes at once: it moves `run_at` of an idle actor, or of an execution suspended at a wait with an unexpired signal branch for its name, to `least(run_at, deliver_at)`. Claims read only due signals. The running poll reads immediate signals after `after_seq` as before, and every due undelivered delayed signal whatever its seq, on every poll until delivered; `SignalInbox` skips ids it received and keeps `afterSeq` as the highest seq it received (an execution's signals are stored one at a time under its row lock, so every immediate one below it was read). Settlement's `signal_requeued` ignores delayed signals not yet due, and `updated_idle` sets `run_at` to the earlier of the alarm and the next undelivered delayed signal. A claim resolves the signal branches of the execution it claims with its due delayed signals, as `_private_store_signal()` does for one stored while it waits (`due_signal_branches` in `getExecutions`), so a handler that delivers the signal first does not take it from the wait. `_private_register_event_race` also lets a due delayed signal win a branch that already has a subscription, and suspends at the earlier of its deadline and the next delayed signal for a branch name
- Signals wake an execution only when it is an idle actor (see Actors), or suspended at a `ctx.waitForAny()` with a `{ signal: name }` branch for their name. Such a branch is an `execution_wait` subscription with `signal_name` set. `_private_register_event_race` resolves it at once with an undelivered signal of that name, or with the one whose handler is running (`SignalInbox.hold()` starts no handler from the `waitForAny()` call until the race registered, and passes the running one, so only signals handled before the call do not count); otherwise it subscribes. It holds the execution's row lock, as senders do, so `_private_store_signal()` sees the subscription of a signal stored later: it stores `{status: 'resolved', signal: {id, name, payload}}` under the branch's step key if the subscription has not expired and wakes the execution if suspended at a wait; registration stores the same for a signal it resolves at once. The payload is memoized with the winner, so a replay returns it. The branch does not consume the signal; handlers receive it as usual. `SignalBranch<T>` types the payload through a type-only symbol property, unchecked like `ctx.onSignal<T>()`
- A task definition's `signals` (Standard Schemas by name in `defineTask()`, types in `DefineTask`) type the payloads of those names: `InferSignals` (schema outputs) through `TaskContext`'s `Signals` parameter types `ctx.onSignal()` and unannotated signal branches of `ctx.waitForAny()` (`SignalPayload`); `InferSignalInputs` (schema inputs) through `TaskSignalMessage` types senders that name the task (`signal()`/`sendSignal()` to a `SignalTarget` `{ task, key }` or `{ task, id }`, `signalWithStart()`). Undeclared names stay `JsonValue`, so listens' event-named signals work. Payloads are checked in TypeScript, not in SQL, on both sides: `checkSignal()` checks the target's schema from the catalog (`Task.taskDefinitions` for a context) and throws before anything is stored; the payload is stored as sent. The receiver parses it with its own schemas (`Task.schemas.signals`, `TaskContextOptions.signalSchemas`, `parseSignalPayload()`): `ctx.onSignal()` wraps the handler, which gets the output, and a payload with issues is logged and returns without calling it, so it counts as delivered (throwing would fail every retry); `ctx.waitForAny()` parses a signal winner after the race and throws on issues, since the branch already won. `{ task, id }` passes `p_task_key`/`p_task_queue` to `signal_execution()`, which raises if the open execution belongs to another task. A bare execution id has no task, so it is neither typed nor checked when sent

**Actors**
- A task with `actor: true` completes only through `ctx.complete(result)`. A returning handler ends an activation: the worker closes the inbox without draining it and settles the result as `idle`, with `reschedule_in_ms` from `ctx.setAlarm()` (`infinity` without one). An actor cannot be batched
- Settlement (`updated_idle`) keeps the row non-terminal, so it still holds its key for `signal_with_start()`: it sets `attempts = 0`, `run_at` to the alarm and `waiting_step_key = 'pgconductor.idle'`. Idle results go through `signal_requeued` like completions, so undelivered signals for names the activation listened for start the next one at once
- `_private_store_signal()` wakes an unlocked execution at `pgconductor.idle` like one suspended at a resolved signal branch; claiming clears the marker. A signal of any name wakes it, so one the actor never listens for costs one activation
- `ctx.untilIdle(fn)` waits until the inbox is quiet (`SignalInbox.whenQuiet`: no handler running, every signal received handled) before each call of `fn`, and stops the inbox once `fn` resolved with no handler started meanwhile (`SignalInbox.started`) and the inbox still quiet (`stopIfQuiet`, synchronous after the check). So `fn` never runs while a handler is half done, and a handler must not wait for something only `fn` does. Signals read later are ignored and stay undelivered for settlement
- Steps are not cleared between activations
- `ctx.complete(result)` (any non-batch task) aborts the attempt with reason `completed` and hangs up; the worker validates the result like a returned one and settles it as `completed` with `final: true`, which `signal_requeued` skips, so undelivered signals neither re-queue nor re-open it. Completion then ends its listens and frees its key like any completion

### Task Configuration Options

```typescript
conductor.createTask(
  {
    name: "my-task",
    queue: "default",            // Queue name (default: "default")
    maxAttempts: 3,              // Max retry attempts before permanent failure (default: 3)
    timeoutMs: 60000,            // Abort ctx.signal and fail the attempt after this long
    window: ["09:00", "17:00"],  // Time window for execution [start, end]
    concurrency: 10,             // Max concurrent executions of this task
    batch: { size: 10, timeoutMs: 1000 }, // Process executions in batches
    removeOnComplete: { days: 7 },        // Retention
    actor: false,                // Sleep instead of completing (until ctx.complete()); signals and alarms wake it
  },
  { invocable: true },
  handler,
);
```

Worker settings (`pollIntervalMs`, `flushIntervalMs`, `concurrency`, ...) are configured per worker. Lower `pollIntervalMs` values (e.g., 100ms) are useful in tests for faster execution cycles.

## Formal Models

`formal/` holds TLA+ models of the promises above (one directory each), checked with everystate by `just verify` and in CI, where the slow models run in jobs of their own (`formal` in `pull_request.yml`). Each model lists its checks in `checks` (`<expected exit> <everystate args>`), including mutations that must fail, and its README maps every action to the function it stands for and names the commit it was last checked against. Each model's `covers` lists the SQL functions and TS methods it stands for; the CI drift check (`just verify-drift`) fails a PR that changes one of them without changing the model, unless a commit carries the trailer `Model-Unaffected: <model>`. When changing code a model describes, update the model and rerun it. See `formal/README.md`.

## Query Optimization Principles

Guidelines for SQL:

1. **Filter before joining**: Apply WHERE on small result sets before joining large tables
   ```sql
   -- Good: filter results first (0-1 rows), then join to find parent
   from results r
   where r.status = 'completed'
   join pgconductor._private_executions parent_e on parent_e.waiting_on_execution_id = r.execution_id
   ```

2. **Materialize expensive operations**: Use CTEs to compute once and reuse

3. **Prefer SQL functions with CTEs over plpgsql**: CTEs are declarative and easier to optimize

4. **Foreign keys**: Use cascading foreign keys for cold configuration and metadata tables. Avoid foreign keys on hot execution tables; maintain those relationships in SQL logic.

## Common Development Tasks

### Adding New Context Method

1. Add method to `TaskContext` class in `task-context.ts`
2. Implement using steps/database operations
3. Add integration test in `tests/integration/`
4. Update documentation in `docs/`

### Adding New SQL Function

1. Add the function in a new migration (see [Modifying Migrations](#modifying-migrations)); never in an existing one
2. Run `just build-migrations` to regenerate types
3. Add a wrapper in `database-client.ts`
4. Add tests

### Debugging Test Failures

Common issues:
- **Timing issues**: Use fake time instead of waiting (backoff schedule is 15s, 30s, 60s...)
- **Cascade failures**: Check the `permanently_failed_children` CTE and `_private_fail_waiting_parents()`
- **Infinite timestamps**: in a test's own queries, pg returns `infinity` as the number `Infinity`, not a `Date`

Inspect database state in tests:
```typescript
const rows = await db.sql`select * from pgconductor._private_executions`;
```

### Controlling Time in Tests

`pgconductor._private_current_time()` returns `clock_timestamp()` shifted by the `pgconductor.fake_offset` setting when set, so fake time keeps running from the time it was set to and rows written one after another get later times, as in production (event waits match only events created after their subscription). Test databases use a single connection (`max: 1`), so a session-level setting is seen by the test, conductor and workers alike:

```typescript
await db.clock.set(new Date("2024-01-01T12:00:00Z"));
await db.clock.advance("1h");
await db.clock.reset();
```

Useful for sleeps, timeouts, backoff schedules and time windows. Orchestrator liveness runs in real database time, so tests make an orchestrator stale by moving its `last_heartbeat_at` back (`now() - interval ...`), and orchestrators registered under fake time are not removed for it. That connection opens on a timer: under `vi.useFakeTimers()`, advance timers while the orchestrator starts (`startWithFakeTimers` in `orchestrator-cleanup.test.ts`). Tests that patch orchestrator statements on `conductor.db` set `conductor.db.withOwnConnection = () => conductor.db`. Fake time runs on, so assert timestamps with bounds, not exact values. Each test database is dropped afterwards, so fake time needs no cleanup. `db.client.setFakeTime()` sets the same setting but does not move the workers' clock.

Cron scheduling and time windows (worker fetch filtering, `ctx.step()` and `ctx.checkpoint()`) use the worker's `Clock` (`src/lib/clock.ts`): local time corrected by an offset sampled from the database when the worker starts and every 10 minutes. `Conductor.create({ clock })` replaces the local time. `db.clock` (`createTestClock(pool)` from `src/testing.ts`) sets `fake_offset` and applies the same offset in `now()`, so the sampled offset stays zero; pass `clock: db.clock` to the conductor and running workers follow `db.clock.set()` and `advance()`. Use `vi.setSystemTime()` only for code that reads `Date` directly. Without `vi.useFakeTimers()` it only fakes `Date` and timers keep running; `vi.useRealTimers()` restores it. `vi.useFakeTimers()` fakes timers and `Date` but not `setImmediate` or `process.nextTick`, which pg needs to hand over results (`fakeTimers` in `vitest.config.ts`).

## Development Environment

This project uses Node (LTS), pnpm for package management and Vitest for tests. `pnpm typecheck` and type-aware oxlint run on tsrs, the Rust port of the TypeScript checker (oxlint finds its `tsrs-lint` binary by itself); keep the `tsrs` and `typescript` versions in the catalog on the same TypeScript minor. The package builds with plain `tsc` (`tsconfig.build.json`, NodeNext), so relative imports in `src/` and `cli/` need a `.js` extension; `scripts/check-package.sh` packs the package and checks it from a Node consumer. Scripts that run TypeScript directly (`pnpm perf`, subprocess tests) use `tsx`, because the source uses parameter properties that Node's type stripping does not support.

### Code Quality

- **Console logs**: Always remove debug `console.log()` statements before committing
- **Tests**: Ensure all tests pass and clean up resources (database connections, fake time, etc.)
- **Type checking**: Always run both tests AND typecheck together:
  ```bash
  pnpm typecheck && pnpm test
  ```
**Format**: Ensure the code follows the formatting guidelines:
```bash
just format
```
**Linter**: Ensure the code does not emit any lint warnings:
```bash
just lint-fix
```

### Code Style Guidelines

**TypeScript**:
- **Array types**: Always use `T[]` syntax, never `Array<T>`
  ```typescript
  // ✅ Correct
  const tasks: Task[] = [];
  function process(items: string[]): number[] { }

  // ❌ Wrong
  const tasks: Array<Task> = [];
  function process(items: Array<string>): Array<number> { }
  ```
- always add AGENT=1 as an env var when running anything
- always use lower-case when writing SQL, also for keywords
- prefer || ofer ?? in typescript. good: runAtMs || null. bad: runAtMs ?? null
- NEVER use `as unknown` or `as any`
- never use `!` in typescript
- Always use "Postgres Conductor" when referring to this project
- Always use "Postgres" over "PostgreSQL"
