# Performance Benchmarks

Benchmark suite for measuring pgconductor performance.

## Running Benchmarks

```bash
# Run all benchmarks
pnpm perf

# Run specific category
pnpm perf throughput
pnpm perf scaling
pnpm perf concurrency

# Run specific scenario
pnpm perf throughput/simple-100

# Output as JSON
pnpm perf --json
```

## Available Benchmarks

### Throughput

- `throughput/simple-100` - 100 simple tasks with no steps
- `throughput/with-steps-100` - 100 tasks with step memoization

### Scaling

- `scaling/1-queue-1000` - 1000 tasks on single queue (measures lock contention)
- `scaling/4-queues-1000` - 1000 tasks distributed across 4 queues (partitioned)

### Concurrency

- `concurrency/no-limit-100` - 100 tasks with no task-level concurrency limit
- `concurrency/limit-10-100` - 100 tasks with concurrency limit of 10

## Queue Health

`pnpm perf:health` runs a steady load (500 invocations a second by default) for a baseline phase, a phase while another connection holds a snapshot open, and a recovery phase, and prints claim and settle latency, the backlog, dead tuples, HOT updates and autovacuum runs of the queue's partition every 5 seconds. `RATE`, `PHASE_S`, `PIN=0`, `REMOVE=1` and `AUTOVACUUM` (`off`, or storage parameters to set on the partition) are described in `queue-health.ts`. See [Database Health](../../../docs/content/scaling/database-health.md).

## Adding New Benchmarks

Edit `perf/benchmarks.ts`:

```typescript
export function createBenchmarks(ctx: BenchmarkContext) {
  const tasks = createTasks(ctx);

  return {
    "my-category/my-benchmark": {
      orchestrator: Orchestrator.create({
        conductor: ctx.conductor,
        tasks: [tasks.myTask],
      }),
      invoke: async () => {
        await Promise.all(
          Array.from({ length: 100 }, () =>
            ctx.conductor.invoke({ name: "my-task" }, {})
          )
        );
      },
    },
  };
}
```

## How It Works

1. **Setup** (not measured) - Creates database, installs schema
2. **Invoke** (not measured) - Queues all tasks to process
3. **Drain** (measured) - Processes all queued tasks and measures time
4. **Cleanup** - Tears down database

## CI Integration

```yaml
# .github/workflows/benchmark.yml
- name: Run benchmarks
  run: pnpm perf --json > results.json
```

Each scenario runs once to warm up (connections, prepared statements), then `PERF_ITERATIONS` times (default 5), and reports the median. A scenario fails when its drain returns before every execution completed. The conductor uses a pool of `PERF_POOL_SIZE` connections (default 10).

## Other tools

- `npx tsx perf/profile.ts <scenario>`: counts and times the worker's database calls (claims, settlements, step reads and saves) during a scenario
- `npx tsx perf/latency.ts`: invoke-to-completed latency of single invocations against a running orchestrator
- `perf/durable-execution-benchmark/app.ts`: the workloads of the [durable execution benchmark](https://github.com/restatedev/durable-execution-benchmark) behind the HTTP contract of its DBOS app, so its load generator drives Postgres Conductor with `--system dbos --dbos-url http://localhost:3000`. Configured with `DATABASE_URL`, `PORT`, `POOL_SIZE`, `CONCURRENCY`, `POLL_MS`, `RESULT_POLL_MS` and `ROLES` (`default`, `branch` or both)
