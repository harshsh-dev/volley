# Comparison with Temporal and Hatchet

The same workloads against three systems, on one machine, one system at a time. Results and what
they mean: [docs/COMPARISON.md](../../docs/COMPARISON.md).

```sh
docker build -f docker/Dockerfile --target demo -t lightkeel:dev .     # from the repository root
bench/compare/run.sh lightkeel
bench/compare/run.sh temporal
bench/compare/run.sh hatchet                  # results in bench/compare/results/<system>.json
```

`run.sh` starts a fresh stack for the system (`docker/compose.compare.yml`, one profile each), waits until it
is ready, runs the driver (`go run .`) and removes the stack with its data. Driver flags set the sizes:
`-n` (units submitted then drained, 100,000), `-clients` (64), `-slots` (1,000), `-wf-total` (10,000),
`-wf-callers` (200), `-fanout` (10,000), `-crash-n` (20,000), `-workloads` (all).

## Setup

- **Same limits.** Each server: 2 CPU, 2 GB. Each has its own PostgreSQL 17: 2 CPU, 2 GB,
  `max_connections=500`, `shared_buffers=512MB`, defaults otherwise (synchronous commit on).
- **Same client.** One Go program drives all three, each through its own Go SDK, with in-process
  workers of 1,000 concurrent executions. Steps do no work, so what is measured is the orchestration.
- **Versions.** Lightkeel 0.4.0 (`lightkeel:dev` built from the tag). Temporal server
  1.29.3 (`temporalio/auto-setup`, all services in one process), Go SDK 1.53.0. Hatchet `hatchet-lite`
  (image of 2026-12-07, PostgreSQL as message queue), Go SDK 0.126.7.
- **Tuning.** Temporal: `GOMEMLIMIT=1800MiB` (without it the server grew to the 2 GB limit and stalled),
  `SQL_MAX_CONNS=50`, 32 workflow and 32 activity pollers (default 2 each), and
  a limit of 10,000 pending children for the fan-out test (default 2,000). History shards stay at the
  default 4, which did best here: 20,000 units with 4, 16 and 64 shards drained at 215, 194 and 166/s,
  and 512 exhausted its database connections. Hatchet and Lightkeel: defaults.

## What each system runs

| Workload | Lightkeel | Temporal | Hatchet |
| --- | --- | --- | --- |
| Unit of work | a task | a workflow running one activity | a standalone task |
| Three steps in sequence | a task with a plan of 3 blocks | a workflow running 3 activities | a DAG a → b → c |
| Fan-out | a parent spawns 10,000 child tasks (`/spawn`, `/await`; HTTP, as the Go SDK has no child tasks yet) and waits without a worker | a parent workflow starts 10 child parents, each starting 1,000 child workflows of one activity (a flat 10,000 exceeds a PostgreSQL limit and the history limit; Temporal advises a tree) | a parent task starts 10,000 tasks with `RunMany` and waits for each result (holding its slot) |
| Done when | the queue has nothing waiting or running | no `OneStep` workflow is running (visibility count) | no task is queued or running (runs list) |

Temporal has no plain task: the smallest unit is a workflow, which takes a workflow task, an activity
task and another workflow task. That is how Temporal works, and the comparison keeps it.

## Workloads

1. **Submit**: 100,000 units, 64 concurrent submitters, no workers. Each call returns once the
   system has accepted the unit durably.
2. **Drain**: workers start; time until all 100,000 ran and the server reports nothing left.
3. **Workflow**: 200 three-step workflows one after another (latency), then 10,000 with 200 concurrent
   callers (throughput). Two latencies: until the caller got the result, and until the third step ran.
4. **Fan-out**: one parent with 10,000 children, until the parent is done.
5. **Crash**: 20,000 units; when half have run, the server is killed (`SIGKILL`) and started again.
   Measured: the longest pause between two executions, total time, units that never ran, and units
   that ran more than once. Clients and workers keep running and retry.

CPU and memory come from `docker stats` for the server and its database, about every 3 seconds (a
call takes about 2 s). A phase shorter than that has one sample, or none.
