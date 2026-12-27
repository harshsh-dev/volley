# Comparison with Temporal and Hatchet

The same workloads against this orchestrator, Temporal and Hatchet: one machine, one system at a
time, each server and its PostgreSQL limited to 2 CPU and 2 GB. Steps do no work, so the numbers
measure the orchestration itself. How it is run, versions and tuning:
[bench/compare](../bench/compare/README.md). Raw results:
[bench/compare/results](../bench/compare/results).

Machine: Apple M4 (10 cores, 16 GB), Docker Desktop with 10 CPUs and 8 GB. One run each, on
2026-12-26 and 2026-12-27; Temporal's phases come from three runs with the same settings, as its
fan-out needed two fixes (below and in its [results file](../bench/compare/results/temporal.json)).

## Results

| Workload | This orchestrator 0.4.0 | Temporal 1.29.3 | Hatchet (lite, 2026-12-07) |
| --- | --- | --- | --- |
| **Submit** 100,000, 64 clients | **27,370/s**, p50 2.2 ms, p99 5.4 ms | 397/s, p50 120 ms, p99 563 ms | 823/s, p50 6.1 ms, p99 574 ms |
| **Drain** 100,000, 1,000 slots | **23,218/s** (4.3 s) | 67/s (25 min) | 383/s (261 s) |
| **Three steps**, one caller: result | **p50 1.9 ms**, p99 5.0 ms | p50 51 ms, p99 440 ms | p50 117 ms, p99 501 ms |
| **Three steps**, one caller: last step ran | **p50 1.6 ms**, p99 4.8 ms | p50 39 ms, p99 386 ms | p50 85 ms, p99 299 ms |
| **Three steps**, 200 callers, 10,000 | **5,125/s**, p50 38 ms, p99 70 ms | 19/s, p50 9.6 s, p99 29.5 s | 30/s, p50 6.3 s, p99 11.9 s |
| **Fan-out**, 10,000 children | **0.51 s** | 94.9 s (a tree: 10 parents of 1,000) | 44.7 s |
| **Crash**, 20,000 units: longest pause | **1.4 s** | 2.1 s | 30.5 s |
| **Crash**: never ran | 0 | 0 | 1 (still unfinished 15 min later) |
| **Crash**: ran twice | 16 | 0 | 0 |

Errors: none in any completed phase. Every system acknowledged every submit, including during the crash.

### Resources

Mean CPU (cores) and peak memory, server and database, from `docker stats`.

| Phase | This orchestrator | Temporal | Hatchet |
| --- | --- | --- | --- |
| Submit | server 0.76, 35 MB; db 0.70, 82 MB | server 1.13, 1,854 MB; db 2.01, 820 MB | server 1.07, 195 MB; db 1.79, 1,253 MB |
| Drain | server 1.25, 135 MB; db 1.03, 122 MB | server 1.81, 2,019 MB; db 1.15, 963 MB | server 1.66, 1,395 MB; db 1.96, 1,817 MB |
| Three steps, 200 callers | server 1.03, 192 MB; db 0.97, 156 MB | server 1.83, 1,958 MB; db 0.65, 941 MB | server 0.78, 1,145 MB; db 2.02, 2,047 MB |

This orchestrator's phases lasted 2 to 4 seconds, and `docker stats` gives a sample about every 3
seconds, so its figures are one sample each: indicative only. Temporal's and Hatchet's phases ran for
minutes and have dozens of samples.

## What limits each system here

- **This orchestrator** stayed below both CPU limits in every phase: server about 1.2 of 2 cores,
  PostgreSQL about 1. The client was not the limit either: 64 submitters at p50 2.2 ms.
- **Temporal** was limited by PostgreSQL while submitting (2.0 of 2 cores), and by its server while running: about
  1.8 cores, memory near the 2 GB limit with 100,000 open workflows. In a first run without `GOMEMLIMIT`
  the server reached the limit, only 60% had drained after 30 minutes, and the server then stopped
  answering.
- **Hatchet** kept its PostgreSQL at the 2-core limit in submit, drain and three-step phases (mean
  1.8 to 2.0). It uses PostgreSQL as its message queue in this setup (`hatchet-lite`), so each step
  costs more writes. With RabbitMQ, as in Hatchet's production setup, it may do better.

## Read the numbers fairly

- **Units differ.** Temporal has no plain task: one unit is a workflow running one activity, which
  takes two workflow tasks and an activity task and writes a history. That is how Temporal works,
  and what a user would run. Hatchet and this orchestrator run one task.
- **Result or last step.** "Result" is until the caller has the workflow's result; "last step ran" is
  until the third step ran on the worker, leaving out how each system delivers the result.
- **Hatchet's fan-out parent holds a worker slot** while it waits for its children; this
  orchestrator's parent waits without a worker, Temporal's parent workflow without a slot.
- **Crash.** Submitters and workers keep running through the kill and retry. This orchestrator ran
  all 20,000; 16 ran twice. To keep polls fast, the server hands out a task before the lease is
  saved; submits and completions wait for PostgreSQL, leases do not. The 16 were handed out in the
  last few milliseconds before the kill: the workers ran them, but after the restart the tasks were
  back in the queue, ran again, and the first completions were refused as stale. That is the
  documented at-least-once delivery: make a step idempotent when it matters. It was running about 13,000 tasks a second when killed. Temporal and Hatchet also
  deliver at least once, but they were running about 140 and 260 a second, so far fewer tasks were
  in flight at that moment. One Hatchet task never ran: 15 minutes after the restart its server
  still listed it as queued or running. One run each, so a single stuck task may not repeat.
- **Tuning.** Temporal got more pollers than its default, a larger SQL connection pool, a higher
  pending-children limit, `GOMEMLIMIT`, the best shard count of three tried, and a tree for the
  fan-out (a flat parent of 10,000 children fails on Temporal with PostgreSQL: one update exceeds
  PostgreSQL's 65,535 parameters, and the history exceeds Temporal's 51,200 events); see
  [bench/compare](../bench/compare/README.md). Hatchet and this orchestrator ran with defaults.
  Experts in either system may get more out of it.
- **One machine, one run.** Everything shares an M4 laptop under Docker Desktop. Absolute numbers will
  differ on servers; the order of magnitude between the systems is the point.

## Repeat it

```sh
docker build -t worker-orchestrator:dev .     # from the repository root
bench/compare/run.sh wo
bench/compare/run.sh temporal
bench/compare/run.sh hatchet
```

Each run starts a fresh stack, writes `bench/compare/results/<system>.json` and removes the stack.
Temporal takes about 40 minutes, Hatchet about 30, this orchestrator under one.
