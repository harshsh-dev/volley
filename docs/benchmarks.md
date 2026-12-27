# Benchmarks

## 2 CPU and 2 GB, 100,000 tasks (v0.6.0, 2026-12-27)

![Submitted per second, 1-minute rate, peaking at 62.9K while 4 clients submit batches of 1,000](img/bench-submit-60k.png)

**Setup**

- **Machine:** Apple M4 (10 cores, 16 GB), with Docker Desktop given 10 CPUs and 8 GB.
- **Limits:** the server (image built from v0.6.0) and its PostgreSQL 17 run in containers, **each limited to 2 CPU and 2 GB**. They use the same compose file as the [comparison](COMPARISON.md) (`bench/compare`, profile `lightkeel`).
- **PostgreSQL settings:** `shared_buffers=512MB` and `max_connections=500`; everything else is default. Every write is durable: a reply means the transaction committed.
- **Load tool:** `lightkeel-bench`, built natively in release mode on the host, with no limits, talking to the server over `127.0.0.1:18080`.
- **Monitoring:** Prometheus scrapes the server every 5 s, and the Grafana panels show 1-minute rates. CPU and memory come from `docker stats`, which returns a sample about every 2 s. Runs shorter than 2 s get no sample.
- One run each. The runs went one after another on the same database, except the last, which started on a fresh one.

```sh
docker build -f docker/Dockerfile --target demo -t lightkeel:dev .
docker compose -f docker/compose.compare.yml -p lightkeel-compare --profile lightkeel up -d
export ORCH_URL=http://127.0.0.1:18080
QUEUE=single    TOTAL=100000 CONCURRENCY=64 BATCH=1    PHASE=submit ./target/release/lightkeel-bench
QUEUE=batch1000 TOTAL=100000 CONCURRENCY=4  BATCH=1000 PHASE=submit ./target/release/lightkeel-bench
QUEUE=batch100  TOTAL=100000 CONCURRENCY=8  BATCH=100  PHASE=submit ./target/release/lightkeel-bench
QUEUE=batch1000 TOTAL=100000 PHASE=drain WORKERS=4 WORKER_CONCURRENCY=500 MAX_RUNNING=2000 ./target/release/lightkeel-bench
QUEUE=sustained SECS=75 CONCURRENCY=4 BATCH=1000 PHASE=submit ./target/release/lightkeel-bench
# Submit and drain together, on a fresh database (docker compose ... down -v, then up -d), in two shells:
QUEUE=mixed PHASE=drain TOTAL=100000000 DRAIN_SECS=150 WORKERS=4 WORKER_CONCURRENCY=500 MAX_RUNNING=2000 ./target/release/lightkeel-bench
QUEUE=mixed SECS=150 CONCURRENCY=4 BATCH=1000 PHASE=submit MAX_RUNNING=2000 ./target/release/lightkeel-bench
```

**100,000 tasks**

| Run | Result | Latency per request, p50 / p99 | Server CPU, peak memory | PostgreSQL CPU, peak memory |
| --- | ---: | --- | --- | --- |
| Submit, 64 clients, one task per request | **26,115/s** (3.8 s), 0 errors | 2.25 / 6.77 ms | 0.45 cores, 42 MiB | 0.45 cores, 115 MiB |
| Submit, 4 clients, batches of 1,000 | **89,689/s** (1.1 s), 0 errors | 41.5 / 75.4 ms per batch | too short to sample | too short to sample |
| Submit, 8 clients, batches of 100 | **74,783/s** (1.3 s), 0 errors | 9.7 / 25.2 ms per batch | too short to sample | too short to sample |
| Drain, 4 workers x 500 slots, at most 2,000 running | **24,741/s** (4.0 s) | | 0.98 cores, 263 MiB | 1.12 cores, 289 MiB |

**Sustained**

| Run | Result | Latency per request, p50 / p99 | Server CPU (mean / peak), peak memory | PostgreSQL CPU (mean / peak), peak memory |
| --- | ---: | --- | --- | --- |
| Submit for 75 s, 4 clients, batches of 1,000 (screenshot above) | **58,848/s**: 4,423,000 tasks, 0 errors | 58 / 198 ms per batch | 0.34 / 0.47 cores, 288 MiB | 1.27 / 1.76 cores, 760 MiB |
| Submit and drain together for 150 s, fresh database: the same submitters, plus 4 workers x 500 slots on the same queue | **19,458/s** in, **9,371/s** done: 2,920,000 submitted, 1,405,791 executed, 0 errors | 189 / 480 ms per batch | 0.77 / 0.97 cores, 352 MiB | 1.48 / 1.76 cores, 882 MiB |

![The overview dashboard while 4 clients submit and 4 workers drain the same queue](img/bench-submit-and-drain.png)

**What it shows**

- **The 60k is the rate of accepting work**, durably: tasks committed to PostgreSQL and waiting to run. It isn't end-to-end throughput.
- **With workers draining at the same time,** the same 2 CPU database shares its capacity between both, and about 29,000 task changes per second go through it.
- **PostgreSQL is the limit,** not the server: at the sustained peak it was at 1.76 of its 2 cores, while the server used under half a core and stayed under 300 MiB.
- **Memory stays bounded.** With 4.4 million tasks waiting, the server held at most 288 MiB, because waiting work beyond each queue's window stays in PostgreSQL (see [large backlogs](PAGING.md)).
- **The early slope** of the throughput panel is the 1-minute rate window filling up after the run starts, not a warm-up.

## Earlier runs

Numbers are from a small shared machine: **4 vCPU, 16 GB**, with the orchestrator, PostgreSQL 17 (Docker,
default settings except `max_wal_size=2GB`) and the load tool all on the same host. Treat them as a floor,
not a ceiling. Reproduce with `lightkeel-bench` (see `bench/lightkeel-bench/src/main.rs` for options).

```sh
cargo build --release -p lightkeel-server -p lightkeel-bench
DATABASE_URL=postgres://lightkeel:lightkeel@localhost:5432/bench ./target/release/lightkeel-server &
SECS=15 ./target/release/lightkeel-bench
```

`submit` = 64 concurrent clients submitting back to back. With a store, a reply means the task was
committed. `drain` = 4 SDK workers x 500 slots with a no-op handler; each task costs a poll (lease)
and a complete, both persisted.

### Slice 2 (2026-12-15)

| Run | Submits accepted/s | Submit latency p50 / p95 / p99 | Executed/s (drain) |
| --- | ---: | --- | ---: |
| In memory (no store) | 53,300 | 1.1 / 2.2 / 3.1 ms | 27,800 |
| PostgreSQL, durable | 12,200 | 5.1 / 7.1 / 9.2 ms | 15,100 |
| PostgreSQL, 10,000 concurrency keys | 12,300 | 5.0 / 7.3 / 10.2 ms | 17,200 |

- Group commit: in the keyed run the writer averaged **76 task changes per transaction** at **3.8 ms per commit**.
  One writer with one transaction in flight is the current ceiling (it was busy about 90% of the time).
  Next step: pipeline commits (start the next transaction while the previous one is in flight) or one
  writer per shard.
- Restart: **1.12 million tasks restored in 8.8 s** (about 127k rows/s) before the API opens. 35k tasks: 0.3 s.
- Memory: about 2 KB per task held by the orchestrator (1.1 M queued tasks = 2.3 GB). Large backlogs should
  eventually stay in the database and be paged in (planned with sharding, Slice 4).

### Large backlog: 5 million queued tasks (2026-12-26)

Paging on (default `HOT_TASKS_PER_QUEUE=10000`, `MAX_FINISHED_IN_MEMORY=100000`), PostgreSQL 17 in Docker with
default settings, on a 10-core, 16 GB laptop. 5 million tasks submitted through the API, the orchestrator
restarted with all of them waiting, then drained. RSS of the orchestrator sampled every 0.5 s.

```sh
TOTAL=5000000 PHASE=submit ./target/release/lightkeel-bench   # then restart lightkeel-server
TOTAL=5000000 PHASE=drain DRAIN_SECS=1800 ./target/release/lightkeel-bench
```

| Phase | Result | Orchestrator memory (RSS) |
| --- | --- | --- |
| Submit 5,000,000 (64 clients, durable) | 15,861/s, p50 3.5 ms, p99 10.8 ms, 0 errors | peak **42 MB**; 10,000 tasks in memory, 4,990,000 in PostgreSQL |
| Restart with 5,000,000 waiting | ready in **3.4 s** (restore 3.26 s) | 11 MB after restore |
| Drain 5,000,000 (4 workers x 500 slots) | 11,647/s, 429 s | peak **276 MB** (window plus the last 100,000 finished tasks) |

- Without paging the same backlog would need about 10 GB (about 2 KB per task held), and its restart would load every row:
  1.12 million took 8.8 s before.
- Memory no longer grows with the backlog: the window, running tasks and recently finished tasks set it.
- Draining is slower than with everything in memory (15,100/s in Slice 2): each task now also costs its
  page-in and its early removal (a delete) once 100,000 newer tasks finished. Not tuned yet.

### Crash test (2026-12-15)

Compose stack under the demo load (500 running), plus 8 clients submitting with idempotency keys to a
second queue. `docker kill` (SIGKILL) the orchestrator 6 s in, restart it 2 s later, keep submitting.

| Result | Value |
| --- | --- |
| Submits acknowledged (2xx) | 11,171 |
| Acknowledged tasks missing after restart | **0** |
| Resubmits with the same idempotency key returning a different task (500 checked) | **0** |
| Rows in the DB for the queue | 11,172 (one task committed whose reply was cut by the kill; a client retry with its idempotency key returns it) |
| Running leases | kept across the restart; a lease whose worker died expires and the task is retried |
| Demo workload | resumed by itself, no operator action |

### Slice 2b: blocks and sub-blocks (2026-12-18)

In-process server with the Postgres store, SDK workers (4 x 250 slots, no-op work), every task submitted
with `wait_ms` (end to end, durable). Reproduce:
`DATABASE_URL=... cargo test --release -p lightkeel-server --test blocks_bench -- --ignored --nocapture`.

| Scenario | 1 caller: p50 / p99 | 200 callers: tasks/s, p50 / p99 |
| --- | --- | --- |
| Plain task | 1.4 / 2.5 ms | 9,609, 15 / 91 ms |
| Plain task, 2 sub-blocks | 2.6 / 3.9 ms | 6,036, 31 / 49 ms |
| 3 blocks in sequence | 1.7 / 2.9 ms | 3,526, 55 / 91 ms |
| 3 blocks, 2 sub-blocks each | 8.3 / 12.4 ms | 1,640, 114 / 172 ms |
| Block, 3 in parallel, block | 2.0 / 2.9 ms | 2,284, 84 / 117 ms |

Each block is a lease plus a durable completion and each sub-block a durable write, so under load the
single writer (about 12k changes/s) sets the ceiling: 3,526 three-block tasks/s is about 10.6k block
completions/s. Cheaper options if this matters: batch several sub-blocks into one checkpoint, or the
pipelined commits planned for Slice 4.

### Crash test

`DATABASE_URL=... cargo test --release -p lightkeel-server --test blocks_crash -- --ignored --nocapture` starts the
real `lightkeel-server` binary, submits 2,000 tasks (block, two parallel blocks, block; three 20 ms sub-blocks
each) and sends `SIGKILL` once a third of the sub-blocks are done, then restarts it on the same database.
Three runs: restart in about 100 ms, all 2,000 tasks succeeded within 1.9 s after restart, 24,000 of
24,000 sub-block effects present, 29 to 37 run twice. Those are sub-blocks whose effect ran but whose
checkpoint had not committed at the kill; the idempotency key handed to each sub-block is for exactly
this case. Workers kept their leases across the restart.

A second test in the same file kills the server while 50 clients are submitting, with commits slowed to
20 ms, and lets them resubmit with the same idempotency keys. None of the 3,000 tasks may run under two
execution ids. Before workers had to wait for a task's submit to commit, 49 to 50 of them did.

Same thing on the Docker stack under the demo load (20% of requests are 4-block orders): `docker kill`
of the orchestrator, restored 68,990 executions and 8,739 tasks with plans in 617 ms; no task failed.
