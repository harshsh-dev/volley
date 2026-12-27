# Lightkeel

[![CI](https://github.com/lightkeel/lightkeel/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lightkeel/lightkeel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightkeel/lightkeel)](https://github.com/lightkeel/lightkeel/releases)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

Many tasks at once, from a small, steady footprint. Queues, limits, retries and multi-step workflows for
your services, in one Rust server on PostgreSQL. No garbage collector: the memory it holds is what it needs.

Your service submits a task. The orchestrator queues it, enforces limits, hands it to a worker, retries it
if the worker fails or dies, and reports the result. You can watch every step in Grafana.

![Overview dashboard: running tasks held at the limit of 500 while the rest wait](docs/img/overview.png)

- **Limits that hold.** At most N tasks of a queue run at once; the rest wait, whatever the load.
- **Order per key.** Tasks with the same key (a customer, an account) run one at a time in arrival order. Different keys run in parallel.
- **Workflows.** Blocks run in sequence or in parallel. A retry resumes after the last completed step.
- **Fan-out.** A handler can start thousands of child tasks while it runs and wait for all, any or
  some of them, without holding a worker. A crash halfway creates none twice.
- **Cleanup.** If a workflow fails, your [`on_failure` steps](docs/BLOCKS.md#when-a-task-fails-on_failure) run: a refund, an alert, whatever you choose.
- **Survives crashes.** An accepted task is in PostgreSQL. A dead worker's task is given to another one.
- **Visible.** Metrics, traces, and a page per workflow with its timeline and logs.

## Quick start

You need Docker with Compose.

```sh
git clone https://github.com/lightkeel/lightkeel.git
cd lightkeel
docker compose -f deploy/docker-compose.yml up --build
```

This starts the orchestrator, its database, a demo client that sends 50 to 700 tasks per second in waves, and
the dashboards:

| What | Where |
| --- | --- |
| Overview dashboard | http://localhost:3000 |
| Workflows, with timeline and logs | http://localhost:3000/d/workflows |
| Traces (Jaeger) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |
| Orchestrator API | http://localhost:8080 |

Submit a task yourself, then take it as a worker would:

```sh
curl -X POST localhost:8080/v1/tasks -H 'content-type: application/json' \
  -d '{"queue":"emails","payload":{"to":"ada@example.com"},"idempotency_key":"welcome-ada"}'

curl -X POST localhost:8080/v1/workers/poll -H 'content-type: application/json' \
  -d '{"queue":"emails","worker_id":"w1","max_tasks":1,"wait_ms":1000}'
```

## Install an SDK

| Language | Install | Guide |
| --- | --- | --- |
| Rust | `cargo add lightkeel-sdk` | [crates/lightkeel-sdk](crates/lightkeel-sdk/README.md) |
| Python 3.9+ | `pip install lightkeel-sdk` | [sdks/python](sdks/python/README.md) |
| Java 17+ | `implementation("io.github.lightkeel:lightkeel-sdk:0.6.0")` | [sdks/java](sdks/java/README.md) |
| Go 1.22+ | `go get github.com/lightkeel/lightkeel/sdks/go` | [sdks/go](sdks/go/README.md) |

All of them work the same way ([what they have in common](sdks/README.md)). A worker and a workflow of two
blocks, the second using the result of the first, in Python:

```python
from lightkeel import Client, Worker, sequence

client = Client.from_env()  # ORCH_URL and API_TOKEN
worker = Worker(client, "greetings")

@worker.on("load")
def load(ctx):
    return {"name": ctx.input["name"]}

@worker.on("greet")
def greet(ctx):
    return f"Hello, {ctx.results['load']['name']}!"

with worker:
    task = client.run("greetings", {"name": "Ada"}, plan=sequence("load", "greet"))
    print(task.result["greet"])
```

Other languages use the [HTTP API](docs/API.md): poll, send heartbeats, complete. Moving from Temporal? See
[what maps to what](sdks/java/README.md#coming-from-temporal).

## How it works

```mermaid
flowchart LR
    S[Your service] -- submit --> O[Lightkeel]
    O -- every change --> P[(PostgreSQL)]
    W[Workers] -- poll, heartbeat, complete --> O
    O -. metrics, traces, logs .-> G[Grafana and Jaeger]
```

Workers pull tasks, so they need no open port, and you add capacity by starting more of them. Lightkeel decides
in memory and answers `2xx` only once the change is committed to PostgreSQL. A task runs at least once, a
late worker cannot overwrite a newer one, and a standby takes over within a second when the leader dies.
Queues, leases, keys and the guarantees in detail: [how Lightkeel works](docs/CONCEPTS.md).

Every workflow has a page with its timeline, event history and logs, and a trace through every service it
touched ([workflow pages](docs/WORKFLOW_UI.md)):

![Timeline, event history and logs of one workflow](docs/img/workflow-detail.png)

## Performance

The same workloads against Temporal and Hatchet, each server and its PostgreSQL limited to 2 CPU and 2 GB:

| Workload | Lightkeel | Temporal | Hatchet |
| --- | --- | --- | --- |
| Submit | 27,370/s | 397/s | 823/s |
| Three steps, one caller (p50) | 1.9 ms | 51 ms | 117 ms |
| Fan-out to 10,000 children | 0.51 s | 94.9 s | 44.7 s |
| Server memory, peak | 35 to 291 MB | 0.8 to 2.0 GB | 0.2 to 1.4 GB |

How they were measured, the other workloads and the caveats: [comparison](docs/COMPARISON.md). Lightkeel on its
own: [benchmarks](docs/benchmarks.md), and an [end-to-end test](docs/E2E_MONGO.md) with MongoDB, an HTTP
API and 1 to 5 workers.

## Documentation

| Topic | |
| --- | --- |
| [How Lightkeel works](docs/CONCEPTS.md) | Queues, limits, leases, guarantees, idempotency keys |
| [Configuration](docs/CONFIGURATION.md) | Environment variables, security |
| [HTTP API](docs/API.md) | Every endpoint |
| [Blocks and workflows](docs/BLOCKS.md) | Plans, sub-blocks, timers, `on_failure`, child tasks |
| [Retry policies](docs/RETRY_POLICY.md) | Waits, attempts, errors that are never retried |
| [Rate limits](docs/RATE_LIMITS.md) | Protecting a downstream API, per queue or shared |
| [Queue controls](docs/QUEUE_CONTROLS.md) | Pause, drain, resume, audit |
| [Dead letters](docs/DEAD_LETTERS.md) | Listing and replaying failed tasks |
| [Batch, outbox and Kafka](docs/OUTBOX.md) | Submitting many tasks, or from your own transactions |
| [Large backlogs](docs/PAGING.md) | Millions of waiting tasks |
| [Failover](docs/FAILOVER.md) | Standbys and leader election |
| [Workflow pages](docs/WORKFLOW_UI.md) | Dashboards, timelines, traces |

## Limits today

- One active server per database (plus standbys): no sharding yet.
- Running work is held in memory: plan about 2 KB per running task. Waiting work beyond each queue's window
  stays in PostgreSQL.
- Child tasks are in the Rust SDK only so far; other languages can use the [HTTP API](docs/API.md).
- Before 1.0: the API may still change.

Next steps are in the [development plan](docs/DEVELOPMENT_PLAN.md).

## Contributing

How to build, test and send a change: [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

Unless you say otherwise, any contribution you submit for inclusion is licensed the same way,
without any additional terms. See [CONTRIBUTING.md](CONTRIBUTING.md).

