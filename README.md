# Lightkeel

[![CI](https://github.com/lightkeel/lightkeel/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/lightkeel/lightkeel/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/lightkeel/lightkeel)](https://github.com/lightkeel/lightkeel/releases)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

Durable task queues and workflows for your services: one Rust server on PostgreSQL. Fast, light on memory,
and a task it has accepted survives crashes.

![Overview dashboard: running tasks held at the limit of 500 while the rest wait](docs/img/overview.png)

- **Limits that hold.** At most N tasks of a queue run at once, per key in arrival order, with rate limits toward the APIs you call.
- **Workflows.** Steps in sequence or in parallel, fan-out to thousands of children, and [`on_failure`](docs/BLOCKS.md#when-a-task-fails-on_failure) cleanup. A retry resumes after the last completed step.
- **Survives crashes.** An accepted task is in PostgreSQL. A dead worker's task goes to another one, and a standby takes over within a second.
- **Visible.** Metrics, traces, and a page per workflow with its timeline and logs.

## Quick start

```sh
git clone https://github.com/lightkeel/lightkeel.git && cd lightkeel
docker compose -f deploy/docker-compose.yml up --build
```

This starts the server, PostgreSQL, a demo load and the dashboards: Grafana at http://localhost:3000, the API at
http://localhost:8080.

## Install an SDK

| Language | Install |
| --- | --- |
| Rust | `cargo add lightkeel-sdk` |
| Python 3.9+ | `pip install lightkeel-sdk` |
| Java 17+ | `implementation("io.github.lightkeel:lightkeel-sdk:0.6.0")` |
| Go 1.22+ | `go get github.com/lightkeel/lightkeel/sdks/go` |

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

The SDKs work the same way in every language ([guide](sdks/README.md)). Anything else can use the
[HTTP API](docs/API.md). Coming from Temporal? See [what maps to what](sdks/java/README.md#coming-from-temporal).

## Performance

Against Temporal and Hatchet, with each server and its PostgreSQL limited to 2 CPU and 2 GB:

| Workload | Lightkeel | Temporal | Hatchet |
| --- | --- | --- | --- |
| Submit | 27,370/s | 397/s | 823/s |
| Three steps, one caller (p50) | 1.9 ms | 51 ms | 117 ms |
| Fan-out to 10,000 children | 0.51 s | 94.9 s | 44.7 s |
| Server memory, peak | 35 to 291 MB | 0.8 to 2.0 GB | 0.2 to 1.4 GB |

One run each, on one laptop. Method and caveats: [comparison](docs/COMPARISON.md) · [benchmarks](docs/benchmarks.md).

## Documentation

[How it works](docs/CONCEPTS.md) · [Configuration](docs/CONFIGURATION.md) · [HTTP API](docs/API.md) ·
[Workflows](docs/BLOCKS.md) · [Retries](docs/RETRY_POLICY.md) · [Rate limits](docs/RATE_LIMITS.md) ·
[Queue controls](docs/QUEUE_CONTROLS.md) · [Dead letters](docs/DEAD_LETTERS.md) ·
[Batch, outbox and Kafka](docs/OUTBOX.md) · [Large backlogs](docs/PAGING.md) · [Failover](docs/FAILOVER.md) ·
[Workflow pages](docs/WORKFLOW_UI.md)

Before 1.0 the API may still change. For now: one active server per database (plus standbys), and child tasks
in the Rust SDK only. Next steps: [development plan](docs/DEVELOPMENT_PLAN.md).

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at
your option.
