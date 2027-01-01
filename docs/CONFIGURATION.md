# Configuration

The server reads its settings from environment variables.

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | unset | PostgreSQL 14 or later. Without it everything is in memory and lost on restart |
| `API_TOKEN` | unset (open) | If set, every `/v1` request must send `Authorization: Bearer <token>` |
| `BIND_ADDR` | `0.0.0.0:8080` | Address to listen on |
| `RETENTION_SECS` | 300 | How long finished tasks are kept in full. Their idempotency keys last longer: see below |
| `HOT_TASKS_PER_QUEUE` | 10000 | Waiting tasks held in memory per queue; the rest wait in PostgreSQL. See [large backlogs](PAGING.md) |
| `MAX_TASKS_IN_MEMORY` | 1000000 | Unfinished tasks held in memory at most. Beyond it new work waits in PostgreSQL, or gets `429` without it |
| `MAX_FINISHED_IN_MEMORY` | 100000 | Finished tasks kept in memory at most, besides `RETENTION_SECS` |
| `DEAD_LETTER_RETENTION_SECS` | 604800 (7 days) | How long failed tasks stay listable and replayable |
| `EFFECT_RETENTION_MS` | 2592000000 (30 days) | How long an entry of the [side-effect ledger](EFFECTS.md) is kept after its last change; one whose outcome is unknown stays until decided |
| `TASK_LIST_RETENTION_SECS` | 604800 (7 days) | How long finished tasks stay in `GET /v1/tasks`. See [listing tasks](TASK_LIST.md) |
| `METRIC_LABELS` | unset | Task label names to count finished tasks by, separated by commas; at most 100 values each. See [labels in metrics](TASK_LIST.md#labels-in-metrics) |
| `DEFAULT_MAX_RUNNING` | 100 | Limit of queues that were not configured |
| `DATABASE_POOL_SIZE` | 8 | Database connections |
| `STORE_WRITE_TIMEOUT_MS` | 30000 | Longest one statement of a store write may take; a stuck write then fails and is retried |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset | Where to send traces and logs |
| `LEADER_LEASE_MS` | 5000 | With standbys: how long a hung leader keeps leadership. See [failover](FAILOVER.md) |
| `NODE_ID` | host name and process id | Name of this orchestrator in logs and in the database |
| `EXIT_WHEN_REPLACED` | `true` | A leader that was replaced exits with code 3, to be restarted as a standby |
| `LIGHTKEEL_BANNER` | `on` | The logo drawn in 0s and 1s at start, shown only in a terminal and never with `LOG_FORMAT=json`. `static` skips its scan, `off` hides it; `NO_COLOR` shows it without colour |

Clients take `ORCH_URL`; with standbys, list all addresses separated by commas
(`http://orch-a:8080,http://orch-b:8080`), and the SDKs follow the leader.

Migrations run on start.

## Security

- Set `API_TOKEN` to a long random value, for example from `openssl rand -hex 32`. Without it anyone who can
  reach the port can submit, read and cancel tasks. In the SDK use `Client::new(url)?.with_token(token)?`, or
  `Client::from_env(url)?` to read `API_TOKEN`. There is one token for everything, no users or roles.
- The server speaks plain HTTP. Put a TLS proxy in front of it when traffic leaves a trusted network.
- `/healthz` and `/metrics` need no token. Metrics contain queue names, no payloads.
- Payloads, results and errors are stored unencrypted in PostgreSQL, and task errors go to the logs.
- The compose stack is for local use: default passwords, Grafana without login, ports on 127.0.0.1 only.

To report a vulnerability, see [SECURITY.md](../SECURITY.md).
