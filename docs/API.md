# HTTP API

HTTP and JSON, version 1.

| Method and path | Purpose |
| --- | --- |
| `PUT /v1/queues/{name}` | Create or update a queue's limits |
| `PUT /v1/resources/{name}` | Create or update a [downstream resource](RATE_LIMITS.md): `rate_per_sec`, `max_in_flight`, `breaker`; `GET` reads it, with `in_flight` and its `circuit` |
| `POST /v1/resources/{name}/acquire` | Wait up to `wait_ms` for permission to call the resource once; with `max_in_flight`, pass `task_id` and `lease_token` and get a `permit` |
| `POST /v1/resources/{name}/release` | Give back a permit (`task_id`, `permit`) |
| `POST /v1/tasks/{id}/downstream` | Report one call to a resource (`lease_token`, `resource`, `ok`) for its circuit breaker; returns the `circuit` state |
| `PUT /v1/schedules/{name}` | Create or replace a [schedule](SCHEDULES.md) (`cron`, `time_zone`, `task`, `catch_up`, `overlap`, `key`, `paused`); `GET` reads it, `DELETE` removes it |
| `GET /v1/schedules` | Every schedule, with its last and next run |
| `GET /v1/queues` | Queue stats |
| `POST /v1/queues/{name}/pause`, `/drain`, `/resume` | Stop handing out tasks, refuse new ones, or both; resume. Needs `actor` (or `X-Actor`), takes `reason`. See [queue controls](QUEUE_CONTROLS.md) |
| `GET /v1/audit` | Operator actions on queues, newest first (`queue`, `limit`, `before`) |
| `POST /v1/tasks` | Submit (`queue`, `payload`, optional `concurrency_key`, `idempotency_key`, `idempotency_ttl_ms`, `priority`, `max_attempts`, `start_deadline_ms`, `delay_ms`, `timeout_ms`, `max_duration_ms`, `wait_ms`, `plan`, `on_failure`, `retry`, see [retry policies](RETRY_POLICY.md), `labels`, see [listing tasks](TASK_LIST.md)) |
| `POST /v1/tasks:batch` | Submit up to 1,000 tasks (`{"tasks": [...]}`), with a result per task. See [batch, outbox and Kafka](OUTBOX.md) |
| `GET /v1/tasks` | Tasks newest first, kept 7 days after they finish (`queue`, `state`, `label.NAME`, `idempotency_prefix`, `since_ms`, `until_ms`, `limit`, `after`). See [listing tasks](TASK_LIST.md) |
| `GET /v1/tasks/{id}` | Task status and result |
| `POST /v1/tasks/{id}/cancel` | Cancel |
| `POST /v1/tasks/{id}/signals` | Send a [signal](SIGNALS.md) (`id`, `name`, `payload`); a repeated `id` is dropped, answers after commit |
| `GET /v1/queues/{name}/failed` | Tasks that failed for good, with what they were submitted with (`since_ms`, `until_ms`, `error`, `replayed`, `limit`, `after`). See [dead letters](DEAD_LETTERS.md) |
| `POST /v1/tasks/{id}/replay` | Run a failed task again as a new task |
| `POST /v1/queues/{name}/failed:replay` | Replay the failed tasks matching a filter; `"dry_run": true` only lists them |
| `GET /v1/tasks/{id}/lineage` | The task it was replayed from, and its replays |
| `POST /v1/workers/poll` | Long-poll for up to `max_tasks` (credits) tasks |
| `POST /v1/tasks/{id}/heartbeat` | Extend a lease; returns `cancel_requested` |
| `POST /v1/tasks/{id}/stopped` | Say that the handler of this attempt (`lease_token`) has stopped without an outcome: its retry need not wait for the lease to run out. See [one attempt at a time](BLOCKS.md#timeouts) |
| `POST /v1/tasks/{id}/effects` | Record a call to an outside system before it is made (`lease_token`, `resource`, `key`); says whether to make it. See [side effects](EFFECTS.md) |
| `POST /v1/tasks/{id}/effects/sending` | The call's request is about to go out; answers after commit |
| `POST /v1/tasks/{id}/effects/outcome` | What came of the call: `confirmed`, `rejected` or `not_sent`, with an `outcome` to save |
| `POST /v1/tasks/{id}/effects/await` | The call's outcome is unknown: wait, holding no worker, until a verifier or `reconcile` decides it; answers after commit |
| `POST /v1/tasks/{id}/reconcile` | Decide the unknown outcome a task waits for (`outcome`: `confirmed` or `rejected`, `value`, `reason`, `actor`); recorded in the audit log |
| `GET /v1/effects` | The side-effect ledger (`resource`, `state`, `limit`, `after_resource`, `after_key`) |
| `GET /v1/effects/{resource}/{key}` | One entry of the ledger |
| `POST /v1/tasks/{id}/checkpoint` | Save a completed sub-block (`lease_token`, `name`, `output`); answers after commit |
| `POST /v1/tasks/{id}/sleep` | Sleep durably (`lease_token`, `name`, `duration_ms`); ends the lease, answers after commit |
| `POST /v1/tasks/{id}/await-signal` | Wait for a signal (`lease_token`, `name`, `signal`, `timeout_ms`); returns it, `timed_out`, or `waiting` with the lease ended |
| `POST /v1/tasks/{id}/spawn` | Start child tasks (`lease_token`, `group`, `start`, `children`, `on_parent_close`); idempotent by number, answers after commit |
| `POST /v1/tasks/{id}/await` | Wait for a group of children (`lease_token`, `group`, `join`, `on_failure`); returns the group, or ends the lease until its join is decided |
| `GET /v1/tasks/{id}/children` | The children of one group, in spawn order (`group`, `start`, `limit`) |
| `POST /v1/tasks/{id}/complete` | Report `{"status":"success","result":...}` or `{"status":"failure","error":...,"retryable":bool}` |
| `GET /metrics`, `GET /healthz`, `GET /readyz` | Prometheus metrics, liveness, and whether this orchestrator leads (`200`) or is a standby (`503`) |

A `traceparent` header is continued, so one trace covers submit, queue, execution and completion.

With `API_TOKEN` set on the server, every `/v1` request needs `Authorization: Bearer <token>`. The [SDKs](../sdks/README.md) wrap these calls; workers in other languages poll, send heartbeats and complete with them.
