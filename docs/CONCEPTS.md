# How Lightkeel works

```mermaid
flowchart LR
    S[Your service] -- submit --> O[Orchestrator]
    O -- every change --> P[(PostgreSQL)]
    W[Workers] -- poll, heartbeat, complete --> O
    O -. metrics, traces, logs .-> G[Grafana and Jaeger]
```

Workers pull tasks, so they need no open port, and you add capacity by starting more of them. The orchestrator
decides everything in memory and answers `2xx` only once the change is committed. After a restart it rebuilds
its state from PostgreSQL.

| Concept | Meaning |
| --- | --- |
| Queue | Named stream of tasks with limits: `max_running`, `max_per_key`, `lease_ms`, `max_attempts`, `retry_backoff_ms`, `idempotency_ttl_ms`, `overlap_attempts` (see [one attempt at a time](BLOCKS.md#timeouts)), `rate_limit`, `resource` (see [rate limits, `max_in_flight` and circuit breakers](RATE_LIMITS.md)) |
| Concurrency limit | At most `max_running` executions of a queue hold a permit at once; the rest wait in priority, then arrival order |
| Concurrency key | Tasks with the same key run at most `max_per_key` at a time (1 = serial, in order); different keys run in parallel |
| Lease | A worker holds a task for `lease_ms`, extended by heartbeats. An expired lease releases the permit and the task is retried (at-least-once). A retry starts only once the attempt before it has stopped |
| Idempotency key | Resubmitting with the same key returns the original task, for `idempotency_ttl_ms` (default 7 days) after it finished, even once the task itself was removed. See [idempotency keys](#idempotency-keys) |
| Start deadline | A task not started within `start_deadline_ms` expires instead of running late |
| Timeouts | `timeout_ms`: longest one attempt may run, even while its worker heartbeats; then it fails and is retried. `max_duration_ms`: longest all attempts together may take, from the first start; then it fails for good. Per task, or per block in a plan. The worker stops the handler at the deadline itself, and cuts outgoing calls to the time left ([timeouts](BLOCKS.md#timeouts)) |
| Pause, drain | Operators pause a queue (no new leases), drain it (no new tasks), and resume it; each action is audited and counted. See [`QUEUE_CONTROLS.md`](QUEUE_CONTROLS.md) |
| Retry policies | Per task and per block: first wait, multiplier, longest wait, attempts, and errors that are never retried; shown in task details with the next retry time. See [`RETRY_POLICY.md`](RETRY_POLICY.md) |
| Labels, task list | Labels on a submit (`customer`, `batch`) find tasks again: `GET /v1/tasks` lists them by queue, state, label, idempotency key prefix and time, for 7 days after they finish. See [`TASK_LIST.md`](TASK_LIST.md) |
| Side effects | A call to an outside system is recorded per business occurrence before it is made; one whose outcome is unknown is never repeated by itself. It is looked up by the resource's verifier, or the task waits in `needs_reconciliation` for someone to decide. See [`EFFECTS.md`](EFFECTS.md) |
| Dead letters | A task that fails for good can be listed by queue, error and time, and replayed alone or in bulk; replays are linked to their original. See [`DEAD_LETTERS.md`](DEAD_LETTERS.md) |
| Batch, outbox | `POST /v1/tasks:batch` submits up to 1,000 tasks at once. `lightkeel-relay` submits an outbox table that a service writes in its own transactions; `lightkeel-kafka-bridge` submits Kafka messages. See [`OUTBOX.md`](OUTBOX.md) |
| Sync submit | `wait_ms` on submit: the call waits for the result (up to 30 s), else returns 202 with the current state |
| Plan, block | A task can carry a `plan`: blocks in `sequence` or `parallel` (join `all`/`any`/`at_least`, `fail_fast`/`wait_all`). Each block is its own leased execution. See [`BLOCKS.md`](BLOCKS.md) |
| Sub-block | A checkpointed step inside one execution (`ctx.sub_block`). A retry resumes after the last saved one |
| Timers | `delay_ms` starts a task (or a block) later. `ctx.sleep(name, duration)` in a handler sleeps durably: the worker is freed, and the handler runs again when the time is up, also after restarts. Both wait as `sleeping`, holding no worker or permit |
| Child tasks | A handler spawns child tasks at run time (`ctx.spawn`) and waits for them (`ctx.await_all`, `await_any`, `await_at_least`) without holding a worker; spawns are idempotent across crashes, and cancelling the parent cancels its children. See [`BLOCKS.md`](BLOCKS.md#child-tasks-dynamic-fan-out) |
| Fencing token | The lease token: strictly increasing, never reused. Writes with a stale token get `409 lease_lost` |

## Guarantees

- **An accepted task is not lost.** `2xx` on submit, complete, cancel or queue configuration means committed. If
  PostgreSQL cannot be reached, you get `503` after 10 s; send it again with the same idempotency key.
- **Tasks run at least once.** If a worker dies after its side effect but before reporting it, the task runs again. Give
  the systems you call an idempotency key; each sub-block gets a stable one.
- **A key runs its task once.** Within its TTL, an idempotency key returns its task instead of starting another one,
  also after the task was removed and after restarts.
- **A late worker cannot overwrite a newer one.** Every lease has a higher token, and old tokens are refused.
- **One orchestrator leads at a time.** Others on the same database wait as standbys and take over by themselves
  when the leader dies (in about 0.25 s) or hangs (after its lease, 5 s by default). A replaced leader can no
  longer write and exits. Nothing acknowledged is lost (RPO 0). See [failover](FAILOVER.md).

## Idempotency keys

A finished task is kept in full for `RETENTION_SECS`. After that only a small record of its idempotency key stays:
its id, final state, attempts and times. Submitting the key again returns that record with `"archived": true`
and `"created": false`; nothing runs again. The result, error and blocks are gone, so store what you need from them
yourself.

- **How long:** the queue's `idempotency_ttl_ms` (default 7 days, at most 400), counted from when the task finished.
  A submit can set its own `idempotency_ttl_ms`. With `0` the key only lasts as long as the task.
- **SDK keys:** without a key of yours, the SDKs send a random one so that retried submits are safe, with
  `idempotency_ttl_ms: 0`. Those cost nothing extra.
- **Speed:** a key the orchestrator no longer holds in memory is looked up in PostgreSQL before the task is created.
  Lookups of concurrent submits share one query. With 8 clients this adds about 0.3 ms to a submit (1.6 ms instead of
  1.3 ms at the median).
- **Expiry:** expired records are deleted every minute. Past its TTL a key starts a new task.
- **Use one TTL per key.** A key submitted with different TTLs may return an older task.
