# Rate limits, concurrency and circuit breakers

A downstream system that allows only so many requests per second is protected with a token
bucket: `rate_per_sec` on average, at most `burst` (default 1) at once. While callers are
waiting for tokens, up to 10 more can build up, so that late wake-ups do not lower the rate.

- For one queue, set `"rate_limit": {"rate_per_sec": 50}` in its configuration. It limits
  task starts, retries included.
- A queue update that leaves out `rate_limit` or `resource` keeps the current value, so that
  workers that configure their queue do not remove a limit. Send `null` to remove one.
- For a system that several queues call, create a resource and name it in each queue:

```sh
curl -X PUT localhost:8080/v1/resources/stripe -H 'content-type: application/json' \
  -d '{"rate_per_sec": 100, "burst": 10, "mode": "per_call"}'
curl -X PUT localhost:8080/v1/queues/payments -H 'content-type: application/json' \
  -d '{"resource": "stripe"}'
```

| `mode` | A token is taken | Use it when |
| --- | --- | --- |
| `task_start` (default) | when a task is handed to a worker | each task makes one call, right away |
| `per_call` | when the handler asks: `ctx.acquire("stripe").await?` | a task waits before calling, or calls more than once |

Limits and modes change without a restart and are persisted; the buckets themselves are not.
With `per_call`, only calls that ask first are limited, and a waiting task keeps its worker
slot. `ctx.acquire` is in the Rust SDK; other clients use the `acquire` endpoint.

A resource needs at least one of `rate_per_sec`, `max_in_flight` and `breaker`; it may have all
three.

## How many at once: `max_in_flight`

A rate does not protect a system that slows down: at 10 calls a second, a call that takes a
minute means 600 at once, and each holds a worker slot while it waits. `max_in_flight` caps how
many run against the resource at once, across every queue that names it:

```sh
curl -X PUT localhost:8080/v1/resources/ledger -H 'content-type: application/json' \
  -d '{"max_in_flight": 5}'
```

- In `task_start` mode, a task is handed to a worker only when one of the 5 slots is free, so
  waiting costs no worker slot, and queues that do not name the resource keep running. A slot
  comes free when its task finishes, fails, loses its lease or goes to wait (a sleep, a signal,
  an unknown outcome).
- In `per_call` mode, `acquire` needs the caller's `task_id` and `lease_token`, and returns a
  `permit`. Give it back with `POST /v1/resources/{name}/release` (`task_id`, `permit`) once the
  call is done; it goes back anyway when the task's lease ends. In the Rust SDK, `ctx.acquire`
  returns a `Permit` that is given back when dropped.
- A lower `max_in_flight` takes effect as running tasks finish; a higher one at once.
- One number owns it: size the HTTP connection pool your handlers use for the resource to
  `max_in_flight`. A worker's concurrency above the resource's total only adds waiting.

## When it fails: `breaker`

Retrying against a system that is down uses up every task's attempts. A circuit breaker stops
calling it for a while instead:

```sh
curl -X PUT localhost:8080/v1/resources/ledger -H 'content-type: application/json' \
  -d '{"max_in_flight": 5, "breaker": {"failure_percent": 50, "window_ms": 60000, "min_calls": 10, "open_ms": 30000}}'
```

Handlers report each call: `ctx.downstream_ok("ledger")` / `ctx.downstream_failed("ledger")`
(Go `e.DownstreamOK` / `e.DownstreamFailed`, Java `ctx.downstreamOk` / `ctx.downstreamFailed`),
or `POST /v1/tasks/{id}/downstream` with `lease_token`, `resource` and `ok`. Report a failure of
the other system (an error, a timeout), not a request it rightly refused.

| State | Means | Then |
| --- | --- | --- |
| `closed` | Calls go through | Reports are counted, a slot a second, over `window_ms` (default 1 min, at most 10 min). When at least `failure_percent` of at least `min_calls` (default 10) calls failed, it opens |
| `open` | The resource is failing | Tasks of the queues that name it stay queued and use up no attempts. After `open_ms` (default 30 s) it turns half-open |
| `half_open` | One task probes | One task is started. Its first report decides; without one, its outcome does. Success closes the circuit and starts the counts again. Failure opens it for another `open_ms`. If the probe only goes to wait, another task probes |

- Reports from other tasks while it is open or half-open count for nothing.
- In `per_call` mode, `acquire` also waits while the circuit is open, and its first caller once
  half-open is the probe.
- `GET /v1/resources/{name}` shows `in_flight` and the `circuit`: its `state`, the `calls` and
  `failed` in the window, and `open_until_ms` while open.
- The circuit is not persisted, like the buckets: after a restart or a failover it starts
  closed, and the first failures open it again.

## Metrics

| Metric | Meaning |
| --- | --- |
| `lightkeel_resource_in_flight{resource}` | Tasks or calls running against the resource now |
| `lightkeel_resource_circuit{resource,state}` | 1 for the state its circuit is in, 0 for the others |
| `lightkeel_resource_circuit_changes_total{resource,state}` | Times its circuit moved to a state: alert on `state="open"` |
