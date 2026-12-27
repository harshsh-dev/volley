# Rate limits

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
