# Side effects: calls to outside systems, made once

A retry runs the handler again. When the handler paid an invoice, sent an email or booked a
shipment before it failed, the retry does it again, unless the other system notices the duplicate. A
timeout makes this worse: a request that timed out may still have been carried out.

`ctx.effect` records a call in the **side-effect ledger** before it is made, and tells apart a
call that certainly did not go out from one whose outcome is unknown:

```rust
// In the handler (Rust SDK):
let paid = ctx
    .effect("payments", &format!("order-{order}:{month}"), |call| async move {
        let resp = call.send(http.post(url).json(&charge), Duration::from_secs(10)).await?;
        Ok(if resp.status().is_success() {
            Decided::Confirmed(resp.json().await.unwrap_or_default())
        } else {
            Decided::Rejected(json!({ "status": resp.status().as_u16() }))
        })
    })
    .await?;
```

The **key** names the business occurrence (an order and month), not the task or the attempt. Every
attempt and every task about the same occurrence uses the same key. Entries are kept per
`(resource, key)` across all tasks, so a new task for the same occurrence finds the earlier call.

## States

```text
           begin                   sending()                  outcome
 (none) ──────────▶ not_sent ───────────────────▶ sent_unknown ──────────▶ confirmed
                       ▲                              │        └───────▶ rejected
                       └───────── not_sent ◀──────────┘   (nothing went out after all)
```

| State | Meaning | On the next attempt, or in another task |
| --- | --- | --- |
| `not_sent` | Recorded; nothing went out | Called again |
| `sent_unknown` | The request may have gone out; no answer says what came of it | **Not called.** `ctx.effect` fails for good |
| `confirmed` | The outside system did it | Not called: the saved value is returned |
| `rejected` | The outside system refused it | Not called: the saved value is returned |

- The entry is written as `not_sent` before the function runs.
- `call.sending()` marks it `sent_unknown` right before the request goes out, and returns only once
  that is durable. The SDKs' HTTP helpers (`call.send` in Rust and Java, `call.Do` in Go) call it for
  you. In Python, call `call.sending()` yourself.
- The function's result moves it to `confirmed` or `rejected`, with a value that is saved.
- **Where it fails decides what happens:**

  | Fails... | State | What happens |
  | --- | --- | --- |
  | before `sending()` | `not_sent` | Always safe to retry |
  | after `sending()` (an error, a timeout, the attempt's deadline, a cancel, a crash) | `sent_unknown` | Never retried by itself |
  | the connection could not be opened (reported as `NotSent` / `call.not_sent()`) | back to `not_sent` | The helpers report this themselves |

- A `sent_unknown` entry fails the execution for good: a retry cannot tell whether the call went
  through, so it must not repeat it. Verifying it with the other system and deciding is a follow-up
  ([#70](https://github.com/lightkeel/lightkeel/issues/70)).
- While one execution holds a `not_sent` entry and may still send it, another execution for the same
  occurrence gets `409 effect_busy`, which the SDKs retry.

Each write is fenced by the lease token of the attempt that made the entry. `sending()` needs that
lease to be held. An outcome that arrives after the lease ended is still recorded, because it is true.

## In each SDK

| | Rust | Go | Python | Java |
| --- | --- | --- | --- | --- |
| Make the call | `ctx.effect(resource, key, \|call\| async { ... })` | `e.Effect(ctx, resource, key, func(ctx, call) (Decided, error))` | `ctx.effect(resource, key, fn)` | `ctx.effect(resource, key, call -> ...)` |
| Before the request goes out | `call.sending().await?` | `call.Sending(ctx)` | `call.sending()` | `call.sending()` |
| HTTP, with both done for you | `call.send(request, timeout)` | `call.Do(req, timeout)` | (use `sending()`) | `call.send(request, timeout, handler)` |
| Nothing went out | `Decided::NotSent` or `call.not_sent()` | `NotSent()` or `call.NotSent()` | `NotSent()` or `call.not_sent()` | `Decided.notSent()` or `call.notSent()` |
| Outcome | `Decided::Confirmed(v)`, `Decided::Rejected(v)` | `Confirmed(v)`, `Rejected(v)` | `Confirmed(v)`, `Rejected(v)` | `Decided.confirmed(v)`, `Decided.rejected(v)` |
| Look an entry up | `client.effect(resource, key)` | `client.Effect(ctx, resource, key)` | `client.effect(resource, key)` | `client.effect(resource, key)` |

## API

| Endpoint | Does |
| --- | --- |
| `POST /v1/tasks/{id}/effects` | Begin (`lease_token`, `resource`, `key`). Returns `state`, `call` (true: make the call), the saved `outcome`, and the `task_id` that made it |
| `POST /v1/tasks/{id}/effects/sending` | The request is about to go out. Answers after commit |
| `POST /v1/tasks/{id}/effects/outcome` | `state`: `confirmed`, `rejected` or `not_sent`; `outcome`: a JSON value to save |
| `GET /v1/effects` | The ledger in `(resource, key)` order (`resource`, `state`, `limit` up to 1,000, `after_resource` with `after_key`). `next` gives the next page |
| `GET /v1/effects/{resource}/{key}` | One entry |

For example, the calls whose outcome is unknown:
`GET /v1/effects?resource=payments&state=sent_unknown`.

## Retention

An entry is kept for `EFFECT_RETENTION_MS` after its last change (default 30 days), in memory and in
`lightkeel_effects`. After that, the same key can be sent again. An entry whose outcome is unknown is
kept until it is decided. The retention applies to all resources; a setting per resource is not built
yet.

## Metrics

| Metric | Meaning |
| --- | --- |
| `lightkeel_effects_total{resource,state}` | Entries that moved to a state |
| `lightkeel_effects{resource,state}` | Entries held now, by state |
| `lightkeel_effect_oldest_unknown_seconds{resource}` | Age of the oldest `sent_unknown` entry: alert on it |
