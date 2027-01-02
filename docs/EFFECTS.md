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
| `sent_unknown` | The request may have gone out; no answer says what came of it | **Not called.** The execution waits until the outcome is known: [verified, or reconciled](#unknown-outcomes-verify-then-reconcile) |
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

- A `sent_unknown` entry is never sent again by itself: a retry cannot tell whether the call went
  through, so it must not repeat it. The execution waits for the outcome instead (see below).
- While one execution holds a `not_sent` entry and may still send it, another execution for the same
  occurrence gets `409 effect_busy`, which the SDKs retry.

Each write is fenced by the lease token of the attempt that made the entry. `sending()` needs that
lease to be held. An outcome that arrives after the lease ended is still recorded, because it is true.

## Unknown outcomes: verify, then reconcile

When `ctx.effect` meets an unknown outcome (after its own `sending()` failed, or in a later attempt
or task), the execution **waits**. It holds no worker, keeps its concurrency key, and uses up no
attempt. The SDK ends the handler the way a durable sleep does, so let that error pass. The outcome
is then decided in one of two ways:

1. **By the resource's verifier**, if it has one. A queue whose config has `verifies` gets one task
   per unknown call, shared by every execution that waits for it. Its handler looks the call up in
   the other system:

   ```sh
   curl -X PUT localhost:8080/v1/queues/verify-payments -H 'content-type: application/json' -d '{
     "verifies": {"resource": "payments", "first_backoff_ms": 60000, "max_backoff_ms": 7200000,
                  "max_attempts": 10, "verify_within_ms": 86400000}
   }'
   ```

   Its payload is `{"resource", "key", "task_id", "sending_at_ms"}`. It answers with one of:

   | Answer | Then |
   | --- | --- |
   | `{"state": "confirmed", "outcome": ...}` | It took effect. The waiting executions run again and get `confirmed` with that value |
   | `{"state": "rejected"}` | It did not take effect. The entry goes back to `not_sent`, and the call is made again, under the same key |
   | `{"state": "unknown"}` | Look again later. The backoff is `first_backoff_ms` (1 min), then 5 times longer each time, up to `max_backoff_ms` (2 h) |

   Verification ends after `max_attempts` (10) looks or `verify_within_ms` (1 day), whichever comes
   first. A resource has at most one verifier.
2. **By a person or a system, with `reconcile`**. This is for a resource without a verifier, or
   once verification has run out. The execution is then in the state `needs_reconciliation`:
   - `GET /v1/tasks?state=needs_reconciliation` lists it;
   - `lightkeel_reconciliation_pending{queue,resource}` counts it;
   - `awaiting_effect` on the task names the call.

   ```sh
   curl -X POST localhost:8080/v1/tasks/$TASK/reconcile -H 'content-type: application/json' -d '{
     "outcome": "confirmed", "value": {"payment": "p-42"},
     "actor": "ana", "reason": "in the bank statement of 2 Jan"
   }'
   ```

   `outcome` is `confirmed` (it took effect; `value` is returned to the handler) or `rejected` (it
   did not; the call is made again, under the same key). The decision, who made it, and why go to
   the audit log (`GET /v1/audit`). It wakes every execution that waits for the same call.
   `reconcile` also works while a verifier still looks; the verification is then cancelled.

An answer from the attempt that sent the call, arriving late, decides it too.

**Nothing loops without a bound.** A call whose outcome is unknown is sent again only after a
verifier's or a person's `rejected`. An execution waits at most until its `max_duration_ms`, then it
fails. Its dead letter then says the outcome was not reconciled.

## In each SDK

| | Rust | Go | Python | Java |
| --- | --- | --- | --- | --- |
| Make the call | `ctx.effect(resource, key, \|call\| async { ... })` | `e.Effect(ctx, resource, key, func(ctx, call) (Decided, error))` | `ctx.effect(resource, key, fn)` | `ctx.effect(resource, key, call -> ...)` |
| Before the request goes out | `call.sending().await?` | `call.Sending(ctx)` | `call.sending()` | `call.sending()` |
| HTTP, with both done for you | `call.send(request, timeout)` | `call.Do(req, timeout)` | (use `sending()`) | `call.send(request, timeout, handler)` |
| Nothing went out | `Decided::NotSent` or `call.not_sent()` | `NotSent()` or `call.NotSent()` | `NotSent()` or `call.not_sent()` | `Decided.notSent()` or `call.notSent()` |
| Outcome | `Decided::Confirmed(v)`, `Decided::Rejected(v)` | `Confirmed(v)`, `Rejected(v)` | `Confirmed(v)`, `Rejected(v)` | `Decided.confirmed(v)`, `Decided.rejected(v)` |
| Look an entry up | `client.effect(resource, key)` | `client.Effect(ctx, resource, key)` | `client.effect(resource, key)` | `client.effect(resource, key)` |
| Decide an unknown outcome | `client.reconcile(id, &req, actor)` | `client.Reconcile(ctx, id, ReconcileRequest{...})` | `client.reconcile(id, outcome, value, actor=..., reason=...)` | `client.reconcile(id, outcome, value, actor, reason)` |
| Make a queue a verifier | `QueueConfig { verifies: Some(Verifies { .. }), .. }` | `QueueConfig{Verifies: &Verifies{...}}` | `configure_queue(name, verifies={...})` | `configureQueue(name, Map.of("verifies", ...))` |

## API

| Endpoint | Does |
| --- | --- |
| `POST /v1/tasks/{id}/effects` | Begin (`lease_token`, `resource`, `key`). Returns `state`, `call` (true: make the call), the saved `outcome`, and the `task_id` that made it |
| `POST /v1/tasks/{id}/effects/sending` | The request is about to go out. Answers after commit |
| `POST /v1/tasks/{id}/effects/outcome` | `state`: `confirmed`, `rejected` or `not_sent`; `outcome`: a JSON value to save |
| `POST /v1/tasks/{id}/effects/await` | The outcome is unknown: wait for it (`lease_token`, `resource`, `key`). Returns the outcome if it is known; otherwise `waiting`, with the lease ended, and `needs_reconciliation` if no verifier will look. Answers after commit |
| `POST /v1/tasks/{id}/reconcile` | Decide the unknown outcome the task waits for: `outcome` (`confirmed` or `rejected`), `value`, `reason`, and `actor` (or the `X-Actor` header). `409 effect_conflict` if it waits for none |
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
| `lightkeel_reconciliation_pending{queue,resource}` | Executions in `needs_reconciliation`: each waits for a person. Alert when it is above 0 |
| `lightkeel_reconciliations_total{queue,resource,outcome}` | Unknown outcomes decided with `reconcile` |
