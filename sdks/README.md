# SDKs

The [Java](java), [Python](python) and [Go](go) SDKs work the same way. The Rust one is in
[`crates/lightkeel-sdk`](../crates/lightkeel-sdk/README.md).

| In a handler | Java | Python | Go |
| --- | --- | --- | --- |
| What the task was submitted with | `ctx.input(Order.class)` | `ctx.input` | `e.Input(&order)` |
| Result of an earlier block | `ctx.result("load", Order.class)` | `ctx.results["load"]` | `e.Result("load", &order)` |
| The block's own payload | `ctx.payload(X.class)` | `ctx.payload` | `e.Payload(&x)` |
| A step that is saved | `ctx.subBlock("pay", String.class, key -> ...)` | `ctx.sub_block("pay", lambda key: ...)` | `lightkeel.SubBlock(ctx, e, "pay", func(key string) ...)` |
| Sleep without holding a worker | `ctx.sleep("wait", Duration.ofHours(1))` | `ctx.sleep("wait", 3600)` | `return nil, e.Sleep(ctx, "wait", time.Hour)` (when it is not nil) |
| Wait for a [signal](../docs/SIGNALS.md) | `ctx.awaitSignal("approval", "approve", Duration.ofDays(1))`, an `Optional<Signal>` | `ctx.await_signal("approval", "approve", 86400)`, a `Signal` or None | `got, err := e.AwaitSignal(ctx, "approval", "approve", 24*time.Hour)`; return `err` when it is not nil, `got` is nil on a timeout |
| Fail without another try | `throw new FatalException("...")` | `raise FatalError("...")` | `return nil, lightkeel.Fatal(err)` |
| In an `on_failure` step: what went wrong | `ctx.failure()` | `ctx.failure` | `e.Failure` |
| Was the task cancelled? | `ctx.cancelled()` | `ctx.cancelled` | `ctx.Done()` |
| Call an outside system once per occurrence ([side effects](../docs/EFFECTS.md)) | `ctx.effect("payments", key, call -> Decided.confirmed(call.send(request, timeout, handler).body()))` | `ctx.effect("payments", key, fn)`, where `fn(call)` calls `call.sending()` and returns `Confirmed(value)` | `e.Effect(ctx, "payments", key, func(ctx context.Context, call *lightkeel.EffectCall) (lightkeel.Decided, error) {...})`, with `call.Do(req, timeout)` |
| Decide an unknown outcome ([reconcile](../docs/EFFECTS.md#unknown-outcomes-verify-then-reconcile)) | `client.reconcile(id, "confirmed", value, "ana", reason)` | `client.reconcile(id, "confirmed", value, actor="ana")` | `client.Reconcile(ctx, id, lightkeel.ReconcileRequest{Outcome: "confirmed", Actor: "ana"})` |
| Report a call for the resource's [circuit breaker](../docs/RATE_LIMITS.md#when-it-fails-breaker) | `ctx.downstreamOk("bank")` / `ctx.downstreamFailed("bank")` | `ctx.downstream_ok("bank")` / `ctx.downstream_failed("bank")` | `e.DownstreamOK(ctx, "bank")` / `e.DownstreamFailed(ctx, "bank")` |
| Time left in the attempt ([timeouts](../docs/BLOCKS.md#timeouts)) | `ctx.remaining()`, an `Optional<Duration>` | `ctx.remaining()`, seconds or None | `e.Remaining()` |
| Timeout for an outgoing call | `ctx.timeoutFor(Duration.ofSeconds(10))`, or `ctx.send(request, timeout, handler)` | `requests.post(url, timeout=ctx.timeout_for(10))` | `e.TimeoutFor(10 * time.Second)`, or `e.Do(req, 10*time.Second)` |

What they do for you:

- Take only as many tasks as there are free slots, and keep their leases while the handlers run.
- Any error is retried until the attempts run out, unless it is marked as fatal.
- A finished result is reported again after a short outage, as long as the lease lasts.
- A handler stopped at its deadline, or because the lease was lost, is reported as stopped, so that its retry
  starts without waiting for the lease to run out ([one attempt at a time](../docs/BLOCKS.md#timeouts)).
- When the worker stops (SIGTERM), it takes no new tasks and finishes the running ones.
- Submitting is safe to retry: without an idempotency key, a random one is sent, kept only as long as the task.
- With a key of yours, submitting it again returns the first task for 7 days by default, even after the task was
  removed (`archived` is then true). Set `idempotency_ttl_ms` per queue or per submit.
- Signals to a task: `client.signal(taskId, signalId, name, payload)` / `client.signal(task_id, name, payload, id=...)` /
  `client.Signal(ctx, taskID, lightkeel.SignalRequest{...})`. The signal id is yours, so sending it again is safe.
- Many tasks at once: `submitBatch` / `submit_batch` / `SubmitBatch` send 1,000 per request and return a result per
  task. See [batch submit](../docs/OUTBOX.md#batch-submit).
- [Labels](../docs/TASK_LIST.md) find tasks again: submit with `new TaskOptions().label("customer", "acme")` /
  `labels={"customer": "acme"}` / `Labels: map[string]string{"customer": "acme"}`, then list them with
  `client.tasks(new TaskFilter().label("customer", "acme").states("failed"))` /
  `client.tasks(labels={"customer": "acme"}, states=["failed"])` /
  `client.Tasks(ctx, lightkeel.TaskFilter{Labels: ..., States: []lightkeel.State{lightkeel.Failed}})`, newest first, a page at a time.

**A step can run twice** if its worker dies before the result is saved. The `key` a sub-block gets is
the same on every attempt: pass it to the system you call, such as a payment provider, so that it can
drop the duplicate.

Handlers get the submitter's `traceparent`, but unlike the Rust SDK these do not send spans of their
own. The orchestrator's part of a trace is there either way.

## When a workflow fails

Name the steps to run then. This is the same workflow in each language:

```java
client.run("orders", order, sequence("reserve", "charge"), new TaskOptions().onFailure("refund", "release"));
```
```python
client.run("orders", order, plan=sequence("reserve", "charge"), on_failure=sequence("refund", "release"))
```
```go
client.Run(ctx, lightkeel.Request{Queue: "orders", Payload: order,
	Plan:      lightkeel.Sequence(lightkeel.Block("reserve"), lightkeel.Block("charge")),
	OnFailure: lightkeel.Sequence(lightkeel.Block("refund"), lightkeel.Block("release"))})
```

A failed charge may still have gone through, if only the answer got lost. So a refund step first asks the
payment provider, with the key the charge used:

```python
@worker.on("refund")
def refund(ctx):
    for failed in ctx.failure.blocks:
        if failed.name == "charge":
            payment = bank.find(failed.idempotency_key("card"))  # charge used ctx.sub_block("card", ...)
            if payment:
                ctx.sub_block("refund", lambda key: bank.refund(payment.id, key))
```

[When exactly these steps run](../docs/BLOCKS.md#when-a-task-fails-on_failure)

## Tests

Start an orchestrator and set `ORCH_URL` (and `API_TOKEN` if it has one). Without `ORCH_URL` the tests
skip themselves.

```sh
cd sdks
(cd java && ./gradlew test)
(cd go && go test -race ./...)
(cd python && PYTHONPATH=. python3 tests/test_sdk.py)

# Every SDK must pass this: speed, broken connections, killed workers.
(cd go && go build -o /tmp/go-worker ./internal/conformance)
PYTHONPATH=python python3 conformance/crash.py /tmp/go-worker
```
