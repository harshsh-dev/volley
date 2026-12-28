# Signals

A signal sends data to a running task from outside: an approval, a rejection, "the downstream
system is back". The task's handler waits for it by name, without holding a worker while it waits.

```sh
curl -X POST localhost:8080/v1/tasks/$TASK/signals -H 'content-type: application/json' -d '{
  "id": "approval-7f3a",
  "name": "approve",
  "payload": {"by": "ana"}
}'
```

```rust
// In the handler (Rust SDK):
match ctx.await_signal("approval", "approve", Duration::from_secs(86_400)).await? {
    Some(signal) => ship(signal.payload).await?,
    None => escalate().await?, // nothing came within a day
}
```

```python
# In the handler (Python SDK):
got = ctx.await_signal("approval", "approve", timedelta(days=1))
if got is None:
    return escalate()  # nothing came within a day
ship(got.payload)
```

| Field | Meaning |
| --- | --- |
| `id` | Chosen by the sender, 1 to 256 bytes. A signal sent again with an id the task has seen is dropped (`"accepted": false`), so a sender can retry safely. |
| `name` | What the handler waits for: 1 to 128 letters, digits, `-`, `_` or `.`. |
| `payload` | Any JSON. Optional. |

`POST /v1/tasks/{id}/signals` answers once the signal is durable, with `{"accepted": true}`. A
task that has finished refuses it (`409 task_ended`); an unknown one is `404`.

## Waiting for a signal

`ctx.await_signal(step, name, timeout)` returns at once with a signal of that name sent earlier.
If there is none yet, the orchestrator ends the lease and frees the worker, like a
[durable sleep](BLOCKS.md): return the error with `?`. The task shows `"state": "sleeping"` and
`"awaiting_signal": "approve"`. When a signal of that name comes, or the timeout passes, the task
is queued again and its handler runs from the start. The wait uses up no attempt, and the task
keeps its concurrency key while it waits.

The outcome, the signal or a timeout, is recorded under `step` like a sub-block's checkpoint,
together with taking the signal, in one store transaction. So:

- **Each signal is delivered once.** A handler that runs again (after a crash, a retry or a later
  wait) gets the same signal from its checkpoint, and the next `await_signal` with another step
  takes the next one. Signals of one name are taken oldest first.
- Put work that must not repeat before the wait into sub-blocks. Step names are shared with
  sub-blocks and sleeps.
- **The timeout counts from the first call** for that step, also across restarts and retries.
  It can be up to 365 days. The wait also ends when the task's `max_duration_ms` does: the task
  then fails, as it would at any other point.
- Cancelling a task that waits ends it at once.

A task with a plan has one set of signals for all of its blocks: send to the task's id (or to a
block's execution, which goes to its task). Any block can take one. If several blocks wait for
the same name, one signal wakes them all; the first to run takes it and the others wait on.

## Crashes and restarts

Signals are stored with their task. A signal sent while no worker runs, or while the orchestrator
restarts, is delivered when a worker runs the task again. A task that waits only in the store, not
yet in memory ([large backlogs](PAGING.md)), is loaded to take the signal.

## Reading a task's state (queries)

`GET /v1/tasks/{id}` shows what a running task has done: its `checkpoints` (each sub-block's
output, each signal it took, each timeout), the `signals` sent to it and not yet delivered, and
the signal it waits for. A handler that records its progress in sub-blocks can be read this way
while it runs. State a handler overwrites as it goes is planned in
[#34](https://github.com/lightkeel/lightkeel/issues/34).

## Limits

A task takes at most 1,000 signals in its life, delivered or not; after that a signal is refused
with `400`. The ids of delivered signals are kept with the task to drop repeats.

## Metrics

`lightkeel_signals_total{queue, outcome}` counts signals taken (`sent`), waits that got one
(`delivered`) and waits that timed out (`timed_out`). The workflow history logs
`waiting_for_signal`, `signal_received` and `signal_timed_out`.

## SDKs

Every SDK sends signals and waits for them. While it waits, the handler's attempt has ended:
the call raises the SDK's sleeping error, which the handler lets pass, like a durable sleep.

| | Send | Wait in a handler |
| --- | --- | --- |
| Rust | `client.signal(id, &SignalRequest { .. })` | `ctx.await_signal(step, name, timeout).await?`, an `Option<Signal>` |
| Python | `client.signal(task_id, name, payload, id=...)` | `ctx.await_signal(step, name, seconds)`, a `Signal` or None |
| Go | `client.Signal(ctx, taskID, lightkeel.SignalRequest{ID: ..., Name: ..., Payload: ...})` | `e.AwaitSignal(ctx, step, name, timeout)`, a `*Signal` or nil |
| Java | `client.signal(taskId, signalId, name, payload)` | `ctx.awaitSignal(step, name, timeout)`, an `Optional<Signal>` |

Each returns whether the signal was accepted (`false` for a repeated id), and `Task` shows the name
of the signal a task waits for (`awaiting_signal`).
