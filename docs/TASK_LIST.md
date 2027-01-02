# Listing and searching tasks

Give tasks labels when you submit them, then find them again: every task of a customer,
yesterday's batch, the orders that failed this morning.

```sh
curl -X POST localhost:8080/v1/tasks -H 'content-type: application/json' -d '{
  "queue": "invoices",
  "payload": {"invoice": 4711},
  "idempotency_key": "invoice-4711",
  "labels": {"customer": "acme", "batch": "2026-12-31"}
}'

curl 'localhost:8080/v1/tasks?label.customer=acme&state=failed'
```

```json
{
  "tasks": [
    {
      "id": "0b5a6f1e-…",
      "queue": "invoices",
      "state": "failed",
      "labels": {"batch": "2026-12-31", "customer": "acme"},
      "idempotency_key": "invoice-4711",
      "attempt": 3,
      "max_attempts": 3,
      "priority": 0,
      "created_at_ms": 1798761600000,
      "finished_at_ms": 1798761642000,
      "error": "the ledger refused the invoice"
    }
  ],
  "next": "1798761600000.0b5a6f1e-…"
}
```

## Labels

`labels` on a submit is a map of names to values, at most 16 per task.

- A name is a letter followed by up to 62 letters, digits, `_`, `-` or `.`. The same name works in
  a query string (`label.NAME=value`), as a metric label and as a log field.
- A value is any text of up to 256 bytes.
- A task with a `plan` has the labels, not its blocks. A child task has the labels it was spawned
  with; it does not inherit its parent's. A [replay](DEAD_LETTERS.md) keeps the labels of the task
  it replays, and a [schedule](SCHEDULES.md)'s task those of its template.

`GET /v1/tasks/{id}` shows a task's labels.

## `GET /v1/tasks`

Tasks and tasks with a plan, newest first (in the same millisecond, by id). Block executions are
parts of their task and are not listed. Every filter given must match:

| Parameter | Lists the tasks |
| --- | --- |
| `queue` | of this queue |
| `state` | in one of these states, separated by commas: `queued`, `running`, `retry_wait`, `sleeping`, `waiting`, `needs_reconciliation`, `succeeded`, `failed`, `cancelled`, `expired` |
| `label.NAME` | whose label `NAME` has this value. Repeat with other names for more labels |
| `idempotency_prefix` | whose idempotency key starts with this text |
| `since_ms`, `until_ms` | created at or after `since_ms`, and before `until_ms` (Unix milliseconds) |
| `limit` | at most this many, 1 to 1,000 (default 100) |
| `after` | after the last one of the previous page: pass its `next` |

`next` is absent on the last page. An unknown parameter, an unknown state or an invalid label name
is refused with `400`, so a typo does not list every task.

The SDKs list them the same way, a page at a time:

| SDK | Submit with labels | List |
| --- | --- | --- |
| Rust | `SubmitRequest { labels, .. }` | `client.tasks(&TaskFilter { .. }, after, limit)` |
| Python | `client.submit(q, p, labels={"customer": "acme"})` | `client.tasks(labels={"customer": "acme"}, states=["failed"], after=page.next)` |
| Go | `Request{Labels: map[string]string{"customer": "acme"}}` | `client.Tasks(ctx, lightkeel.TaskFilter{Labels: ..., After: page.Next})` |
| Java | `new TaskOptions().label("customer", "acme")` | `client.tasks(new TaskFilter().label("customer", "acme").after(page.next()))` |

## How long tasks stay listed

Finished tasks stay listed for `TASK_LIST_RETENTION_SECS` (default 7 days), long after the
orchestrator removes the tasks themselves (`RETENTION_SECS`, 5 minutes). A task listed after that
shows its final state, attempt and error; `GET /v1/tasks/{id}` then answers `404`, or with the
archived task while its idempotency key is kept.

Without `DATABASE_URL`, the newest 100,000 tasks are listed, and nothing survives a restart.

## Labels in metrics

Set `METRIC_LABELS` to the label names to count tasks by, separated by commas:

```sh
METRIC_LABELS=customer,tier
```

`lightkeel_tasks_finished_by_label_total{queue, label, value, state}` then counts tasks (with or
without a plan, not their blocks) as they finish, once per listed label they have. Each label
exports at most 100 values; tasks with any other value count under `value="_other"`, so a label
with a value per task cannot flood Prometheus. Only name labels with few values here: a tier, a
region, a customer of a few dozen.

## In the workflow pages

The [workflow pages](WORKFLOW_UI.md) show each workflow's labels, and their search box finds
workflows by label as well as by id and idempotency key: type `customer=acme`.

## Cost and speed

PostgreSQL keeps a row per task in `lightkeel_task_list`, written when the task is created and
again when it is removed; while a task is stored, a list reads its state from the task itself, so
running and finishing it write nothing more. Storing tasks takes about a fifth longer at submit,
and no longer for leasing and completing them.

With 1,000,000 tasks listed, filtered queries answer in 2 to 150 ms. The slowest is a state that
matches nothing: it reads every row, in about 250 ms. Lists are indexed by time, by queue and time,
by label and by idempotency key.
