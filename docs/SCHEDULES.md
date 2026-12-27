# Schedules

A schedule submits a task whenever a cron expression comes due, in the time zone you name.
Recurring work needs no system cron, Airflow or other outside trigger calling `POST /v1/tasks`.

```sh
curl -X PUT localhost:8080/v1/schedules/nightly-report -H 'content-type: application/json' -d '{
  "cron": "0 3 * * *",
  "time_zone": "Europe/Berlin",
  "task": {"queue": "reports", "payload": {"report": "daily"}},
  "catch_up": "once",
  "overlap": "skip"
}'
```

Each run is an ordinary task: workers of its queue take it, and it shows in the API and the
dashboards like any other. `GET /v1/schedules/{name}` shows when the latest run was scheduled,
its task (`last_task_id`) and when the next run comes due (`next_run_at_ms`).

| Field | Default | Meaning |
| --- | --- | --- |
| `cron` | required | Minute, hour, day of month, month, day of week, with an optional seconds field in front. `L`, `W`, `#` and `@daily`-style names work. |
| `time_zone` | `UTC` | IANA name the expression is read in. Across daylight saving time, a run in the skipped hour happens once, and a run in the repeated hour once. |
| `task` | required | What each run submits: anything `POST /v1/tasks` takes, a `plan` included. |
| `catch_up` | `once` | Runs missed while no orchestrator was running them: `skip`, `once` (the latest of them) or `all`. |
| `overlap` | `skip` | A run that comes due while the previous one has not finished: `skip` it, `queue` it, or `cancel_previous`. |
| `key` | `schedule:{name}:{time}` | Each run's idempotency key, from `{name}`, `{time}` (RFC 3339, UTC), `{date}` (in `time_zone`) and `{unix_ms}`. It must hold one of the last three. |
| `paused` | `false` | Runs that come due are skipped, and not caught up after. |

## Crashes, failover and downtime

The leader looks for due runs once a second. A run's task and the schedule's progress are
written in one transaction, so a crash or a failover neither loses a run nor starts it
twice: the new leader carries on where the last commit left off. Each run's idempotency key
also stops a run from starting again while the key is kept (the queue's `idempotency_ttl_ms`,
7 days by default).

A run up to a minute late, after a failover or a busy moment, always starts. Runs later than
that were missed, and `catch_up` decides:

| `catch_up` | Down from 10:30 to 15:20, hourly schedule |
| --- | --- |
| `skip` | none of the runs from 11:00 to 15:00; the next run is at 16:00 |
| `once` | the 15:00 run; 11:00 to 14:00 are skipped |
| `all` | all five, oldest first; a long backlog starts 1,000 runs per second |

With `once`, a run that is on time in the same pass stands in for the missed ones, so they
are all skipped.

## Overlap

| `overlap` | While the previous run is queued or running |
| --- | --- |
| `skip` | the new run is left out |
| `queue` | the new run waits, then starts after it. Runs share a concurrency key (the task's own, or `schedule:<name>`), so this holds while the queue's `max_per_key` is 1, the default |
| `cancel_previous` | the previous run is cancelled and the new one starts |

Runs caught up with `catch_up: all` overlap too: with `skip`, only the first of them starts
unless it finishes at once. Use `queue` to run each in turn.

## Changing a schedule

`PUT` replaces a schedule. Either way it counts from that moment: runs that came due before
are not caught up, and runs already started go on. `DELETE` removes a schedule and returns
it; its runs go on as well.

A run that its queue refuses, for example a queue being drained, is passed over and counted
as `refused`.

## Watching them

`lightkeel_schedule_runs_total{schedule, outcome}` counts runs that came due, by outcome:
`started`, `duplicate` (its key had a task already), `skipped_overlap`, `missed`, `paused`
and `refused`. The Lightkeel dashboard shows them under Schedules. Each run is also logged,
with the schedule, its scheduled time and the task id.

In the Rust SDK: `client.put_schedule(name, &config)`, `schedule`, `schedules` and
`delete_schedule`.
