//! The history of each workflow, as log lines under one target. The dashboards build their
//! workflow list and timelines from them; `docs/WORKFLOW_UI.md` describes the fields.
//! Workers add when an attempt starts and ends (see `lightkeel_sdk::Worker`).

use std::time::{SystemTime, UNIX_EPOCH};

use lightkeel_core::{Event, Labels, RunRef, TaskState, TaskView};
use lightkeel_telemetry::HISTORY as TARGET;

/// The dashboards open a workflow from `view_from_ms` to `view_to_ms`, just around it.
const VIEW_MARGIN_MS: u64 = 100;

macro_rules! activity {
    ($level:ident, $run:expr, $queue:expr, $status:expr, $($rest:tt)+) => {{
        let run: &RunRef = $run;
        tracing::$level!(
            target: TARGET,
            status = $status,
            workflow.id = %run.workflow_id,
            task.id = %run.id,
            activity = %run.block.as_deref().unwrap_or($queue),
            attempt = run.attempt,
            task.queue = %$queue,
            $($rest)+
        )
    }};
}

/// Call right after the submit: its first activities are logged when the lock is released.
pub fn submitted(task: &TaskView, label: Option<&str>) {
    tracing::info!(
        target: TARGET,
        event = "workflow_submitted",
        workflow.id = %task.id,
        task.queue = %task.queue,
        label = label.unwrap_or_default(),
        task.labels = %joined(&task.labels),
        view_from_ms = task.created_at_ms.saturating_sub(VIEW_MARGIN_MS),
        "workflow submitted"
    );
}

pub fn log(event: &Event) {
    match event {
        Event::Submitted { run, queue } => {
            activity!(info, run, queue, "waiting", "activity scheduled");
        }
        Event::Retrying {
            run,
            queue,
            backoff,
        } => {
            let backoff_ms = backoff.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "retrying",
                backoff_ms,
                "activity will be retried"
            );
        }
        Event::QueueControlled {
            queue,
            action,
            paused,
            reject_submits,
        } => {
            tracing::warn!(
                target: "lightkeel::audit",
                %queue,
                action = action.as_str(),
                paused,
                reject_submits,
                "queue {}", action.as_str()
            );
        }
        Event::Sleeping {
            run,
            queue,
            duration,
        } => {
            let duration_ms = duration.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "sleeping",
                duration_ms,
                "the activity sleeps; no worker is held"
            );
        }
        Event::Awaiting { run, queue, group } => activity!(
            info,
            run,
            queue,
            "waiting_for_children",
            group = %group,
            "the activity waits for its children; no worker is held"
        ),
        Event::AwaitingSignal { run, queue, signal } => activity!(
            info,
            run,
            queue,
            "waiting_for_signal",
            signal = %signal,
            "the activity waits for a signal; no worker is held"
        ),
        Event::SignalDelivered {
            run,
            queue,
            signal,
            timed_out,
        } => activity!(
            info,
            run,
            queue,
            if *timed_out { "signal_timed_out" } else { "signal_received" },
            signal = %signal,
            "the activity's wait for a signal ended"
        ),
        Event::Joined {
            run,
            queue,
            group,
            outcome,
        } => activity!(
            info,
            run,
            queue,
            "children_joined",
            group = %group,
            outcome = ?outcome,
            "the join of its children is decided; the activity is queued"
        ),
        Event::Woke { run, queue, lag } => {
            let lag_ms = lag.as_millis() as u64;
            activity!(
                info,
                run,
                queue,
                "woke",
                lag_ms,
                "timer fired; the activity is queued"
            );
        }
        Event::TimedOut { run, queue, total } => activity!(
            warn,
            run,
            queue,
            "timed_out",
            total = *total,
            "the activity ran out of time"
        ),
        Event::AttemptStopped {
            run,
            queue,
            waited,
            confirmed,
        } => activity!(
            info,
            run,
            queue,
            "stopped",
            waited_ms = waited.as_millis() as u64,
            confirmed = *confirmed,
            "the attempt that timed out has stopped; its retry may start"
        ),
        Event::AwaitingEffect {
            run,
            queue,
            resource,
            needs_reconciliation,
        } => {
            if *needs_reconciliation {
                activity!(
                    warn,
                    run,
                    queue,
                    "needs_reconciliation",
                    resource = %resource,
                    "the outcome of a call is unknown and no verifier will find it: decide it with reconcile"
                );
            } else {
                activity!(
                    info,
                    run,
                    queue,
                    "verifying",
                    resource = %resource,
                    "the outcome of a call is unknown: its verifier looks it up; no worker is held"
                );
            }
        }
        Event::Reconciled {
            queue,
            resource,
            outcome,
        } => tracing::warn!(
            target: TARGET,
            queue = queue.as_str(),
            resource = resource.as_str(),
            ?outcome,
            "unknown outcome reconciled"
        ),
        Event::Circuit { resource, state } => match state {
            lightkeel_core::CircuitState::Open => tracing::warn!(
                target: TARGET,
                resource = resource.as_str(),
                "circuit opened: too many calls failed; its tasks wait, using up no attempts"
            ),
            lightkeel_core::CircuitState::HalfOpen => tracing::info!(
                target: TARGET,
                resource = resource.as_str(),
                "circuit half-open: one task probes the resource"
            ),
            lightkeel_core::CircuitState::Closed => tracing::info!(
                target: TARGET,
                resource = resource.as_str(),
                "circuit closed: the probe went through"
            ),
        },
        Event::ResourceFreed { .. } => {}
        Event::Effect { resource, state } => tracing::info!(
            target: TARGET,
            resource = resource.as_str(),
            state = state.as_str(),
            "side effect recorded"
        ),
        Event::LeaseExpired { run, queue } => activity!(
            warn,
            run,
            queue,
            "lost",
            "the worker stopped responding; its lease expired"
        ),
        Event::Finished {
            run,
            queue,
            state,
            error,
            total_time,
            ..
        } => {
            // The worker logged a success.
            if *state != TaskState::Succeeded {
                let error = error.as_deref().unwrap_or_default();
                activity!(
                    warn,
                    run,
                    queue,
                    state.as_str(),
                    error,
                    "activity ended without success"
                );
            }
            if run.workflow_id == run.id {
                finished(run.id, queue, *state, *total_time);
            }
        }
        Event::TaskFinished {
            id,
            queue,
            state,
            total_time,
            ..
        } => finished(*id, queue, *state, *total_time),
        Event::Started { .. }
        | Event::Requeued { .. }
        | Event::Checkpointed { .. }
        | Event::Signalled { .. }
        | Event::PagedIn { .. } => {}
    }
}

/// Labels as one log field, `name=value` separated by commas, for the dashboards to show and
/// search.
fn joined(labels: &Labels) -> String {
    let mut out = String::new();
    for (i, (name, value)) in labels.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(name);
        out.push('=');
        out.push_str(value);
    }
    out
}

fn finished(id: lightkeel_core::TaskId, queue: &str, state: TaskState, took: std::time::Duration) {
    let duration_ms = took.as_millis() as u64;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64);
    let view_to_ms = now_ms + VIEW_MARGIN_MS.max(duration_ms / 20);
    macro_rules! line {
        ($level:ident) => {
            tracing::$level!(
                target: TARGET,
                event = "workflow_finished",
                workflow.id = %id,
                task.queue = %queue,
                state = state.as_str(),
                duration_ms,
                view_to_ms,
                "workflow finished"
            )
        };
    }
    // Warnings are always exported, so no unsuccessful workflow is missing from the list.
    if state == TaskState::Succeeded {
        line!(info);
    } else {
        line!(warn);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_are_joined_in_name_order() {
        assert_eq!(joined(&Labels::new()), "");
        let labels = Labels::from([
            ("region".to_owned(), "eu".to_owned()),
            ("customer".to_owned(), "acme".to_owned()),
        ]);
        assert_eq!(joined(&labels), "customer=acme,region=eu");
    }
}
