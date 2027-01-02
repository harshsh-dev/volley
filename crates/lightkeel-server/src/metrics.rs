//! Prometheus metrics. Labels stay low-cardinality: queue and state only, never task ids or keys.
//! Task labels are exported only by name from an allow-list (`METRIC_LABELS`), each with a
//! bounded number of values.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use lightkeel_core::{Event, Labels, NodeStatus, QueueStats, TaskState};
use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
    TextEncoder,
};

/// Close enough together for useful quantiles up to 10 minutes: with a large backlog, waits
/// of one to five minutes are normal.
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 20.0, 30.0, 45.0,
    60.0, 90.0, 120.0, 180.0, 300.0, 600.0,
];

pub struct Metrics {
    registry: Registry,
    submitted: IntCounterVec,
    started: IntCounterVec,
    finished: IntCounterVec,
    retried: IntCounterVec,
    lease_expired: IntCounterVec,
    timeouts: IntCounterVec,
    polls: IntCounterVec,
    queue_wait: HistogramVec,
    run_time: HistogramVec,
    total_time: HistogramVec,
    running: IntGaugeVec,
    max_running: IntGaugeVec,
    ready: IntGaugeVec,
    key_blocked: IntGaugeVec,
    retry_wait: IntGaugeVec,
    sleeping: IntGaugeVec,
    paged: IntGaugeVec,
    paused: IntGaugeVec,
    rejecting: IntGaugeVec,
    queue_controls: IntCounterVec,
    schedule_runs: IntCounterVec,
    paged_in: IntCounterVec,
    wake_lag: HistogramVec,
    stop_wait: HistogramVec,
    effects: IntCounterVec,
    effects_held: IntGaugeVec,
    effect_oldest_unknown: IntGaugeVec,
    reconciliation_pending: IntGaugeVec,
    reconciliations: IntCounterVec,
    resource_in_flight: IntGaugeVec,
    resource_circuit: IntGaugeVec,
    circuit_changes: IntCounterVec,
    tasks_in_memory: IntGauge,
    leader: IntGauge,
    task_graphs_finished: IntCounterVec,
    task_graph_time: HistogramVec,
    checkpoints: IntCounterVec,
    joins: IntCounterVec,
    signals: IntCounterVec,
    store_writes: IntCounterVec,
    store_write_time: HistogramVec,
    store_batch_size: HistogramVec,
    by_label: ByLabel,
}

/// Most values of one task label exported; tasks with any other value count as
/// [`OTHER_VALUE`], so a label with a value per task cannot flood the metrics.
pub const MAX_LABEL_VALUES: usize = 100;
/// The value tasks beyond [`MAX_LABEL_VALUES`] are counted under.
pub const OTHER_VALUE: &str = "_other";

/// Finished tasks by the labels named in `METRIC_LABELS`.
struct ByLabel {
    names: Vec<String>,
    finished: IntCounterVec,
    /// Values exported so far, by label name.
    seen: Mutex<HashMap<String, HashSet<String>>>,
}

impl ByLabel {
    fn record(&self, labels: Option<&Labels>, queue: &str, state: TaskState) {
        let Some(labels) = labels else {
            return;
        };
        for name in &self.names {
            let Some(value) = labels.get(name) else {
                continue;
            };
            let value = self.bounded(name, value);
            self.finished
                .with_label_values(&[queue, name, value, state.as_str()])
                .inc();
        }
    }

    /// `value`, or [`OTHER_VALUE`] once `name` has [`MAX_LABEL_VALUES`] others.
    fn bounded<'a>(&self, name: &str, value: &'a str) -> &'a str {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let values = seen.entry(name.to_owned()).or_default();
        if values.contains(value) {
            return value;
        }
        if values.len() < MAX_LABEL_VALUES {
            values.insert(value.to_owned());
            return value;
        }
        OTHER_VALUE
    }
}

/// Names in `METRIC_LABELS`: comma-separated, blanks ignored. An invalid name is left out
/// with a warning.
pub fn metric_labels(list: &str) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for name in list.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        match lightkeel_core::label_name(name) {
            Ok(()) if !names.iter().any(|n| n == name) => names.push(name.to_owned()),
            Ok(()) => {}
            Err(err) => tracing::warn!(%err, "METRIC_LABELS: left out"),
        }
    }
    names
}

fn counter(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntCounterVec, prometheus::Error> {
    let c = IntCounterVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(c.clone()))?;
    Ok(c)
}

fn gauge(registry: &Registry, name: &str, help: &str) -> Result<IntGaugeVec, prometheus::Error> {
    let g = IntGaugeVec::new(Opts::new(name, help), &["queue"])?;
    registry.register(Box::new(g.clone()))?;
    Ok(g)
}

fn gauge_with(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec, prometheus::Error> {
    let g = IntGaugeVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(g.clone()))?;
    Ok(g)
}

fn histogram(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<HistogramVec, prometheus::Error> {
    let h = HistogramVec::new(
        HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS.to_vec()),
        labels,
    )?;
    registry.register(Box::new(h.clone()))?;
    Ok(h)
}

impl Metrics {
    /// Exports the task labels named in `METRIC_LABELS`. Fails only if a metric is
    /// malformed, which the tests rule out for these fixed names.
    pub fn new() -> Result<Self, prometheus::Error> {
        let names = std::env::var("METRIC_LABELS").unwrap_or_default();
        Self::with_labels(metric_labels(&names))
    }

    /// Exports the task labels `names`.
    pub fn with_labels(names: Vec<String>) -> Result<Self, prometheus::Error> {
        let r = Registry::new_custom(Some("lightkeel".into()), None)?;
        let tasks_in_memory = IntGauge::new(
            "tasks_in_memory",
            "Tasks held by the scheduler, including finished ones within retention",
        )?;
        r.register(Box::new(tasks_in_memory.clone()))?;
        let leader = IntGauge::new(
            "leader",
            "1 while this orchestrator leads and serves; 0 as a standby or with a lapsed lease",
        )?;
        r.register(Box::new(leader.clone()))?;
        Ok(Self {
            leader,
            submitted: counter(&r, "tasks_submitted_total", "Tasks accepted", &["queue"])?,
            started: counter(
                &r,
                "tasks_started_total",
                "Executions leased to workers",
                &["queue"],
            )?,
            finished: counter(
                &r,
                "tasks_finished_total",
                "Tasks reaching a terminal state",
                &["queue", "state"],
            )?,
            retried: counter(
                &r,
                "tasks_retried_total",
                "Executions scheduled for retry",
                &["queue"],
            )?,
            lease_expired: counter(
                &r,
                "lease_expired_total",
                "Leases that expired without completion",
                &["queue"],
            )?,
            timeouts: counter(
                &r,
                "task_timeouts_total",
                "Executions out of time, by block (the queue for a task without a plan): \
                 kind=attempt (timeout_ms) or total (max_duration_ms)",
                &["queue", "block", "kind"],
            )?,
            polls: counter(
                &r,
                "worker_polls_total",
                "Worker poll requests",
                &["queue", "result"],
            )?,
            queue_wait: histogram(
                &r,
                "task_queue_wait_seconds",
                "Time from ready to started",
                &["queue"],
            )?,
            run_time: histogram(
                &r,
                "task_run_seconds",
                "Time of the last execution attempt",
                &["queue", "state"],
            )?,
            total_time: histogram(
                &r,
                "task_total_seconds",
                "Time from submit to terminal state",
                &["queue", "state"],
            )?,
            running: gauge(&r, "queue_running", "Executions running now")?,
            max_running: gauge(&r, "queue_max_running", "Concurrency limit of the queue")?,
            ready: gauge(&r, "queue_ready", "Tasks ready and waiting for a permit")?,
            key_blocked: gauge(
                &r,
                "queue_key_blocked",
                "Tasks waiting behind their concurrency key",
            )?,
            retry_wait: gauge(&r, "queue_retry_wait", "Tasks waiting for retry backoff")?,
            sleeping: gauge(
                &r,
                "queue_sleeping",
                "Executions and tasks waiting for a timer (delay_ms or sleep), holding no worker",
            )?,
            paged: gauge(
                &r,
                "queue_paged",
                "Tasks waiting in PostgreSQL, not in memory, until those ahead of them start",
            )?,
            paused: gauge(
                &r,
                "queue_paused",
                "1 while the queue is paused: no new leases",
            )?,
            rejecting: gauge(
                &r,
                "queue_rejecting_submits",
                "1 while the queue refuses new tasks (drain, or pause with reject_submits)",
            )?,
            queue_controls: counter(
                &r,
                "queue_controls_total",
                "Operator actions on queues; each also has an audit entry",
                &["queue", "action"],
            )?,
            schedule_runs: counter(
                &r,
                "schedule_runs_total",
                "Runs of schedules that came due, by outcome: started, duplicate, skipped_overlap, missed, paused, refused",
                &["schedule", "outcome"],
            )?,
            paged_in: counter(
                &r,
                "paged_in_total",
                "Waiting tasks loaded from PostgreSQL into memory",
                &["queue"],
            )?,
            wake_lag: histogram(
                &r,
                "timer_wake_lag_seconds",
                "How late timers fire after their due time (delay_ms and sleep)",
                &["queue"],
            )?,
            stop_wait: histogram(
                &r,
                "attempt_stop_wait_seconds",
                "How long a retry after a timeout waited for the attempt before it to stop",
                &["queue"],
            )?,
            effects: counter(
                &r,
                "effects_total",
                "Side effects moved to a state: not_sent (recorded before the call), sent_unknown (the request went out), confirmed, rejected",
                &["resource", "state"],
            )?,
            effects_held: gauge_with(
                &r,
                "effects",
                "Entries of the side-effect ledger, by state",
                &["resource", "state"],
            )?,
            effect_oldest_unknown: gauge_with(
                &r,
                "effect_oldest_unknown_seconds",
                "Age of the oldest side effect whose outcome is unknown (sent_unknown)",
                &["resource"],
            )?,
            reconciliation_pending: gauge_with(
                &r,
                "reconciliation_pending",
                "Executions that wait for a decision on the unknown outcome of a call: no verifier will find it",
                &["queue", "resource"],
            )?,
            reconciliations: counter(
                &r,
                "reconciliations_total",
                "Unknown outcomes decided with reconcile",
                &["queue", "resource", "outcome"],
            )?,
            resource_in_flight: gauge_with(
                &r,
                "resource_in_flight",
                "Tasks (task_start) or calls (per_call) running against a resource now",
                &["resource"],
            )?,
            resource_circuit: gauge_with(
                &r,
                "resource_circuit",
                "1 for the state a resource's circuit is in (closed, open, half_open), 0 for the others",
                &["resource", "state"],
            )?,
            circuit_changes: counter(
                &r,
                "resource_circuit_changes_total",
                "Times a resource's circuit moved to a state",
                &["resource", "state"],
            )?,
            tasks_in_memory,
            task_graphs_finished: counter(
                &r,
                "task_graphs_finished_total",
                "Multi-block tasks reaching a terminal state",
                &["state"],
            )?,
            task_graph_time: histogram(
                &r,
                "task_graph_total_seconds",
                "Time from submit to terminal state of multi-block tasks",
                &["state"],
            )?,
            checkpoints: counter(
                &r,
                "checkpoints_total",
                "Sub-block checkpoints recorded",
                &["queue"],
            )?,
            joins: counter(
                &r,
                "child_joins_total",
                "Groups of child tasks whose join was decided, by outcome",
                &["queue", "outcome"],
            )?,
            signals: counter(
                &r,
                "signals_total",
                "Signals taken by tasks (sent) and waits for one that ended (delivered, timed_out)",
                &["queue", "outcome"],
            )?,
            store_writes: counter(
                &r,
                "store_writes_total",
                "Store transactions by result",
                &["result"],
            )?,
            store_write_time: histogram(
                &r,
                "store_write_seconds",
                "Time to commit one store batch",
                &[],
            )?,
            store_batch_size: {
                let h = HistogramVec::new(
                    HistogramOpts::new(
                        "store_batch_changes",
                        "Changes merged into one store transaction",
                    )
                    .buckets(vec![
                        1.0, 5.0, 10.0, 50.0, 100.0, 500.0, 1_000.0, 5_000.0, 20_000.0,
                    ]),
                    &[],
                )?;
                r.register(Box::new(h.clone()))?;
                h
            },
            by_label: ByLabel {
                names,
                finished: counter(
                    &r,
                    "tasks_finished_by_label_total",
                    "Tasks (with or without a plan, not their blocks) reaching a terminal state, \
                     by a task label named in METRIC_LABELS: label is its name, value its value",
                    &["queue", "label", "value", "state"],
                )?,
                seen: Mutex::default(),
            },
            registry: r,
        })
    }

    pub fn record(&self, event: &Event) {
        match event {
            Event::Submitted { queue, .. } => self.submitted.with_label_values(&[queue]).inc(),
            Event::Started { queue, queue_wait } => {
                self.started.with_label_values(&[queue]).inc();
                self.queue_wait
                    .with_label_values(&[queue])
                    .observe(queue_wait.as_secs_f64());
            }
            Event::Retrying { queue, .. } => self.retried.with_label_values(&[queue]).inc(),
            Event::Requeued { .. } => {}
            Event::LeaseExpired { queue, .. } => {
                self.lease_expired.with_label_values(&[queue]).inc()
            }
            Event::Woke { queue, lag, .. } => self
                .wake_lag
                .with_label_values(&[queue.as_str()])
                .observe(lag.as_secs_f64()),
            Event::Effect { resource, state } => self
                .effects
                .with_label_values(&[resource.as_str(), state.as_str()])
                .inc(),
            Event::Reconciled {
                queue,
                resource,
                outcome,
            } => self
                .reconciliations
                .with_label_values(&[
                    queue.as_str(),
                    resource.as_str(),
                    match outcome {
                        lightkeel_core::Verdict::Confirmed => "confirmed",
                        lightkeel_core::Verdict::Rejected => "rejected",
                    },
                ])
                .inc(),
            Event::Circuit { resource, state } => self
                .circuit_changes
                .with_label_values(&[resource.as_str(), state.as_str()])
                .inc(),
            Event::ResourceFreed { .. } => {}
            Event::AttemptStopped { queue, waited, .. } => self
                .stop_wait
                .with_label_values(&[queue.as_str()])
                .observe(waited.as_secs_f64()),
            Event::Sleeping { .. }
            | Event::Awaiting { .. }
            | Event::AwaitingSignal { .. }
            | Event::AwaitingEffect { .. } => {}
            Event::Signalled { queue, .. } => {
                self.signals
                    .with_label_values(&[queue.as_str(), "sent"])
                    .inc();
            }
            Event::SignalDelivered {
                queue, timed_out, ..
            } => self
                .signals
                .with_label_values(&[
                    queue.as_str(),
                    if *timed_out { "timed_out" } else { "delivered" },
                ])
                .inc(),
            Event::Joined { queue, outcome, .. } => self
                .joins
                .with_label_values(&[
                    queue.as_str(),
                    match outcome {
                        NodeStatus::Succeeded => "succeeded",
                        NodeStatus::Failed => "failed",
                        NodeStatus::Running => "running",
                    },
                ])
                .inc(),
            Event::QueueControlled { queue, action, .. } => self
                .queue_controls
                .with_label_values(&[queue.as_str(), action.as_str()])
                .inc(),
            Event::TimedOut { run, queue, total } => self
                .timeouts
                .with_label_values(&[
                    queue.as_str(),
                    run.block.as_deref().unwrap_or(queue),
                    if *total { "total" } else { "attempt" },
                ])
                .inc(),
            Event::Finished {
                queue,
                state,
                run_time,
                total_time,
                labels: task_labels,
                ..
            } => {
                self.by_label.record(task_labels.as_deref(), queue, *state);
                let labels = [queue.as_str(), state.as_str()];
                self.finished.with_label_values(&labels).inc();
                if let Some(run) = run_time {
                    self.run_time
                        .with_label_values(&labels)
                        .observe(run.as_secs_f64());
                }
                self.total_time
                    .with_label_values(&labels)
                    .observe(total_time.as_secs_f64());
            }
            Event::TaskFinished {
                queue,
                state,
                total_time,
                labels,
                ..
            } => {
                self.by_label.record(labels.as_deref(), queue, *state);
                self.task_graphs_finished
                    .with_label_values(&[state.as_str()])
                    .inc();
                self.task_graph_time
                    .with_label_values(&[state.as_str()])
                    .observe(total_time.as_secs_f64());
            }
            Event::Checkpointed { queue } => self.checkpoints.with_label_values(&[queue]).inc(),
            Event::PagedIn { queue, count } => self
                .paged_in
                .with_label_values(&[queue])
                .inc_by(u64::try_from(*count).unwrap_or(u64::MAX)),
        }
    }

    pub fn record_store_write(&self, changes: usize, took: std::time::Duration, ok: bool) {
        self.store_writes
            .with_label_values(&[if ok { "ok" } else { "error" }])
            .inc();
        if ok {
            self.store_write_time
                .with_label_values(&[] as &[&str])
                .observe(took.as_secs_f64());
            #[allow(clippy::cast_precision_loss)]
            self.store_batch_size
                .with_label_values(&[] as &[&str])
                .observe(changes as f64);
        }
    }

    pub fn record_poll(&self, queue: &str, got_tasks: bool) {
        let result = if got_tasks { "tasks" } else { "empty" };
        self.polls.with_label_values(&[queue, result]).inc();
    }

    pub fn record_schedule_run(&self, schedule: &str, outcome: &str) {
        self.schedule_runs
            .with_label_values(&[schedule, outcome])
            .inc();
    }

    pub fn set_leader(&self, serving: bool) {
        self.leader.set(i64::from(serving));
    }

    pub fn set_queue_stats(&self, stats: &[QueueStats], tasks_in_memory: usize) {
        for s in stats {
            let q = [s.name.as_str()];
            self.running.with_label_values(&q).set(i64::from(s.running));
            self.max_running
                .with_label_values(&q)
                .set(i64::from(s.max_running));
            self.ready.with_label_values(&q).set(to_i64(s.ready));
            self.key_blocked
                .with_label_values(&q)
                .set(to_i64(s.key_blocked));
            self.retry_wait
                .with_label_values(&q)
                .set(to_i64(s.retry_wait));
            self.sleeping.with_label_values(&q).set(to_i64(s.sleeping));
            self.paged
                .with_label_values(&q)
                .set(i64::try_from(s.paged).unwrap_or(i64::MAX));
            self.paused.with_label_values(&q).set(i64::from(s.paused));
            self.rejecting
                .with_label_values(&q)
                .set(i64::from(s.reject_submits));
        }
        self.tasks_in_memory.set(to_i64(tasks_in_memory));
    }

    /// From the ledger, when the metrics are read: walking it is too much for every tick.
    pub fn set_effect_stats(
        &self,
        stats: &std::collections::BTreeMap<String, lightkeel_core::EffectStats>,
        now_ms: u64,
    ) {
        self.effects_held.reset();
        self.effect_oldest_unknown.reset();
        for (resource, s) in stats {
            for (state, n) in [
                ("not_sent", s.not_sent),
                ("sent_unknown", s.sent_unknown),
                ("confirmed", s.confirmed),
                ("rejected", s.rejected),
            ] {
                self.effects_held
                    .with_label_values(&[resource.as_str(), state])
                    .set(i64::try_from(n).unwrap_or(i64::MAX));
            }
            if let Some(at) = s.oldest_unknown_ms {
                self.effect_oldest_unknown
                    .with_label_values(&[resource.as_str()])
                    .set(i64::try_from(now_ms.saturating_sub(at) / 1_000).unwrap_or(i64::MAX));
            }
        }
    }

    /// Set at each scrape, like the ledger's gauges.
    pub fn set_reconciliation_pending(
        &self,
        pending: &std::collections::BTreeMap<(String, String), u64>,
    ) {
        self.reconciliation_pending.reset();
        for ((queue, resource), n) in pending {
            self.reconciliation_pending
                .with_label_values(&[queue.as_str(), resource.as_str()])
                .set(i64::try_from(*n).unwrap_or(i64::MAX));
        }
    }

    /// Set at each scrape: each resource's in-flight count and circuit state.
    pub fn set_resource_stats(
        &self,
        stats: &[(String, u32, Option<lightkeel_core::CircuitState>)],
    ) {
        self.resource_in_flight.reset();
        self.resource_circuit.reset();
        for (name, in_flight, circuit) in stats {
            self.resource_in_flight
                .with_label_values(&[name.as_str()])
                .set(i64::from(*in_flight));
            if let Some(current) = circuit {
                for state in lightkeel_core::CircuitState::ALL {
                    self.resource_circuit
                        .with_label_values(&[name.as_str(), state.as_str()])
                        .set(i64::from(state == *current));
                }
            }
        }
    }

    pub fn render(&self) -> String {
        let mut buf = Vec::new();
        if let Err(err) = TextEncoder::new().encode(&self.registry.gather(), &mut buf) {
            tracing::error!(%err, "metrics encoding failed");
        }
        String::from_utf8(buf).unwrap_or_default()
    }
}

fn to_i64(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use lightkeel_core::{RunRef, TaskId};
    use std::time::Duration;

    fn finished(labels: &[(&str, &str)], state: TaskState) -> Event {
        let id = TaskId::new_v4();
        Event::Finished {
            run: RunRef {
                workflow_id: id,
                id,
                block: None,
                attempt: 1,
            },
            queue: "q".into(),
            state,
            error: None,
            run_time: None,
            total_time: Duration::ZERO,
            labels: (!labels.is_empty()).then(|| {
                Box::new(
                    labels
                        .iter()
                        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                        .collect(),
                )
            }),
        }
    }

    fn lines(m: &Metrics) -> Vec<String> {
        m.render()
            .lines()
            .filter(|l| l.starts_with("lightkeel_tasks_finished_by_label_total{"))
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn counts_only_allowed_labels() {
        let m = Metrics::with_labels(vec!["customer".into()]).unwrap();
        m.record(&finished(
            &[("customer", "acme"), ("batch", "b1")],
            TaskState::Succeeded,
        ));
        m.record(&finished(&[("customer", "acme")], TaskState::Failed));
        m.record(&finished(&[("batch", "b2")], TaskState::Succeeded));
        m.record(&finished(&[], TaskState::Succeeded));
        let mut got = lines(&m);
        got.sort();
        assert_eq!(
            got,
            vec![
                r#"lightkeel_tasks_finished_by_label_total{label="customer",queue="q",state="failed",value="acme"} 1"#,
                r#"lightkeel_tasks_finished_by_label_total{label="customer",queue="q",state="succeeded",value="acme"} 1"#,
            ]
        );
    }

    #[test]
    fn values_past_the_limit_count_as_other() {
        let m = Metrics::with_labels(vec!["customer".into()]).unwrap();
        for i in 0..=MAX_LABEL_VALUES {
            m.record(&finished(
                &[("customer", &format!("c{i}"))],
                TaskState::Succeeded,
            ));
        }
        m.record(&finished(&[("customer", "c0")], TaskState::Succeeded));
        let got = lines(&m);
        assert_eq!(got.len(), MAX_LABEL_VALUES + 1);
        assert!(
            got.iter()
                .any(|l| l.contains(r#"value="_other""#) && l.ends_with(" 1"))
        );
        assert!(
            got.iter()
                .any(|l| l.contains(r#"value="c0""#) && l.ends_with(" 2"))
        );
    }

    #[test]
    fn metric_labels_are_read_from_a_list() {
        assert_eq!(
            metric_labels(" customer, tier,,customer, 9bad "),
            vec!["customer".to_owned(), "tier".to_owned()]
        );
        assert!(metric_labels("").is_empty());
    }
}
