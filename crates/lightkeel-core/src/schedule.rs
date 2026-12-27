//! Schedules: tasks submitted on a cron schedule.
//!
//! The scheduler only keeps schedules and persists their changes, in the same batches as the
//! tasks they start, so a run and the schedule's record of it commit together. When runs are
//! due, and what a cron expression means, is the server's to decide: the core has no clock of
//! its own and no calendar.

use serde::{Deserialize, Serialize};

use crate::model::{SubmitRequest, TaskId};

/// What to do with runs that came due while no orchestrator was running them (downtime, a
/// failover, a paused schedule is different: see [`ScheduleConfig::paused`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatchUp {
    /// Run none of the runs that are late; wait for the next one.
    Skip,
    /// Run the latest of the late runs, once.
    #[default]
    Once,
    /// Run every late run, oldest first.
    All,
}

/// What to do when a run comes due while the previous run has not finished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Overlap {
    /// Do not start this run.
    #[default]
    Skip,
    /// Submit it; it starts once the previous run has finished. Runs share a concurrency
    /// key (the task's own, or `schedule:<name>`), so this holds while the queue's
    /// `max_per_key` is 1, the default.
    Queue,
    /// Cancel the previous run, then start this one.
    CancelPrevious,
}

/// A schedule as a client sets it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleConfig {
    /// A cron expression: minute, hour, day of month, month, day of week, with an optional
    /// seconds field in front (`0 3 * * *`: daily at 03:00).
    pub cron: String,
    /// IANA time zone the cron expression is read in, such as `Europe/Berlin`. Default UTC.
    #[serde(default = "utc")]
    pub time_zone: String,
    /// The task each run submits.
    pub task: SubmitRequest,
    #[serde(default)]
    pub catch_up: CatchUp,
    #[serde(default)]
    pub overlap: Overlap,
    /// The idempotency key of each run, from `{name}`, `{time}` (the run's scheduled time,
    /// RFC 3339 in UTC), `{date}` (its date in the schedule's time zone) and `{unix_ms}`.
    /// Default `schedule:{name}:{time}`. A run whose key is already taken does not start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Paused: runs that come due are skipped, not caught up later.
    #[serde(default)]
    pub paused: bool,
}

fn utc() -> String {
    "UTC".into()
}

/// A schedule as the API shows it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleView {
    pub name: String,
    #[serde(flatten)]
    pub config: ScheduleConfig,
    /// Runs scheduled up to this time (unix ms) are dealt with: started or skipped.
    pub handled_until_ms: u64,
    /// The task of the latest run that started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_task_id: Option<TaskId>,
    /// When the latest run that started was scheduled (unix ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at_ms: Option<u64>,
    /// When the next run is scheduled (unix ms); absent while paused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at_ms: Option<u64>,
}

/// A schedule and how far it has run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Schedule {
    pub config: ScheduleConfig,
    /// Runs scheduled up to this time (unix ms) are dealt with: started or skipped. When the
    /// schedule was created, its creation time.
    pub handled_until_ms: u64,
    /// The task of the latest run that started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_task: Option<TaskId>,
    /// When the latest run that started was scheduled (unix ms).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_ms: Option<u64>,
}
