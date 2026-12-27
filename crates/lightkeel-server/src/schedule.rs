//! Schedules: which runs are due, and starting them.
//!
//! The scheduler keeps each schedule and how far it has run (`handled_until_ms`). Once a
//! second the leader looks for runs that came due since then, submits their tasks and
//! moves `handled_until_ms` on, in one durable step: the tasks and the schedule commit in
//! the same transaction, so after a crash or a failover a run is neither lost nor started
//! twice. Each run also has an idempotency key, so a run that was started already does not
//! start again even when its task is long gone.

use std::sync::Arc;
use std::time::Duration;

use croner::Cron;
use croner::parser::CronParser;
use jiff::tz::TimeZone;
use jiff::{Timestamp, ZonedDateTime};
use lightkeel_core::{
    CatchUp, Error, Overlap, Schedule, ScheduleConfig, ScheduleView, Stored, SubmitRequest, TaskId,
    TaskView,
};

use crate::history;
use crate::state::{AppState, NotDurable};

/// A run more than this late counts as missed: the catch-up policy decides whether it runs.
pub const LATE_AFTER_MS: u64 = 60_000;
/// Most runs one schedule starts in one pass; the rest start in the next ones.
pub const MAX_RUNS_PER_PASS: usize = 1_000;
/// Most missed runs counted for the metrics in one pass.
const MAX_MISSED_COUNTED: u64 = 100_000;
/// How often the leader looks for due runs.
pub const PASS_EVERY: Duration = Duration::from_secs(1);
const DEFAULT_KEY: &str = "schedule:{name}:{time}";
const MAX_KEY_TEMPLATE_LEN: usize = 256;

/// A schedule's cron expression read in its time zone, and its key template.
#[derive(Debug, Clone)]
pub struct Plan {
    cron: Cron,
    zone: TimeZone,
    key: String,
}

/// Checks a schedule as a client sets it, and reads it.
pub fn parse(config: &ScheduleConfig) -> Result<Plan, String> {
    let cron = CronParser::new()
        .parse(&config.cron)
        .map_err(|e| format!("cron {:?}: {e}", config.cron))?;
    let zone = TimeZone::get(&config.time_zone)
        .map_err(|_| format!("time_zone {:?} is not an IANA time zone", config.time_zone))?;
    let key = config.key.clone().unwrap_or_else(|| DEFAULT_KEY.into());
    check_key(&key)?;
    let plan = Plan { cron, zone, key };
    if plan.next_after(unix_ms()).is_none() {
        return Err(format!("cron {:?} never comes due", config.cron));
    }
    Ok(plan)
}

/// A key template must name each run apart: by its time or its date.
fn check_key(key: &str) -> Result<(), String> {
    if key.len() > MAX_KEY_TEMPLATE_LEN {
        return Err(format!(
            "key is longer than {MAX_KEY_TEMPLATE_LEN} characters"
        ));
    }
    let mut rest = key;
    let mut dated = false;
    while let Some(open) = rest.find('{') {
        let after = rest.get(open + 1..).unwrap_or_default();
        let close = after
            .find('}')
            .ok_or_else(|| format!("key {key:?} has a {{ without a }}"))?;
        match after.get(..close).unwrap_or_default() {
            "name" => {}
            "time" | "date" | "unix_ms" => dated = true,
            other => {
                return Err(format!(
                    "key {key:?}: unknown {{{other}}}; use {{name}}, {{time}}, {{date}} or {{unix_ms}}"
                ));
            }
        }
        rest = after.get(close + 1..).unwrap_or_default();
    }
    if dated {
        Ok(())
    } else {
        Err(format!(
            "key {key:?} must hold {{time}}, {{date}} or {{unix_ms}}, so that runs differ"
        ))
    }
}

impl Plan {
    fn zoned(&self, ms: u64) -> Option<ZonedDateTime> {
        let ts = Timestamp::from_millisecond(i64::try_from(ms).ok()?).ok()?;
        Some(ts.to_zoned_datetime(self.zone.clone()))
    }

    fn ms_of(z: &ZonedDateTime) -> Option<u64> {
        u64::try_from(z.timestamp().as_millisecond()).ok()
    }

    /// The first run scheduled after `ms`.
    pub fn next_after(&self, ms: u64) -> Option<u64> {
        let next = self
            .cron
            .find_next_occurrence(&self.zoned(ms)?, false)
            .ok()?;
        Self::ms_of(&next)
    }

    /// The latest run scheduled at or before `ms`.
    pub fn latest_until(&self, ms: u64) -> Option<u64> {
        let prev = self
            .cron
            .find_previous_occurrence(&self.zoned(ms)?, true)
            .ok()?;
        Self::ms_of(&prev)
    }

    /// Runs scheduled in `(after, until]`, oldest first, at most `max`.
    fn runs_between(&self, after: u64, until: u64, max: usize) -> Vec<u64> {
        let mut out = Vec::new();
        let mut at = after;
        while out.len() < max {
            match self.next_after(at) {
                Some(t) if t <= until => {
                    out.push(t);
                    at = t;
                }
                _ => break,
            }
        }
        out
    }

    /// The idempotency key of the run of schedule `name` scheduled at `ms`.
    pub fn key(&self, name: &str, ms: u64) -> String {
        let (time, date) = self.zoned(ms).map_or_else(
            || (ms.to_string(), ms.to_string()),
            |z| (z.timestamp().to_string(), z.date().to_string()),
        );
        self.key
            .replace("{name}", name)
            .replace("{time}", &time)
            .replace("{date}", &date)
            .replace("{unix_ms}", &ms.to_string())
    }
}

/// What a pass does for one schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Due {
    /// Scheduled times to run, oldest first.
    pub runs: Vec<u64>,
    /// Late runs that the catch-up policy skips (counted up to a limit).
    pub missed: u64,
    /// The schedule's new `handled_until_ms`.
    pub handled_until_ms: u64,
}

/// The runs that come due between `handled_until_ms` (exclusive) and `now_ms` (inclusive).
///
/// Runs at most [`LATE_AFTER_MS`] late always run. Of later ones, `catch_up` decides:
/// none (`skip`), the latest, unless a run on time comes due in the same pass (`once`), or
/// all of them (`all`), at most [`MAX_RUNS_PER_PASS`] at a time.
pub fn due(plan: &Plan, handled_until_ms: u64, now_ms: u64, catch_up: CatchUp) -> Due {
    let unchanged = Due {
        runs: Vec::new(),
        missed: 0,
        handled_until_ms,
    };
    let Some(latest) = plan.latest_until(now_ms) else {
        return unchanged;
    };
    if latest <= handled_until_ms {
        return unchanged;
    }
    let late_until = now_ms.saturating_sub(LATE_AFTER_MS).max(handled_until_ms);
    if catch_up == CatchUp::All {
        let runs = plan.runs_between(handled_until_ms, now_ms, MAX_RUNS_PER_PASS);
        let handled = if runs.len() == MAX_RUNS_PER_PASS {
            runs.last().copied().unwrap_or(handled_until_ms)
        } else {
            latest
        };
        return Due {
            runs,
            missed: 0,
            handled_until_ms: handled,
        };
    }
    let on_time = plan.runs_between(late_until, now_ms, MAX_RUNS_PER_PASS);
    let late_latest = plan
        .latest_until(late_until)
        .filter(|&t| t > handled_until_ms);
    let mut missed = if late_latest.is_some() {
        count_between(plan, handled_until_ms, late_until)
    } else {
        0
    };
    let mut runs = Vec::new();
    if catch_up == CatchUp::Once
        && on_time.is_empty()
        && let Some(t) = late_latest
    {
        runs.push(t);
        missed = missed.saturating_sub(1);
    }
    // At most 60 runs are on time (one a second for a minute), so none are left for later.
    runs.extend(on_time);
    Due {
        runs,
        missed,
        handled_until_ms: latest,
    }
}

fn count_between(plan: &Plan, after: u64, until: u64) -> u64 {
    let mut n = 0;
    let mut at = after;
    while n < MAX_MISSED_COUNTED {
        match plan.next_after(at) {
            Some(t) if t <= until => {
                n += 1;
                at = t;
            }
            _ => break,
        }
    }
    n
}

pub fn view(name: &str, s: &Schedule, now_ms: u64) -> ScheduleView {
    let next = if s.config.paused {
        None
    } else {
        parse(&s.config)
            .ok()
            .and_then(|p| p.next_after(s.handled_until_ms.max(now_ms)))
    };
    ScheduleView {
        name: name.to_owned(),
        config: s.config.clone(),
        handled_until_ms: s.handled_until_ms,
        last_task_id: s.last_task,
        last_run_at_ms: s.last_run_ms,
        next_run_at_ms: next,
    }
}

/// What became of one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Its task was submitted.
    Started,
    /// Its key already had a task (an earlier pass started it).
    Duplicate,
    /// The previous run was still going (`overlap: skip`).
    SkippedOverlap,
    /// Late, and the catch-up policy skipped it.
    Missed,
    /// The schedule was paused.
    Paused,
    /// The submit was refused, for example by a queue that rejects submits.
    Refused,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Duplicate => "duplicate",
            Self::SkippedOverlap => "skipped_overlap",
            Self::Missed => "missed",
            Self::Paused => "paused",
            Self::Refused => "refused",
        }
    }
}

/// Starts the runs due at `now_ms` for every schedule. Returns each schedule's outcomes.
pub async fn fire_due(st: &AppState, now_ms: u64) -> Vec<(String, Vec<Outcome>)> {
    let schedules: Vec<(String, Schedule)> = st.run(|inner, _| {
        inner
            .sched
            .schedules()
            .map(|(n, s)| (n.clone(), s.clone()))
            .collect()
    });
    let mut out = Vec::new();
    for (name, schedule) in schedules {
        match fire_one(st, &name, &schedule, now_ms).await {
            Ok(outcomes) if !outcomes.is_empty() => {
                for o in &outcomes {
                    st.metrics.record_schedule_run(&name, o.as_str());
                }
                out.push((name, outcomes));
            }
            Ok(_) => {}
            Err(NotDurable) => {
                tracing::warn!(schedule = %name, "schedule run not committed; retrying");
            }
        }
    }
    out
}

/// The previous run of a schedule, as far as its overlap policy needs it.
enum Previous {
    /// None, or it has finished.
    Done,
    /// Unfinished, in memory.
    InMemory(TaskId),
    /// Unfinished, waiting in the store; loaded if it is to be cancelled.
    InStore(TaskId, Option<Stored>),
}

async fn previous(st: &AppState, s: &Schedule) -> Result<Previous, NotDurable> {
    let Some(id) = s.last_task else {
        return Ok(Previous::Done);
    };
    match st.run(|inner, _| inner.sched.get(id)) {
        Some(task) if task.state.is_terminal() => Ok(Previous::Done),
        Some(_) => Ok(Previous::InMemory(id)),
        None => match st.stored_view(id).await? {
            Some(task) if !task.state.is_terminal() => {
                let item = if s.config.overlap == Overlap::CancelPrevious {
                    st.claim(id).await?
                } else {
                    None
                };
                Ok(Previous::InStore(id, item))
            }
            _ => Ok(Previous::Done),
        },
    }
}

async fn fire_one(
    st: &AppState,
    name: &str,
    before: &Schedule,
    now_ms: u64,
) -> Result<Vec<Outcome>, NotDurable> {
    let Ok(plan) = parse(&before.config) else {
        return Ok(Vec::new()); // checked when set; a time zone may have left the database
    };
    let due = due(
        &plan,
        before.handled_until_ms,
        now_ms,
        before.config.catch_up,
    );
    if due.handled_until_ms == before.handled_until_ms {
        return Ok(Vec::new());
    }
    let missed = usize::try_from(due.missed).unwrap_or(0);
    let mut after = before.clone();
    after.handled_until_ms = due.handled_until_ms;
    if before.config.paused {
        let outcomes = vec![Outcome::Paused; missed + due.runs.len()];
        let saved = st
            .run_durable(|inner, _| {
                if inner.sched.schedule(name) != Some(before) {
                    return false;
                }
                inner.sched.put_schedule(name, after).is_ok()
            })
            .await?;
        return Ok(if saved { outcomes } else { Vec::new() });
    }

    // Runs whose key only the store still knows were started in an earlier life.
    let task = &before.config.task;
    let mut runs = Vec::with_capacity(due.runs.len());
    for &at in &due.runs {
        let key = plan.key(name, at);
        let found = st
            .stored_key(
                &task.queue,
                &key,
                task.plan.is_some(),
                task.idempotency_ttl_ms != Some(0),
            )
            .await?;
        runs.push((at, key, found));
    }
    let previous = previous(st, before).await?;

    let started = st
        .run_durable(|inner, now| {
            // Loaded from the store: into memory whatever happens next, or it is lost.
            let mut active = match previous {
                Previous::Done => None,
                Previous::InMemory(id) | Previous::InStore(id, None) => Some(id),
                Previous::InStore(id, Some(item)) => {
                    inner.sched.page_in_one(item, now);
                    Some(id)
                }
            };
            if inner.sched.schedule(name) != Some(before) {
                return None; // changed meanwhile: the next pass starts over
            }
            let mut outcomes = vec![Outcome::Missed; missed];
            for (at, key, found) in runs {
                // Finished since it was looked up?
                if let Some(id) = active
                    && inner.sched.get(id).is_some_and(|t| t.state.is_terminal())
                {
                    active = None;
                }
                if let Some(task) = found {
                    after.last_task = Some(task.id);
                    after.last_run_ms = Some(at);
                    outcomes.push(Outcome::Duplicate);
                    continue;
                }
                let mut request = before.config.task.clone();
                match (before.config.overlap, active) {
                    (Overlap::Skip, Some(_)) => {
                        outcomes.push(Outcome::SkippedOverlap);
                        continue;
                    }
                    (Overlap::CancelPrevious, Some(id)) => {
                        if let Err(err) = inner.sched.cancel(id, now) {
                            tracing::warn!(schedule = %name, task.id = %id, %err, "cannot cancel the previous run");
                        }
                    }
                    (Overlap::Queue, _) => {
                        request
                            .concurrency_key
                            .get_or_insert_with(|| format!("schedule:{name}"));
                    }
                    _ => {}
                }
                match submit(inner, request, key, now) {
                    Ok((task, created)) => {
                        after.last_task = Some(task.id);
                        after.last_run_ms = Some(at);
                        active = (!task.state.is_terminal()).then_some(task.id);
                        outcomes.push(if created {
                            Outcome::Started
                        } else {
                            Outcome::Duplicate
                        });
                        tracing::info!(schedule = %name, task.id = %task.id, scheduled_at_ms = at, created, "schedule run");
                    }
                    Err(err) => {
                        tracing::warn!(schedule = %name, scheduled_at_ms = at, %err, "schedule run refused");
                        outcomes.push(Outcome::Refused);
                    }
                }
            }
            match inner.sched.put_schedule(name, after) {
                Ok(()) => Some(outcomes),
                Err(err) => {
                    tracing::error!(schedule = %name, %err, "cannot record the schedule's runs");
                    None
                }
            }
        })
        .await?;
    Ok(started.unwrap_or_default())
}

fn submit(
    inner: &mut crate::state::Inner,
    mut request: SubmitRequest,
    key: String,
    now: std::time::Instant,
) -> Result<(TaskView, bool), Error> {
    request.idempotency_key = Some(key.clone());
    let (task, created) = inner.sched.submit(request, now)?;
    if created {
        history::submitted(&task, Some(&key));
    }
    Ok((task, created))
}

/// Starts due runs once a second while this orchestrator serves.
pub async fn run(st: Arc<AppState>) {
    let mut interval = tokio::time::interval(PASS_EVERY);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        if st.is_serving() {
            fire_due(&st, unix_ms()).await;
        }
    }
}

pub fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(cron: &str, zone: &str) -> ScheduleConfig {
        serde_json::from_value(json!({
            "cron": cron, "time_zone": zone, "task": {"queue": "reports"}
        }))
        .expect("a valid config")
    }

    fn plan(cron: &str, zone: &str) -> Plan {
        parse(&config(cron, zone)).expect("a valid schedule")
    }

    /// Unix ms of a UTC time such as `2026-03-29T01:00:00Z`.
    fn at(rfc3339: &str) -> u64 {
        let ts: Timestamp = rfc3339.parse().expect("a timestamp");
        u64::try_from(ts.as_millisecond()).expect("after 1970")
    }

    const MIN: u64 = 60_000;
    const HOUR: u64 = 60 * MIN;

    #[test]
    fn a_key_template_has_a_length_limit() {
        let mut c = config("0 3 * * *", "UTC");
        let long = |n: usize| format!("{{date}}{}", "x".repeat(n - "{date}".len()));
        c.key = Some(long(MAX_KEY_TEMPLATE_LEN));
        assert!(
            parse(&c).is_ok(),
            "{MAX_KEY_TEMPLATE_LEN} characters are fine"
        );
        c.key = Some(long(MAX_KEY_TEMPLATE_LEN + 1));
        assert!(parse(&c).expect_err("too long").contains("longer"));
    }

    #[test]
    fn a_bad_schedule_is_refused_with_the_reason() {
        let refused = |c: ScheduleConfig| parse(&c).expect_err("refused");
        assert!(refused(config("61 * * * *", "UTC")).contains("cron"));
        assert!(refused(config("0 3 * * *", "Mars/Olympus")).contains("time_zone"));
        assert!(refused(config("0 0 30 2 *", "UTC")).contains("never"));
        let mut c = config("0 3 * * *", "UTC");
        c.key = Some("{name}".into());
        assert!(parse(&c).expect_err("refused").contains("{time}"));
        c.key = Some("{name}-{week}".into());
        assert!(parse(&c).expect_err("refused").contains("{week}"));
        c.key = Some("{name}-{date".into());
        assert!(parse(&c).is_err());
        c.key = Some("{name}-{date}".into());
        assert!(parse(&c).is_ok());
    }

    #[test]
    fn the_cron_is_read_in_the_schedule_time_zone() {
        let berlin = plan("0 3 * * *", "Europe/Berlin");
        // 03:00 in Berlin is 02:00 UTC in winter (CET, +1).
        assert_eq!(
            berlin.next_after(at("2026-01-10T12:00:00Z")),
            Some(at("2026-01-11T02:00:00Z"))
        );
        // and 01:00 UTC in summer (CEST, +2).
        assert_eq!(
            berlin.next_after(at("2026-07-10T12:00:00Z")),
            Some(at("2026-07-11T01:00:00Z"))
        );
    }

    #[test]
    fn a_run_in_the_hour_that_daylight_saving_skips_still_happens_once() {
        // On 2026-03-29 Berlin's clocks go from 02:00 to 03:00: 02:30 does not exist.
        let p = plan("30 2 * * *", "Europe/Berlin");
        let runs = p.runs_between(at("2026-03-28T12:00:00Z"), at("2026-03-30T12:00:00Z"), 10);
        assert_eq!(runs.len(), 2, "one run on each day: {runs:?}");
    }

    #[test]
    fn a_run_in_the_hour_that_repeats_happens_once() {
        // On 2026-10-25 Berlin's 02:00-03:00 happens twice.
        let p = plan("30 2 * * *", "Europe/Berlin");
        let runs = p.runs_between(at("2026-10-24T12:00:00Z"), at("2026-10-25T12:00:00Z"), 10);
        assert_eq!(runs.len(), 1, "{runs:?}");
    }

    #[test]
    fn an_on_time_run_starts_whatever_the_catch_up_policy() {
        let p = plan("*/5 * * * *", "UTC");
        let due_at = at("2026-05-01T10:05:00Z");
        for policy in [CatchUp::Skip, CatchUp::Once, CatchUp::All] {
            let d = due(&p, at("2026-05-01T10:00:00Z"), due_at + 800, policy);
            assert_eq!(d.runs, [due_at], "{policy:?}");
            assert_eq!(d.missed, 0);
            assert_eq!(d.handled_until_ms, due_at);
        }
    }

    #[test]
    fn nothing_is_due_until_the_next_run() {
        let p = plan("*/5 * * * *", "UTC");
        let handled = at("2026-05-01T10:05:00Z");
        let d = due(&p, handled, handled + 4 * MIN, CatchUp::All);
        assert!(d.runs.is_empty());
        assert_eq!(d.handled_until_ms, handled);
    }

    #[test]
    fn after_downtime_skip_runs_none_of_the_missed_runs() {
        let p = plan("0 * * * *", "UTC");
        let down = at("2026-05-01T10:00:00Z");
        // Back at 15:20: 11:00 to 15:00 were missed (5 runs).
        let d = due(&p, down, down + 5 * HOUR + 20 * MIN, CatchUp::Skip);
        assert!(d.runs.is_empty());
        assert_eq!(d.missed, 5);
        assert_eq!(d.handled_until_ms, at("2026-05-01T15:00:00Z"));
    }

    #[test]
    fn after_downtime_once_runs_the_latest_missed_run() {
        let p = plan("0 * * * *", "UTC");
        let down = at("2026-05-01T10:00:00Z");
        let d = due(&p, down, down + 5 * HOUR + 20 * MIN, CatchUp::Once);
        assert_eq!(d.runs, [at("2026-05-01T15:00:00Z")]);
        assert_eq!(d.missed, 4);
        assert_eq!(d.handled_until_ms, at("2026-05-01T15:00:00Z"));
    }

    #[test]
    fn once_does_not_add_a_late_run_to_one_on_time() {
        let p = plan("0 * * * *", "UTC");
        let down = at("2026-05-01T10:00:00Z");
        // Back at 15:00:30: 15:00 is on time and covers the missed ones.
        let d = due(&p, down, at("2026-05-01T15:00:30Z"), CatchUp::Once);
        assert_eq!(d.runs, [at("2026-05-01T15:00:00Z")]);
        assert_eq!(d.missed, 4);
    }

    #[test]
    fn after_downtime_all_runs_every_missed_run_in_order() {
        let p = plan("0 * * * *", "UTC");
        let down = at("2026-05-01T10:00:00Z");
        let d = due(&p, down, down + 5 * HOUR + 20 * MIN, CatchUp::All);
        assert_eq!(d.runs, (1..=5).map(|h| down + h * HOUR).collect::<Vec<_>>());
        assert_eq!(d.missed, 0);
        assert_eq!(d.handled_until_ms, at("2026-05-01T15:00:00Z"));
    }

    #[test]
    fn all_starts_a_long_backlog_a_slice_per_pass() {
        let p = plan("* * * * *", "UTC");
        let down = at("2026-05-01T00:00:00Z");
        let now = down + 2 * 24 * HOUR; // 2,880 missed minutes
        let first = due(&p, down, now, CatchUp::All);
        assert_eq!(first.runs.len(), MAX_RUNS_PER_PASS);
        assert_eq!(
            first.handled_until_ms,
            down + MAX_RUNS_PER_PASS as u64 * MIN
        );
        let second = due(&p, first.handled_until_ms, now, CatchUp::All);
        assert_eq!(second.runs.first(), Some(&(first.handled_until_ms + MIN)));
    }

    #[test]
    fn a_seconds_schedule_starts_each_second() {
        let p = plan("* * * * * *", "UTC");
        let t = at("2026-05-01T10:00:00Z");
        let d = due(&p, t, t + 2_500, CatchUp::Skip);
        assert_eq!(d.runs, [t + 1_000, t + 2_000]);
    }

    #[test]
    fn each_run_gets_its_own_key() {
        let p = plan("0 3 * * *", "Europe/Berlin");
        let run = at("2026-07-11T01:00:00Z");
        assert_eq!(
            p.key("nightly", run),
            "schedule:nightly:2026-07-11T01:00:00Z"
        );
        let mut c = config("0 3 * * *", "Europe/Berlin");
        c.key = Some("{name}-{date}-{unix_ms}".into());
        let p = parse(&c).expect("valid");
        assert_eq!(p.key("nightly", run), format!("nightly-2026-07-11-{run}"));
    }
}
