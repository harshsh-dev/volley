//! `max_in_flight` and circuit breakers on downstream resources.

use std::time::{Duration, Instant};

use crate::circuit::BreakerConfig;
use crate::tests::persistence::Fake;
use crate::{
    CircuitState, Error, Event, Grant, LeasedTask, LimitMode, Outcome, QueueConfig, RateLimit,
    ResourceConfig, Scheduler, SubmitRequest, TaskId, TaskState,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn scheduler() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

fn limited(max: u32, mode: LimitMode) -> ResourceConfig {
    ResourceConfig {
        mode,
        max_in_flight: Some(max),
        ..ResourceConfig::default()
    }
}

fn breaker() -> BreakerConfig {
    BreakerConfig {
        failure_percent: 50,
        window_ms: 10_000,
        min_calls: 4,
        open_ms: 5_000,
    }
}

fn with_breaker() -> ResourceConfig {
    ResourceConfig {
        breaker: Some(breaker()),
        ..ResourceConfig::default()
    }
}

fn queue(s: &mut Scheduler, name: &str, resource: Option<&str>) -> Result<(), Error> {
    s.configure_queue(
        name,
        QueueConfig {
            max_running: 1_000,
            max_attempts: 3,
            resource: resource.map(Into::into),
            ..QueueConfig::default()
        },
    )
}

fn fill(s: &mut Scheduler, queue: &str, n: usize, now: Instant) -> Result<Vec<TaskId>, Error> {
    (0..n)
        .map(|_| {
            let req = SubmitRequest {
                queue: queue.into(),
                ..SubmitRequest::default()
            };
            Ok(s.submit(req, now)?.0.id)
        })
        .collect()
}

fn ok() -> Outcome {
    Outcome::Success {
        result: serde_json::Value::Null,
    }
}

fn failed() -> Outcome {
    Outcome::Failure {
        error: "down".into(),
        retryable: true,
    }
}

fn in_flight(s: &mut Scheduler, name: &str, now: Instant) -> u32 {
    s.resource_view(name, now).map_or(u32::MAX, |v| v.in_flight)
}

fn circuit(s: &mut Scheduler, name: &str, now: Instant) -> Option<CircuitState> {
    s.resource_view(name, now)?.circuit.map(|c| c.state)
}

fn circuit_events(s: &mut Scheduler) -> Vec<CircuitState> {
    s.drain_events()
        .into_iter()
        .filter_map(|e| match e {
            Event::Circuit { state, .. } => Some(state),
            _ => None,
        })
        .collect()
}

fn freed(s: &mut Scheduler) -> usize {
    s.drain_events()
        .iter()
        .filter(|e| matches!(e, Event::ResourceFreed { .. }))
        .count()
}

/// Reports `n` calls of `task` to `resource`.
fn report(
    s: &mut Scheduler,
    task: &LeasedTask,
    resource: &str,
    ok: bool,
    n: usize,
    now: Instant,
) -> Result<Option<CircuitState>, Error> {
    let mut state = None;
    for _ in 0..n {
        state = s.report_downstream(task.id, task.lease_token, resource, ok, now)?;
    }
    Ok(state)
}

#[test]
fn at_most_max_in_flight_tasks_run_against_a_resource_across_its_queues() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(5, LimitMode::TaskStart))?;
    queue(&mut s, "pay", Some("bank"))?;
    queue(&mut s, "refund", Some("bank"))?;
    queue(&mut s, "email", None)?;
    fill(&mut s, "pay", 10, t0)?;
    fill(&mut s, "refund", 10, t0)?;
    fill(&mut s, "email", 10, t0)?;

    let pay = s.poll("pay", 4, t0);
    let refund = s.poll("refund", 10, t0);
    assert_eq!((pay.len(), refund.len()), (4, 1));
    assert!(s.poll("pay", 10, t0).is_empty());
    assert_eq!(in_flight(&mut s, "bank", t0), 5);
    // The slow resource holds no other queue back.
    assert_eq!(s.poll("email", 10, t0).len(), 10);
    // A full resource frees up with an event, not with time.
    assert_eq!(s.rate_wait("refund", u64::MAX, t0), None);

    drop(s.drain_events());
    let first = pay.first().ok_or("none")?;
    s.complete(first.id, first.lease_token, ok(), t0)?;
    assert_eq!(freed(&mut s), 1);
    assert_eq!(in_flight(&mut s, "bank", t0), 4);
    assert_eq!(s.poll("refund", 10, t0).len(), 1);
    assert!(s.poll("pay", 10, t0).is_empty());
    Ok(())
}

#[test]
fn a_slot_comes_free_when_its_task_fails_sleeps_or_loses_its_lease() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(3, LimitMode::TaskStart))?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 10, t0)?;
    let tasks = s.poll("pay", 10, t0);
    let [a, b, c] = tasks.as_slice() else {
        return Err(format!("{}", tasks.len()).into());
    };
    s.complete(a.id, a.lease_token, failed(), t0)?;
    assert_eq!(in_flight(&mut s, "bank", t0), 2);
    s.sleep(b.id, b.lease_token, "nap", 60_000, t0)?;
    assert_eq!(in_flight(&mut s, "bank", t0), 1);
    // Its lease runs out.
    let later = t0 + Duration::from_secs(31);
    s.tick(later);
    assert_ne!(s.get(c.id).map(|t| t.state), Some(TaskState::Running));
    assert_eq!(in_flight(&mut s, "bank", later), 0);
    Ok(())
}

#[test]
fn a_changed_limit_applies_at_once_and_a_lower_one_as_tasks_finish() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(2, LimitMode::TaskStart))?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 10, t0)?;
    assert_eq!(s.poll("pay", 10, t0).len(), 2);
    drop(s.drain_events());
    s.configure_resource("bank", limited(4, LimitMode::TaskStart))?;
    assert_eq!(freed(&mut s), 1, "waiting workers are woken");
    let more = s.poll("pay", 10, t0);
    assert_eq!(more.len(), 2);
    s.configure_resource("bank", limited(1, LimitMode::TaskStart))?;
    for t in &more {
        s.complete(t.id, t.lease_token, ok(), t0)?;
    }
    assert_eq!(in_flight(&mut s, "bank", t0), 2);
    assert!(s.poll("pay", 10, t0).is_empty(), "still over the new limit");
    Ok(())
}

#[test]
fn running_tasks_hold_their_slots_after_a_restart() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(3, LimitMode::TaskStart))?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 5, t0)?;
    let running = s.poll("pay", 2, t0);
    let mut db = Fake::default();
    db.apply(s.drain_changes());
    let mut r = db.restore(t0);
    // As the server does: resources after tasks.
    r.restore_resource("bank".into(), limited(3, LimitMode::TaskStart));
    assert_eq!(in_flight(&mut r, "bank", t0), 2);
    assert_eq!(r.poll("pay", 10, t0).len(), 1);
    let first = running.first().ok_or("none")?;
    r.complete(first.id, first.lease_token, ok(), t0)?;
    assert_eq!(in_flight(&mut r, "bank", t0), 2);
    Ok(())
}

#[test]
fn per_call_permits_hold_a_slot_until_released_or_the_lease_ends() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(2, LimitMode::PerCall))?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 3, t0)?;
    // Starts are not limited in per_call mode.
    let tasks = s.poll("pay", 10, t0);
    let [a, b, c] = tasks.as_slice() else {
        return Err(format!("{}", tasks.len()).into());
    };
    assert!(matches!(
        s.acquire("bank", None, t0),
        Err(Error::Invalid(_))
    ));
    let holder = |t: &LeasedTask| Some((t.id, t.lease_token));
    let Grant::Granted { permit: Some(pa) } = s.acquire("bank", holder(a), t0)? else {
        return Err("no permit".into());
    };
    let Grant::Granted { permit: Some(_) } = s.acquire("bank", holder(b), t0)? else {
        return Err("no permit".into());
    };
    assert_eq!(s.acquire("bank", holder(c), t0)?, Grant::Wait(None));
    assert_eq!(in_flight(&mut s, "bank", t0), 2);
    // Only its holder releases a permit, once.
    assert!(!s.release("bank", c.id, pa));
    assert!(s.release("bank", a.id, pa));
    assert!(!s.release("bank", a.id, pa));
    assert!(matches!(
        s.acquire("bank", holder(c), t0)?,
        Grant::Granted { permit: Some(_) }
    ));
    assert_eq!(s.acquire("bank", holder(a), t0)?, Grant::Wait(None));
    // b's lease ends with its attempt: its permit goes with it.
    s.complete(b.id, b.lease_token, ok(), t0)?;
    assert_eq!(in_flight(&mut s, "bank", t0), 1);
    assert!(matches!(
        s.acquire("bank", holder(a), t0)?,
        Grant::Granted { .. }
    ));
    // A stale lease gets nothing.
    assert!(matches!(
        s.acquire("bank", Some((b.id, b.lease_token)), t0),
        Err(Error::LeaseLost(_))
    ));
    Ok(())
}

#[test]
fn per_call_checks_the_rate_after_the_slot() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    let config = ResourceConfig {
        limit: Some(RateLimit {
            rate_per_sec: 1,
            burst: 1,
        }),
        ..limited(1, LimitMode::PerCall)
    };
    s.configure_resource("bank", config)?;
    queue(&mut s, "pay", None)?;
    fill(&mut s, "pay", 2, t0)?;
    let tasks = s.poll("pay", 2, t0);
    let [a, b] = tasks.as_slice() else {
        return Err("two tasks".into());
    };
    assert!(matches!(
        s.acquire("bank", Some((a.id, a.lease_token)), t0)?,
        Grant::Granted { .. }
    ));
    // A full resource does not use up a token.
    assert_eq!(
        s.acquire("bank", Some((b.id, b.lease_token)), t0)?,
        Grant::Wait(None)
    );
    s.complete(a.id, a.lease_token, ok(), t0)?;
    assert!(matches!(
        s.acquire("bank", Some((b.id, b.lease_token)), t0)?,
        Grant::Wait(Some(_))
    ));
    let later = t0 + Duration::from_secs(1);
    assert!(matches!(
        s.acquire("bank", Some((b.id, b.lease_token)), later)?,
        Grant::Granted { .. }
    ));
    Ok(())
}

#[test]
fn failures_open_the_circuit_and_queued_tasks_keep_their_attempts() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", with_breaker())?;
    queue(&mut s, "pay", Some("bank"))?;
    let ids = fill(&mut s, "pay", 20, t0)?;
    let tasks = s.poll("pay", 2, t0);
    let [a, b] = tasks.as_slice() else {
        return Err("two tasks".into());
    };
    drop(s.drain_events());
    // Fewer than min_calls never open it, even if all failed.
    assert_eq!(
        report(&mut s, a, "bank", false, 3, t0)?,
        Some(CircuitState::Closed)
    );
    // 3 failed and 3 went through: 50 % of 6.
    assert_eq!(
        report(&mut s, b, "bank", true, 3, t0)?,
        Some(CircuitState::Closed)
    );
    assert_eq!(
        report(&mut s, b, "bank", false, 1, t0)?,
        Some(CircuitState::Open)
    );
    assert_eq!(circuit_events(&mut s), vec![CircuitState::Open]);

    // No task starts while it is open; a poller wakes when it may probe.
    assert!(s.poll("pay", 10, t0).is_empty());
    let wait = s.rate_wait("pay", u64::MAX, t0).ok_or("no wait")?;
    assert_eq!(wait, Duration::from_millis(5_000));
    let view = s.resource_view("bank", t0).ok_or("view")?;
    let c = view.circuit.ok_or("circuit")?;
    assert_eq!((c.calls, c.failed), (7, 4));
    assert!(c.open_until_ms.is_some());
    // The tasks that wait used up no attempt.
    let queued: Vec<_> = ids
        .iter()
        .filter_map(|id| s.get(*id))
        .filter(|t| t.state == TaskState::Queued)
        .collect();
    assert_eq!(queued.len(), 18);
    assert!(queued.iter().all(|t| t.attempt == 0));
    Ok(())
}

/// Opens the circuit of "bank" at `t0` with the tasks of "pay"; 20 are queued.
fn opened(s: &mut Scheduler, t0: Instant) -> Result<(), Box<dyn std::error::Error>> {
    s.configure_resource("bank", with_breaker())?;
    queue(s, "pay", Some("bank"))?;
    fill(s, "pay", 21, t0)?;
    let tasks = s.poll("pay", 1, t0);
    let task = tasks.first().ok_or("none")?;
    report(s, task, "bank", false, 4, t0)?;
    s.complete(task.id, task.lease_token, failed(), t0)?;
    assert_eq!(circuit(s, "bank", t0), Some(CircuitState::Open));
    drop(s.drain_events());
    Ok(())
}

#[test]
fn after_open_ms_one_probe_starts_and_its_success_closes_the_circuit() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    opened(&mut s, t0)?;
    let t1 = t0 + Duration::from_millis(5_000);
    let probe = s.poll("pay", 10, t1);
    assert_eq!(probe.len(), 1, "one probe");
    assert_eq!(circuit_events(&mut s), vec![CircuitState::HalfOpen]);
    assert!(s.poll("pay", 10, t1).is_empty(), "only one");
    assert_eq!(
        s.rate_wait("pay", u64::MAX, t1),
        None,
        "its result wakes the pollers"
    );
    let p = probe.first().ok_or("none")?;
    assert_eq!(
        report(&mut s, p, "bank", true, 1, t1)?,
        Some(CircuitState::Closed)
    );
    assert_eq!(circuit_events(&mut s), vec![CircuitState::Closed]);
    assert_eq!(s.poll("pay", 100, t1).len(), 19);
    // The counts start again: old failures do not reopen it.
    let view = s.resource_view("bank", t1).ok_or("view")?;
    assert_eq!(view.circuit.map(|c| c.calls), Some(0));
    Ok(())
}

#[test]
fn a_failed_probe_opens_the_circuit_again() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    opened(&mut s, t0)?;
    let t1 = t0 + Duration::from_millis(5_000);
    let probe = s.poll("pay", 10, t1);
    let p = probe.first().ok_or("none")?;
    assert_eq!(
        report(&mut s, p, "bank", false, 1, t1)?,
        Some(CircuitState::Open)
    );
    assert!(
        s.poll("pay", 10, t1 + Duration::from_millis(4_999))
            .is_empty()
    );
    // It still runs; its later reports change nothing.
    assert_eq!(
        report(&mut s, p, "bank", true, 1, t1)?,
        Some(CircuitState::Open)
    );
    assert_eq!(
        s.poll("pay", 10, t1 + Duration::from_millis(5_000)).len(),
        1
    );
    Ok(())
}

#[test]
fn a_probe_without_a_report_is_decided_by_its_outcome() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    opened(&mut s, t0)?;
    let t1 = t0 + Duration::from_millis(5_000);
    // It fails: open again.
    let p = s.poll("pay", 10, t1).pop().ok_or("none")?;
    s.complete(p.id, p.lease_token, failed(), t1)?;
    assert_eq!(circuit(&mut s, "bank", t1), Some(CircuitState::Open));
    // It succeeds: closed.
    let t2 = t1 + Duration::from_millis(5_000);
    let p = s.poll("pay", 10, t2).pop().ok_or("none")?;
    s.complete(p.id, p.lease_token, ok(), t2)?;
    assert_eq!(circuit(&mut s, "bank", t2), Some(CircuitState::Closed));
    Ok(())
}

#[test]
fn a_probe_that_only_waits_lets_another_task_probe() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    opened(&mut s, t0)?;
    let t1 = t0 + Duration::from_millis(5_000);
    let p = s.poll("pay", 10, t1).pop().ok_or("none")?;
    drop(s.drain_events());
    s.sleep(p.id, p.lease_token, "nap", 60_000, t1)?;
    assert_eq!(freed(&mut s), 1, "pollers are woken");
    assert_eq!(circuit(&mut s, "bank", t1), Some(CircuitState::HalfOpen));
    assert_eq!(s.poll("pay", 10, t1).len(), 1, "a new probe");
    assert!(s.poll("pay", 10, t1).is_empty());
    Ok(())
}

#[test]
fn only_the_probe_decides_a_half_open_circuit() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", with_breaker())?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 10, t0)?;
    let early = s.poll("pay", 1, t0).pop().ok_or("none")?;
    let opener = s.poll("pay", 1, t0).pop().ok_or("none")?;
    report(&mut s, &opener, "bank", false, 4, t0)?;
    let t1 = t0 + Duration::from_millis(5_000);
    let probe = s.poll("pay", 10, t1).pop().ok_or("none")?;
    // A task started before it opened reports: it counts for nothing now.
    assert_eq!(
        report(&mut s, &early, "bank", true, 5, t1)?,
        Some(CircuitState::HalfOpen)
    );
    assert_eq!(
        report(&mut s, &early, "bank", false, 5, t1)?,
        Some(CircuitState::HalfOpen)
    );
    s.complete(early.id, early.lease_token, ok(), t1)?;
    assert_eq!(circuit(&mut s, "bank", t1), Some(CircuitState::HalfOpen));
    assert_eq!(
        report(&mut s, &probe, "bank", true, 1, t1)?,
        Some(CircuitState::Closed)
    );
    Ok(())
}

#[test]
fn failures_older_than_the_window_do_not_count() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", with_breaker())?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 1, t0)?;
    let t = s.poll("pay", 1, t0).pop().ok_or("none")?;
    report(&mut s, &t, "bank", false, 3, t0)?;
    // In another slot than theirs: only their age leaves them out.
    let later = t0 + Duration::from_secs(11);
    assert_eq!(
        report(&mut s, &t, "bank", false, 1, later)?,
        Some(CircuitState::Closed)
    );
    let view = s.resource_view("bank", later).ok_or("view")?;
    assert_eq!(view.circuit.map(|c| (c.calls, c.failed)), Some((1, 1)));
    assert_eq!(
        report(&mut s, &t, "bank", false, 3, later)?,
        Some(CircuitState::Open)
    );
    Ok(())
}

#[test]
fn per_call_resources_gate_calls_too() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    let config = ResourceConfig {
        mode: LimitMode::PerCall,
        ..with_breaker()
    };
    s.configure_resource("bank", config)?;
    queue(&mut s, "other", None)?;
    fill(&mut s, "other", 3, t0)?;
    let tasks = s.poll("other", 3, t0);
    let [a, b, c] = tasks.as_slice() else {
        return Err("three".into());
    };
    let holder = |t: &LeasedTask| Some((t.id, t.lease_token));
    assert!(matches!(
        s.acquire("bank", holder(a), t0)?,
        Grant::Granted { permit: None }
    ));
    report(&mut s, a, "bank", false, 4, t0)?;
    assert_eq!(
        s.acquire("bank", holder(b), t0)?,
        Grant::Wait(Some(Duration::from_millis(5_000)))
    );
    let t1 = t0 + Duration::from_millis(5_000);
    // The first caller probes; the others wait for its result.
    assert!(matches!(
        s.acquire("bank", holder(b), t1)?,
        Grant::Granted { .. }
    ));
    assert!(matches!(
        s.acquire("bank", holder(b), t1)?,
        Grant::Granted { .. }
    ));
    assert_eq!(s.acquire("bank", holder(c), t1)?, Grant::Wait(None));
    assert_eq!(s.acquire("bank", None, t1)?, Grant::Wait(None));
    assert_eq!(
        report(&mut s, b, "bank", true, 1, t1)?,
        Some(CircuitState::Closed)
    );
    assert!(matches!(
        s.acquire("bank", holder(c), t1)?,
        Grant::Granted { .. }
    ));
    Ok(())
}

#[test]
fn reports_are_fenced_and_need_a_resource() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("bank", limited(5, LimitMode::TaskStart))?;
    s.configure_resource("cards", with_breaker())?;
    queue(&mut s, "pay", Some("bank"))?;
    fill(&mut s, "pay", 1, t0)?;
    let t = s.poll("pay", 1, t0).pop().ok_or("none")?;
    // No breaker: accepted, and nothing to say.
    assert_eq!(
        s.report_downstream(t.id, t.lease_token, "bank", false, t0)?,
        None
    );
    // Any resource, not only its queue's.
    assert_eq!(
        s.report_downstream(t.id, t.lease_token, "cards", false, t0)?,
        Some(CircuitState::Closed)
    );
    assert!(matches!(
        s.report_downstream(t.id, t.lease_token, "nope", false, t0),
        Err(Error::Invalid(_))
    ));
    assert!(
        s.report_downstream(t.id, t.lease_token + 1, "cards", false, t0)
            .is_err()
    );
    Ok(())
}

#[test]
fn removing_the_breaker_lets_waiting_tasks_start() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    opened(&mut s, t0)?;
    s.configure_resource("bank", limited(100, LimitMode::TaskStart))?;
    assert_eq!(circuit(&mut s, "bank", t0), None);
    assert_eq!(s.poll("pay", 100, t0).len(), 20);
    Ok(())
}

#[test]
fn resource_configs_are_checked() {
    let mut s = scheduler();
    let bad = [
        ResourceConfig::default(),
        limited(0, LimitMode::TaskStart),
        ResourceConfig {
            breaker: Some(BreakerConfig {
                failure_percent: 0,
                ..breaker()
            }),
            ..ResourceConfig::default()
        },
        ResourceConfig {
            breaker: Some(BreakerConfig {
                failure_percent: 101,
                ..breaker()
            }),
            ..ResourceConfig::default()
        },
        ResourceConfig {
            breaker: Some(BreakerConfig {
                window_ms: 999,
                ..breaker()
            }),
            ..ResourceConfig::default()
        },
        ResourceConfig {
            breaker: Some(BreakerConfig {
                min_calls: 0,
                ..breaker()
            }),
            ..ResourceConfig::default()
        },
        ResourceConfig {
            breaker: Some(BreakerConfig {
                open_ms: 0,
                ..breaker()
            }),
            ..ResourceConfig::default()
        },
        ResourceConfig {
            limit: Some(RateLimit {
                rate_per_sec: 0,
                burst: 1,
            }),
            ..ResourceConfig::default()
        },
    ];
    for config in bad {
        assert!(
            matches!(s.configure_resource("r", config), Err(Error::Invalid(_))),
            "{config:?}"
        );
    }
}

#[test]
fn the_wire_form_is_flat_and_reads_old_configs() -> TestResult {
    let old: ResourceConfig =
        serde_json::from_str(r#"{"rate_per_sec": 5, "burst": 2, "mode": "per_call"}"#)?;
    assert_eq!(
        old,
        ResourceConfig {
            limit: Some(RateLimit {
                rate_per_sec: 5,
                burst: 2
            }),
            mode: LimitMode::PerCall,
            ..ResourceConfig::default()
        }
    );
    let new: ResourceConfig =
        serde_json::from_str(r#"{"max_in_flight": 5, "breaker": {"failure_percent": 50}}"#)?;
    assert_eq!(new.max_in_flight, Some(5));
    assert_eq!(
        new.breaker,
        Some(BreakerConfig {
            failure_percent: 50,
            window_ms: 60_000,
            min_calls: 10,
            open_ms: 30_000,
        })
    );
    assert_eq!(new.limit, None);
    assert_eq!(
        serde_json::to_value(new)?,
        serde_json::json!({"mode": "task_start", "max_in_flight": 5,
            "breaker": {"failure_percent": 50, "window_ms": 60000, "min_calls": 10, "open_ms": 30000}})
    );
    assert!(serde_json::from_str::<ResourceConfig>(r#"{"burst": 2}"#).is_err());
    Ok(())
}
