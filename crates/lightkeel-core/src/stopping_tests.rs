//! After a timeout, the retry waits until the attempt that timed out has stopped: its worker
//! says so, or `lease_ms` passes after its last heartbeat. Until then nothing else may run in
//! its place: not its retry, not the next task of its key, not its task's failure steps.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use crate::tests::persistence::Fake;
use crate::{
    Error, Event, LeasedTask, Outcome, QueueConfig, Scheduler, Step, SubmitRequest, TaskId,
    TaskState,
};

const LEASE_MS: u64 = 3_000;
const BACKOFF_MS: u64 = 100;

fn config(overlap_attempts: bool) -> QueueConfig {
    QueueConfig {
        lease_ms: LEASE_MS,
        retry_backoff_ms: BACKOFF_MS,
        overlap_attempts,
        ..QueueConfig::default()
    }
}

fn sched(overlap_attempts: bool) -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue("q", config(overlap_attempts)).unwrap();
    (s, Instant::now())
}

fn req(timeout_ms: Option<u64>, attempts: u32) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        timeout_ms,
        max_attempts: Some(attempts),
        ..SubmitRequest::default()
    }
}

fn at(t0: Instant, ms: u64) -> Instant {
    t0 + Duration::from_millis(ms)
}

fn lease(s: &mut Scheduler, now: Instant) -> Option<LeasedTask> {
    s.poll("q", 1, now).pop()
}

fn state(s: &Scheduler, id: TaskId) -> TaskState {
    s.get(id).unwrap().state
}

/// How each wait for a stop ended: (waited, confirmed).
fn stops(s: &mut Scheduler) -> Vec<(Duration, bool)> {
    s.drain_events()
        .into_iter()
        .filter_map(|e| match e {
            Event::AttemptStopped {
                waited, confirmed, ..
            } => Some((waited, confirmed)),
            _ => None,
        })
        .collect()
}

/// A task with `timeout_ms` of 1 s, leased at `t0` and heartbeating at 900 ms, that timed out.
fn timed_out(s: &mut Scheduler, t0: Instant) -> (TaskId, LeasedTask) {
    let id = s.submit(req(Some(1_000), 3), t0).unwrap().0.id;
    let first = lease(s, t0).unwrap();
    s.heartbeat(id, first.lease_token, at(t0, 900)).unwrap();
    s.tick(at(t0, 1_000));
    (id, first)
}

#[test]
fn without_a_word_from_the_worker_the_retry_waits_a_lease_after_its_last_heartbeat() {
    let (mut s, t0) = sched(false);
    let (id, first) = timed_out(&mut s, t0);
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::RetryWait);
    assert!(v.stopping, "{v:?}");
    assert!(v.error.unwrap().contains("timeout_ms (1000 ms)"));
    assert_eq!(v.next_retry_at_ms, None, "no retry time while it waits");
    assert!(matches!(
        s.heartbeat(id, first.lease_token, at(t0, 1_001)),
        Err(Error::LeaseLost(_))
    ));

    // Last heartbeat at 900 ms, lease of 3 s: a worker that heard nothing has stopped by 3.9 s.
    s.drain_events();
    s.tick(at(t0, 3_899));
    assert!(lease(&mut s, at(t0, 3_899)).is_none());
    assert!(s.get(id).unwrap().stopping);
    s.tick(at(t0, 3_900));
    assert_eq!(stops(&mut s), [(Duration::from_millis(2_900), false)]);
    assert!(!s.get(id).unwrap().stopping);

    // Then the retry waits its backoff, as it would have right after the timeout.
    s.tick(at(t0, 3_999));
    assert!(lease(&mut s, at(t0, 3_999)).is_none());
    s.tick(at(t0, 4_000));
    let second = lease(&mut s, at(t0, 4_000)).unwrap();
    assert_eq!(second.attempt, 2);
}

#[test]
fn a_worker_that_stopped_lets_the_retry_start_at_once() {
    let (mut s, t0) = sched(false);
    let (id, first) = timed_out(&mut s, t0);
    s.drain_events();
    s.stopped(id, first.lease_token, at(t0, 1_020)).unwrap();
    assert_eq!(stops(&mut s), [(Duration::from_millis(20), true)]);
    assert_eq!(state(&s, id), TaskState::RetryWait);
    // Sent again, for example after a lost answer: nothing more happens.
    s.stopped(id, first.lease_token, at(t0, 1_030)).unwrap();
    assert!(stops(&mut s).is_empty());

    s.tick(at(t0, 1_120));
    let second = lease(&mut s, at(t0, 1_120)).unwrap();
    assert_eq!(second.attempt, 2);
    // The first attempt's token changes nothing for the second.
    s.stopped(id, first.lease_token, at(t0, 1_130)).unwrap();
    assert_eq!(state(&s, id), TaskState::Running);
}

#[test]
fn a_worker_that_stops_before_the_timeout_is_noticed_is_retried_without_a_wait() {
    let (mut s, t0) = sched(false);
    let id = s.submit(req(Some(1_000), 3), t0).unwrap().0.id;
    let first = lease(&mut s, t0).unwrap();
    // The worker stops at its deadline, a moment before the orchestrator's next tick.
    s.stopped(id, first.lease_token, at(t0, 1_001)).unwrap();
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::RetryWait);
    assert!(!v.stopping);
    assert!(v.error.unwrap().contains("timeout_ms (1000 ms)"));
    s.tick(at(t0, 1_101));
    assert_eq!(lease(&mut s, at(t0, 1_101)).unwrap().attempt, 2);
}

#[test]
fn overlapping_attempts_retry_after_the_backoff_alone() {
    let (mut s, t0) = sched(true);
    let (id, _) = timed_out(&mut s, t0);
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::RetryWait);
    assert!(!v.stopping);
    s.tick(at(t0, 1_100));
    assert_eq!(lease(&mut s, at(t0, 1_100)).unwrap().attempt, 2);
    assert!(stops(&mut s).is_empty());
}

#[test]
fn the_key_stays_taken_while_the_attempt_may_still_run() {
    let (mut s, t0) = sched(false);
    let keyed = |timeout_ms| SubmitRequest {
        concurrency_key: Some("acct".into()),
        ..req(timeout_ms, 1)
    };
    let hung = s.submit(keyed(Some(1_000)), t0).unwrap().0.id;
    let next = s.submit(keyed(None), t0).unwrap().0.id;
    let first = lease(&mut s, t0).unwrap();
    assert_eq!(first.id, hung);
    // The last attempt: it fails at once, and its key is free, as before.
    s.tick(at(t0, 1_000));
    assert_eq!(state(&s, hung), TaskState::Failed);
    assert_eq!(lease(&mut s, at(t0, 1_000)).unwrap().id, next);

    // With attempts left it waits for the stop, and the key waits with it.
    let (mut s, t0) = sched(false);
    let hung = s
        .submit(
            SubmitRequest {
                max_attempts: Some(2),
                ..keyed(Some(1_000))
            },
            t0,
        )
        .unwrap()
        .0
        .id;
    let next = s.submit(keyed(None), t0).unwrap().0.id;
    let first = lease(&mut s, t0).unwrap();
    s.tick(at(t0, 1_000));
    assert!(lease(&mut s, at(t0, 1_000)).is_none(), "the key is held");
    s.stopped(hung, first.lease_token, at(t0, 1_500)).unwrap();
    s.tick(at(t0, 1_600));
    let second = lease(&mut s, at(t0, 1_600)).unwrap();
    assert_eq!(
        (second.id, second.attempt),
        (hung, 2),
        "the retry keeps its place before {next}"
    );
}

#[test]
fn a_worker_that_gave_up_a_running_attempt_frees_it_at_once() {
    // Its lease would have lasted 3 s more; the execution is queued again now.
    let (mut s, t0) = sched(false);
    let id = s.submit(req(None, 2), t0).unwrap().0.id;
    let first = lease(&mut s, t0).unwrap();
    s.drain_events();
    s.stopped(id, first.lease_token, at(t0, 200)).unwrap();
    assert!(
        s.drain_events()
            .iter()
            .any(|e| matches!(e, Event::Requeued { .. })),
        "waiting workers are woken"
    );
    assert_eq!(state(&s, id), TaskState::Queued);
    let second = lease(&mut s, at(t0, 200)).unwrap();
    assert_eq!(second.attempt, 2);

    // With no attempts left it fails, and says why.
    s.stopped(id, second.lease_token, at(t0, 300)).unwrap();
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::Failed);
    assert_eq!(
        v.error.as_deref(),
        Some("the worker stopped the attempt without an outcome")
    );

    // After a cancel it ends as cancelled.
    let id = s.submit(req(None, 3), t0).unwrap().0.id;
    let run = lease(&mut s, at(t0, 400)).unwrap();
    s.cancel(id, at(t0, 500)).unwrap();
    assert_eq!(state(&s, id), TaskState::Running, "until its worker stops");
    s.stopped(id, run.lease_token, at(t0, 600)).unwrap();
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::Cancelled);
    assert_eq!(v.error.as_deref(), Some("stopped after cancel"));

    assert!(matches!(
        s.stopped(TaskId::new_v4(), 1, at(t0, 700)),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn a_cancel_while_the_attempt_stops_ends_the_task_once_it_has_stopped() {
    let (mut s, t0) = sched(false);
    let (id, first) = timed_out(&mut s, t0);
    s.cancel(id, at(t0, 1_100)).unwrap();
    assert_eq!(state(&s, id), TaskState::RetryWait, "still stopping");
    s.stopped(id, first.lease_token, at(t0, 1_200)).unwrap();
    assert_eq!(state(&s, id), TaskState::Cancelled);
    s.tick(at(t0, 5_000));
    assert!(lease(&mut s, at(t0, 5_000)).is_none(), "no retry");
}

#[test]
fn the_time_for_all_attempts_still_counts_while_the_attempt_stops() {
    let (mut s, t0) = sched(false);
    let id = s
        .submit(
            SubmitRequest {
                max_duration_ms: Some(2_000),
                ..req(Some(1_000), 3)
            },
            t0,
        )
        .unwrap()
        .0
        .id;
    lease(&mut s, t0).unwrap();
    s.tick(at(t0, 1_000));
    assert!(s.get(id).unwrap().stopping);
    // It stops at 3 s: too late for another attempt.
    s.tick(at(t0, 3_000));
    let v = s.get(id).unwrap();
    assert_eq!(v.state, TaskState::Failed);
    assert!(
        v.error.as_deref().unwrap().contains("max_duration_ms"),
        "{v:?}"
    );
}

#[test]
fn the_wait_survives_a_restart() {
    let (mut s, t0) = sched(false);
    let (id, first) = timed_out(&mut s, t0);
    let mut db = Fake::default();
    db.apply(s.drain_changes());

    // A restore anchors stored times to the real clock, as the server does.
    let mut r = db.restore(Instant::now());
    let v = r.get(id).unwrap();
    assert_eq!(v.state, TaskState::RetryWait);
    assert!(v.stopping);
    // Stored times are whole milliseconds: allow for the rounding.
    r.tick(at(t0, 3_895));
    assert!(r.poll("q", 1, at(t0, 3_895)).is_empty());
    r.tick(at(t0, 3_905));
    r.tick(at(t0, 4_010));
    assert_eq!(r.poll("q", 1, at(t0, 4_010)).pop().unwrap().attempt, 2);

    // A worker's word counts after the restart, too.
    let mut r = db.restore(Instant::now());
    r.stopped(id, first.lease_token, at(t0, 1_500)).unwrap();
    r.tick(at(t0, 1_605));
    assert_eq!(r.poll("q", 1, at(t0, 1_605)).pop().unwrap().attempt, 2);
}

/// A plan of one block "charge" (1 s per attempt, 2 attempts) with failure step "refund".
fn charge_then_refund(s: &mut Scheduler, t0: Instant) -> (TaskId, LeasedTask) {
    let mut charge = Step::block("charge");
    if let Step::Block(b) = &mut charge {
        b.timeout_ms = Some(1_000);
        b.max_attempts = Some(2);
    }
    let task = s
        .submit(
            SubmitRequest {
                queue: "q".into(),
                plan: Some(charge),
                on_failure: Some(Step::block("refund")),
                ..SubmitRequest::default()
            },
            t0,
        )
        .unwrap()
        .0
        .id;
    let run = lease(s, t0).unwrap();
    assert_eq!(run.block.as_deref(), Some("charge"));
    (task, run)
}

#[test]
fn failure_steps_wait_until_the_block_has_stopped() {
    // The charge timed out and its task is cancelled: no refund while it may still run.
    let (mut s, t0) = sched(false);
    let (task, charge) = charge_then_refund(&mut s, t0);
    s.tick(at(t0, 1_000));
    s.cancel(task, at(t0, 1_100)).unwrap();
    s.tick(at(t0, 2_000));
    assert!(lease(&mut s, at(t0, 2_000)).is_none(), "no refund yet");
    s.stopped(charge.id, charge.lease_token, at(t0, 2_100))
        .unwrap();
    let refund = lease(&mut s, at(t0, 2_100)).unwrap();
    assert_eq!(refund.block.as_deref(), Some("refund"));
    let failure = refund.failure.unwrap();
    assert!(failure.cancelled);

    // Cancelled while it runs: the refund starts as soon as its worker says it stopped,
    // not only when its lease expires.
    let (mut s, t0) = sched(false);
    let (task, charge) = charge_then_refund(&mut s, t0);
    s.cancel(task, at(t0, 100)).unwrap();
    assert!(lease(&mut s, at(t0, 100)).is_none());
    s.stopped(charge.id, charge.lease_token, at(t0, 200))
        .unwrap();
    let refund = lease(&mut s, at(t0, 200)).unwrap();
    assert_eq!(refund.block.as_deref(), Some("refund"));
    s.complete(
        refund.id,
        refund.lease_token,
        Outcome::Success {
            result: serde_json::json!("refunded"),
        },
        at(t0, 300),
    )
    .unwrap();
    assert_eq!(state(&s, task), TaskState::Cancelled);
}
