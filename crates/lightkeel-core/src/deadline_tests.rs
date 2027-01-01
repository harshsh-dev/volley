//! A lease tells the worker when the attempt and all attempts time out, so the worker can
//! stop the handler itself instead of hearing it on its next heartbeat.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use crate::{LeasedTask, Outcome, QueueConfig, Scheduler, Step, SubmitRequest};

fn sched() -> (Scheduler, Instant) {
    let config = QueueConfig {
        retry_backoff_ms: 10,
        ..QueueConfig::default()
    };
    (
        Scheduler::new(config, Duration::from_secs(60)),
        Instant::now(),
    )
}

fn req(timeout_ms: Option<u64>, max_duration_ms: Option<u64>) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        timeout_ms,
        max_duration_ms,
        max_attempts: Some(3),
        ..SubmitRequest::default()
    }
}

fn lease(s: &mut Scheduler, queue: &str, at: Instant) -> LeasedTask {
    s.poll(queue, 1, at).pop().expect("a task is ready")
}

fn fail(s: &mut Scheduler, t: &LeasedTask, at: Instant) {
    s.complete(
        t.id,
        t.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable: true,
        },
        at,
    )
    .unwrap();
}

#[test]
fn without_time_limits_a_lease_has_no_deadline() {
    let (mut s, now) = sched();
    s.submit(req(None, None), now).unwrap();
    let t = lease(&mut s, "q", now);
    assert_eq!(
        (t.attempt_deadline_ms, t.total_deadline_ms, t.deadline_in_ms),
        (None, None, None)
    );
}

#[test]
fn the_attempt_deadline_is_timeout_ms_after_the_lease() {
    let (mut s, now) = sched();
    s.submit(req(Some(5_000), None), now).unwrap();
    let t = lease(&mut s, "q", now);
    assert_eq!(t.deadline_in_ms, Some(5_000));
    assert!(t.attempt_deadline_ms.is_some());
    assert_eq!(t.total_deadline_ms, None);
    // The wire form leaves out what is not set, and old workers ignore the new fields.
    let json = serde_json::to_value(&t).unwrap();
    assert_eq!(json["deadline_in_ms"], 5_000);
    assert!(json.get("total_deadline_ms").is_none());
}

#[test]
fn the_earlier_limit_decides_the_time_left() {
    let (mut s, now) = sched();
    s.submit(req(Some(5_000), Some(2_000)), now).unwrap();
    let t = lease(&mut s, "q", now);
    assert_eq!(t.deadline_in_ms, Some(2_000));
    let (a, total) = (t.attempt_deadline_ms.unwrap(), t.total_deadline_ms.unwrap());
    assert_eq!(a - total, 3_000, "each deadline is reported as it is");
}

#[test]
fn a_retry_gets_a_fresh_attempt_deadline_but_the_same_total() {
    let (mut s, now) = sched();
    s.submit(req(Some(1_000), Some(10_000)), now).unwrap();
    let first = lease(&mut s, "q", now);
    let later = now + Duration::from_millis(400);
    fail(&mut s, &first, later);
    let retry_at = later + Duration::from_millis(50);
    s.tick(retry_at);
    let second = lease(&mut s, "q", retry_at);
    assert_eq!(second.attempt, 2);
    assert_eq!(second.total_deadline_ms, first.total_deadline_ms);
    assert_eq!(
        second.attempt_deadline_ms.unwrap() - first.attempt_deadline_ms.unwrap(),
        450
    );
    assert_eq!(second.deadline_in_ms, Some(1_000));
}

#[test]
fn near_the_end_of_all_attempts_the_total_decides() {
    let (mut s, now) = sched();
    s.submit(req(Some(1_000), Some(1_500)), now).unwrap();
    let first = lease(&mut s, "q", now);
    let later = now + Duration::from_millis(900);
    fail(&mut s, &first, later);
    let retry_at = later + Duration::from_millis(100);
    s.tick(retry_at);
    let second = lease(&mut s, "q", retry_at);
    assert_eq!(
        second.deadline_in_ms,
        Some(500),
        "1,500 ms in all, 1,000 used"
    );
}

#[test]
fn a_block_gets_its_own_deadline_from_its_plan() {
    let (mut s, now) = sched();
    let mut quick = Step::block("quick");
    if let Step::Block(b) = &mut quick {
        b.timeout_ms = Some(700);
    }
    let plan = Step::sequence(vec![quick, Step::block("slow")]);
    s.submit(
        SubmitRequest {
            queue: "q".into(),
            plan: Some(plan),
            timeout_ms: Some(3_000),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    let block = lease(&mut s, "q", now);
    assert_eq!(block.block.as_deref(), Some("quick"));
    assert_eq!(block.deadline_in_ms, Some(700));
    s.complete(
        block.id,
        block.lease_token,
        Outcome::Success {
            result: serde_json::json!(1),
        },
        now,
    )
    .unwrap();
    let next = lease(&mut s, "q", now);
    assert_eq!(next.block.as_deref(), Some("slow"));
    assert_eq!(next.deadline_in_ms, Some(3_000), "the task's default");
}
