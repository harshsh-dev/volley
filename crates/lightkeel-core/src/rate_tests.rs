use std::time::{Duration, Instant};

use crate::{
    Error, Grant, LimitMode, QueueAction, QueueConfig, RateLimit, ResourceConfig, Scheduler,
    SubmitRequest,
};

type TestResult = Result<(), Error>;

fn scheduler() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

fn resource(rate_per_sec: u32, mode: LimitMode) -> ResourceConfig {
    ResourceConfig {
        limit: Some(RateLimit {
            rate_per_sec,
            burst: 1,
        }),
        mode,
        ..ResourceConfig::default()
    }
}

/// `None`: granted; otherwise how long to wait (zero: until something changes).
fn acquire(s: &mut Scheduler, name: &str, now: Instant) -> Result<Option<Duration>, Error> {
    Ok(match s.acquire(name, None, now)? {
        Grant::Granted { .. } => None,
        Grant::Wait(wait) => Some(wait.unwrap_or_default()),
    })
}

fn queue_using(s: &mut Scheduler, queue: &str, name: &str) -> TestResult {
    s.configure_queue(
        queue,
        QueueConfig {
            max_running: 100_000,
            resource: Some(name.into()),
            ..QueueConfig::default()
        },
    )
}

fn fill(s: &mut Scheduler, queue: &str, n: usize, now: Instant) -> TestResult {
    for _ in 0..n {
        let req = SubmitRequest {
            queue: queue.into(),
            ..SubmitRequest::default()
        };
        s.submit(req, now)?;
    }
    Ok(())
}

/// Polls the queues every millisecond for `secs` seconds; returns how many tasks started.
fn started(s: &mut Scheduler, queues: &[&str], from: Instant, secs: u64) -> usize {
    (1..=secs * 1000)
        .map(|ms| {
            let now = from + Duration::from_millis(ms);
            queues
                .iter()
                .map(|q| s.poll(q, 100, now).len())
                .sum::<usize>()
        })
        .sum()
}

#[test]
fn a_queue_limit_holds_the_start_rate() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 100_000,
            rate_limit: Some(RateLimit {
                rate_per_sec: 100,
                burst: 1,
            }),
            ..QueueConfig::default()
        },
    )?;
    fill(&mut s, "q", 1000, t0)?;
    let n = started(&mut s, &["q"], t0, 5);
    assert!((495..=505).contains(&n), "{n}");
    Ok(())
}

#[test]
fn queues_share_a_resource_and_its_limit_changes_at_once() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("stripe", resource(100, LimitMode::TaskStart))?;
    queue_using(&mut s, "pay", "stripe")?;
    queue_using(&mut s, "refund", "stripe")?;
    fill(&mut s, "pay", 2000, t0)?;
    fill(&mut s, "refund", 2000, t0)?;
    let n = started(&mut s, &["pay", "refund"], t0, 5);
    assert!((495..=505).contains(&n), "{n}");
    s.configure_resource("stripe", resource(200, LimitMode::TaskStart))?;
    let n = started(&mut s, &["pay", "refund"], t0 + Duration::from_secs(5), 5);
    assert!((990..=1010).contains(&n), "{n}");
    Ok(())
}

#[test]
fn per_call_limits_calls_and_not_starts() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("stripe", resource(10, LimitMode::PerCall))?;
    queue_using(&mut s, "q", "stripe")?;
    fill(&mut s, "q", 50, t0)?;
    assert_eq!(s.poll("q", 100, t0).len(), 50);
    assert_eq!(acquire(&mut s, "stripe", t0)?, None);
    assert!(acquire(&mut s, "stripe", t0)?.is_some());
    assert_eq!(
        acquire(&mut s, "stripe", t0 + Duration::from_millis(101))?,
        None
    );
    Ok(())
}

#[test]
fn an_idle_bucket_holds_no_more_than_its_burst() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("r", resource(100, LimitMode::PerCall))?;
    assert_eq!(acquire(&mut s, "r", t0)?, None);
    let later = t0 + Duration::from_secs(60);
    assert_eq!(acquire(&mut s, "r", later)?, None);
    assert!(acquire(&mut s, "r", later)?.is_some());
    Ok(())
}

#[test]
fn bad_limits_and_unknown_resources_are_refused() {
    let mut s = scheduler();
    assert!(
        s.configure_resource("r", resource(0, LimitMode::TaskStart))
            .is_err()
    );
    assert!(queue_using(&mut s, "q", "missing").is_err());
    assert!(acquire(&mut s, "missing", Instant::now()).is_err());
}

#[test]
fn a_paused_queue_asks_for_no_rate_limit_wakeups() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("r", resource(10, LimitMode::TaskStart))?;
    queue_using(&mut s, "q", "r")?;
    fill(&mut s, "q", 5, t0)?;
    assert!(s.rate_wait("q", u64::MAX, t0).is_some());
    s.control_queue("q", QueueAction::Pause, false, "test", None, t0)?;
    assert_eq!(s.rate_wait("q", u64::MAX, t0), None);
    Ok(())
}

#[test]
fn wakeups_are_asked_for_only_when_a_rate_limit_holds_a_task_back() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("calls", resource(10, LimitMode::PerCall))?;
    queue_using(&mut s, "per_call", "calls")?;
    fill(&mut s, "per_call", 1, t0)?;
    assert_eq!(s.rate_wait("per_call", u64::MAX, t0), None);

    s.configure_resource("starts", resource(10, LimitMode::TaskStart))?;
    queue_using(&mut s, "q", "starts")?;
    let before = s.last_submit_seq();
    fill(&mut s, "q", 1, t0)?;
    // Not committed yet: the commit wakes the poll.
    assert_eq!(s.rate_wait("q", before, t0), None);
    // A token freed up since the poll found none: try again at once.
    assert_eq!(s.rate_wait("q", u64::MAX, t0), Some(Duration::ZERO));
    Ok(())
}

#[test]
fn a_high_rate_adds_only_a_few_tokens_to_a_waited_for_burst() -> TestResult {
    let mut s = scheduler();
    let t0 = Instant::now();
    s.configure_resource("r", resource(10_000, LimitMode::PerCall))?;
    assert_eq!(acquire(&mut s, "r", t0)?, None);
    assert!(acquire(&mut s, "r", t0)?.is_some());
    let later = t0 + Duration::from_millis(50);
    let mut at_once = 0;
    while acquire(&mut s, "r", later)?.is_none() {
        at_once += 1;
    }
    assert_eq!(at_once, 11);
    Ok(())
}
