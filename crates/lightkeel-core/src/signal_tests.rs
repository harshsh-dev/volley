//! Signals: sent to a task from outside, awaited by its handler.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::tests::persistence::Fake;
use crate::{
    AwaitSignalAck, AwaitSignalRequest, BlockSpec, Error, Join, LeasedTask, MAX_SIGNALS, OnFailure,
    Outcome, ParallelSpec, QueueConfig, Scheduler, SignalRequest, Step, SubmitRequest, TaskId,
    TaskState,
};

const HOUR: Duration = Duration::from_secs(3_600);

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 100,
            lease_ms: 1_000,
            retry_backoff_ms: 10,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn submit(s: &mut Scheduler, now: Instant) -> TaskId {
    let req = SubmitRequest {
        queue: "q".into(),
        payload: json!("wait for approval"),
        ..SubmitRequest::default()
    };
    s.submit(req, now).unwrap().0.id
}

fn lease(s: &mut Scheduler, now: Instant) -> LeasedTask {
    s.poll("q", 1, now).pop().expect("a task to lease")
}

fn signal(s: &mut Scheduler, id: TaskId, sid: &str, name: &str, now: Instant) -> bool {
    let req = SignalRequest {
        id: sid.into(),
        name: name.into(),
        payload: json!({"from": sid}),
    };
    s.signal(id, req, now).unwrap().accepted
}

fn wait_req(t: &LeasedTask, step: &str, name: &str, timeout: Duration) -> AwaitSignalRequest {
    AwaitSignalRequest {
        lease_token: t.lease_token,
        name: step.into(),
        signal: name.into(),
        timeout_ms: u64::try_from(timeout.as_millis()).unwrap(),
    }
}

fn wait(s: &mut Scheduler, t: &LeasedTask, name: &str, now: Instant) -> AwaitSignalAck {
    s.await_signal(t.id, &wait_req(t, "approval", name, HOUR), now)
        .unwrap()
}

fn succeed(s: &mut Scheduler, t: &LeasedTask, now: Instant) {
    let outcome = Outcome::Success { result: json!(1) };
    s.complete(t.id, t.lease_token, outcome, now).unwrap();
}

fn state(s: &Scheduler, id: TaskId) -> TaskState {
    s.get(id).unwrap().state
}

#[test]
fn a_signal_sent_first_is_taken_by_the_wait_and_the_lease_goes_on() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    assert!(signal(&mut s, id, "s1", "approve", now));
    assert_eq!(
        s.get(id).unwrap().signals.len(),
        1,
        "pending, shown on the task"
    );
    let t = lease(&mut s, now);
    let ack = wait(&mut s, &t, "approve", now);
    let got = ack.signal.expect("the signal");
    assert_eq!(
        (got.id.as_str(), &got.payload),
        ("s1", &json!({"from": "s1"}))
    );
    assert!(!ack.waiting && !ack.timed_out);
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Running);
    assert!(view.signals.is_empty(), "delivered");
    assert_eq!(view.checkpoints[0].name, "approval");
    assert_eq!(view.checkpoints[0].output["signal"]["id"], "s1");
    succeed(&mut s, &t, now);
}

#[test]
fn a_wait_with_nothing_there_frees_the_worker_until_the_signal_comes() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    assert!(wait(&mut s, &t, "approve", now).waiting);
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Sleeping);
    assert_eq!(view.awaiting_signal.as_deref(), Some("approve"));
    assert!(s.poll("q", 1, now).is_empty(), "nothing to run meanwhile");
    assert!(
        matches!(
            s.heartbeat(t.id, t.lease_token, now),
            Err(Error::LeaseLost(_))
        ),
        "the lease ended"
    );

    // Another signal name does not wake it.
    signal(&mut s, id, "other", "reject-later", now);
    assert_eq!(state(&s, id), TaskState::Sleeping);
    let later = now + Duration::from_secs(5);
    signal(&mut s, id, "s1", "approve", later);
    assert_eq!(state(&s, id), TaskState::Queued);
    let t2 = lease(&mut s, later);
    assert_eq!(t2.attempt, t.attempt, "the wait used up no attempt");
    let ack = wait(&mut s, &t2, "approve", later);
    assert_eq!(ack.signal.unwrap().id, "s1");
    assert_eq!(
        s.get(id).unwrap().signals.len(),
        1,
        "the other one is still there"
    );
}

#[test]
fn a_wait_times_out_and_records_that() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    let req = wait_req(&t, "approval", "approve", Duration::from_secs(30));
    assert!(s.await_signal(id, &req, now).unwrap().waiting);
    s.tick(now + Duration::from_secs(29));
    assert_eq!(state(&s, id), TaskState::Sleeping);
    let late = now + Duration::from_secs(31);
    s.tick(late);
    assert_eq!(state(&s, id), TaskState::Queued);
    let t2 = lease(&mut s, late);
    // Asked again with a longer timeout: the deadline of the first call holds.
    let ack = s
        .await_signal(id, &wait_req(&t2, "approval", "approve", HOUR), late)
        .unwrap();
    assert!(ack.timed_out && ack.signal.is_none() && !ack.waiting);
    assert_eq!(
        s.get(id).unwrap().checkpoints[0].output,
        json!({"timed_out": true})
    );
    // A signal now is kept for a later wait.
    signal(&mut s, id, "late", "approve", late);
    let again = s
        .await_signal(id, &wait_req(&t2, "approval", "approve", HOUR), late)
        .unwrap();
    assert!(again.timed_out, "the step's outcome is recorded");
    assert_eq!(s.get(id).unwrap().signals.len(), 1);
}

#[test]
fn each_signal_id_is_taken_once_and_delivered_once() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    assert!(signal(&mut s, id, "s1", "approve", now));
    assert!(
        !signal(&mut s, id, "s1", "approve", now),
        "a repeat is dropped"
    );
    let t = lease(&mut s, now);
    assert_eq!(wait(&mut s, &t, "approve", now).signal.unwrap().id, "s1");
    assert!(
        !signal(&mut s, id, "s1", "approve", now),
        "also once delivered"
    );

    // The handler runs again (its worker died): the recorded signal, not a new one.
    s.tick(now + Duration::from_secs(2));
    let later = now + Duration::from_secs(3);
    let t2 = lease(&mut s, later);
    assert!(signal(&mut s, id, "s2", "approve", later));
    let ack = wait(&mut s, &t2, "approve", later);
    assert_eq!(ack.signal.unwrap().id, "s1");
    // A second step takes the next one.
    let next = s
        .await_signal(id, &wait_req(&t2, "second", "approve", HOUR), later)
        .unwrap();
    assert_eq!(next.signal.unwrap().id, "s2");
}

#[test]
fn signals_and_waits_survive_a_restart() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    let req = wait_req(&t, "approval", "approve", Duration::from_secs(60));
    assert!(s.await_signal(id, &req, now).unwrap().waiting);
    signal(&mut s, id, "early", "other", now);
    db.apply(s.drain_changes());
    drop(s);

    // Restarted, the worker down: the signal is taken and waits for it.
    let mut s = db.restore(now);
    assert_eq!(state(&s, id), TaskState::Sleeping);
    let later = now + Duration::from_secs(10);
    signal(&mut s, id, "s1", "approve", later);
    db.apply(s.drain_changes());
    drop(s);

    let mut s = db.restore(later);
    assert_eq!(state(&s, id), TaskState::Queued, "woken before the restart");
    let t2 = lease(&mut s, later);
    assert_eq!(wait(&mut s, &t2, "approve", later).signal.unwrap().id, "s1");
    assert!(!signal(&mut s, id, "early", "other", later), "its ids too");
    db.apply(s.drain_changes());
    drop(s);
    let s = db.restore(later);
    assert_eq!(
        s.get(id).unwrap().checkpoints[0].output["signal"]["id"],
        "s1"
    );
}

#[test]
fn a_restart_keeps_the_timeout_of_a_wait() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    let req = wait_req(&t, "approval", "approve", Duration::from_secs(60));
    s.await_signal(id, &req, now).unwrap();
    db.apply(s.drain_changes());
    drop(s);
    let mut s = db.restore(now);
    let late = now + Duration::from_secs(61);
    s.tick(late);
    let t2 = lease(&mut s, late);
    assert!(wait(&mut s, &t2, "approve", late).timed_out);
}

#[test]
fn a_task_with_a_plan_has_one_inbox_for_its_blocks() {
    let (mut s, now) = sched();
    let block = |name: &str| {
        Step::Block(BlockSpec {
            name: name.into(),
            ..BlockSpec::default()
        })
    };
    let plan = Step::Parallel(ParallelSpec {
        steps: vec![block("a"), block("b")],
        join: Join::All,
        on_failure: OnFailure::FailFast,
    });
    let req = SubmitRequest {
        queue: "q".into(),
        plan: Some(plan),
        ..SubmitRequest::default()
    };
    let id = s.submit(req, now).unwrap().0.id;
    let a = lease(&mut s, now);
    let b = lease(&mut s, now);
    assert!(wait(&mut s, &a, "go", now).waiting);
    assert!(wait(&mut s, &b, "go", now).waiting);

    // One signal, to the task: both wake, one takes it, the other waits on.
    signal(&mut s, id, "s1", "go", now);
    assert_eq!(state(&s, a.id), TaskState::Queued);
    assert_eq!(state(&s, b.id), TaskState::Queued);
    let first = lease(&mut s, now);
    let second = lease(&mut s, now);
    assert_eq!(wait(&mut s, &first, "go", now).signal.unwrap().id, "s1");
    assert!(wait(&mut s, &second, "go", now).waiting);

    // A signal sent to a block's execution goes to its task.
    signal(&mut s, first.id, "s2", "go", now);
    let second = lease(&mut s, now);
    assert_eq!(wait(&mut s, &second, "go", now).signal.unwrap().id, "s2");
    assert!(s.get(id).unwrap().signals.is_empty());
}

#[test]
fn a_wait_ends_with_the_task_when_it_is_cancelled_or_out_of_time() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    wait(&mut s, &t, "approve", now);
    s.cancel(id, now).unwrap();
    assert_eq!(state(&s, id), TaskState::Cancelled);
    assert!(matches!(
        s.signal(
            id,
            SignalRequest {
                id: "s".into(),
                name: "approve".into(),
                payload: json!(null),
            },
            now
        ),
        Err(Error::Ended(_))
    ));

    // `max_duration_ms` ends a wait whose timeout is longer.
    let req = SubmitRequest {
        queue: "q".into(),
        max_duration_ms: Some(10_000),
        ..SubmitRequest::default()
    };
    let id = s.submit(req, now).unwrap().0.id;
    let t = lease(&mut s, now);
    assert!(wait(&mut s, &t, "approve", now).waiting);
    s.tick(now + Duration::from_secs(11));
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert!(view.error.unwrap().contains("max_duration_ms"));
}

#[test]
fn a_cancel_requested_before_the_wait_ends_the_task() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    s.cancel(id, now).unwrap();
    assert_eq!(state(&s, id), TaskState::Running, "flagged for its worker");
    assert!(wait(&mut s, &t, "approve", now).waiting);
    assert_eq!(state(&s, id), TaskState::Cancelled);
}

#[test]
fn bad_signals_and_waits_are_refused() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let send = |s: &mut Scheduler, sid: &str, name: &str, payload: serde_json::Value| {
        let req = SignalRequest {
            id: sid.into(),
            name: name.into(),
            payload,
        };
        s.signal(id, req, now)
    };
    let fine = || json!("fine");
    let refused = |r: Result<crate::SignalAck, Error>| matches!(r, Err(Error::Invalid(_)));
    assert!(refused(send(&mut s, "", "ok", fine())), "empty id");
    let longest = "i".repeat(crate::MAX_SIGNAL_ID_LEN);
    assert!(
        refused(send(&mut s, &format!("{longest}i"), "ok", fine())),
        "long id"
    );
    assert!(
        refused(send(&mut s, "x\u{0}", "ok", fine())),
        "NUL in the id"
    );
    assert!(refused(send(&mut s, "x", "a b", fine())), "bad name");
    assert!(refused(send(&mut s, "x", "", fine())), "empty name");
    assert!(
        refused(send(&mut s, "x", "ok", json!("\u{0}"))),
        "NUL in the payload"
    );
    assert!(send(&mut s, &longest, "ok", fine()).unwrap().accepted);
    assert!(matches!(
        s.signal(
            TaskId::nil(),
            SignalRequest {
                id: "x".into(),
                name: "ok".into(),
                payload: json!(1),
            },
            now
        ),
        Err(Error::NotFound(_))
    ));
    let t = lease(&mut s, now);
    let mut req = wait_req(&t, "approval", "approve", HOUR);
    req.timeout_ms = 0;
    assert!(matches!(
        s.await_signal(id, &req, now),
        Err(Error::Invalid(_))
    ));
    let mut req = wait_req(&t, "approval", "approve", HOUR);
    req.lease_token += 1;
    assert!(matches!(
        s.await_signal(id, &req, now),
        Err(Error::LeaseLost(_))
    ));
    // A step name a sub-block or a sleep already used, whatever it recorded.
    let outputs = [
        json!(1),
        json!({}),
        json!({"wake_at_ms": 5}),
        json!({"signal": "x"}),
        json!({"timed_out": false}),
        json!({"timed_out": true, "more": 1}),
    ];
    for (n, output) in outputs.into_iter().enumerate() {
        let step = format!("step{n}");
        s.checkpoint(id, t.lease_token, &step, output.clone(), now)
            .unwrap();
        let req = wait_req(&t, &step, "approve", HOUR);
        assert!(
            matches!(s.await_signal(id, &req, now), Err(Error::Invalid(_))),
            "{output}"
        );
    }
}

#[test]
fn a_task_takes_a_bounded_number_of_signals() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    for n in 0..MAX_SIGNALS {
        assert!(signal(&mut s, id, &n.to_string(), "tick", now));
    }
    let req = SignalRequest {
        id: "one-more".into(),
        name: "tick".into(),
        payload: json!(null),
    };
    assert!(matches!(s.signal(id, req, now), Err(Error::Invalid(_))));
    assert!(
        !signal(&mut s, id, "0", "tick", now),
        "a repeat is still dropped"
    );
}

#[test]
fn a_wait_past_the_task_time_or_its_checkpoints_is_refused() {
    let (mut s, now) = sched();
    // Out of `max_duration_ms` already when it starts waiting: it fails.
    let req = SubmitRequest {
        queue: "q".into(),
        max_duration_ms: Some(10_000),
        ..SubmitRequest::default()
    };
    let id = s.submit(req, now).unwrap().0.id;
    let t = lease(&mut s, now);
    let late = now + Duration::from_secs(11);
    assert!(wait(&mut s, &t, "approve", late).waiting);
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert!(view.error.unwrap().contains("max_duration_ms"));

    // A wait records a checkpoint, so it counts against their limit.
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    for n in 0..crate::scheduler::MAX_CHECKPOINTS {
        s.checkpoint(id, t.lease_token, &format!("c{n}"), json!(n), now)
            .unwrap();
    }
    assert!(matches!(
        s.await_signal(id, &wait_req(&t, "approval", "approve", HOUR), now),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn a_finished_task_with_a_plan_takes_no_signals() {
    let (mut s, now) = sched();
    let req = SubmitRequest {
        queue: "q".into(),
        plan: Some(Step::Block(BlockSpec {
            name: "a".into(),
            ..BlockSpec::default()
        })),
        ..SubmitRequest::default()
    };
    let id = s.submit(req, now).unwrap().0.id;
    let block = lease(&mut s, now);
    succeed(&mut s, &block, now);
    assert_eq!(state(&s, id), TaskState::Succeeded);
    let send = |to: TaskId, s: &mut Scheduler| {
        let req = SignalRequest {
            id: "late".into(),
            name: "go".into(),
            payload: json!(null),
        };
        s.signal(to, req, now)
    };
    assert!(matches!(send(id, &mut s), Err(Error::Ended(_))));
    assert!(
        matches!(send(block.id, &mut s), Err(Error::Ended(_))),
        "via a block"
    );
}

#[test]
fn a_signal_to_a_task_that_does_not_wait_is_stored_and_survives_a_restart() {
    let (mut s, now) = sched();
    let mut db = Fake::default();
    let plain = submit(&mut s, now);
    let req = SubmitRequest {
        queue: "q".into(),
        plan: Some(Step::Block(BlockSpec {
            name: "a".into(),
            ..BlockSpec::default()
        })),
        ..SubmitRequest::default()
    };
    let graph = s.submit(req, now).unwrap().0.id;
    db.apply(s.drain_changes());
    // Nothing waits: the signals alone must reach the store.
    assert!(signal(&mut s, plain, "p1", "later", now));
    assert!(signal(&mut s, graph, "g1", "later", now));
    let woke: Vec<usize> = s
        .drain_events()
        .into_iter()
        .filter_map(|e| match e {
            crate::Event::Signalled { woke, .. } => Some(woke),
            _ => None,
        })
        .collect();
    assert_eq!(woke, [0, 0], "nothing to wake");
    db.apply(s.drain_changes());
    drop(s);
    let mut s = db.restore(now);
    assert_eq!(s.get(plain).unwrap().signals[0].id, "p1");
    assert_eq!(s.get(graph).unwrap().signals[0].id, "g1");

    // A signal that wakes a wait says so, for the server to wake idle workers.
    let t = s
        .poll("q", 2, now)
        .into_iter()
        .find(|t| t.id == plain)
        .unwrap();
    assert!(wait(&mut s, &t, "go", now).waiting);
    s.drain_events();
    signal(&mut s, plain, "p2", "go", now);
    assert!(
        s.drain_events()
            .iter()
            .any(|e| matches!(e, crate::Event::Signalled { woke: 1, .. }))
    );
}

#[test]
fn a_step_waiting_for_another_signal_gets_its_own_timeout() {
    let (mut s, now) = sched();
    let id = submit(&mut s, now);
    let t = lease(&mut s, now);
    let req = wait_req(&t, "approval", "approve", Duration::from_secs(30));
    assert!(s.await_signal(id, &req, now).unwrap().waiting);
    let late = now + Duration::from_secs(31);
    s.tick(late);
    let t2 = lease(&mut s, late);
    // The handler changed: the same step now waits for another signal, with a new timeout.
    let req = wait_req(&t2, "approval", "other", HOUR);
    let ack = s.await_signal(id, &req, late).unwrap();
    assert!(ack.waiting && !ack.timed_out);
}
