//! Unknown outcomes: looked up by the resource's verifier, or decided with `reconcile`; a
//! call whose outcome is unknown is never made again without one of the two.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::tests::persistence::Fake;
use crate::{
    Change, EffectOutcome, EffectState, Error, LeasedTask, Outcome, QueueAction, QueueConfig,
    ReconcileRequest, Scheduler, SubmitRequest, TaskId, TaskState, Verdict, Verifies,
};

const R: &str = "payments";
const K: &str = "order-123:2027-01";

fn config() -> QueueConfig {
    QueueConfig {
        lease_ms: 1_000,
        retry_backoff_ms: 10,
        max_per_key: 1,
        ..QueueConfig::default()
    }
}

/// A scheduler with queue "q"; with `verifier`, queue "verify" verifies "payments".
fn sched(verifier: Option<Verifies>) -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue("q", config()).unwrap();
    if let Some(v) = verifier {
        s.configure_queue(
            "verify",
            QueueConfig {
                verifies: Some(v),
                ..config()
            },
        )
        .unwrap();
    }
    (s, Instant::now())
}

fn verifies(max_attempts: u32) -> Verifies {
    Verifies {
        resource: R.into(),
        first_backoff_ms: 100,
        max_backoff_ms: 1_000,
        max_attempts,
        verify_within_ms: 60_000,
    }
}

fn at(t0: Instant, ms: u64) -> Instant {
    t0 + Duration::from_millis(ms)
}

fn submit_with(s: &mut Scheduler, t0: Instant, req: SubmitRequest) -> TaskId {
    s.submit(
        SubmitRequest {
            queue: "q".into(),
            max_attempts: Some(3),
            ..req
        },
        t0,
    )
    .unwrap()
    .0
    .id
}

fn submit(s: &mut Scheduler, t0: Instant) -> TaskId {
    submit_with(s, t0, SubmitRequest::default())
}

fn lease(s: &mut Scheduler, queue: &str, now: Instant) -> LeasedTask {
    s.poll(queue, 1, now).pop().expect("a task to lease")
}

/// Task `id` (leased as `l`) sends the call and loses its answer: it waits for the outcome.
fn send_and_wait(s: &mut Scheduler, l: &LeasedTask, now: Instant) -> crate::EffectAwaitAck {
    let begun = s.effect_begin(l.id, l.lease_token, R, K, now).unwrap();
    assert!(begun.call);
    s.effect_sending(l.id, l.lease_token, R, K, now).unwrap();
    s.effect_await(l.id, l.lease_token, R, K, now).unwrap()
}

fn answer(s: &mut Scheduler, l: &LeasedTask, result: serde_json::Value, now: Instant) {
    s.complete(l.id, l.lease_token, Outcome::Success { result }, now)
        .unwrap();
}

fn state_of(s: &Scheduler, id: TaskId) -> TaskState {
    s.get(id).unwrap().state
}

fn reconcile(outcome: Verdict, value: Option<serde_json::Value>) -> ReconcileRequest {
    ReconcileRequest {
        outcome,
        value,
        reason: Some("checked with the bank".into()),
    }
}

#[test]
fn a_verifier_that_answers_unknown_three_times_then_confirmed_makes_the_task_succeed_without_a_second_call()
 {
    let (mut s, t0) = sched(Some(verifies(10)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    let ack = send_and_wait(&mut s, &l, t0);
    assert!(ack.waiting && !ack.needs_reconciliation);
    assert_eq!(state_of(&s, id), TaskState::Sleeping);
    let view = s.get(id).unwrap();
    assert_eq!(view.awaiting_effect.unwrap().key, K);
    let verify_id = s.effect(R, K).unwrap().verify_task_id.unwrap();

    // Unknown, three times: each look is retried with the verifier's backoff (100, 500, 1000).
    let mut now = t0;
    for wait in [100, 500, 1_000] {
        let v = lease(&mut s, "verify", now);
        assert_eq!(v.id, verify_id);
        assert_eq!(v.payload["key"], K);
        assert_eq!(v.payload["task_id"], json!(id));
        answer(&mut s, &v, json!({"state": "unknown"}), now);
        assert_eq!(state_of(&s, verify_id), TaskState::RetryWait);
        assert_eq!(state_of(&s, id), TaskState::Sleeping);
        now = at(now, wait - 1);
        s.tick(now);
        assert!(s.poll("verify", 1, now).is_empty(), "not before {wait} ms");
        now = at(now, 1);
        s.tick(now);
    }
    let v = lease(&mut s, "verify", now);
    answer(
        &mut s,
        &v,
        json!({"state": "confirmed", "outcome": {"payment": "p-1"}}),
        now,
    );
    let entry = s.effect(R, K).unwrap();
    assert_eq!(entry.state, EffectState::Confirmed);
    assert_eq!(entry.outcome, Some(json!({"payment": "p-1"})));
    assert_eq!(entry.verify_task_id, None);

    // The task runs again, on the same attempt, and gets the saved outcome: no second call.
    assert_eq!(state_of(&s, id), TaskState::Queued);
    let again = lease(&mut s, "q", now);
    assert_eq!((again.id, again.attempt), (id, l.attempt));
    let begun = s.effect_begin(id, again.lease_token, R, K, now).unwrap();
    assert!(!begun.call);
    assert_eq!(begun.outcome, Some(json!({"payment": "p-1"})));
    answer(&mut s, &again, json!("done"), now);
    assert_eq!(state_of(&s, id), TaskState::Succeeded);
}

#[test]
fn with_no_verifier_the_task_needs_reconciliation_at_once_and_reconcile_finishes_it() {
    let (mut s, t0) = sched(None);
    let keyed = SubmitRequest {
        concurrency_key: Some("customer-7".into()),
        ..SubmitRequest::default()
    };
    let id = submit_with(&mut s, t0, keyed.clone());
    let next = submit_with(&mut s, t0, keyed);
    let l = lease(&mut s, "q", t0);
    let ack = send_and_wait(&mut s, &l, t0);
    assert!(ack.waiting && ack.needs_reconciliation);
    assert_eq!(state_of(&s, id), TaskState::NeedsReconciliation);
    assert!(s.effect(R, K).unwrap().needs_reconciliation);
    let stats = s.queue_stats();
    let q = stats.iter().find(|q| q.name == "q").unwrap();
    assert_eq!((q.needs_reconciliation, q.running), (1, 0));
    assert_eq!(
        s.reconciliation_pending().into_iter().collect::<Vec<_>>(),
        [(("q".to_owned(), R.to_owned()), 1)]
    );
    // It keeps its concurrency key: the next task of the key waits.
    assert!(s.poll("q", 1, t0).is_empty());
    assert_eq!(state_of(&s, next), TaskState::Queued);
    // It never wakes up by itself.
    s.tick(at(t0, 3_600_000));
    assert_eq!(state_of(&s, id), TaskState::NeedsReconciliation);
    s.drain_changes();

    let now = at(t0, 3_600_000);
    let view = s
        .reconcile(
            id,
            reconcile(Verdict::Confirmed, Some(json!({"payment": "p-9"}))),
            "ana",
            now,
        )
        .unwrap();
    assert_eq!(view.state, TaskState::Queued);
    assert!(s.reconciliation_pending().is_empty());
    let audit: Vec<_> = s
        .drain_changes()
        .into_iter()
        .filter_map(|c| match c {
            Change::Audit(a) => Some(a),
            _ => None,
        })
        .collect();
    assert_eq!(audit.len(), 1);
    assert_eq!(
        (
            audit[0].action,
            audit[0].actor.as_str(),
            audit[0].queue.as_str()
        ),
        (QueueAction::Reconcile, "ana", "q")
    );
    let reason = audit[0].reason.as_deref().unwrap();
    assert!(reason.contains(K) && reason.contains("confirmed") && reason.contains("bank"));

    let again = lease(&mut s, "q", now);
    assert_eq!(again.id, id);
    let begun = s.effect_begin(id, again.lease_token, R, K, now).unwrap();
    assert_eq!(
        (begun.call, begun.outcome),
        (false, Some(json!({"payment": "p-9"})))
    );
    answer(&mut s, &again, json!("done"), now);
    assert_eq!(state_of(&s, id), TaskState::Succeeded);
    // The key is free again.
    assert_eq!(lease(&mut s, "q", now).id, next);
}

#[test]
fn a_rejection_lets_the_call_be_made_again_under_the_same_key() {
    // By the verifier ...
    let (mut s, t0) = sched(Some(verifies(3)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    let v = lease(&mut s, "verify", t0);
    answer(&mut s, &v, json!({"state": "rejected"}), t0);
    assert_eq!(s.effect(R, K).unwrap().state, EffectState::NotSent);
    let again = lease(&mut s, "q", t0);
    assert_eq!(again.id, id);
    assert!(
        s.effect_begin(id, again.lease_token, R, K, t0)
            .unwrap()
            .call
    );

    // ... or by a person.
    let (mut s, t0) = sched(None);
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    s.reconcile(
        id,
        reconcile(Verdict::Rejected, Some(json!("ignored"))),
        "ana",
        t0,
    )
    .unwrap();
    let entry = s.effect(R, K).unwrap();
    assert_eq!((entry.state, entry.outcome), (EffectState::NotSent, None));
    let again = lease(&mut s, "q", t0);
    assert!(
        s.effect_begin(id, again.lease_token, R, K, t0)
            .unwrap()
            .call
    );
}

#[test]
fn a_verification_that_runs_out_needs_reconciliation_and_is_not_started_again() {
    let (mut s, t0) = sched(Some(verifies(2)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    let v = lease(&mut s, "verify", t0);
    answer(&mut s, &v, json!({"state": "unknown"}), t0);
    s.tick(at(t0, 100));
    let v = lease(&mut s, "verify", at(t0, 100));
    answer(&mut s, &v, json!({"state": "unknown"}), at(t0, 100));
    assert_eq!(state_of(&s, v.id), TaskState::Failed);
    assert_eq!(state_of(&s, id), TaskState::NeedsReconciliation);
    let entry = s.effect(R, K).unwrap();
    assert!(entry.needs_reconciliation && entry.verify_task_id.is_none());

    // Another task for the same call needs reconciliation at once: nobody looks again.
    let other = submit(&mut s, t0);
    let o = lease(&mut s, "q", at(t0, 200));
    assert_eq!(o.id, other);
    let begun = s
        .effect_begin(other, o.lease_token, R, K, at(t0, 200))
        .unwrap();
    assert_eq!((begun.call, begun.state), (false, EffectState::SentUnknown));
    let ack = s
        .effect_await(other, o.lease_token, R, K, at(t0, 200))
        .unwrap();
    assert!(ack.needs_reconciliation);
    assert!(s.poll("verify", 10, at(t0, 10_000)).is_empty());
    assert_eq!(
        s.reconciliation_pending()[&("q".to_owned(), R.to_owned())],
        2
    );

    // One decision wakes both.
    s.reconcile(
        other,
        reconcile(Verdict::Confirmed, None),
        "ana",
        at(t0, 300),
    )
    .unwrap();
    assert_eq!(state_of(&s, id), TaskState::Queued);
    assert_eq!(state_of(&s, other), TaskState::Queued);
}

#[test]
fn an_answer_that_is_not_a_decision_fails_the_verification() {
    let (mut s, t0) = sched(Some(verifies(5)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    let v = lease(&mut s, "verify", t0);
    answer(&mut s, &v, json!({"state": "maybe"}), t0);
    let verify = s.get(v.id).unwrap();
    assert_eq!(verify.state, TaskState::Failed);
    assert!(verify.error.unwrap().contains("confirmed"));
    assert_eq!(state_of(&s, id), TaskState::NeedsReconciliation);
}

#[test]
fn one_verification_serves_every_execution_that_waits_for_the_call() {
    let (mut s, t0) = sched(Some(verifies(5)));
    let a = submit(&mut s, t0);
    let b = submit(&mut s, t0);
    let la = lease(&mut s, "q", t0);
    let lb = lease(&mut s, "q", t0);
    assert_eq!((la.id, lb.id), (a, b));
    send_and_wait(&mut s, &la, t0);
    let begun = s.effect_begin(b, lb.lease_token, R, K, t0).unwrap();
    assert!(!begun.call);
    assert!(s.effect_await(b, lb.lease_token, R, K, t0).unwrap().waiting);
    let verifications = s.poll("verify", 10, t0);
    assert_eq!(verifications.len(), 1);
    answer(
        &mut s,
        &verifications[0],
        json!({"state": "confirmed", "outcome": 1}),
        t0,
    );
    assert_eq!(state_of(&s, a), TaskState::Queued);
    assert_eq!(state_of(&s, b), TaskState::Queued);
}

#[test]
fn a_late_answer_from_the_attempt_that_sent_it_decides_the_call_and_stops_the_verification() {
    let (mut s, t0) = sched(Some(verifies(5)));
    let id = submit(&mut s, t0);
    let first = lease(&mut s, "q", t0);
    s.effect_begin(id, first.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, first.lease_token, R, K, t0).unwrap();
    // The attempt times out (its lease lapses) and the retry finds the outcome unknown.
    s.tick(at(t0, 2_000));
    s.tick(at(t0, 2_100));
    let retry = lease(&mut s, "q", at(t0, 2_100));
    assert_eq!(retry.id, id);
    s.effect_await(id, retry.lease_token, R, K, at(t0, 2_100))
        .unwrap();
    let verify_id = s.effect(R, K).unwrap().verify_task_id.unwrap();

    // The first attempt's answer comes in after all.
    s.effect_decide(
        id,
        first.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, Some(json!("late"))),
        at(t0, 2_200),
    )
    .unwrap();
    assert_eq!(state_of(&s, id), TaskState::Queued);
    assert_eq!(state_of(&s, verify_id), TaskState::Cancelled);
    assert!(s.poll("verify", 1, at(t0, 2_200)).is_empty());
}

#[test]
fn an_outcome_known_already_is_returned_without_waiting() {
    let (mut s, t0) = sched(None);
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, Some(json!(7))),
        t0,
    )
    .unwrap();
    let ack = s.effect_await(id, l.lease_token, R, K, t0).unwrap();
    assert!(!ack.waiting);
    assert_eq!(
        (ack.state, ack.outcome),
        (EffectState::Confirmed, Some(json!(7)))
    );
    assert_eq!(state_of(&s, id), TaskState::Running);
    // Waiting for a call that was never begun is a mistake.
    assert!(matches!(
        s.effect_await(id, l.lease_token, R, "never", t0),
        Err(Error::EffectConflict(_))
    ));
}

#[test]
fn reconcile_needs_a_task_that_waits_for_a_call() {
    let (mut s, t0) = sched(None);
    let id = submit(&mut s, t0);
    let err = s
        .reconcile(id, reconcile(Verdict::Confirmed, None), "ana", t0)
        .unwrap_err();
    assert!(matches!(err, Error::EffectConflict(_)), "{err}");
    assert!(matches!(
        s.reconcile(
            TaskId::nil(),
            reconcile(Verdict::Confirmed, None),
            "ana",
            t0
        ),
        Err(Error::NotFound(_))
    ));
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    let long = ReconcileRequest {
        reason: Some("x".repeat(2_000)),
        ..reconcile(Verdict::Confirmed, None)
    };
    assert!(matches!(
        s.reconcile(id, long, "ana", t0),
        Err(Error::Invalid(_))
    ));
    assert_eq!(state_of(&s, id), TaskState::NeedsReconciliation);
}

#[test]
fn a_wait_ends_at_max_duration_and_the_dead_letter_says_why() {
    let (mut s, t0) = sched(None);
    let id = submit_with(
        &mut s,
        t0,
        SubmitRequest {
            max_duration_ms: Some(5_000),
            ..SubmitRequest::default()
        },
    );
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    s.drain_changes();
    s.tick(at(t0, 5_001));
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    let error = view.error.unwrap();
    assert!(
        error.contains(K) && error.contains("not reconciled"),
        "{error}"
    );
    assert!(view.awaiting_effect.is_none());
    let stats = s.queue_stats();
    assert_eq!(
        stats
            .iter()
            .find(|q| q.name == "q")
            .unwrap()
            .needs_reconciliation,
        0
    );
    assert!(s.drain_changes().iter().any(
        |c| matches!(c, Change::DeadLetter(d) if d.error.as_deref().is_some_and(|e| e.contains("reconciled")))
    ));

    // While a verifier looks, the same limit holds.
    let (mut s, t0) = sched(Some(verifies(10)));
    let id = submit_with(
        &mut s,
        t0,
        SubmitRequest {
            max_duration_ms: Some(5_000),
            ..SubmitRequest::default()
        },
    );
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    s.tick(at(t0, 5_001));
    let view = s.get(id).unwrap();
    assert_eq!(view.state, TaskState::Failed);
    assert!(view.error.unwrap().contains("still unknown"));
}

#[test]
fn a_task_that_needs_reconciliation_can_be_cancelled() {
    let (mut s, t0) = sched(None);
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    assert_eq!(s.cancel(id, t0).unwrap().state, TaskState::Cancelled);
    assert!(s.reconciliation_pending().is_empty());
    assert_eq!(
        s.queue_stats()
            .iter()
            .find(|q| q.name == "q")
            .unwrap()
            .needs_reconciliation,
        0
    );
    // The call stays unknown: nobody decided it.
    assert_eq!(s.effect(R, K).unwrap().state, EffectState::SentUnknown);
}

#[test]
fn waits_and_verifications_survive_a_restart() {
    let (mut s, t0) = sched(Some(verifies(5)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    // A second call, to a resource without a verifier, needs reconciliation.
    let other = submit(&mut s, t0);
    let o = lease(&mut s, "q", t0);
    s.effect_begin(other, o.lease_token, "mail", "m-1", t0)
        .unwrap();
    s.effect_sending(other, o.lease_token, "mail", "m-1", t0)
        .unwrap();
    s.effect_await(other, o.lease_token, "mail", "m-1", t0)
        .unwrap();
    let mut db = Fake::default();
    db.apply(s.drain_changes());

    let now = Instant::now();
    let mut r = db.restore(now);
    assert_eq!(state_of(&r, id), TaskState::Sleeping);
    assert_eq!(state_of(&r, other), TaskState::NeedsReconciliation);
    let stats = r.queue_stats();
    let q = stats.iter().find(|q| q.name == "q").unwrap();
    assert_eq!((q.sleeping, q.needs_reconciliation), (1, 1));
    // The verification goes on.
    let v = lease(&mut r, "verify", now);
    answer(&mut r, &v, json!({"state": "confirmed"}), now);
    assert_eq!(state_of(&r, id), TaskState::Queued);
    // The reconciliation can be done.
    r.reconcile(other, reconcile(Verdict::Confirmed, None), "ana", now)
        .unwrap();
    assert_eq!(state_of(&r, other), TaskState::Queued);
}

#[test]
fn a_decision_cut_short_by_a_restart_still_wakes_the_waiting_task() {
    let (mut s, t0) = sched(Some(verifies(5)));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, "q", t0);
    send_and_wait(&mut s, &l, t0);
    let mut db = Fake::default();
    db.apply(s.drain_changes());
    // The verification ended, and its task was saved, but the ledger was not yet.
    let v = lease(&mut s, "verify", t0);
    answer(&mut s, &v, json!({"state": "confirmed"}), t0);
    let changes: Vec<Change> = s
        .drain_changes()
        .into_iter()
        .filter(|c| matches!(c, Change::UpsertTask(t) if t.id == v.id))
        .collect();
    assert!(!changes.is_empty());
    db.apply(changes);
    let r = db.restore(Instant::now());
    assert_eq!(r.effect(R, K).unwrap().state, EffectState::Confirmed);
    assert_eq!(state_of(&r, id), TaskState::Queued);
}

#[test]
fn a_resource_has_one_verifier_with_sound_settings() {
    let (mut s, _) = sched(Some(verifies(5)));
    let twice = QueueConfig {
        verifies: Some(verifies(5)),
        ..config()
    };
    assert!(matches!(
        s.configure_queue("verify-2", twice.clone()),
        Err(Error::Invalid(_))
    ));
    // The same queue may change its settings.
    s.configure_queue("verify", twice).unwrap();
    for bad in [
        Verifies {
            first_backoff_ms: 0,
            ..verifies(5)
        },
        Verifies {
            max_backoff_ms: 10,
            ..verifies(5)
        },
        Verifies {
            max_attempts: 0,
            ..verifies(5)
        },
        Verifies {
            resource: String::new(),
            ..verifies(5)
        },
    ] {
        let config = QueueConfig {
            verifies: Some(Verifies {
                resource: if bad.resource.is_empty() {
                    String::new()
                } else {
                    "mail".into()
                },
                ..bad
            }),
            ..config()
        };
        assert!(
            matches!(s.configure_queue("v3", config), Err(Error::Invalid(_))),
            "{bad:?}"
        );
    }
}
