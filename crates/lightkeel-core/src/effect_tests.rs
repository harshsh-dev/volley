//! The side-effect ledger: a call is recorded before it is made, and only a call that
//! certainly did not go out is ever made again, by any attempt of any task.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use serde_json::json;

use crate::tests::persistence::Fake;
use crate::{
    Change, EffectOutcome, EffectState, Error, Event, LeasedTask, Outcome, QueueConfig, Scheduler,
    SubmitRequest, TaskId,
};

const R: &str = "payments";
const K: &str = "order-123:2027-01";

fn sched() -> (Scheduler, Instant) {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            lease_ms: 1_000,
            retry_backoff_ms: 10,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    (s, Instant::now())
}

fn at(t0: Instant, ms: u64) -> Instant {
    t0 + Duration::from_millis(ms)
}

fn submit(s: &mut Scheduler, t0: Instant) -> TaskId {
    let req = SubmitRequest {
        queue: "q".into(),
        max_attempts: Some(5),
        ..SubmitRequest::default()
    };
    s.submit(req, t0).unwrap().0.id
}

fn lease(s: &mut Scheduler, now: Instant) -> LeasedTask {
    s.poll("q", 1, now).pop().expect("a task to lease")
}

/// Ends the attempt with a retryable error and starts the next one.
fn retry(s: &mut Scheduler, l: &LeasedTask, now: Instant) -> LeasedTask {
    let failed = Outcome::Failure {
        error: "boom".into(),
        retryable: true,
    };
    s.complete(l.id, l.lease_token, failed, now).unwrap();
    let later = now + Duration::from_millis(50);
    s.tick(later);
    let next = lease(s, later);
    assert_eq!(next.id, l.id);
    assert_eq!(next.attempt, l.attempt + 1);
    next
}

fn effects(s: &mut Scheduler) -> Vec<(String, EffectState)> {
    s.drain_events()
        .into_iter()
        .filter_map(|e| match e {
            Event::Effect { resource, state } => Some((resource, state)),
            _ => None,
        })
        .collect()
}

fn state(s: &Scheduler) -> EffectState {
    s.effect(R, K).unwrap().state
}

#[test]
fn a_call_is_recorded_before_it_is_made_and_its_outcome_is_kept() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    s.drain_events();

    let begun = s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    assert!(begun.call);
    assert_eq!(begun.state, EffectState::NotSent);
    // Sent again, after a lost answer: the same, and no second event.
    assert!(s.effect_begin(id, l.lease_token, R, K, t0).unwrap().call);
    s.effect_sending(id, l.lease_token, R, K, at(t0, 10))
        .unwrap();
    s.effect_sending(id, l.lease_token, R, K, at(t0, 11))
        .unwrap();
    assert_eq!(state(&s), EffectState::SentUnknown);
    let outcome = Some(json!({"payment": "p-1"}));
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, outcome.clone()),
        at(t0, 20),
    )
    .unwrap();
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, outcome.clone()),
        at(t0, 21),
    )
    .unwrap();
    assert_eq!(
        effects(&mut s),
        [
            (R.into(), EffectState::NotSent),
            (R.into(), EffectState::SentUnknown),
            (R.into(), EffectState::Confirmed),
        ]
    );
    let e = s.effect(R, K).unwrap();
    assert_eq!((e.task_id, e.attempt), (id, 1));
    assert!(e.sending_at_ms.is_some() && e.decided_at_ms.is_some());
    assert!(e.expires_at_ms.is_some());

    // The next attempt does not call again: it gets what was saved.
    let next = retry(&mut s, &l, at(t0, 30));
    let again = s
        .effect_begin(id, next.lease_token, R, K, at(t0, 90))
        .unwrap();
    assert!(!again.call);
    assert_eq!(again.state, EffectState::Confirmed);
    assert_eq!(again.outcome, outcome);
    assert!(effects(&mut s).is_empty(), "nothing changed");
}

#[test]
fn a_failure_before_sending_leaves_it_safe_to_call_again() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    // The handler fails before sending(): nothing went out.
    let next = retry(&mut s, &l, at(t0, 10));
    let begun = s
        .effect_begin(id, next.lease_token, R, K, at(t0, 70))
        .unwrap();
    assert!(begun.call, "only not_sent is called again");
    let e = s.effect(R, K).unwrap();
    assert_eq!(
        (e.attempt, e.lease_token),
        (2, next.lease_token),
        "taken over"
    );
    // The first attempt's token no longer counts.
    assert!(matches!(
        s.effect_decide(
            id,
            l.lease_token,
            R,
            K,
            EffectOutcome::new(EffectState::Confirmed, None),
            at(t0, 80)
        ),
        Err(Error::EffectConflict(_))
    ));
}

#[test]
fn after_sending_a_failure_a_timeout_or_a_cancel_leave_the_outcome_unknown() {
    enum End {
        Error,
        LeaseLost,
        Cancel,
    }
    for end in [End::Error, End::LeaseLost, End::Cancel] {
        let (mut s, t0) = sched();
        let id = submit(&mut s, t0);
        let l = lease(&mut s, t0);
        s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
        s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
        let later = match end {
            End::Error => retry(&mut s, &l, at(t0, 10)),
            End::LeaseLost => {
                s.tick(at(t0, 1_000));
                s.tick(at(t0, 1_100));
                lease(&mut s, at(t0, 1_100))
            }
            End::Cancel => {
                s.cancel(id, at(t0, 10)).unwrap();
                // A new task for the same occurrence.
                let other = submit(&mut s, at(t0, 20));
                s.stopped(id, l.lease_token, at(t0, 20)).unwrap();
                let l2 = lease(&mut s, at(t0, 30));
                assert_eq!(l2.id, other);
                l2
            }
        };
        assert_eq!(state(&s), EffectState::SentUnknown);
        let begun = s
            .effect_begin(later.id, later.lease_token, R, K, at(t0, 2_000))
            .unwrap();
        assert!(!begun.call, "never sent again by itself");
        assert_eq!(begun.state, EffectState::SentUnknown);
        assert_eq!(begun.task_id, id, "says who sent it");
    }
}

#[test]
fn a_call_that_did_not_go_out_after_all_may_be_made_again() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
    // Could not connect: nothing went out.
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::NotSent, None),
        at(t0, 5),
    )
    .unwrap();
    let e = s.effect(R, K).unwrap();
    assert_eq!((e.state, e.sending_at_ms), (EffectState::NotSent, None));
    let next = retry(&mut s, &l, at(t0, 10));
    assert!(
        s.effect_begin(id, next.lease_token, R, K, at(t0, 70))
            .unwrap()
            .call
    );
}

#[test]
fn a_rejection_is_kept_like_a_confirmation() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
    let why = Some(json!({"status": 422}));
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Rejected, why.clone()),
        t0,
    )
    .unwrap();
    assert!(matches!(
        s.effect_decide(
            id,
            l.lease_token,
            R,
            K,
            EffectOutcome::new(EffectState::Confirmed, None),
            t0
        ),
        Err(Error::EffectConflict(_))
    ));
    let next = retry(&mut s, &l, at(t0, 10));
    let begun = s
        .effect_begin(id, next.lease_token, R, K, at(t0, 70))
        .unwrap();
    assert_eq!((begun.call, begun.state), (false, EffectState::Rejected));
    assert_eq!(begun.outcome, why);
}

#[test]
fn a_second_task_for_the_same_occurrence_never_calls_twice() {
    let (mut s, t0) = sched();
    let first = submit(&mut s, t0);
    let second = submit(&mut s, t0);
    let l1 = lease(&mut s, t0);
    let l2 = lease(&mut s, t0);
    assert_eq!((l1.id, l2.id), (first, second));
    s.effect_begin(first, l1.lease_token, R, K, t0).unwrap();
    // While the first may still send it, the second waits.
    assert!(matches!(
        s.effect_begin(second, l2.lease_token, R, K, t0),
        Err(Error::EffectBusy(_))
    ));
    assert!(matches!(
        s.effect_sending(second, l2.lease_token, R, K, t0),
        Err(Error::EffectConflict(_))
    ));
    s.effect_sending(first, l1.lease_token, R, K, t0).unwrap();
    let begun = s.effect_begin(second, l2.lease_token, R, K, t0).unwrap();
    assert_eq!((begun.call, begun.state), (false, EffectState::SentUnknown));
    s.effect_decide(
        first,
        l1.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, Some(json!(1))),
        t0,
    )
    .unwrap();
    let begun = s.effect_begin(second, l2.lease_token, R, K, t0).unwrap();
    assert_eq!((begun.call, begun.state), (false, EffectState::Confirmed));
    assert_eq!((begun.task_id, begun.outcome), (first, Some(json!(1))));

    // Another occurrence is another entry.
    assert!(
        s.effect_begin(second, l2.lease_token, R, "order-124", t0)
            .unwrap()
            .call
    );
}

#[test]
fn a_task_that_no_longer_holds_its_lease_gives_a_begun_call_up() {
    let (mut s, t0) = sched();
    let first = submit(&mut s, t0);
    let l1 = lease(&mut s, t0);
    s.effect_begin(first, l1.lease_token, R, K, t0).unwrap();
    // Its worker vanished before sending: its lease runs out.
    s.tick(at(t0, 1_000));
    let second = submit(&mut s, at(t0, 1_000));
    let l = s.poll("q", 2, at(t0, 1_100));
    let l2 = l.iter().find(|l| l.id == second).unwrap();
    assert!(
        s.effect_begin(second, l2.lease_token, R, K, at(t0, 1_100))
            .unwrap()
            .call
    );
    assert!(matches!(
        s.effect_sending(first, l1.lease_token, R, K, at(t0, 1_100)),
        Err(Error::LeaseLost(_))
    ));
}

#[test]
fn sending_needs_the_lease_and_a_late_answer_is_still_recorded() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    assert!(
        matches!(
            s.effect_sending(id, l.lease_token, R, K, t0),
            Err(Error::EffectConflict(_))
        ),
        "begin first"
    );
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
    s.tick(at(t0, 1_000));
    assert!(matches!(
        s.effect_begin(id, l.lease_token, R, K, at(t0, 1_001)),
        Err(Error::LeaseLost(_))
    ));
    // The answer came after the lease ended: it is the truth all the same.
    s.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Confirmed, None),
        at(t0, 1_002),
    )
    .unwrap();
    assert_eq!(state(&s), EffectState::Confirmed);
    assert!(matches!(
        s.effect_decide(
            id,
            l.lease_token,
            R,
            K,
            EffectOutcome::new(EffectState::SentUnknown, None),
            t0
        ),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn names_are_checked() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    let long = "k".repeat(513);
    for (resource, key) in [
        ("", K),
        (R, ""),
        (R, long.as_str()),
        ("a\nb", K),
        (R, "a\u{0}"),
    ] {
        assert!(
            matches!(
                s.effect_begin(id, l.lease_token, resource, key, t0),
                Err(Error::Invalid(_))
            ),
            "{resource:?} {key:?}"
        );
    }
    assert!(s.effect_begin(id, 0, R, K, t0).is_err(), "a stale token");
    assert!(matches!(
        s.effect_begin(TaskId::new_v4(), 1, R, K, t0),
        Err(Error::NotFound(_))
    ));
}

#[test]
fn entries_expire_after_their_retention_but_unknown_outcomes_stay() {
    let (mut s, t0) = sched();
    s.set_effect_retention(Duration::from_secs(10));
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    for key in ["done", "unknown"] {
        s.effect_begin(id, l.lease_token, R, key, t0).unwrap();
        s.effect_sending(id, l.lease_token, R, key, t0).unwrap();
    }
    s.effect_decide(
        id,
        l.lease_token,
        R,
        "done",
        EffectOutcome::new(EffectState::Confirmed, None),
        t0,
    )
    .unwrap();
    assert!(s.effect(R, "unknown").unwrap().expires_at_ms.is_none());
    s.drain_changes();
    s.tick(at(t0, 9_000));
    assert!(s.effect(R, "done").is_some());
    s.tick(at(t0, 10_100));
    assert!(s.effect(R, "done").is_none(), "expired");
    assert!(s.effect(R, "unknown").is_some(), "kept until decided");
    let changes = s.drain_changes();
    assert!(changes.contains(&Change::DeleteEffect(R.into(), "done".into())));
    assert_eq!(s.effect_count(), 1);
}

#[test]
fn the_ledger_survives_a_restart() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    s.effect_begin(id, l.lease_token, R, K, t0).unwrap();
    s.effect_sending(id, l.lease_token, R, K, t0).unwrap();
    s.effect_begin(id, l.lease_token, R, "other", t0).unwrap();
    s.effect_sending(id, l.lease_token, R, "other", t0).unwrap();
    s.effect_decide(
        id,
        l.lease_token,
        R,
        "other",
        EffectOutcome::new(EffectState::Confirmed, Some(json!("ok"))),
        t0,
    )
    .unwrap();
    let mut db = Fake::default();
    db.apply(s.drain_changes());
    assert_eq!(db.effects.len(), 2);

    let mut r = db.restore(Instant::now());
    assert_eq!(r.effect(R, K).unwrap(), s.effect(R, K).unwrap());
    // The worker still holds its lease after the restart, and can still record the answer.
    r.effect_decide(
        id,
        l.lease_token,
        R,
        K,
        EffectOutcome::new(EffectState::Rejected, None),
        Instant::now(),
    )
    .unwrap();
    assert_eq!(r.effect(R, K).unwrap().state, EffectState::Rejected);
    assert_eq!(r.effect(R, "other").unwrap().outcome, Some(json!("ok")));
}

#[test]
fn listing_filters_pages_and_counts() {
    let (mut s, t0) = sched();
    let id = submit(&mut s, t0);
    let l = lease(&mut s, t0);
    for (resource, key, sent) in [
        ("bank", "a", true),
        ("bank", "b", false),
        ("bank", "c", true),
        ("mail", "a", true),
    ] {
        s.effect_begin(id, l.lease_token, resource, key, t0)
            .unwrap();
        if sent {
            s.effect_sending(id, l.lease_token, resource, key, t0)
                .unwrap();
        }
    }
    s.effect_decide(
        id,
        l.lease_token,
        "bank",
        "c",
        EffectOutcome::new(EffectState::Confirmed, None),
        t0,
    )
    .unwrap();
    let keys = |v: Vec<crate::EffectRecord>| {
        v.into_iter()
            .map(|e| format!("{}/{}", e.resource, e.key))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        keys(s.effects(None, None, None, 10)),
        ["bank/a", "bank/b", "bank/c", "mail/a"]
    );
    assert_eq!(
        keys(s.effects(None, Some(EffectState::SentUnknown), None, 10)),
        ["bank/a", "mail/a"]
    );
    assert_eq!(
        keys(s.effects(Some("bank"), None, Some(("bank", "a")), 1)),
        ["bank/b"]
    );
    let stats = s.effect_stats();
    let bank = stats["bank"];
    assert_eq!(
        (
            bank.not_sent,
            bank.sent_unknown,
            bank.confirmed,
            bank.rejected
        ),
        (1, 1, 1, 0)
    );
    assert!(bank.oldest_unknown_ms.is_some());
    assert_eq!(stats["mail"].sent_unknown, 1);
}
