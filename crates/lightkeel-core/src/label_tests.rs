//! Labels: checked at submit, kept with the task through the store and its dead letter, and
//! on the events that finish it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use crate::{
    Change, Event, Labels, MAX_LABEL_NAME_BYTES, MAX_LABEL_VALUE_BYTES, MAX_LABELS, Outcome,
    QueueConfig, Scheduler, Step, SubmitRequest, TaskFilter, TaskState, label_name,
};

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn sched() -> (Scheduler, Instant) {
    (
        Scheduler::new(QueueConfig::default(), Duration::from_secs(60)),
        Instant::now(),
    )
}

fn submit(s: &mut Scheduler, req: SubmitRequest, now: Instant) -> Result<crate::TaskView, String> {
    s.submit(req, now)
        .map(|(view, _)| view)
        .map_err(|e| e.to_string())
}

#[test]
fn label_names_and_values_are_checked() {
    for name in ["a", "customer", "team.name-2_x", "Z9"] {
        assert!(label_name(name).is_ok(), "{name}");
    }
    let long = "a".repeat(MAX_LABEL_NAME_BYTES);
    assert!(label_name(&long).is_ok());
    for name in [
        "",
        "9a",
        "_a",
        "-a",
        ".a",
        "a b",
        "a=b",
        "ü",
        &format!("{long}a"),
    ] {
        assert!(label_name(name).is_err(), "{name:?}");
    }

    let (mut s, now) = sched();
    let with = |l: Labels| SubmitRequest {
        queue: "q".into(),
        labels: l,
        ..SubmitRequest::default()
    };
    let most: Labels = (0..MAX_LABELS)
        .map(|i| (format!("l{i}"), String::new()))
        .collect();
    assert!(submit(&mut s, with(most.clone()), now).is_ok());
    let mut too_many = most;
    too_many.insert("one_more".into(), String::new());
    let e = submit(&mut s, with(too_many), now).unwrap_err();
    assert!(e.contains("at most 16 labels"), "{e}");

    let value = "v".repeat(MAX_LABEL_VALUE_BYTES);
    assert!(submit(&mut s, with(labels(&[("a", &value)])), now).is_ok());
    let e = submit(&mut s, with(labels(&[("a", &format!("{value}v"))])), now).unwrap_err();
    assert!(e.contains("at most 256 bytes"), "{e}");
    let e = submit(&mut s, with(labels(&[("a", "\0")])), now).unwrap_err();
    assert!(e.contains("NUL"), "{e}");
    let e = submit(&mut s, with(labels(&[("1a", "v")])), now).unwrap_err();
    assert!(e.contains("label name"), "{e}");
}

#[test]
fn a_task_keeps_its_labels_but_its_blocks_have_none() {
    let (mut s, now) = sched();
    let task = submit(
        &mut s,
        SubmitRequest {
            queue: "q".into(),
            labels: labels(&[("customer", "acme")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    assert_eq!(task.labels, labels(&[("customer", "acme")]));
    let graph = submit(
        &mut s,
        SubmitRequest {
            queue: "q".into(),
            plan: Some(Step::block("x")),
            labels: labels(&[("batch", "b1")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    assert_eq!(graph.labels, labels(&[("batch", "b1")]));

    // Each task is listed once when created; its block is part of it. The records of all
    // three keep the labels they were given.
    let mut listed = Vec::new();
    let mut record = None;
    for c in s.drain_changes() {
        match c {
            Change::ListTask(t) => listed.push(*t),
            Change::UpsertTask(r) if r.id == task.id => record = Some(*r),
            Change::UpsertTask(r) => {
                assert!(r.parent_id.is_some() && r.summary().is_none());
                assert!(r.labels.is_empty(), "a block has no labels");
            }
            // Listed as created; the state then comes from the record.
            Change::UpsertGraph(r) => assert_eq!(r.labels, graph.labels),
            _ => {}
        }
    }
    assert_eq!(listed.len(), 2);
    let t = &listed[0];
    assert_eq!(t.id, task.id);
    assert!(!t.graph && t.labels == task.labels && t.max_attempts == task.max_attempts);
    assert_eq!((t.state, t.finished_at_ms), (TaskState::Queued, None));
    let g = &listed[1];
    assert_eq!(g.id, graph.id);
    assert!(g.graph && g.labels == graph.labels && g.attempt == 0);

    // Its record lists it as the task was created: the in-memory list updates from it.
    let record = record.unwrap();
    assert_eq!(record.summary().as_ref(), Some(t));

    // Restored from its record, a task still has them.
    assert_eq!(record.labels, task.labels);
    let restored = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        Vec::new(),
        vec![record],
        Vec::new(),
        now,
    )
    .unwrap();
    assert_eq!(restored.get(task.id).unwrap().labels, task.labels);
}

#[test]
fn finish_events_and_dead_letters_carry_the_labels() {
    let (mut s, now) = sched();
    let task = submit(
        &mut s,
        SubmitRequest {
            queue: "q".into(),
            max_attempts: Some(1),
            labels: labels(&[("customer", "acme")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    let graph = submit(
        &mut s,
        SubmitRequest {
            queue: "g".into(),
            plan: Some(Step::block("x")),
            labels: labels(&[("batch", "b1")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    s.drain_events();
    let leased = s.poll("q", 1, now).pop().unwrap();
    s.complete(
        leased.id,
        leased.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable: false,
        },
        now,
    )
    .unwrap();
    s.cancel(graph.id, now).unwrap();
    let failing = submit(
        &mut s,
        SubmitRequest {
            queue: "h".into(),
            plan: Some(Step::block("y")),
            max_attempts: Some(1),
            labels: labels(&[("batch", "b2")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    let block = s.poll("h", 1, now).pop().unwrap();
    s.complete(
        block.id,
        block.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable: false,
        },
        now,
    )
    .unwrap();

    let mut finished = Vec::new();
    for e in s.drain_events() {
        match e {
            Event::Finished {
                run, state, labels, ..
            } if run.id == task.id => finished.push((task.id, state, labels)),
            Event::Finished { labels, .. } => assert!(labels.is_none(), "a block has none"),
            Event::TaskFinished {
                id, state, labels, ..
            } => finished.push((id, state, labels)),
            _ => {}
        }
    }
    assert_eq!(
        finished,
        vec![
            (
                task.id,
                TaskState::Failed,
                Some(Box::new(labels(&[("customer", "acme")])))
            ),
            (
                graph.id,
                TaskState::Cancelled,
                Some(Box::new(labels(&[("batch", "b1")])))
            ),
            (
                failing.id,
                TaskState::Failed,
                Some(Box::new(labels(&[("batch", "b2")])))
            ),
        ]
    );
    let dead: Vec<_> = s
        .drain_changes()
        .into_iter()
        .filter_map(|c| match c {
            Change::DeadLetter(d) => Some(d),
            _ => None,
        })
        .collect();
    let dead: Vec<_> = dead
        .iter()
        .map(|d| (d.id, d.request.labels.clone()))
        .collect();
    assert_eq!(
        dead,
        vec![
            (task.id, labels(&[("customer", "acme")])),
            (failing.id, labels(&[("batch", "b2")])),
        ]
    );
}

#[test]
fn states_read_back_from_their_names() {
    for state in TaskState::ALL {
        assert_eq!(TaskState::parse(state.as_str()), Some(state));
    }
    assert_eq!(TaskState::parse("asleep"), None);
    assert_eq!(TaskState::parse("Queued"), None);
}

#[test]
fn a_filter_becomes_query_parameters() {
    assert!(TaskFilter::default().query_pairs().is_empty());
    let f = TaskFilter {
        queue: Some("q".into()),
        states: vec![TaskState::Failed, TaskState::Expired],
        labels: labels(&[("customer", "acme"), ("batch", "b1")]),
        idempotency_prefix: Some("order-".into()),
        since_ms: Some(1),
        until_ms: Some(2),
    };
    let want: Vec<(String, String)> = [
        ("queue", "q"),
        ("state", "failed,expired"),
        ("label.batch", "b1"),
        ("label.customer", "acme"),
        ("idempotency_prefix", "order-"),
        ("since_ms", "1"),
        ("until_ms", "2"),
    ]
    .iter()
    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
    .collect();
    assert_eq!(f.query_pairs(), want);
}

#[test]
fn a_removed_task_is_listed_with_its_final_state() {
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_millis(10));
    let now = Instant::now();
    let task = submit(
        &mut s,
        SubmitRequest {
            queue: "q".into(),
            labels: labels(&[("batch", "b1")]),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    let graph = submit(
        &mut s,
        SubmitRequest {
            queue: "g".into(),
            plan: Some(Step::block("x")),
            ..SubmitRequest::default()
        },
        now,
    )
    .unwrap();
    let leased = s.poll("q", 1, now).pop().unwrap();
    s.complete(
        leased.id,
        leased.lease_token,
        Outcome::Failure {
            error: "boom".into(),
            retryable: false,
        },
        now,
    )
    .unwrap();
    s.cancel(graph.id, now).unwrap();
    s.drain_changes();
    // Running and finishing list nothing; removing after the retention does.
    s.tick(now + Duration::from_millis(5));
    assert!(
        !s.drain_changes()
            .iter()
            .any(|c| matches!(c, Change::ListTask(_)))
    );
    s.tick(now + Duration::from_millis(50));
    let mut last: Vec<_> = s
        .drain_changes()
        .into_iter()
        .filter_map(|c| match c {
            Change::ListTask(t) => Some(*t),
            _ => None,
        })
        .collect();
    last.sort_by_key(|t| t.graph);
    assert_eq!(last.len(), 2, "{last:?}");
    let (t, g) = (&last[0], &last[1]);
    assert_eq!((t.id, t.state, t.attempt), (task.id, TaskState::Failed, 1));
    assert_eq!(t.error.as_deref(), Some("boom"));
    assert_eq!(t.labels, labels(&[("batch", "b1")]));
    assert!(t.finished_at_ms.is_some());
    assert_eq!((g.id, g.state), (graph.id, TaskState::Cancelled));
    assert!(g.finished_at_ms.is_some());
}
