//! Workers only get tasks whose submit a crash can no longer undo, and, unless the queue
//! allows attempts to overlap, whose lease a crash can no longer undo either.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use lightkeel_core::{Change, Outcome, QueueConfig, Scheduler, Step, SubmitRequest, TaskId};
use lightkeel_server::{api, state::AppState};
use lightkeel_store::{Snapshot, Store, StoreError};
use serde_json::{Value, json};
use tokio::sync::watch;

/// Commits only while the gate is open.
#[derive(Clone)]
struct GatedStore(watch::Receiver<bool>);

impl Store for GatedStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        self.0.clone().wait_for(|open| *open).await.unwrap();
        Ok(())
    }
}

fn server(open: bool) -> (Arc<AppState>, watch::Sender<bool>) {
    let (gate, rx) = watch::channel(open);
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    (AppState::with_store(sched, GatedStore(rx)).unwrap(), gate)
}

fn submit(st: &AppState, plan: Option<Step>) -> TaskId {
    let req = SubmitRequest {
        queue: "q".into(),
        plan,
        ..SubmitRequest::default()
    };
    st.run(|inner, now| inner.sched.submit(req, now).unwrap().0.id)
}

#[tokio::test]
async fn an_uncommitted_task_reaches_a_waiting_worker_once_committed() {
    let (st, gate) = server(false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/workers/poll", listener.local_addr().unwrap());
    let app = api::router(Arc::clone(&st));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let id = submit(&st, None);
    let poll = tokio::spawn(async move {
        let body = json!({"queue": "q", "max_tasks": 10, "wait_ms": 20_000});
        let r = reqwest::Client::new().post(url).json(&body).send().await;
        r.unwrap().json::<Value>().await.unwrap()
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!poll.is_finished(), "the submit is not committed yet");

    let opened = Instant::now();
    gate.send(true).unwrap();
    let got = poll.await.unwrap();
    assert_eq!(got["tasks"][0]["id"], json!(id));
    assert!(
        opened.elapsed() < Duration::from_secs(5),
        "the commit must wake the worker"
    );
}

#[tokio::test]
async fn committed_work_continues_while_the_store_is_stuck() {
    let (st, gate) = server(true);
    // Only leases that need not be saved first: see the test below for the others.
    let overlap = QueueConfig {
        overlap_attempts: true,
        ..QueueConfig::default()
    };
    st.run(|inner, _| inner.sched.configure_queue("q", overlap).unwrap());
    let plan = Step::sequence([Step::block("a"), Step::block("b")]);
    submit(&st, Some(plan));
    st.flush().await.unwrap();
    gate.send(false).unwrap();
    submit(&st, None); // not committed

    let mut tasks = st.lease("q", 10).await;
    assert_eq!(tasks.len(), 1);
    let a = tasks.remove(0);
    let done = Outcome::Success {
        result: Value::Null,
    };
    st.run(|inner, now| {
        inner
            .sched
            .complete(a.id, a.lease_token, done, now)
            .unwrap();
    });
    let tasks = st.lease("q", 10).await;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].block.as_deref(), Some("b"));
}

#[tokio::test]
async fn a_lease_reaches_the_worker_only_once_it_is_saved() {
    let (st, gate) = server(true);
    let id = submit(&st, None);
    st.flush().await.unwrap();
    gate.send(false).unwrap();

    // The submit is saved, the lease is not: the worker waits.
    let leasing = tokio::spawn({
        let st = Arc::clone(&st);
        async move { st.lease("q", 10).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!leasing.is_finished(), "the lease is not saved yet");
    assert_eq!(
        st.run(|inner, _| inner.sched.get(id).unwrap().state),
        lightkeel_core::TaskState::Running,
        "taken in memory meanwhile, so no other worker gets it"
    );

    gate.send(true).unwrap();
    let tasks = leasing.await.unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].id, id);
}

/// Another orchestrator has taken over the database.
#[derive(Clone)]
struct TakenStore;

impl Store for TakenStore {
    async fn load(&self) -> Result<Snapshot, StoreError> {
        Ok(Snapshot::default())
    }

    async fn apply(&self, _: &[Change]) -> Result<(), StoreError> {
        Err(StoreError::NotOwner)
    }
}

#[tokio::test]
async fn a_replaced_orchestrator_stops_and_says_so() {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let st = AppState::with_store(sched, TakenStore).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = api::router(Arc::clone(&st));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::new();
    let health = || async {
        let r = http.get(format!("{base}/healthz")).send().await.unwrap();
        r.status().as_u16()
    };
    assert_eq!(health().await, 200);

    let started = Instant::now();
    for _ in 0..2 {
        let r = http
            .post(format!("{base}/v1/tasks"))
            .json(&json!({"queue": "q"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 503);
    }
    assert!(started.elapsed() < Duration::from_secs(5), "no timeout");
    assert_eq!(health().await, 503);
    assert!(st.lease("q", 10).await.is_empty());
}
