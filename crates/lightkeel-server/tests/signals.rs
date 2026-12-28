//! Signals end to end: sent over HTTP with the SDK, awaited by a handler that holds no worker
//! while it waits, delivered once, and kept across restarts of the orchestrator and the
//! worker (PostgreSQL, skipped unless `DATABASE_URL` is set).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use lightkeel_core::{QueueConfig, Scheduler};
use lightkeel_sdk::{
    BlockSpec, Client, ClientError, Handler, HandlerError, SignalRequest, Step, SubmitRequest,
    TaskContext, TaskId, TaskState, TaskView, Worker, WorkerConfig,
};
use lightkeel_server::{api, state::AppState};
use lightkeel_store::{PgStore, Store};
use serde_json::{Value, json};
use sqlx::Connection;

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("lightkeel_sig_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

/// Serves `state` and ticks it like the real server. Aborting the handle stops both.
async fn serve(state: Arc<AppState>) -> (Client, tokio::task::JoinHandle<()>, String) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    let handle = tokio::spawn(async move {
        let ticker = async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                state.tick();
            }
        };
        tokio::select! {
            served = axum::serve(listener, app).into_future() => served.unwrap(),
            () = ticker => {}
        }
    });
    let base = format!("http://{addr}");
    (Client::new(base.clone()).unwrap(), handle, base)
}

async fn in_memory() -> (Client, tokio::task::JoinHandle<()>, String) {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    serve(AppState::in_memory(sched).unwrap()).await
}

/// An orchestrator restored from the database at `url`, holding at most `hot` waiting
/// tasks per queue in memory (0: all).
async fn on_postgres(url: &str, hot: usize) -> (Client, tokio::task::JoinHandle<()>, String) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let mut sched = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(600),
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    if hot > 0 {
        sched.enable_paging(hot);
    }
    serve(AppState::with_store(sched, store).unwrap()).await
}

#[derive(Default)]
struct Counts {
    runs: AtomicU32,
    charges: AtomicU32,
}

/// "approve": charges once (a sub-block), then waits for signal `approve`. "twice": waits for
/// two signals `go` in turn, the second for a short time. Anything else answers at once.
struct Approver {
    counts: Arc<Counts>,
}

impl Handler for Approver {
    async fn handle(&self, mut ctx: TaskContext) -> Result<Value, HandlerError> {
        let day = Duration::from_secs(86_400);
        // A block of a task with a plan is told by its name.
        let what = match ctx.block.as_deref() {
            Some("review") => Some("approve"),
            _ => ctx.payload.as_str(),
        };
        match what {
            Some("approve") => {
                self.counts.runs.fetch_add(1, Ordering::SeqCst);
                let counts = Arc::clone(&self.counts);
                ctx.sub_block("charge", |_| async move {
                    counts.charges.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
                .await?;
                let signal = ctx.await_signal("approval", "approve", day).await?;
                Ok(match signal {
                    Some(s) => json!({"id": s.id, "by": s.payload["by"]}),
                    None => json!("timed out"),
                })
            }
            Some("twice") => {
                let first = ctx.await_signal("first", "go", day).await?;
                let second = ctx
                    .await_signal("second", "go", Duration::from_millis(500))
                    .await?;
                Ok(json!([first.map(|s| s.id), second.map(|s| s.id)]))
            }
            _ => Ok(json!("quick")),
        }
    }
}

fn worker(client: &Client, queue: &str, counts: &Arc<Counts>) -> tokio::task::JoinHandle<()> {
    let config = WorkerConfig {
        concurrency: 1, // one slot: a waiting task must not take it
        poll_wait: Duration::from_millis(200),
        ..WorkerConfig::new(queue)
    };
    let handler = Approver {
        counts: Arc::clone(counts),
    };
    tokio::spawn(Worker::new(client.clone(), config).run(Arc::new(handler), std::future::pending()))
}

async fn submit(client: &Client, queue: &str, payload: &str) -> TaskId {
    let req = SubmitRequest {
        queue: queue.into(),
        payload: json!(payload),
        ..SubmitRequest::default()
    };
    client.submit(&req).await.unwrap().id
}

fn approve(id: &str, by: &str) -> SignalRequest {
    SignalRequest {
        id: id.into(),
        name: "approve".into(),
        payload: json!({"by": by}),
    }
}

async fn wait_until(
    client: &Client,
    id: TaskId,
    within: Duration,
    done: impl Fn(&TaskView) -> bool,
) -> TaskView {
    let until = Instant::now() + within;
    loop {
        let v = client.get(id).await.unwrap();
        if done(&v) {
            return v;
        }
        assert!(Instant::now() < until, "gave up waiting; task is {v:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn waiting_for_signal(client: &Client, id: TaskId) -> TaskView {
    wait_until(client, id, Duration::from_secs(10), |v| {
        v.state == TaskState::Sleeping && v.awaiting_signal.is_some()
    })
    .await
}

async fn finished(client: &Client, id: TaskId) -> TaskView {
    wait_until(client, id, Duration::from_secs(10), |v| {
        v.state.is_terminal()
    })
    .await
}

fn code_of(err: ClientError) -> (u16, String) {
    match err {
        ClientError::Api { status, code, .. } => (status.as_u16(), code),
        other => panic!("not an API error: {other}"),
    }
}

#[tokio::test]
async fn a_waiting_handler_holds_no_worker_and_gets_its_signal() {
    let (client, _server, _) = in_memory().await;
    let counts = Arc::new(Counts::default());
    let _worker = worker(&client, "q", &counts);
    let id = submit(&client, "q", "approve").await;
    let view = waiting_for_signal(&client, id).await;
    assert_eq!(view.awaiting_signal.as_deref(), Some("approve"));

    // Its only worker slot is free meanwhile.
    let quick = submit(&client, "q", "quick").await;
    assert_eq!(finished(&client, quick).await.state, TaskState::Succeeded);

    assert!(
        client
            .signal(id, &approve("a1", "ana"))
            .await
            .unwrap()
            .accepted
    );
    let done = finished(&client, id).await;
    assert_eq!(done.state, TaskState::Succeeded, "{:?}", done.error);
    assert_eq!(done.result, Some(json!({"id": "a1", "by": "ana"})));
    assert_eq!(counts.charges.load(Ordering::SeqCst), 1, "charged once");
    assert_eq!(
        counts.runs.load(Ordering::SeqCst),
        2,
        "ran again after the wait"
    );
    assert_eq!(done.attempt, 1, "the wait used up no attempt");
}

#[tokio::test]
async fn each_signal_id_is_delivered_exactly_once() {
    let (client, _server, base) = in_memory().await;
    let counts = Arc::new(Counts::default());
    let id = submit(&client, "q", "twice").await;
    let go = SignalRequest {
        id: "g1".into(),
        name: "go".into(),
        payload: json!(null),
    };
    // Sent three times, as a sender retrying would: one is taken.
    let acks = send_times(&client, id, &go, 3).await;
    assert_eq!(acks.iter().filter(|a| **a).count(), 1, "{acks:?}");
    assert_eq!(client.get(id).await.unwrap().signals.len(), 1);

    let _worker = worker(&client, "q", &counts);
    let done = finished(&client, id).await;
    assert_eq!(done.state, TaskState::Succeeded, "{:?}", done.error);
    assert_eq!(
        done.result,
        Some(json!(["g1", null])),
        "the second wait timed out"
    );
    assert_eq!(done.checkpoints.len(), 2);

    // A finished task takes no more signals; an unknown one is not found.
    let err = client.signal(id, &go).await.unwrap_err();
    assert_eq!(code_of(err), (409, "task_ended".into()));
    let err = client.signal(TaskId::new_v4(), &go).await.unwrap_err();
    assert_eq!(code_of(err).0, 404);
    let res = reqwest::Client::new()
        .post(format!("{base}/v1/tasks/{id}/signals"))
        .json(&json!({"id": "", "name": "go"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status().as_u16(), 400);
}

/// Sends `req` `n` times, one after another; whether each was taken.
async fn send_times(client: &Client, id: TaskId, req: &SignalRequest, n: usize) -> Vec<bool> {
    let mut out = Vec::new();
    for _ in 0..n {
        out.push(client.signal(id, req).await.unwrap().accepted);
    }
    out
}

#[tokio::test]
async fn a_task_with_a_plan_takes_signals_for_its_blocks() {
    let (client, _server, _) = in_memory().await;
    let counts = Arc::new(Counts::default());
    let _worker = worker(&client, "q", &counts);
    let req = SubmitRequest {
        queue: "q".into(),
        payload: json!("approve"),
        plan: Some(Step::Block(BlockSpec {
            name: "review".into(),
            ..BlockSpec::default()
        })),
        ..SubmitRequest::default()
    };
    let id = client.submit(&req).await.unwrap().id;
    let block = wait_until(&client, id, Duration::from_secs(10), |v| {
        v.blocks.as_ref().is_some_and(|b| b[0].run_id.is_some())
    })
    .await
    .blocks
    .unwrap()[0]
        .run_id
        .unwrap();
    waiting_for_signal(&client, block).await;
    assert!(
        client
            .signal(id, &approve("p1", "bo"))
            .await
            .unwrap()
            .accepted
    );
    let done = finished(&client, id).await;
    assert_eq!(done.state, TaskState::Succeeded, "{:?}", done.error);
    let blocks = done.blocks.unwrap();
    assert_eq!(blocks[0].result, Some(json!({"id": "p1", "by": "bo"})));
}

#[tokio::test]
async fn a_signal_sent_while_the_worker_is_down_is_delivered_after_restarts() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let counts = Arc::new(Counts::default());
    let (client, server, _) = on_postgres(&url, 0).await;
    let w = worker(&client, "q", &counts);
    let id = submit(&client, "q", "approve").await;
    waiting_for_signal(&client, id).await;
    // The worker goes away, and so does the orchestrator.
    w.abort();
    server.abort();

    let (client, server, _) = on_postgres(&url, 0).await;
    let view = waiting_for_signal(&client, id).await;
    assert_eq!(view.awaiting_signal.as_deref(), Some("approve"));
    assert!(
        client
            .signal(id, &approve("r1", "cy"))
            .await
            .unwrap()
            .accepted
    );
    // Taken, durable, and not yet delivered: no worker runs.
    let view = wait_until(&client, id, Duration::from_secs(5), |v| {
        v.state == TaskState::Queued
    })
    .await;
    assert_eq!(view.signals.len(), 1);
    server.abort();

    let (client, _server, _) = on_postgres(&url, 0).await;
    assert!(
        !client
            .signal(id, &approve("r1", "cy"))
            .await
            .unwrap()
            .accepted,
        "the orchestrator remembers its id"
    );
    let _worker = worker(&client, "q", &counts);
    let done = finished(&client, id).await;
    assert_eq!(done.state, TaskState::Succeeded, "{:?}", done.error);
    assert_eq!(done.result, Some(json!({"id": "r1", "by": "cy"})));
    assert_eq!(counts.charges.load(Ordering::SeqCst), 1);
    assert!(done.signals.is_empty());
}

#[tokio::test]
async fn a_task_waiting_in_the_store_takes_a_signal() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let counts = Arc::new(Counts::default());
    let (client, _server, _) = on_postgres(&url, 1).await;
    let mut ids = Vec::new();
    for _ in 0..4 {
        ids.push(submit(&client, "q", "approve").await);
    }
    // The last waits only in the store: signalling it loads it.
    let last = *ids.last().unwrap();
    for (n, id) in ids.iter().enumerate() {
        let sent = client.signal(*id, &approve(&format!("s{n}"), "di")).await;
        assert!(sent.unwrap().accepted, "task {n}");
    }
    assert_eq!(client.get(last).await.unwrap().signals.len(), 1);

    let _worker = worker(&client, "q", &counts);
    for (n, id) in ids.iter().enumerate() {
        let done = finished(&client, *id).await;
        assert_eq!(done.state, TaskState::Succeeded, "{:?}", done.error);
        assert_eq!(done.result.unwrap()["id"], format!("s{n}"));
    }
}
