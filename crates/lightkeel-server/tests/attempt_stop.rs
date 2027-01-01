//! End to end, in memory: a new attempt starts only once the one before it has stopped. A
//! worker that stopped says so and its retry starts at once; one that runs on holds the retry
//! back until `lease_ms` after its last heartbeat; a worker cut off from the orchestrator
//! stops before the next attempt can start elsewhere.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use lightkeel_core::{QueueConfig, Scheduler};
use lightkeel_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskId, TaskState, TaskView, Worker,
    WorkerConfig,
};
use lightkeel_server::{api, state::AppState};
use serde_json::{Value, json};

/// Refuses every heartbeat and stop confirmation with 503 while set.
#[derive(Default)]
struct CutOff(AtomicBool);

async fn cut_off(State(c): State<Arc<CutOff>>, req: Request, next: Next) -> Response {
    let path = req.uri().path();
    if c.0.load(Ordering::SeqCst) && (path.ends_with("/heartbeat") || path.ends_with("/stopped")) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(req).await
}

struct Server {
    client: Client,
    base: String,
    /// The same orchestrator, reached through a connection that can be cut off.
    cut: Arc<CutOff>,
    cut_base: String,
}

async fn listen(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

async fn serve() -> Server {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    let state = AppState::in_memory(sched).unwrap();
    let cut = Arc::new(CutOff::default());
    let base = listen(api::router(Arc::clone(&state))).await;
    let cut_base = listen(
        api::router(Arc::clone(&state))
            .layer(middleware::from_fn_with_state(Arc::clone(&cut), cut_off)),
    )
    .await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    Server {
        client: Client::new(&base).unwrap(),
        base,
        cut,
        cut_base,
    }
}

async fn queue(s: &Server, lease_ms: u64, overlap_attempts: bool) -> String {
    let name = format!("q-{}", uuid::Uuid::new_v4().simple());
    let config = QueueConfig {
        lease_ms,
        retry_backoff_ms: 50,
        overlap_attempts,
        ..QueueConfig::default()
    };
    s.client.configure_queue(&name, &config).await.unwrap();
    name
}

/// Each attempt's start and end, as the handler saw them. Attempt 1 hangs; later ones
/// succeed.
#[derive(Default)]
struct Attempts(Mutex<Vec<(u32, Instant, Option<Instant>)>>);

struct Ended(Arc<Attempts>, usize);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.0.lock().unwrap()[self.1].2 = Some(Instant::now());
    }
}

struct HangFirst(Arc<Attempts>);

impl Handler for HangFirst {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let _ended = {
            let mut seen = self.0.0.lock().unwrap();
            seen.push((ctx.attempt, Instant::now(), None));
            Ended(Arc::clone(&self.0), seen.len() - 1)
        };
        if ctx.attempt == 1 {
            std::future::pending::<()>().await;
        }
        Ok(json!(ctx.attempt))
    }
}

fn worker(client: &Client, queue: &str, attempts: &Arc<Attempts>) {
    tokio::spawn(Worker::new(client.clone(), WorkerConfig::new(queue)).run(
        Arc::new(HangFirst(Arc::clone(attempts))),
        std::future::pending(),
    ));
}

fn request(queue: &str, timeout_ms: Option<u64>) -> SubmitRequest {
    SubmitRequest {
        queue: queue.into(),
        timeout_ms,
        max_attempts: Some(2),
        ..SubmitRequest::default()
    }
}

async fn finished(client: &Client, id: TaskId, within: Duration) -> TaskView {
    let until = Instant::now() + within;
    loop {
        let v = client.get(id).await.unwrap();
        if v.state.is_terminal() {
            return v;
        }
        assert!(Instant::now() < until, "not finished in time: {v:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Leases one task of `queue` with plain HTTP, as a worker of another kind would.
async fn lease_by_hand(base: &str, queue: &str) -> Value {
    let http = reqwest::Client::new();
    let body = json!({"queue": queue, "worker_id": "by-hand", "max_tasks": 1, "wait_ms": 5_000});
    let polled: Value = http
        .post(format!("{base}/v1/workers/poll"))
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    polled["tasks"][0].clone()
}

async fn post(base: &str, id: &Value, action: &str, token: &Value) -> reqwest::Response {
    let id = id.as_str().unwrap();
    reqwest::Client::new()
        .post(format!("{base}/v1/tasks/{id}/{action}"))
        .json(&json!({ "lease_token": token }))
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_timed_out_attempt_that_stops_is_retried_without_waiting_for_the_lease() {
    // Leases of 30 s: without the worker's word, the retry would wait that long.
    let s = serve().await;
    let q = queue(&s, 30_000, false).await;
    let attempts = Arc::new(Attempts::default());
    worker(&s.client, &q, &attempts);
    let started = Instant::now();
    let task = s.client.submit(&request(&q, Some(1_000))).await.unwrap();
    let done = finished(&s.client, task.id, Duration::from_secs(10)).await;
    assert_eq!((done.state, done.attempt), (TaskState::Succeeded, 2));
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
    let seen = attempts.0.lock().unwrap();
    let (first_end, second_start) = (seen[0].2.unwrap(), seen[1].1);
    assert!(
        second_start > first_end,
        "the retry started before the first attempt stopped"
    );
}

#[tokio::test]
async fn a_worker_that_runs_on_holds_the_retry_back_until_its_lease_would_end() {
    for overlap in [false, true] {
        let s = serve().await;
        let q = queue(&s, 2_000, overlap).await;
        let task = s.client.submit(&request(&q, Some(1_000))).await.unwrap();
        // An old worker takes the first attempt, heartbeats once, and never stops.
        let started = Instant::now();
        let lease = lease_by_hand(&s.base, &q).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let beat = post(&s.base, &lease["id"], "heartbeat", &lease["lease_token"]).await;
        assert_eq!(beat.status(), 200);
        let heartbeat_at = started.elapsed();

        let attempts = Arc::new(Attempts::default());
        worker(&s.client, &q, &attempts);
        tokio::time::sleep(Duration::from_millis(1_300)).await;
        let v = s.client.get(task.id).await.unwrap();
        let done = finished(&s.client, task.id, Duration::from_secs(10)).await;
        assert_eq!((done.state, done.attempt), (TaskState::Succeeded, 2));
        let retry_at = attempts.0.lock().unwrap()[0].1 - started;
        if overlap {
            assert!(!v.stopping, "{v:?}");
            assert!(retry_at < Duration::from_millis(1_500), "{retry_at:?}");
        } else {
            assert_eq!(v.state, TaskState::RetryWait);
            assert!(v.stopping, "waits for the old attempt: {v:?}");
            // Last heartbeat plus the lease of 2 s, then the backoff.
            let stop_by = heartbeat_at + Duration::from_millis(2_000);
            assert!(retry_at >= stop_by, "{retry_at:?} before {stop_by:?}");
            assert!(
                retry_at < stop_by + Duration::from_millis(500),
                "{retry_at:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_worker_cut_off_from_the_orchestrator_stops_before_the_next_attempt_starts() {
    let s = serve().await;
    let q = queue(&s, 1_000, false).await;
    let attempts = Arc::new(Attempts::default());
    // The first worker loses its connection once it has the task: it can neither heartbeat
    // nor say that it stopped. The retry goes to a second worker.
    let cut_client = Client::new(&s.cut_base).unwrap();
    worker(&cut_client, &q, &attempts);
    let task = s.client.submit(&request(&q, None)).await.unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while attempts.0.lock().unwrap().is_empty() {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    s.cut.0.store(true, Ordering::SeqCst);
    worker(&s.client, &q, &attempts);

    let done = finished(&s.client, task.id, Duration::from_secs(10)).await;
    assert_eq!((done.state, done.attempt), (TaskState::Succeeded, 2));
    let seen = attempts.0.lock().unwrap();
    let first_end = seen[0].2.expect("the first attempt stopped");
    assert!(
        seen[1].1 > first_end,
        "the second attempt started {:?} before the first stopped",
        first_end - seen[1].1
    );
}

#[tokio::test]
async fn a_worker_gives_an_attempt_back_through_the_api() {
    let s = serve().await;
    let q = queue(&s, 30_000, false).await;
    let task = s.client.submit(&request(&q, None)).await.unwrap();
    let lease = lease_by_hand(&s.base, &q).await;
    let r = post(&s.base, &lease["id"], "stopped", &lease["lease_token"]).await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.json::<Value>().await.unwrap(), json!({}));
    let v = s.client.get(task.id).await.unwrap();
    assert_eq!(
        (v.state, v.attempt),
        (TaskState::Queued, 1),
        "queued again at once, not after 30 s"
    );
    // Sent again, or with any other token: nothing happens.
    let again = post(&s.base, &lease["id"], "stopped", &lease["lease_token"]).await;
    assert_eq!(again.status(), 200);
    assert_eq!(
        s.client.get(task.id).await.unwrap().state,
        TaskState::Queued
    );
    let unknown = json!(TaskId::new_v4().to_string());
    assert_eq!(
        post(&s.base, &unknown, "stopped", &json!(1)).await.status(),
        404
    );
}

#[tokio::test]
async fn the_wait_for_a_stop_is_measured() {
    let s = serve().await;
    let q = queue(&s, 30_000, false).await;
    let task = s.client.submit(&request(&q, Some(500))).await.unwrap();
    let lease = lease_by_hand(&s.base, &q).await;
    // The orchestrator notices the timeout first; then the worker says it stopped.
    let until = Instant::now() + Duration::from_secs(5);
    while !s.client.get(task.id).await.unwrap().stopping {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let r = post(&s.base, &lease["id"], "stopped", &lease["lease_token"]).await;
    assert_eq!(r.status(), 200);
    assert!(!s.client.get(task.id).await.unwrap().stopping);
    let metrics = reqwest::get(format!("{}/metrics", s.base))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let count = format!(r#"lightkeel_attempt_stop_wait_seconds_count{{queue="{q}"}} 1"#);
    assert!(metrics.contains(&count), "{metrics}");
}
