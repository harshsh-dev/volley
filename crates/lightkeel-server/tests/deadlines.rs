//! End to end, in memory: a worker stops its handler at the attempt's deadline without
//! waiting to hear it from the orchestrator, gives outgoing calls no more time than is left,
//! stops by itself when it can no longer renew its lease, and keeps heartbeating while
//! blocking code runs.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use lightkeel_core::{QueueConfig, Scheduler};
use lightkeel_sdk::{
    Client, Handler, HandlerError, SubmitRequest, TaskContext, TaskState, TaskView, Worker,
    WorkerConfig,
};
use lightkeel_server::{api, state::AppState};
use serde_json::{Value, json};

/// Refuses every heartbeat with 503 while set: a worker cut off from the orchestrator.
#[derive(Default)]
struct CutOff(AtomicBool);

async fn cut_off(State(c): State<Arc<CutOff>>, req: Request, next: Next) -> Response {
    if c.0.load(Ordering::SeqCst) && req.uri().path().ends_with("/heartbeat") {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    next.run(req).await
}

/// An in-memory orchestrator, ticked every 20 ms like the real one.
async fn serve() -> (Client, Arc<CutOff>) {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    let state = AppState::in_memory(sched).unwrap();
    let cut = Arc::new(CutOff::default());
    let app = api::router(Arc::clone(&state))
        .layer(middleware::from_fn_with_state(Arc::clone(&cut), cut_off));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let ticker = async {
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                state.tick();
            }
        };
        tokio::select! {
            served = axum::serve(listener, app).into_future() => served.unwrap(),
            () = ticker => {}
        }
    });
    (Client::new(format!("http://{addr}")).unwrap(), cut)
}

/// A server that accepts connections and never answers.
async fn silent_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((conn, _)) = listener.accept().await {
            held.push(conn);
        }
    });
    format!("http://{addr}/pay")
}

/// When each handler run started and when its future was dropped or returned.
#[derive(Default)]
struct Runs(
    Mutex<Vec<(Instant, Option<Instant>)>>,
    Mutex<Option<(String, Duration)>>,
);

impl Runs {
    fn start(self: &Arc<Self>) -> Ended {
        let mut runs = self.0.lock().unwrap();
        runs.push((Instant::now(), None));
        Ended(Arc::clone(self), runs.len() - 1)
    }

    fn first(&self) -> (Instant, Option<Instant>) {
        self.0.lock().unwrap()[0]
    }
}

/// Records when the handler's future ends, also when it is dropped mid-await.
struct Ended(Arc<Runs>, usize);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.0.lock().unwrap()[self.1].1 = Some(Instant::now());
    }
}

struct Work(Arc<Runs>);

impl Handler for Work {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let _ended = self.0.start();
        match ctx.payload["do"].as_str().unwrap_or_default() {
            "hang" => std::future::pending().await,
            "deadline" => Ok(json!({
                "remaining_ms": ctx.remaining().map(|d| d.as_millis() as u64),
            })),
            "call" => {
                let url = ctx.payload["url"].as_str().unwrap();
                let started = Instant::now();
                let err = ctx
                    .send(ctx.http().post(url), Duration::from_secs(60))
                    .await
                    .unwrap_err();
                *self.0.1.lock().unwrap() = Some((err.message.clone(), started.elapsed()));
                Err(HandlerError::fatal(err.message))
            }
            "block" => {
                let ms = ctx.payload["ms"].as_u64().unwrap();
                ctx.run_blocking(move || {
                    std::thread::sleep(Duration::from_millis(ms));
                    "woke"
                })
                .await
                .map(|s| json!(s))
            }
            "panic" => panic!("the handler broke"),
            other => Err(HandlerError::fatal(format!("unknown: {other}"))),
        }
    }
}

async fn setup(lease_ms: u64) -> (Client, Arc<CutOff>, Arc<Runs>, String) {
    let (client, cut) = serve().await;
    let queue = format!("q-{}", uuid::Uuid::new_v4().simple());
    client
        .configure_queue(
            &queue,
            &QueueConfig {
                lease_ms,
                retry_backoff_ms: 50,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let runs = Arc::new(Runs::default());
    tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new(&queue))
            .run(Arc::new(Work(Arc::clone(&runs))), std::future::pending()),
    );
    (client, cut, runs, queue)
}

fn request(queue: &str, payload: Value, timeout_ms: Option<u64>) -> SubmitRequest {
    SubmitRequest {
        queue: queue.into(),
        payload,
        timeout_ms,
        max_attempts: Some(1),
        ..SubmitRequest::default()
    }
}

async fn finished(client: &Client, task: &TaskView, within: Duration) -> TaskView {
    let until = Instant::now() + within;
    loop {
        let v = client.get(task.id).await.unwrap();
        if v.state.is_terminal() {
            return v;
        }
        assert!(Instant::now() < until, "not finished in time: {v:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn first_run(runs: &Runs, within: Duration) -> (Instant, Option<Instant>) {
    let until = Instant::now() + within;
    while runs.0.lock().unwrap().is_empty() {
        assert!(Instant::now() < until, "the handler never ran");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    runs.first()
}

#[tokio::test]
async fn a_hung_handler_is_stopped_at_its_deadline_not_at_a_heartbeat() {
    // Heartbeats every 10 s: hearing the timeout from the orchestrator would take that long.
    let (client, _, runs, queue) = setup(30_000).await;
    let task = client
        .submit(&request(&queue, json!({"do": "hang"}), Some(1_000)))
        .await
        .unwrap();
    let done = finished(&client, &task, Duration::from_secs(5)).await;
    assert_eq!(done.state, TaskState::Failed);
    assert!(done.error.unwrap().contains("timeout_ms (1000 ms)"));

    let (started, ended) = first_run(&runs, Duration::ZERO).await;
    let ran = ended.expect("the handler was stopped") - started;
    assert!(
        ran >= Duration::from_millis(900) && ran < Duration::from_millis(1_100),
        "stopped {ran:?} after it started; the deadline was 1 s"
    );
}

#[tokio::test]
async fn the_handler_sees_the_time_left() {
    let (client, _, _, queue) = setup(30_000).await;
    let wait = Duration::from_secs(5);
    let remaining = |v: TaskView| v.result.unwrap()["remaining_ms"].clone();

    let t = client
        .submit_and_wait(
            &request(&queue, json!({"do": "deadline"}), Some(5_000)),
            wait,
        )
        .await
        .unwrap();
    let left = remaining(t).as_u64().unwrap();
    assert!((4_500..=5_000).contains(&left), "{left}");

    let t = client
        .submit_and_wait(&request(&queue, json!({"do": "deadline"}), None), wait)
        .await
        .unwrap();
    assert_eq!(remaining(t), Value::Null, "no time limit");

    let mut both = request(&queue, json!({"do": "deadline"}), Some(5_000));
    both.max_duration_ms = Some(2_000);
    let t = client.submit_and_wait(&both, wait).await.unwrap();
    let left = remaining(t).as_u64().unwrap();
    assert!((1_500..=2_000).contains(&left), "the earlier limit: {left}");
}

#[tokio::test]
async fn an_outgoing_call_never_outlives_the_attempt() {
    let (client, _, runs, queue) = setup(30_000).await;
    let url = silent_server().await;
    let task = client
        .submit(&request(
            &queue,
            json!({"do": "call", "url": url}),
            Some(1_000),
        ))
        .await
        .unwrap();
    let done = finished(&client, &task, Duration::from_secs(5)).await;
    let error = done.error.unwrap();
    assert_eq!(done.state, TaskState::Failed, "{error}");
    // The call's own timeout of 60 s was cut to what was left less the margin, so the call
    // failed before the attempt did and the handler reported why.
    let (message, took) = runs.1.lock().unwrap().clone().expect("the call ended");
    let prefix = format!("POST {url}: timed out after ");
    let cut: u64 = message
        .strip_prefix(&prefix)
        .and_then(|rest| rest.split(" ms").next())
        .and_then(|ms| ms.parse().ok())
        .unwrap_or_else(|| panic!("{message}"));
    assert!((900..=950).contains(&cut), "cut to {cut} ms: {message}");
    assert!(took >= Duration::from_millis(850), "the call took {took:?}");
    // On a loaded machine the report can lose the race against the attempt's deadline; then
    // the orchestrator's timeout is recorded instead, which is also correct.
    assert!(
        error == message || error.contains("timeout_ms (1000 ms)"),
        "{error}"
    );
}

#[tokio::test]
async fn a_worker_that_cannot_renew_its_lease_stops_the_handler() {
    // Heartbeats every ~333 ms, all refused: after 1 s the lease may be someone else's, so
    // the worker stops with a tenth of it left.
    let (client, cut, runs, queue) = setup(1_000).await;
    cut.0.store(true, Ordering::SeqCst);
    client
        .submit(&request(&queue, json!({"do": "hang"}), None))
        .await
        .unwrap();
    let (started, _) = first_run(&runs, Duration::from_secs(2)).await;
    let until = Instant::now() + Duration::from_secs(3);
    let ended = loop {
        if let (_, Some(ended)) = runs.first() {
            break ended;
        }
        assert!(
            Instant::now() < until,
            "the handler kept running without a lease"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let ran = ended - started;
    assert!(
        ran >= Duration::from_millis(800) && ran < Duration::from_millis(1_300),
        "stopped after {ran:?}; the lease was 1 s, and the worker stops with a tenth left"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_code_keeps_the_lease() {
    // 2.5 s of blocking code under a lease of 1 s: heartbeats must go on meanwhile.
    let (client, _, _, queue) = setup(1_000).await;
    let t = client
        .submit_and_wait(
            &request(&queue, json!({"do": "block", "ms": 2_500}), None),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!((t.state, t.attempt), (TaskState::Succeeded, 1), "{t:?}");
    assert_eq!(t.result, Some(json!("woke")));
}

#[tokio::test]
async fn a_panicking_handler_is_reported_as_failed() {
    let (client, _, _, queue) = setup(30_000).await;
    let t = client
        .submit_and_wait(
            &request(&queue, json!({"do": "panic"}), None),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(t.state, TaskState::Failed);
    let error = t.error.unwrap();
    assert!(error.contains("handler panicked"), "{error}");
}
