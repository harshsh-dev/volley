//! End to end, in memory: calls to an outside system through `ctx.effect`. A call is made
//! once per occurrence, whatever fails around it: only a call that certainly did not go out
//! is made again, and one whose outcome is unknown is never repeated by itself.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::post;
use lightkeel_core::{QueueConfig, Scheduler};
use lightkeel_sdk::{
    Client, Decided, EffectResult, EffectState, Handler, HandlerError, SubmitRequest, TaskContext,
    TaskState, TaskView, Worker, WorkerConfig,
};
use lightkeel_server::{api, state::AppState};
use serde_json::{Value, json};

async fn listen(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

async fn serve() -> (Client, String) {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(600));
    let state = AppState::in_memory(sched).unwrap();
    let base = listen(api::router(Arc::clone(&state))).await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    (Client::new(&base).unwrap(), base)
}

/// A payment system: counts the requests for each key. `/pay/{key}` answers 201,
/// `/refuse/{key}` 422, `/hang/{key}` never.
#[derive(Default)]
struct Bank {
    calls: Mutex<HashMap<String, u32>>,
}

impl Bank {
    fn calls(&self, key: &str) -> u32 {
        self.calls.lock().unwrap().get(key).copied().unwrap_or(0)
    }
}

async fn bank() -> (Arc<Bank>, String) {
    async fn count(
        State(b): State<Arc<Bank>>,
        Path((how, key)): Path<(String, String)>,
    ) -> (StatusCode, String) {
        *b.calls.lock().unwrap().entry(key.clone()).or_default() += 1;
        match how.as_str() {
            "pay" => (StatusCode::CREATED, format!("paid {key}")),
            "refuse" => (StatusCode::UNPROCESSABLE_ENTITY, "no funds".into()),
            _ => std::future::pending().await,
        }
    }
    let b = Arc::new(Bank::default());
    let url = listen(
        Router::new()
            .route("/{how}/{key}", post(count))
            .with_state(Arc::clone(&b)),
    )
    .await;
    (b, url)
}

/// A port nobody listens on: connecting fails at once.
async fn closed() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    format!("http://{addr}")
}

/// What the handler does, by attempt: a URL to pay through, or a failure before sending.
#[derive(Clone)]
enum Step {
    Send(String),
    FailBeforeSending,
    /// Waits, then sends: holds the entry as `not_sent` meanwhile.
    SendAfter(Duration, String),
    /// Records `sending()`, then never returns: code stuck after the request went out.
    StuckAfterSending,
    /// Records `sending()`, then gives up when the task is cancelled.
    CancelledAfterSending,
}

/// Pays the order in the payload through `ctx.effect`; the payload names the key and, per
/// attempt, what to do.
struct Pay;

impl Handler for Pay {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let key = ctx.payload["key"].as_str().unwrap().to_owned();
        let steps: Vec<String> = serde_json::from_value(ctx.payload["steps"].clone()).unwrap();
        let step = match steps[(ctx.attempt as usize - 1).min(steps.len() - 1)].as_str() {
            "fail" => Step::FailBeforeSending,
            "stuck" => Step::StuckAfterSending,
            "cancelled" => Step::CancelledAfterSending,
            s if s.starts_with("wait:") => {
                let (ms, url) = s["wait:".len()..].split_once('|').unwrap();
                Step::SendAfter(Duration::from_millis(ms.parse().unwrap()), url.to_owned())
            }
            url => Step::Send(url.to_owned()),
        };
        let http = ctx.http().clone();
        let me = &ctx;
        let got = ctx
            .effect("payments", &key, |call| async move {
                let url = match step {
                    Step::FailBeforeSending => {
                        return Err(HandlerError::retryable("validation service down"));
                    }
                    Step::SendAfter(wait, url) => {
                        tokio::time::sleep(wait).await;
                        url
                    }
                    Step::Send(url) => url,
                    Step::CancelledAfterSending => {
                        call.sending().await?;
                        while !me.is_cancelled() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        return Err(HandlerError::retryable("cancelled"));
                    }
                    Step::StuckAfterSending => {
                        call.sending().await?;
                        std::future::pending().await
                    }
                };
                let resp = call
                    .send(
                        http.post(format!("{url}/{}", call.key())),
                        Duration::from_millis(300),
                    )
                    .await?;
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                Ok(if status.is_success() {
                    Decided::Confirmed(json!(body))
                } else {
                    Decided::Rejected(json!({ "status": status.as_u16() }))
                })
            })
            .await?;
        Ok(match got {
            EffectResult::Confirmed(v) => json!({ "confirmed": v }),
            EffectResult::Rejected(v) => json!({ "rejected": v }),
        })
    }
}

async fn setup() -> (Client, String, String) {
    let (client, base) = serve().await;
    let queue = format!("q-{}", uuid::Uuid::new_v4().simple());
    let config = QueueConfig {
        retry_backoff_ms: 20,
        lease_ms: 2_000,
        ..QueueConfig::default()
    };
    client.configure_queue(&queue, &config).await.unwrap();
    tokio::spawn(
        Worker::new(client.clone(), WorkerConfig::new(&queue))
            .run(Arc::new(Pay), std::future::pending()),
    );
    (client, base, queue)
}

fn pay(queue: &str, key: &str, steps: &[&str]) -> SubmitRequest {
    SubmitRequest {
        queue: queue.into(),
        payload: json!({ "key": key, "steps": steps }),
        max_attempts: Some(3),
        ..SubmitRequest::default()
    }
}

async fn finished(client: &Client, req: &SubmitRequest) -> TaskView {
    let task = client.submit(req).await.unwrap();
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let v = client.get(task.id).await.unwrap();
        if v.state.is_terminal() {
            return v;
        }
        assert!(Instant::now() < until, "not finished: {v:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Waits until task `id` is in `state`.
async fn until_state(client: &Client, id: lightkeel_sdk::TaskId, state: TaskState) -> TaskView {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let v = client.get(id).await.unwrap();
        if v.state == state {
            return v;
        }
        assert!(Instant::now() < until, "not {state:?}: {v:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn ledger_state(client: &Client, key: &str) -> Option<EffectState> {
    client
        .effect("payments", key)
        .await
        .unwrap()
        .map(|e| e.state)
}

#[tokio::test]
async fn a_confirmed_call_is_made_once_for_all_tasks_of_its_occurrence() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    let pay_url = format!("{url}/pay");
    let first = finished(&client, &pay(&queue, "order-1", &[&pay_url])).await;
    assert_eq!(first.state, TaskState::Succeeded);
    assert_eq!(first.result, Some(json!({ "confirmed": "paid order-1" })));
    let e = client.effect("payments", "order-1").await.unwrap().unwrap();
    assert_eq!((e.state, e.task_id), (EffectState::Confirmed, first.id));
    assert!(e.sending_at_ms.is_some() && e.decided_at_ms.is_some());

    // A new task for the same order gets the saved result, without a second payment.
    let again = finished(&client, &pay(&queue, "order-1", &[&pay_url])).await;
    assert_eq!(again.result, first.result);
    assert_eq!(bank.calls("order-1"), 1);
}

#[tokio::test]
async fn a_failure_before_sending_is_retried_and_pays_once() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    let pay_url = format!("{url}/pay");
    let done = finished(&client, &pay(&queue, "order-2", &["fail", &pay_url])).await;
    assert_eq!((done.state, done.attempt), (TaskState::Succeeded, 2));
    assert_eq!(bank.calls("order-2"), 1);
    assert_eq!(
        ledger_state(&client, "order-2").await,
        Some(EffectState::Confirmed)
    );
}

#[tokio::test]
async fn a_connection_that_never_opened_counts_as_not_sent() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    let down = closed().await;
    let done = finished(
        &client,
        &pay(
            &queue,
            "order-3",
            &[&format!("{down}/pay"), &format!("{url}/pay")],
        ),
    )
    .await;
    assert_eq!(
        (done.state, done.attempt),
        (TaskState::Succeeded, 2),
        "{done:?}"
    );
    assert_eq!(bank.calls("order-3"), 1);
}

#[tokio::test]
async fn a_call_that_timed_out_after_sending_is_never_repeated() {
    let (client, base, queue) = setup().await;
    let (bank, url) = bank().await;
    // It hangs on the first attempt; the next would succeed, but must not be made. With no
    // verifier for "payments", the task waits for a decision.
    let steps = [format!("{url}/hang"), format!("{url}/pay")];
    let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
    let task = client
        .submit(&pay(&queue, "order-4", &steps))
        .await
        .unwrap();
    let waiting = until_state(&client, task.id, TaskState::NeedsReconciliation).await;
    assert_eq!(waiting.attempt, 1, "not retried");
    assert_eq!(waiting.awaiting_effect.unwrap().key, "order-4");
    assert_eq!(bank.calls("order-4"), 1);
    assert_eq!(
        ledger_state(&client, "order-4").await,
        Some(EffectState::SentUnknown)
    );

    // Nor by another task for the same order: it waits for the same decision.
    let other = client
        .submit(&pay(&queue, "order-4", &[&format!("{url}/pay")]))
        .await
        .unwrap();
    until_state(&client, other.id, TaskState::NeedsReconciliation).await;
    assert_eq!(bank.calls("order-4"), 1);

    // Listed for someone to look at.
    let listed: Value = reqwest::get(format!(
        "{base}/v1/effects?state=sent_unknown&resource=payments"
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    let keys: Vec<&str> = listed["effects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, ["order-4"]);
    let metrics = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for line in [
        r#"lightkeel_effects_total{resource="payments",state="sent_unknown"} 1"#,
        r#"lightkeel_effects{resource="payments",state="sent_unknown"} 1"#,
        r#"lightkeel_effect_oldest_unknown_seconds{resource="payments"}"#,
        &format!(r#"lightkeel_reconciliation_pending{{queue="{queue}",resource="payments"}} 2"#),
    ] {
        assert!(metrics.contains(line), "{line} is missing from the metrics");
    }
    for id in [task.id, other.id] {
        client.cancel(id).await.unwrap();
    }
    assert_eq!(bank.calls("order-4"), 1);
}

#[tokio::test]
async fn a_refusal_is_saved_and_returned_like_a_confirmation() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    let refuse = format!("{url}/refuse");
    let done = finished(&client, &pay(&queue, "order-5", &[&refuse])).await;
    assert_eq!(done.result, Some(json!({ "rejected": { "status": 422 } })));
    let again = finished(&client, &pay(&queue, "order-5", &[&format!("{url}/pay")])).await;
    assert_eq!(again.result, done.result, "not sent again");
    assert_eq!(bank.calls("order-5"), 1);
}

#[tokio::test]
async fn two_tasks_for_one_occurrence_at_once_pay_once() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    // The first holds the entry for 500 ms before it sends; the second must wait for it.
    let slow = format!("wait:500|{url}/pay");
    let fast = format!("{url}/pay");
    let (first, second) = (
        pay(&queue, "order-6", &[&slow]),
        // Retried after 20, 40, 80, 160, 320 ms... while the first holds the entry.
        SubmitRequest {
            max_attempts: Some(10),
            ..pay(&queue, "order-6", &[&fast])
        },
    );
    let (a, b) = tokio::join!(finished(&client, &first), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        finished(&client, &second).await
    });
    assert_eq!(a.state, TaskState::Succeeded);
    assert_eq!(b.state, TaskState::Succeeded, "{b:?}");
    assert!(b.attempt > 1, "the second waited for the first");
    assert_eq!(b.result, a.result);
    assert_eq!(bank.calls("order-6"), 1);
}

#[tokio::test]
async fn a_deadline_while_sending_leaves_the_outcome_unknown() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    // The attempt's deadline (200 ms) ends the handler while it is stuck after sending.
    let req = SubmitRequest {
        timeout_ms: Some(200),
        ..pay(&queue, "order-7", &["stuck", &format!("{url}/pay")])
    };
    let task = client.submit(&req).await.unwrap();
    let waiting = until_state(&client, task.id, TaskState::NeedsReconciliation).await;
    assert_eq!(
        waiting.attempt, 2,
        "the retry found the outcome unknown and did not call"
    );
    assert_eq!(bank.calls("order-7"), 0);
    assert_eq!(
        ledger_state(&client, "order-7").await,
        Some(EffectState::SentUnknown)
    );
}

#[tokio::test]
async fn a_cancel_after_sending_leaves_the_outcome_unknown() {
    let (client, _, queue) = setup().await;
    let (bank, url) = bank().await;
    let task = client
        .submit(&pay(&queue, "order-8", &["cancelled"]))
        .await
        .unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while ledger_state(&client, "order-8").await != Some(EffectState::SentUnknown) {
        assert!(Instant::now() < until, "never sent");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    client.cancel(task.id).await.unwrap();
    let until = Instant::now() + Duration::from_secs(5);
    while !client.get(task.id).await.unwrap().state.is_terminal() {
        assert!(Instant::now() < until);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        ledger_state(&client, "order-8").await,
        Some(EffectState::SentUnknown)
    );
    // A new task for the order does not pay it: it waits for a decision.
    let again = client
        .submit(&pay(&queue, "order-8", &[&format!("{url}/pay")]))
        .await
        .unwrap();
    until_state(&client, again.id, TaskState::NeedsReconciliation).await;
    assert_eq!(bank.calls("order-8"), 0);
}
