//! End to end, in memory: a call whose outcome is unknown is looked up by its resource's
//! verifier, or decided with `reconcile`; it is never made again without one of the two.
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
use lightkeel_core::{QueueConfig, ReconcileRequest, Scheduler, Verdict, Verifies};
use lightkeel_sdk::{
    Client, Decided, EffectResult, EffectState, Handler, HandlerError, SubmitRequest, TaskContext,
    TaskId, TaskState, TaskView, Worker, WorkerConfig,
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

/// A payment system that counts requests per key: `/pay/{key}` answers, `/hang/{key}` never.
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

/// Pays the order in the payload. Each run of the handler takes the next URL of `urls`
/// (the last one repeats): a run after a wait is the same attempt, so runs are counted here.
#[derive(Default)]
struct Pay {
    runs: Mutex<HashMap<String, usize>>,
}

impl Handler for Pay {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let key = ctx.payload["key"].as_str().unwrap().to_owned();
        let urls: Vec<String> = serde_json::from_value(ctx.payload["urls"].clone()).unwrap();
        let url = {
            let mut runs = self.runs.lock().unwrap();
            let run = runs.entry(key.clone()).or_default();
            *run += 1;
            urls[(*run - 1).min(urls.len() - 1)].clone()
        };
        let http = ctx.http().clone();
        let got = ctx
            .effect("payments", &key, |call| async move {
                let resp = call
                    .send(
                        http.post(format!("{url}/{}", call.key())),
                        Duration::from_millis(200),
                    )
                    .await?;
                Ok(Decided::Confirmed(json!(
                    resp.text().await.unwrap_or_default()
                )))
            })
            .await?;
        Ok(match got {
            EffectResult::Confirmed(v) => json!({ "confirmed": v }),
            EffectResult::Rejected(v) => json!({ "rejected": v }),
        })
    }
}

/// A verifier that gives its answers in turn (the last one repeats), and keeps what it was
/// asked.
struct Verifier {
    answers: Vec<Value>,
    asked: Mutex<Vec<Value>>,
}

impl Handler for Verifier {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let mut asked = self.asked.lock().unwrap();
        asked.push(ctx.payload.clone());
        Ok(self.answers[(asked.len() - 1).min(self.answers.len() - 1)].clone())
    }
}

struct Setup {
    client: Client,
    base: String,
    queue: String,
    bank: Arc<Bank>,
    url: String,
}

/// A queue of payments and, with `answers`, a verifier for "payments" that gives them.
async fn setup(answers: Option<(Vec<Value>, u32)>) -> (Setup, Option<Arc<Verifier>>) {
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
            .run(Arc::new(Pay::default()), std::future::pending()),
    );
    let verifier = match answers {
        Some((answers, max_attempts)) => {
            let verify = format!("verify-{queue}");
            let config = QueueConfig {
                verifies: Some(Verifies {
                    resource: "payments".into(),
                    first_backoff_ms: 20,
                    max_backoff_ms: 100,
                    max_attempts,
                    verify_within_ms: 60_000,
                }),
                ..config
            };
            client.configure_queue(&verify, &config).await.unwrap();
            let v = Arc::new(Verifier {
                answers,
                asked: Mutex::default(),
            });
            tokio::spawn(
                Worker::new(client.clone(), WorkerConfig::new(&verify))
                    .run(Arc::clone(&v), std::future::pending()),
            );
            Some(v)
        }
        None => None,
    };
    let (bank, url) = bank().await;
    (
        Setup {
            client,
            base,
            queue,
            bank,
            url,
        },
        verifier,
    )
}

impl Setup {
    /// Pays `key` through `/hang` first, then through each of `then`.
    async fn pay(&self, key: &str, then: &[&str]) -> TaskId {
        let mut urls = vec![format!("{}/hang", self.url)];
        urls.extend(then.iter().map(|how| format!("{}/{how}", self.url)));
        let req = SubmitRequest {
            queue: self.queue.clone(),
            payload: json!({ "key": key, "urls": urls }),
            max_attempts: Some(3),
            ..SubmitRequest::default()
        };
        self.client.submit(&req).await.unwrap().id
    }

    async fn until(&self, id: TaskId, state: TaskState) -> TaskView {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let v = self.client.get(id).await.unwrap();
            if v.state == state {
                return v;
            }
            assert!(Instant::now() < until, "not {state:?}: {v:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

fn decide(outcome: Verdict, value: Option<Value>) -> ReconcileRequest {
    ReconcileRequest {
        outcome,
        value,
        reason: Some("looked it up in the bank's portal".into()),
    }
}

#[tokio::test]
async fn a_verifier_that_answers_unknown_three_times_then_confirmed_makes_the_task_succeed_without_a_second_call()
 {
    let unknown = json!({"state": "unknown"});
    let (s, verifier) = setup(Some((
        vec![
            unknown.clone(),
            unknown.clone(),
            unknown,
            json!({"state": "confirmed", "outcome": "paid, says the bank"}),
        ],
        10,
    )))
    .await;
    let verifier = verifier.unwrap();
    let id = s.pay("order-1", &["pay"]).await;
    let done = s.until(id, TaskState::Succeeded).await;
    assert_eq!(
        done.result,
        Some(json!({"confirmed": "paid, says the bank"}))
    );
    assert_eq!(done.attempt, 1, "waiting used up no attempt");
    assert_eq!(s.bank.calls("order-1"), 1, "no second call");
    let asked = verifier.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 4);
    assert_eq!(asked[0]["key"], "order-1");
    assert_eq!(asked[0]["resource"], "payments");
    assert_eq!(asked[0]["task_id"], json!(id));
    let entry = s
        .client
        .effect("payments", "order-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.state, EffectState::Confirmed);
}

#[tokio::test]
async fn with_no_verifier_the_task_needs_reconciliation_at_once_and_reconcile_finishes_it() {
    let (s, _) = setup(None).await;
    let id = s.pay("order-2", &["pay"]).await;
    let waiting = s.until(id, TaskState::NeedsReconciliation).await;
    assert_eq!(waiting.awaiting_effect.unwrap().key, "order-2");
    let listed: Value = reqwest::get(format!(
        "{}/v1/tasks?state=needs_reconciliation&queue={}",
        s.base, s.queue
    ))
    .await
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(listed["tasks"][0]["id"], json!(id), "{listed}");

    // Who decides must say so.
    let http = reqwest::Client::new();
    let anonymous = http
        .post(format!("{}/v1/tasks/{id}/reconcile", s.base))
        .json(&json!({"outcome": "confirmed"}))
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 400);

    let view = s
        .client
        .reconcile(id, &decide(Verdict::Confirmed, Some(json!("p-42"))), "ana")
        .await
        .unwrap();
    assert_ne!(view.state, TaskState::NeedsReconciliation);
    let done = s.until(id, TaskState::Succeeded).await;
    assert_eq!(done.result, Some(json!({"confirmed": "p-42"})));
    assert_eq!(s.bank.calls("order-2"), 1);

    // In the audit log.
    let audit: Value = reqwest::get(format!("{}/v1/audit?queue={}", s.base, s.queue))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = &audit["entries"][0];
    assert_eq!(entry["action"], "reconcile", "{audit}");
    assert_eq!(entry["actor"], "ana");
    assert!(entry["reason"].as_str().unwrap().contains("order-2"));

    // A task that waits for nothing cannot be reconciled.
    let again = http
        .post(format!("{}/v1/tasks/{id}/reconcile", s.base))
        .json(&json!({"outcome": "confirmed", "actor": "ana"}))
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 409);
}

#[tokio::test]
async fn a_rejection_by_the_verifier_sends_the_call_again_under_the_same_key() {
    let (s, _) = setup(Some((vec![json!({"state": "rejected"})], 10))).await;
    let id = s.pay("order-3", &["pay"]).await;
    let done = s.until(id, TaskState::Succeeded).await;
    assert_eq!(done.result, Some(json!({"confirmed": "paid order-3"})));
    // The hung request, then the one sent again after the verifier found nothing.
    assert_eq!(s.bank.calls("order-3"), 2);
}

#[tokio::test]
async fn a_verification_that_runs_out_falls_back_to_reconciliation() {
    let (s, verifier) = setup(Some((vec![json!({"state": "unknown"})], 2))).await;
    let id = s.pay("order-4", &["pay"]).await;
    s.until(id, TaskState::NeedsReconciliation).await;
    assert_eq!(verifier.unwrap().asked.lock().unwrap().len(), 2);
    let entry = s
        .client
        .effect("payments", "order-4")
        .await
        .unwrap()
        .unwrap();
    assert!(entry.needs_reconciliation);
    let metrics = reqwest::get(format!("{}/metrics", s.base))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let line = format!(
        r#"lightkeel_reconciliation_pending{{queue="{}",resource="payments"}} 1"#,
        s.queue
    );
    assert!(
        metrics.contains(&line),
        "{line} is missing from the metrics"
    );

    // It did not take effect, says a person: it is sent again.
    s.client
        .reconcile(id, &decide(Verdict::Rejected, None), "ana")
        .await
        .unwrap();
    let done = s.until(id, TaskState::Succeeded).await;
    assert_eq!(done.result, Some(json!({"confirmed": "paid order-4"})));
    assert_eq!(s.bank.calls("order-4"), 2);
    let metrics = reqwest::get(format!("{}/metrics", s.base))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!metrics.contains(&line), "no longer pending");
    assert!(metrics.contains("lightkeel_reconciliations_total"));
}
