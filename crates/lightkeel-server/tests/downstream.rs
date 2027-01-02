//! A slow or failing downstream system, with real workers over HTTP: `max_in_flight` keeps
//! it from taking every worker slot, and its circuit breaker stops the calls while it fails.

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use lightkeel_core::{
    BreakerConfig, CircuitState, LimitMode, QueueConfig, ResourceConfig, Scheduler, SubmitRequest,
    TaskId, TaskState,
};
use lightkeel_sdk::{Client, Handler, HandlerError, TaskContext, Worker, WorkerConfig};
use lightkeel_server::{api, state::AppState};
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn Error>>;

/// The downstream system: counts the calls running at once, and can fail.
#[derive(Default)]
struct Downstream {
    running: AtomicU32,
    most: AtomicU32,
    calls: AtomicU32,
    failing: AtomicBool,
}

impl Downstream {
    async fn call(&self, takes: Duration) -> bool {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(takes).await;
        self.running.fetch_sub(1, Ordering::SeqCst);
        !self.failing.load(Ordering::SeqCst)
    }
}

/// Calls "bank" once per task, reporting each call for its breaker.
struct Pay {
    bank: Arc<Downstream>,
    takes: Duration,
    per_call: bool,
}

impl Handler for Pay {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let permit = if self.per_call {
            Some(ctx.acquire("bank").await?)
        } else {
            None
        };
        let ok = self.bank.call(self.takes).await;
        if let Some(permit) = permit {
            permit.release().await;
        }
        if ok {
            ctx.downstream_ok("bank").await;
            Ok(json!("paid"))
        } else {
            ctx.downstream_failed("bank").await;
            Err(HandlerError::retryable("the bank is down"))
        }
    }
}

/// Answers at once.
struct Quick;

impl Handler for Quick {
    async fn handle(&self, _ctx: TaskContext) -> Result<Value, HandlerError> {
        Ok(json!("sent"))
    }
}

struct Server {
    client: Client,
    base: String,
}

async fn server() -> Result<Server, Box<dyn Error>> {
    let sched = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let st = AppState::in_memory(sched)?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("http://{}", listener.local_addr()?);
    let client = Client::new(base.clone())?;
    let app = api::router(Arc::clone(&st));
    tokio::spawn(async move { axum::serve(listener, app).await });
    // Retries and lease ends, as the server's housekeeping does.
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            st.tick();
        }
    });
    Ok(Server { client, base })
}

async fn queue(s: &Server, name: &str, resource: Option<&str>) -> TestResult {
    let config = QueueConfig {
        max_running: 1_000,
        max_attempts: 10,
        retry_backoff_ms: 10,
        resource: resource.map(Into::into),
        ..QueueConfig::default()
    };
    s.client.configure_queue(name, &config).await?;
    Ok(())
}

async fn submit(s: &Server, queue: &str, n: usize) -> Result<Vec<TaskId>, Box<dyn Error>> {
    let mut ids = Vec::new();
    for _ in 0..n {
        let req = SubmitRequest {
            queue: queue.into(),
            ..SubmitRequest::default()
        };
        ids.push(s.client.submit(&req).await?.id);
    }
    Ok(ids)
}

fn work<H: Handler>(s: &Server, queue: &str, concurrency: usize, handler: H) {
    let mut config = WorkerConfig::new(queue);
    config.concurrency = concurrency;
    let worker = Worker::new(s.client.clone(), config);
    tokio::spawn(worker.run(Arc::new(handler), std::future::pending()));
}

/// Waits until every task has succeeded; returns when that was.
async fn all_done(s: &Server, ids: &[TaskId]) -> Result<Instant, Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(30);
    for id in ids {
        loop {
            let task = s.client.get(*id).await?;
            if task.state == TaskState::Succeeded {
                break;
            }
            if task.state.is_terminal() || Instant::now() > deadline {
                let bank = s.client.resource("bank").await.ok();
                return Err(format!(
                    "{id}: {:?} {:?}, attempt {}, retry at {:?}; bank {bank:?}",
                    task.state, task.error, task.attempt, task.next_retry_at_ms
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    Ok(Instant::now())
}

async fn metrics(s: &Server) -> Result<String, Box<dyn Error>> {
    Ok(reqwest::get(format!("{}/metrics", s.base))
        .await?
        .text()
        .await?)
}

#[tokio::test]
async fn a_slow_resource_takes_at_most_max_in_flight_workers_and_others_keep_running() -> TestResult
{
    let s = server().await?;
    let limit = ResourceConfig {
        max_in_flight: Some(5),
        ..ResourceConfig::default()
    };
    s.client.configure_resource("bank", &limit).await?;
    queue(&s, "pay", Some("bank")).await?;
    queue(&s, "refund", Some("bank")).await?;
    queue(&s, "mail", None).await?;
    let bank = Arc::new(Downstream::default());
    let takes = Duration::from_millis(300);
    let mut slow = submit(&s, "pay", 15).await?;
    slow.extend(submit(&s, "refund", 15).await?);
    for q in ["pay", "refund"] {
        let bank = Arc::clone(&bank);
        work(
            &s,
            q,
            50,
            Pay {
                bank,
                takes,
                per_call: false,
            },
        );
    }
    let started = Instant::now();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let view = s.client.resource("bank").await?;
    assert_eq!(view.in_flight, 5);
    assert!(
        metrics(&s)
            .await?
            .contains("lightkeel_resource_in_flight{resource=\"bank\"} 5")
    );

    // Another queue's tasks run meanwhile.
    let quick = submit(&s, "mail", 20).await?;
    work(&s, "mail", 10, Quick);
    let quick_done = all_done(&s, &quick).await?;
    assert!(
        quick_done.duration_since(started) < Duration::from_millis(1_500),
        "{:?}",
        quick_done.duration_since(started)
    );

    let slow_done = all_done(&s, &slow).await?;
    assert_eq!(
        bank.most.load(Ordering::SeqCst),
        5,
        "never more than 5 at once"
    );
    // 30 calls, 5 at a time: 6 rounds of 300 ms.
    assert!(slow_done.duration_since(started) >= Duration::from_millis(1_800));
    assert!(quick_done < slow_done);
    Ok(())
}

#[tokio::test]
async fn a_raised_limit_applies_without_a_restart() -> TestResult {
    let s = server().await?;
    let one = ResourceConfig {
        max_in_flight: Some(1),
        ..ResourceConfig::default()
    };
    s.client.configure_resource("bank", &one).await?;
    queue(&s, "pay", Some("bank")).await?;
    let bank = Arc::new(Downstream::default());
    let ids = submit(&s, "pay", 12).await?;
    let takes = Duration::from_millis(200);
    work(
        &s,
        "pay",
        20,
        Pay {
            bank: Arc::clone(&bank),
            takes,
            per_call: false,
        },
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(bank.most.load(Ordering::SeqCst), 1);
    let four = ResourceConfig {
        max_in_flight: Some(4),
        ..ResourceConfig::default()
    };
    s.client.configure_resource("bank", &four).await?;
    all_done(&s, &ids).await?;
    assert_eq!(bank.most.load(Ordering::SeqCst), 4);
    Ok(())
}

#[tokio::test]
async fn per_call_permits_limit_calls_in_flight() -> TestResult {
    let s = server().await?;
    let limit = ResourceConfig {
        mode: LimitMode::PerCall,
        max_in_flight: Some(2),
        ..ResourceConfig::default()
    };
    s.client.configure_resource("bank", &limit).await?;
    queue(&s, "pay", Some("bank")).await?;
    let bank = Arc::new(Downstream::default());
    let ids = submit(&s, "pay", 10).await?;
    let takes = Duration::from_millis(100);
    work(
        &s,
        "pay",
        10,
        Pay {
            bank: Arc::clone(&bank),
            takes,
            per_call: true,
        },
    );
    all_done(&s, &ids).await?;
    assert_eq!(bank.most.load(Ordering::SeqCst), 2);
    assert_eq!(
        s.client.resource("bank").await?.in_flight,
        0,
        "every permit came back"
    );
    // Without a task to tie it to, no permit.
    let err = s
        .client
        .acquire("bank", Duration::ZERO)
        .await
        .err()
        .ok_or("granted without a task")?;
    assert!(
        matches!(&err, lightkeel_sdk::ClientError::Api { status, .. } if status.as_u16() == 400),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn a_failing_resource_opens_its_circuit_and_a_probe_closes_it_once_it_recovers() -> TestResult
{
    let s = server().await?;
    let config = ResourceConfig {
        breaker: Some(BreakerConfig {
            failure_percent: 50,
            window_ms: 10_000,
            min_calls: 4,
            open_ms: 500,
        }),
        ..ResourceConfig::default()
    };
    s.client.configure_resource("bank", &config).await?;
    queue(&s, "pay", Some("bank")).await?;
    let bank = Arc::new(Downstream::default());
    bank.failing.store(true, Ordering::SeqCst);
    let ids = submit(&s, "pay", 20).await?;
    let takes = Duration::from_millis(10);
    work(
        &s,
        "pay",
        2,
        Pay {
            bank: Arc::clone(&bank),
            takes,
            per_call: false,
        },
    );

    // It opens after a few failures.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let circuit = s
            .client
            .resource("bank")
            .await?
            .circuit
            .ok_or("no circuit")?;
        if circuit.state == CircuitState::Open {
            break;
        }
        assert!(Instant::now() < deadline, "never opened");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // While it fails, only a probe now and then calls it.
    let calls = bank.calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let probes = bank.calls.load(Ordering::SeqCst) - calls;
    assert!((1..=3).contains(&probes), "{probes} calls while open");
    let mut waiting = 0;
    for id in &ids {
        let task = s.client.get(*id).await?;
        if task.state == TaskState::Queued && task.attempt == 0 {
            waiting += 1;
        }
    }
    assert!(
        waiting >= 10,
        "only {waiting} tasks kept all their attempts"
    );
    let text = metrics(&s).await?;
    assert!(text.contains("lightkeel_resource_circuit{resource=\"bank\",state=\"closed\"} 0"));
    assert!(
        text.contains("lightkeel_resource_circuit_changes_total{resource=\"bank\",state=\"open\"}")
    );

    // It recovers: the next probe closes the circuit, and every task succeeds.
    bank.failing.store(false, Ordering::SeqCst);
    all_done(&s, &ids).await?;
    let circuit = s
        .client
        .resource("bank")
        .await?
        .circuit
        .ok_or("no circuit")?;
    assert_eq!(circuit.state, CircuitState::Closed);
    let text = metrics(&s).await?;
    assert!(text.contains("lightkeel_resource_circuit{resource=\"bank\",state=\"closed\"} 1"));
    assert!(text.contains(
        "lightkeel_resource_circuit_changes_total{resource=\"bank\",state=\"closed\"} 1"
    ));
    Ok(())
}
