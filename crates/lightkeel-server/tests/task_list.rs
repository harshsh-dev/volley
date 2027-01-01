//! Listing and searching tasks by queue, state, label, idempotency key and time, newest first
//! and a page at a time. Runs in memory and, with `DATABASE_URL`, on PostgreSQL, where a
//! task stays listed after it is removed, and through a restart.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use lightkeel_core::{QueueConfig, Scheduler, TaskFilter, TaskState};
use lightkeel_sdk::Client;
use lightkeel_server::{api, state::AppState};
use lightkeel_store::{PgStore, Store};
use serde_json::{Value, json};
use sqlx::Connection;

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("lightkeel_list_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').unwrap().0;
    Some(format!("{base}/{name}"))
}

async fn serve(state: Arc<AppState>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    format!("http://{addr}")
}

async fn on_postgres(url: &str, retention: Duration) -> String {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let sched = Scheduler::restore(
        QueueConfig::default(),
        retention,
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    serve(AppState::with_store(sched, store).unwrap()).await
}

async fn call(method: reqwest::Method, url: String, body: Option<Value>) -> (u16, Value) {
    let mut req = reqwest::Client::new().request(method, url);
    if let Some(b) = body {
        req = req.json(&b);
    }
    let res = req.send().await.unwrap();
    (
        res.status().as_u16(),
        res.json().await.unwrap_or(Value::Null),
    )
}

async fn submit(base: &str, body: Value) -> String {
    let (s, t) = call(
        reqwest::Method::POST,
        format!("{base}/v1/tasks"),
        Some(body),
    )
    .await;
    assert_eq!(s, 201, "{t}");
    // Tasks a millisecond apart list in a known order.
    tokio::time::sleep(Duration::from_millis(3)).await;
    t["id"].as_str().unwrap().to_owned()
}

async fn list(base: &str, query: &str) -> (u16, Value) {
    call(
        reqwest::Method::GET,
        format!("{base}/v1/tasks?{query}"),
        None,
    )
    .await
}

/// Ids of the tasks a query lists.
async fn ids(base: &str, query: &str) -> Vec<String> {
    let (s, page) = list(base, query).await;
    assert_eq!(s, 200, "{query}: {page}");
    page["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Leases the next task of `queue` and ends it as `outcome`.
async fn run_one(base: &str, queue: &str, outcome: Value) {
    let (s, polled) = call(
        reqwest::Method::POST,
        format!("{base}/v1/workers/poll"),
        Some(json!({"queue": queue, "max_tasks": 1})),
    )
    .await;
    assert_eq!(s, 200, "{polled}");
    let task = &polled["tasks"][0];
    let id = task["id"].as_str().unwrap();
    let (s, done) = call(
        reqwest::Method::POST,
        format!("{base}/v1/tasks/{id}/complete"),
        Some(json!({"lease_token": task["lease_token"], "outcome": outcome})),
    )
    .await;
    assert_eq!(s, 200, "{done}");
}

struct Tasks {
    /// queue q, customer acme, batch b1, key order-1; succeeded
    a: String,
    /// queue q, customer other, key order-2
    b: String,
    /// queue r, customer acme
    c: String,
    /// queue q, with a plan, customer acme
    d: String,
}

async fn submit_four(base: &str) -> Tasks {
    let a = submit(
        base,
        json!({"queue": "q", "payload": 1, "idempotency_key": "order-1",
               "labels": {"customer": "acme", "batch": "b1"}}),
    )
    .await;
    run_one(base, "q", json!({"status": "success", "result": 1})).await;
    let b = submit(
        base,
        json!({"queue": "q", "payload": 2, "idempotency_key": "order-2",
               "labels": {"customer": "other"}}),
    )
    .await;
    let c = submit(
        base,
        json!({"queue": "r", "payload": 3, "labels": {"customer": "acme"}}),
    )
    .await;
    let d = submit(
        base,
        json!({"queue": "q", "payload": 4, "plan": {"block": {"name": "x", "queue": "blocks"}},
               "labels": {"customer": "acme"}}),
    )
    .await;
    Tasks { a, b, c, d }
}

/// What every store must answer the same.
async fn lists_and_filters(base: &str) {
    let Tasks { a, b, c, d } = submit_four(base).await;

    // Newest first; the block of d is part of d, not listed on its own.
    assert_eq!(
        ids(base, "").await,
        [d.as_str(), c.as_str(), b.as_str(), a.as_str()]
    );
    let (_, page) = list(base, "label.customer=acme").await;
    let first = &page["tasks"][0];
    assert_eq!(first["id"], d.as_str());
    assert_eq!(first["graph"], true);
    assert_eq!(first["labels"], json!({"customer": "acme"}));
    // A task with a plan runs once its first block is created.
    assert_eq!(first["state"], "running");
    assert_eq!(page["tasks"][2]["idempotency_key"], "order-1");
    assert_eq!(page["tasks"][2]["state"], "succeeded");
    assert!(page["tasks"][2]["finished_at_ms"].as_u64().is_some());

    // Each filter, and several at once.
    assert_eq!(
        ids(base, "label.customer=acme").await,
        [d.as_str(), c.as_str(), a.as_str()]
    );
    assert_eq!(
        ids(base, "queue=q&label.customer=acme").await,
        [d.as_str(), a.as_str()]
    );
    assert_eq!(
        ids(base, "label.customer=acme&label.batch=b1").await,
        [a.as_str()]
    );
    assert!(ids(base, "label.customer=nobody").await.is_empty());
    assert_eq!(ids(base, "state=succeeded").await, [a.as_str()]);
    assert_eq!(
        ids(base, "queue=q&state=succeeded,running").await,
        [d.as_str(), a.as_str()]
    );
    assert_eq!(
        ids(base, "idempotency_prefix=order-").await,
        [b.as_str(), a.as_str()]
    );
    assert_eq!(ids(base, "idempotency_prefix=order-1").await, [a.as_str()]);
    // LIKE wildcards in a prefix are plain text.
    assert!(ids(base, "idempotency_prefix=order%25").await.is_empty());
    assert!(ids(base, "idempotency_prefix=order_1").await.is_empty());

    // Created in [since, until).
    let (_, all) = list(base, "").await;
    let created = |i: usize| all["tasks"][i]["created_at_ms"].as_u64().unwrap();
    let (at_b, at_c) = (created(2), created(1));
    assert_eq!(
        ids(base, &format!("since_ms={at_b}")).await,
        [d.as_str(), c.as_str(), b.as_str()]
    );
    assert_eq!(
        ids(base, &format!("until_ms={at_c}")).await,
        [b.as_str(), a.as_str()]
    );
    assert_eq!(
        ids(base, &format!("since_ms={at_b}&until_ms={at_c}")).await,
        [b.as_str()]
    );

    // A page at a time.
    let (_, first) = list(base, "limit=3").await;
    assert_eq!(first["tasks"].as_array().unwrap().len(), 3);
    let next = first["next"].as_str().unwrap();
    assert_eq!(
        ids(base, &format!("limit=3&after={next}")).await,
        [a.as_str()]
    );
    let (_, last) = list(base, &format!("limit=3&after={next}")).await;
    assert!(last.get("next").is_none(), "{last}");

    // The task itself shows its labels.
    let (_, task) = call(reqwest::Method::GET, format!("{base}/v1/tasks/{a}"), None).await;
    assert_eq!(task["labels"], json!({"batch": "b1", "customer": "acme"}));

    // The Rust client.
    let client = Client::new(base).unwrap();
    let filter = TaskFilter {
        queue: Some("q".into()),
        states: vec![TaskState::Running],
        labels: [("customer".to_owned(), "acme".to_owned())].into(),
        ..TaskFilter::default()
    };
    let page = client.tasks(&filter, None, 10).await.unwrap();
    assert_eq!(
        page.tasks
            .iter()
            .map(|t| t.id.to_string())
            .collect::<Vec<_>>(),
        [d.as_str()]
    );
    assert!(page.tasks[0].graph && page.next.is_none());
    let page = client.tasks(&TaskFilter::default(), None, 2).await.unwrap();
    let rest = client
        .tasks(&TaskFilter::default(), page.next.as_deref(), 2)
        .await
        .unwrap();
    assert_eq!(rest.tasks.len(), 2);
    assert_eq!(rest.tasks[1].id.to_string(), a);
}

async fn refuses_bad_queries_and_labels(base: &str) {
    for (query, says) in [
        ("state=asleep", "is not one of"),
        ("label.9lives=1", "label name"),
        ("label.a=1&label.a=2", "given twice"),
        ("labels.a=1", "unknown parameter"),
        ("limit=0", "limit must be"),
        ("limit=1001", "limit must be"),
        ("since_ms=yesterday", "must be a number"),
        ("after=nope", "not a cursor"),
    ] {
        let (s, e) = list(base, query).await;
        assert_eq!(s, 400, "{query}: {e}");
        let message = e["error"]["message"].as_str().unwrap();
        assert!(message.contains(says), "{query}: {message}");
    }
    for query in ["limit=1", "limit=1000", "state=queued,queued"] {
        assert_eq!(list(base, query).await.0, 200, "{query}");
    }
    let many: serde_json::Map<String, Value> =
        (0..17).map(|i| (format!("l{i}"), json!("v"))).collect();
    for (labels, says) in [
        (Value::Object(many), "at most 16 labels"),
        (json!({"has space": "v"}), "label name"),
        (json!({"_x": "v"}), "label name"),
        (json!({"a": "v".repeat(257)}), "at most 256 bytes"),
        (json!({"a": "nul\u{0}"}), "NUL"),
        (json!({"a": 1}), ""),
    ] {
        let (s, e) = call(
            reqwest::Method::POST,
            format!("{base}/v1/tasks"),
            Some(json!({"queue": "q", "labels": labels})),
        )
        .await;
        assert!(s == 400 || s == 422, "{labels}: {s} {e}");
        if !says.is_empty() {
            assert!(e.to_string().contains(says), "{labels}: {e}");
        }
    }
    // Names may hold letters, digits, _, - and . after a letter.
    let (s, _) = call(
        reqwest::Method::POST,
        format!("{base}/v1/tasks"),
        Some(json!({"queue": "q", "labels": {"team.name-2_x": "", "B": "ü"}})),
    )
    .await;
    assert_eq!(s, 201);
}

#[tokio::test]
async fn lists_and_filters_in_memory() {
    let base = serve(
        AppState::in_memory(Scheduler::new(
            QueueConfig::default(),
            Duration::from_secs(60),
        ))
        .unwrap(),
    )
    .await;
    lists_and_filters(&base).await;
    refuses_bad_queries_and_labels(&base).await;
}

#[tokio::test]
async fn lists_and_filters_on_postgres() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let base = on_postgres(&url, Duration::from_secs(60)).await;
    lists_and_filters(&base).await;
    refuses_bad_queries_and_labels(&base).await;
}

/// A finished task is removed after `RETENTION_SECS`, but stays listed; restarting keeps the
/// labels of unfinished tasks; the purge drops only what finished before its cut-off.
#[tokio::test]
async fn stays_listed_after_removal_and_a_restart_until_purged() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let base = on_postgres(&url, Duration::from_millis(50)).await;
    let done = submit(
        &base,
        json!({"queue": "q", "labels": {"batch": "2026-12-31"}}),
    )
    .await;
    run_one(
        &base,
        "q",
        json!({"status": "failure", "error": "boom", "retryable": false}),
    )
    .await;
    let waiting = submit(
        &base,
        json!({"queue": "q", "labels": {"batch": "2026-12-31"}}),
    )
    .await;

    // Removed from the tasks table, still listed.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let removed = async {
        loop {
            let n: i64 = sqlx::query_scalar("SELECT count(*) FROM lightkeel_tasks WHERE id = $1")
                .bind(uuid::Uuid::parse_str(&done).unwrap())
                .fetch_one(&pool)
                .await
                .unwrap();
            if n == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), removed)
        .await
        .expect("the finished task is removed after its retention");
    let (_, page) = list(&base, "label.batch=2026-12-31").await;
    assert_eq!(page["tasks"][1]["id"], done.as_str(), "{page}");
    assert_eq!(page["tasks"][1]["state"], "failed");
    assert_eq!(page["tasks"][1]["error"], "boom");
    assert_eq!(page["tasks"][0]["id"], waiting.as_str());

    // Another orchestrator takes over: labels come back with the task.
    let base = on_postgres(&url, Duration::from_millis(50)).await;
    let (_, task) = call(
        reqwest::Method::GET,
        format!("{base}/v1/tasks/{waiting}"),
        None,
    )
    .await;
    assert_eq!(task["labels"], json!({"batch": "2026-12-31"}));
    assert_eq!(
        ids(&base, "label.batch=2026-12-31").await,
        [waiting.as_str(), done.as_str()]
    );

    // The purge deletes what finished before the cut-off, never an unfinished task.
    let store = PgStore::connect(&url, 1).await.unwrap();
    assert_eq!(store.purge_task_list(1, 10).await.unwrap(), 0);
    assert_eq!(store.purge_task_list(u64::MAX, 10).await.unwrap(), 1);
    assert_eq!(
        ids(&base, "label.batch=2026-12-31").await,
        [waiting.as_str()]
    );
}

/// Tasks stored by an older version are listed once the migration ran.
#[tokio::test]
async fn the_migration_lists_tasks_stored_before_it() {
    let Some(url) = fresh_db().await else {
        eprintln!("skipped: DATABASE_URL not set");
        return;
    };
    let base = on_postgres(&url, Duration::from_secs(60)).await;
    let task = submit(&base, json!({"queue": "q", "idempotency_key": "k"})).await;
    let graph = submit(
        &base,
        json!({"queue": "q", "plan": {"block": {"name": "x"}}, "max_attempts": 4}),
    )
    .await;
    // As if written before the list existed: run the migration's backfill again.
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query("DELETE FROM lightkeel_task_list")
        .execute(&pool)
        .await
        .unwrap();
    let migration = include_str!("../../lightkeel-store/migrations/0019_task_list.sql");
    sqlx::raw_sql(migration).execute(&pool).await.unwrap();
    let (_, page) = list(&base, "").await;
    assert_eq!(page["tasks"][0]["id"], graph.as_str(), "{page}");
    assert_eq!(page["tasks"][0]["graph"], true);
    assert_eq!(page["tasks"][0]["max_attempts"], 4);
    assert_eq!(page["tasks"][1]["id"], task.as_str());
    assert_eq!(page["tasks"][1]["idempotency_key"], "k");
    assert_eq!(
        page["tasks"].as_array().unwrap().len(),
        2,
        "blocks are not listed"
    );
}
