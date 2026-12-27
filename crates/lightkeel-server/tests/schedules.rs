//! Schedules over HTTP: setting them, runs that come due as ordinary tasks, the overlap and
//! catch-up policies, and schedules that survive a restart with their progress (PostgreSQL,
//! skipped unless `DATABASE_URL` is set). Passes run at chosen times, not on the clock.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use lightkeel_core::{QueueConfig, Scheduler};
use lightkeel_server::schedule::{self, Outcome};
use lightkeel_server::{api, state::AppState};
use lightkeel_store::{PgStore, Store};
use serde_json::{Value, json};
use sqlx::Connection;

const MIN: u64 = 60_000;
const HOUR: u64 = 60 * MIN;

async fn fresh_db() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("lightkeel_sch_{}", uuid::Uuid::new_v4().simple());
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
    let app = api::router(state);
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn sched() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

async fn in_memory() -> (Arc<AppState>, String) {
    let st = AppState::in_memory(sched()).unwrap();
    let base = serve(Arc::clone(&st)).await;
    (st, base)
}

/// Restores state from the store as the binary does, schedules included.
async fn on_postgres(url: &str) -> (Arc<AppState>, String) {
    on_postgres_with(url, 0, Duration::from_secs(60)).await
}

async fn on_postgres_paged(url: &str, hot: usize) -> (Arc<AppState>, String) {
    on_postgres_with(url, hot, Duration::from_secs(60)).await
}

/// Holds at most `hot` waiting tasks per queue in memory (0: all), and finished tasks for
/// `retention`.
async fn on_postgres_with(url: &str, hot: usize, retention: Duration) -> (Arc<AppState>, String) {
    let store = PgStore::connect(url, 4).await.unwrap();
    let snap = store.load().await.unwrap();
    let mut sched = Scheduler::restore(
        QueueConfig::default(),
        retention,
        snap.queues,
        snap.tasks,
        snap.graphs,
        Instant::now(),
    )
    .unwrap();
    for (name, s) in snap.schedules {
        sched.restore_schedule(name, s);
    }
    if hot > 0 {
        sched.enable_paging(hot);
    }
    let st = AppState::with_store(sched, store).unwrap();
    let base = serve(Arc::clone(&st)).await;
    (st, base)
}

async fn send(method: reqwest::Method, url: String, body: Option<Value>) -> (u16, Value) {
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

async fn put(base: &str, name: &str, body: Value) -> (u16, Value) {
    send(
        reqwest::Method::PUT,
        format!("{base}/v1/schedules/{name}"),
        Some(body),
    )
    .await
}

async fn get(base: &str, path: &str) -> (u16, Value) {
    send(reqwest::Method::GET, format!("{base}{path}"), None).await
}

async fn delete(base: &str, name: &str) -> u16 {
    send(
        reqwest::Method::DELETE,
        format!("{base}/v1/schedules/{name}"),
        None,
    )
    .await
    .0
}

/// Sets a schedule and returns the time it counts from: now.
async fn set(base: &str, name: &str, body: Value) -> u64 {
    let (status, view) = put(base, name, body).await;
    assert!(status == 201 || status == 200, "{status}: {view}");
    let from = view["handled_until_ms"].as_u64().unwrap();
    let now = schedule::unix_ms();
    assert!(
        now.abs_diff(from) < 10_000,
        "counts from now ({now}), not {from}"
    );
    from
}

fn hourly(extra: Value) -> Value {
    let mut body = json!({"cron": "0 * * * *", "task": {"queue": "reports", "payload": {"n": 1}}});
    if let (Some(b), Some(e)) = (body.as_object_mut(), extra.as_object()) {
        b.extend(e.clone());
    }
    body
}

/// The next full hour after `ms`.
fn next_hour(ms: u64) -> u64 {
    (ms / HOUR + 1) * HOUR
}

fn outcomes_of(fired: &[(String, Vec<Outcome>)], name: &str) -> Vec<Outcome> {
    fired
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, o)| o.clone())
        .unwrap_or_default()
}

fn count(outcomes: &[Outcome], o: Outcome) -> usize {
    outcomes.iter().filter(|&&x| x == o).count()
}

#[tokio::test]
async fn a_schedule_is_set_read_listed_and_deleted() {
    let (_st, base) = in_memory().await;
    let (status, view) = put(
        &base,
        "nightly",
        json!({
            "cron": "0 3 * * *", "time_zone": "Europe/Berlin",
            "task": {"queue": "reports"}, "catch_up": "all", "overlap": "queue"
        }),
    )
    .await;
    assert_eq!(status, 201, "{view}");
    assert_eq!(view["name"], "nightly");
    assert_eq!(view["time_zone"], "Europe/Berlin");
    assert_eq!(view["catch_up"], "all");
    assert!(view["next_run_at_ms"].as_u64().unwrap() > view["handled_until_ms"].as_u64().unwrap());

    let (status, view) = put(
        &base,
        "nightly",
        json!({"cron": "0 4 * * *", "task": {"queue": "reports"}}),
    )
    .await;
    assert_eq!(status, 200, "replaced: {view}");
    assert_eq!(view["cron"], "0 4 * * *");
    assert_eq!(view["time_zone"], "UTC", "defaults again");

    let (status, view) = get(&base, "/v1/schedules/nightly").await;
    assert_eq!((status, view["cron"].clone()), (200, json!("0 4 * * *")));
    let (_, list) = get(&base, "/v1/schedules").await;
    assert_eq!(list.as_array().unwrap().len(), 1);

    assert_eq!(delete(&base, "nightly").await, 200);
    assert_eq!(delete(&base, "nightly").await, 404);
    assert_eq!(get(&base, "/v1/schedules/nightly").await.0, 404);
}

#[tokio::test]
async fn a_bad_schedule_is_refused_and_says_why() {
    let (_st, base) = in_memory().await;
    for (body, says) in [
        (json!({"cron": "every day", "task": {"queue": "q"}}), "cron"),
        (
            json!({"cron": "0 3 * * *", "time_zone": "Mars/Base", "task": {"queue": "q"}}),
            "time_zone",
        ),
        (
            json!({"cron": "0 3 * * *", "key": "{name}", "task": {"queue": "q"}}),
            "{time}",
        ),
        (
            json!({"cron": "0 3 * * *", "task": {"queue": "bad queue"}}),
            "queue",
        ),
        (
            json!({"cron": "0 3 * * *", "task": {"queue": "q"}, "catch_up": "sometimes"}),
            "",
        ),
    ] {
        let (status, err) = put(&base, "s", body.clone()).await;
        assert!(status == 400 || status == 422, "{body}: {status} {err}");
        assert!(err.to_string().contains(says), "{body}: {err}");
    }
    assert_eq!(put(&base, "bad name", hourly(json!({}))).await.0, 400);
    assert_eq!(get(&base, "/v1/schedules").await.1, json!([]));
}

#[tokio::test]
async fn a_run_that_comes_due_is_an_ordinary_task_and_starts_once() {
    let (st, base) = in_memory().await;
    let from = set(&base, "hourly", hourly(json!({}))).await;
    let due = next_hour(from);
    assert!(schedule::fire_due(&st, due - 1).await.is_empty(), "not yet");

    let fired = schedule::fire_due(&st, due + 500).await;
    assert_eq!(outcomes_of(&fired, "hourly"), [Outcome::Started]);
    let (_, view) = get(&base, "/v1/schedules/hourly").await;
    assert_eq!(view["last_run_at_ms"], due);
    assert_eq!(view["handled_until_ms"], due);
    assert_eq!(view["next_run_at_ms"], due + HOUR);
    let id = view["last_task_id"].as_str().unwrap().to_owned();
    let (status, task) = get(&base, &format!("/v1/tasks/{id}")).await;
    assert_eq!(status, 200);
    assert_eq!(task["queue"], "reports");
    assert_eq!(task["state"], "queued");

    // The same pass again, or a later one before the next run: nothing new.
    assert!(schedule::fire_due(&st, due + 900).await.is_empty());
    assert!(schedule::fire_due(&st, due + 30 * MIN).await.is_empty());

    // Its key is the default one: submitting it again finds the run.
    let key = format!("schedule:hourly:{}", utc(due));
    let (status, again) = send(
        reqwest::Method::POST,
        format!("{base}/v1/tasks"),
        Some(json!({"queue": "reports", "idempotency_key": key})),
    )
    .await;
    assert_eq!((status, again["id"].as_str()), (200, Some(id.as_str())));
}

/// RFC 3339 in UTC, as the default key has it.
fn utc(ms: u64) -> String {
    jiff::Timestamp::from_millisecond(i64::try_from(ms).unwrap())
        .unwrap()
        .to_string()
}

const DAY: u64 = 24 * HOUR;

/// A schedule at 01:00 and 02:00 UTC whose key holds only the date: both runs of a day share
/// it. Returns the time it counts from and the next 01:00 after it.
async fn twice_a_day(base: &str, overlap: &str) -> u64 {
    let from = set(
        base,
        "s",
        json!({
            "cron": "0 1,2 * * *", "key": "{name}-{date}", "overlap": overlap,
            "task": {"queue": "reports"}
        }),
    )
    .await;
    (from / DAY + 1) * DAY + HOUR
}

#[tokio::test]
async fn a_run_whose_key_has_a_task_does_not_start_again() {
    let (st, base) = in_memory().await;
    let one_am = twice_a_day(&base, "queue").await;
    let fired = schedule::fire_due(&st, one_am).await;
    assert_eq!(count(&outcomes_of(&fired, "s"), Outcome::Started), 1);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    let first = view["last_task_id"].clone();

    // 02:00, same date, same key: the 01:00 task answers for it.
    let fired = schedule::fire_due(&st, one_am + HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Duplicate]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert_eq!(view["last_task_id"], first);
    assert_eq!(view["handled_until_ms"], one_am + HOUR);
}

#[tokio::test]
async fn a_key_only_the_store_still_knows_stops_a_run_after_a_restart() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    // Finished tasks are removed at once; their keys are archived in the store.
    let (st, base) = on_postgres_with(&url, 0, Duration::ZERO).await;
    let one_am = twice_a_day(&base, "queue").await;
    schedule::fire_due(&st, one_am).await;
    let (_, view) = get(&base, "/v1/schedules/s").await;
    let first = view["last_task_id"].as_str().unwrap().to_owned();
    let (status, _) = send(
        reqwest::Method::POST,
        format!("{base}/v1/tasks/{first}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, 200);
    st.tick(); // removes the finished task and archives its key
    st.flush().await.unwrap();
    assert!(
        st.run(|inner, _| inner.sched.get(first.parse().unwrap()))
            .is_none()
    );
    drop(st);

    // A new orchestrator holds the key in neither its tasks nor its memory: only the store does.
    let (st, base) = on_postgres_with(&url, 0, Duration::ZERO).await;
    let fired = schedule::fire_due(&st, one_am + HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Duplicate]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert_eq!(
        view["last_task_id"],
        first.as_str(),
        "the archived task answers"
    );
    assert_eq!(view["handled_until_ms"], one_am + HOUR);
}

#[tokio::test]
async fn overlap_skip_leaves_out_a_run_while_the_previous_one_is_unfinished() {
    let (st, base) = in_memory().await;
    let from = set(&base, "s", hourly(json!({"overlap": "skip"}))).await;
    let first = next_hour(from);
    schedule::fire_due(&st, first).await;
    // No worker took the first run: it is still queued.
    let fired = schedule::fire_due(&st, first + HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::SkippedOverlap]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert_eq!(view["last_run_at_ms"], first, "still the first run");
    assert_eq!(view["handled_until_ms"], first + HOUR);
}

#[tokio::test]
async fn overlap_cancel_previous_cancels_it_and_starts_the_new_run() {
    let (st, base) = in_memory().await;
    let from = set(&base, "s", hourly(json!({"overlap": "cancel_previous"}))).await;
    let first = next_hour(from);
    schedule::fire_due(&st, first).await;
    let (_, view) = get(&base, "/v1/schedules/s").await;
    let first_id = view["last_task_id"].as_str().unwrap().to_owned();

    let fired = schedule::fire_due(&st, first + HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Started]);
    let (_, old) = get(&base, &format!("/v1/tasks/{first_id}")).await;
    assert_eq!(old["state"], "cancelled");
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert_ne!(view["last_task_id"].as_str(), Some(first_id.as_str()));
}

#[tokio::test]
async fn overlap_queue_lines_runs_up_behind_one_key() {
    let (st, base) = in_memory().await;
    let from = set(&base, "s", hourly(json!({"overlap": "queue"}))).await;
    let first = next_hour(from);
    schedule::fire_due(&st, first).await;
    let fired = schedule::fire_due(&st, first + HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Started]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    let (_, task) = get(
        &base,
        &format!("/v1/tasks/{}", view["last_task_id"].as_str().unwrap()),
    )
    .await;
    assert_eq!(task["concurrency_key"], "schedule:s");
}

#[tokio::test]
async fn catch_up_after_downtime_follows_each_policy() {
    let (st, base) = in_memory().await;
    let mut from = 0;
    for policy in ["skip", "once", "all"] {
        from = set(
            &base,
            policy,
            hourly(json!({"catch_up": policy, "overlap": "queue"})),
        )
        .await;
    }
    // Down from the first run until 20 minutes past the fifth.
    let back = next_hour(from) + 4 * HOUR + 20 * MIN;
    let fired = schedule::fire_due(&st, back).await;

    let skip = outcomes_of(&fired, "skip");
    assert_eq!(
        (
            count(&skip, Outcome::Started),
            count(&skip, Outcome::Missed)
        ),
        (0, 5)
    );
    let once = outcomes_of(&fired, "once");
    assert_eq!(
        (
            count(&once, Outcome::Started),
            count(&once, Outcome::Missed)
        ),
        (1, 4)
    );
    let all = outcomes_of(&fired, "all");
    assert_eq!(
        (count(&all, Outcome::Started), count(&all, Outcome::Missed)),
        (5, 0)
    );

    let (_, view) = get(&base, "/v1/schedules/once").await;
    assert_eq!(
        view["last_run_at_ms"],
        next_hour(from) + 4 * HOUR,
        "the latest one"
    );
    let text = reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        text.contains(r#"lightkeel_schedule_runs_total{outcome="missed",schedule="skip"} 5"#),
        "{text}"
    );
}

#[tokio::test]
async fn caught_up_runs_overlap_each_other_too() {
    let (st, base) = in_memory().await;
    let from = set(
        &base,
        "s",
        hourly(json!({"catch_up": "all", "overlap": "skip"})),
    )
    .await;
    // Three runs came due while down. No worker runs them: the first is still queued.
    let fired = schedule::fire_due(&st, next_hour(from) + 2 * HOUR + 10 * MIN).await;
    assert_eq!(
        outcomes_of(&fired, "s"),
        [
            Outcome::Started,
            Outcome::SkippedOverlap,
            Outcome::SkippedOverlap
        ]
    );
}

#[tokio::test]
async fn the_leader_starts_runs_on_its_own_clock() {
    let (st, base) = in_memory().await;
    set(
        &base,
        "every-second",
        json!({"cron": "* * * * * *", "overlap": "queue", "task": {"queue": "q"}}),
    )
    .await;
    let runner = tokio::spawn(schedule::run(Arc::clone(&st)));
    let started = Instant::now();
    let mut view = Value::Null;
    while started.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        view = get(&base, "/v1/schedules/every-second").await.1;
        if view.get("last_task_id").is_some() {
            break;
        }
    }
    runner.abort();
    let id = view["last_task_id"].as_str().expect("a run started");
    assert_eq!(get(&base, &format!("/v1/tasks/{id}")).await.0, 200);
}

#[tokio::test]
async fn a_paused_schedule_skips_its_runs_and_does_not_catch_them_up() {
    let (st, base) = in_memory().await;
    let from = set(
        &base,
        "s",
        hourly(json!({"paused": true, "catch_up": "all"})),
    )
    .await;
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert!(view.get("next_run_at_ms").is_none(), "{view}");
    let fired = schedule::fire_due(&st, next_hour(from) + 2 * HOUR).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Paused; 3]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert!(view.get("last_task_id").is_none());
    assert_eq!(view["handled_until_ms"], next_hour(from) + 2 * HOUR);
}

#[tokio::test]
async fn a_paused_schedule_counts_late_runs_as_paused_too() {
    let (st, base) = in_memory().await;
    let from = set(
        &base,
        "s",
        hourly(json!({"paused": true, "catch_up": "skip"})),
    )
    .await;
    let fired = schedule::fire_due(&st, next_hour(from) + 2 * HOUR + 10 * MIN).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Paused; 3]);
}

#[tokio::test]
async fn overlap_policies_see_a_previous_run_that_waits_in_the_store() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    // One waiting task per queue in memory: a filler takes the slot, so runs wait in the store.
    let (st, base) = on_postgres_paged(&url, 1).await;
    let (status, _) = send(
        reqwest::Method::POST,
        format!("{base}/v1/tasks"),
        Some(json!({"queue": "reports"})),
    )
    .await;
    assert_eq!(status, 201);
    let from = set(
        &base,
        "cancel",
        hourly(json!({"overlap": "cancel_previous"})),
    )
    .await;
    set(&base, "skip", hourly(json!({"overlap": "skip"}))).await;
    let first = next_hour(from);
    schedule::fire_due(&st, first).await;
    st.flush().await.unwrap();
    let first_id = |name: &'static str| {
        let base = base.clone();
        async move {
            get(&base, &format!("/v1/schedules/{name}")).await.1["last_task_id"]
                .as_str()
                .unwrap()
                .to_owned()
        }
    };
    let (cancel_first, skip_first) = (first_id("cancel").await, first_id("skip").await);
    assert!(
        st.run(|inner, _| inner.sched.get(cancel_first.parse().unwrap()))
            .is_none(),
        "the first run waits in the store, not in memory"
    );

    let fired = schedule::fire_due(&st, first + HOUR).await;
    assert_eq!(outcomes_of(&fired, "skip"), [Outcome::SkippedOverlap]);
    assert_eq!(outcomes_of(&fired, "cancel"), [Outcome::Started]);
    let (_, old) = get(&base, &format!("/v1/tasks/{cancel_first}")).await;
    assert_eq!(old["state"], "cancelled");
    let (_, kept) = get(&base, &format!("/v1/tasks/{skip_first}")).await;
    assert_eq!(kept["state"], "queued");
}

#[tokio::test]
async fn a_run_refused_by_its_queue_is_counted_and_passed_over() {
    let (st, base) = in_memory().await;
    let from = set(&base, "s", hourly(json!({}))).await;
    let (status, _) = send(
        reqwest::Method::POST,
        format!("{base}/v1/queues/reports/drain"),
        Some(json!({"actor": "test"})),
    )
    .await;
    assert_eq!(status, 200);
    let fired = schedule::fire_due(&st, next_hour(from)).await;
    assert_eq!(outcomes_of(&fired, "s"), [Outcome::Refused]);
    let (_, view) = get(&base, "/v1/schedules/s").await;
    assert_eq!(view["handled_until_ms"], next_hour(from));
}

#[tokio::test]
async fn schedules_and_their_progress_survive_a_restart() {
    let Some(url) = fresh_db().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let (st, base) = on_postgres(&url).await;
    let from = set(
        &base,
        "all",
        hourly(json!({"catch_up": "all", "overlap": "queue"})),
    )
    .await;
    set(
        &base,
        "once",
        hourly(json!({"catch_up": "once", "overlap": "queue"})),
    )
    .await;
    let first = next_hour(from);
    let fired = schedule::fire_due(&st, first).await;
    assert_eq!(outcomes_of(&fired, "all"), [Outcome::Started]);
    let (_, before) = get(&base, "/v1/schedules/all").await;
    st.flush().await.unwrap();
    drop(st);

    // A new orchestrator: the schedules, their progress and the runs are all back.
    let (st, base) = on_postgres(&url).await;
    let (_, after) = get(&base, "/v1/schedules/all").await;
    assert_eq!(after, before);
    let run = after["last_task_id"].as_str().unwrap();
    assert_eq!(get(&base, &format!("/v1/tasks/{run}")).await.0, 200);
    assert!(
        schedule::fire_due(&st, first + 500).await.is_empty(),
        "the run is not started again"
    );

    // Three hours down: each policy catches up its own way.
    let fired = schedule::fire_due(&st, first + 3 * HOUR + 10 * MIN).await;
    assert_eq!(outcomes_of(&fired, "all"), [Outcome::Started; 3]);
    let once = outcomes_of(&fired, "once");
    assert_eq!(
        (
            count(&once, Outcome::Started),
            count(&once, Outcome::Missed)
        ),
        (1, 2)
    );
    st.flush().await.unwrap();
    drop(st);

    let (_, base) = on_postgres(&url).await;
    let (_, view) = get(&base, "/v1/schedules/all").await;
    assert_eq!(view["last_run_at_ms"], first + 3 * HOUR);
}

#[tokio::test]
async fn the_rust_sdk_sets_reads_lists_and_deletes_a_schedule() {
    use lightkeel_core::{CatchUp, Overlap, ScheduleConfig, SubmitRequest};
    let (_st, base) = in_memory().await;
    let client = lightkeel_sdk::Client::new(base).unwrap();
    let config = ScheduleConfig {
        cron: "0 3 * * *".into(),
        time_zone: "Europe/Berlin".into(),
        task: SubmitRequest {
            queue: "reports".into(),
            payload: json!({"report": "daily"}),
            ..SubmitRequest::default()
        },
        catch_up: CatchUp::All,
        overlap: Overlap::CancelPrevious,
        key: Some("{name}-{date}".into()),
        paused: false,
    };
    let set = client.put_schedule("nightly", &config).await.unwrap();
    assert_eq!(set.config, config);
    assert!(set.next_run_at_ms.is_some());
    assert_eq!(client.schedule("nightly").await.unwrap(), set);
    assert_eq!(
        client.schedules().await.unwrap(),
        std::slice::from_ref(&set)
    );
    assert_eq!(client.delete_schedule("nightly").await.unwrap(), set);
    let gone = client.schedule("nightly").await.unwrap_err();
    assert!(matches!(gone, lightkeel_sdk::ClientError::Api { status, .. } if status == 404));
}
