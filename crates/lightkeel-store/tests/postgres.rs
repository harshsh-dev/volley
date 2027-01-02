//! Integration tests against a real PostgreSQL. Skipped unless `DATABASE_URL` is set, e.g.
//! `DATABASE_URL=postgres://lightkeel:lightkeel@localhost:5432/lightkeel cargo test -p lightkeel-store`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, Instant};

use lightkeel_core::{
    BlockSpec, BlockState, CatchUp, LimitMode, Outcome, Overlap, ParallelSpec, QueueConfig,
    RateLimit, ResourceConfig, Schedule, ScheduleConfig, Scheduler, Step, SubmitRequest, TaskState,
};
use lightkeel_store::{PgStore, Store, StoreError, coalesce};
use serde_json::json;
use sqlx::Connection;

/// Creates a throwaway database and returns a store connected to it.
async fn fresh_store() -> Option<PgStore> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("lightkeel_test_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').map_or(url.as_str(), |(b, _)| b);
    Some(
        PgStore::connect(&format!("{base}/{name}"), 4)
            .await
            .unwrap(),
    )
}

fn req(key: Option<&str>) -> SubmitRequest {
    SubmitRequest {
        queue: "q".into(),
        payload: json!({"hello": "world"}),
        concurrency_key: key.map(Into::into),
        idempotency_key: None,
        ..SubmitRequest::default()
    }
}

#[tokio::test]
async fn crash_and_restore_round_trip() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 2,
            lease_ms: 60_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let a1 = s.submit(req(Some("a")), now).unwrap().0.id;
    let a2 = s.submit(req(Some("a")), now).unwrap().0.id;
    let b = s.submit(req(None), now).unwrap().0.id;
    let c = s
        .submit(
            SubmitRequest {
                idempotency_key: Some("idem".into()),
                ..req(None)
            },
            now,
        )
        .unwrap()
        .0
        .id;
    let leased = s.poll("q", 10, now);
    let lb = leased.iter().find(|t| t.id == b).unwrap();
    s.complete(
        b,
        lb.lease_token,
        Outcome::Success {
            result: json!({"ok": 1}),
        },
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load().await.unwrap();
    assert_eq!(snap.tasks.len(), 4);
    assert_eq!(snap.queues[0].1.max_running, 2);

    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let done = r.get(b).unwrap();
    assert_eq!(done.state, TaskState::Succeeded);
    assert_eq!(done.result, Some(json!({"ok": 1})));
    assert_eq!(r.get(a1).unwrap().state, TaskState::Running);
    assert_eq!(r.get(a2).unwrap().state, TaskState::Queued);
    // Idempotency survives.
    let (again, created) = r
        .submit(
            SubmitRequest {
                idempotency_key: Some("idem".into()),
                ..req(None)
            },
            now,
        )
        .unwrap();
    assert!(!created);
    assert_eq!(again.id, c);
    // The original lease is still valid after restore.
    let la1 = leased.iter().find(|t| t.id == a1).unwrap();
    r.complete(
        a1,
        la1.lease_token,
        Outcome::Success {
            result: json!(null),
        },
        now,
    )
    .unwrap();
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let states: Vec<(String,)> = sqlx::query_as("SELECT state FROM lightkeel_tasks WHERE id = $1")
        .bind(a1)
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(states[0].0, "succeeded");
}

#[tokio::test]
async fn large_batch_and_deletes() {
    let Some(store) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_millis(1));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 10_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    for _ in 0..5_000 {
        s.submit(req(None), now).unwrap();
    }
    let t0 = Instant::now();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    eprintln!("5,000 inserts in one batch: {:?}", t0.elapsed());

    let leased = s.poll("q", 10_000, now);
    for t in &leased {
        s.complete(
            t.id,
            t.lease_token,
            Outcome::Success { result: json!(1) },
            now,
        )
        .unwrap();
    }
    s.tick(now + Duration::from_secs(1));
    let changes = coalesce(s.drain_changes());
    store.apply(&changes).await.unwrap();
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM lightkeel_tasks")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(n, 0, "finished tasks past retention are deleted");
}

fn block(name: &str) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        ..BlockSpec::default()
    })
}

#[tokio::test]
async fn multi_block_task_resumes_after_restore() {
    let Some(store) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let plan = Step::Sequence(vec![
        block("a"),
        Step::Parallel(ParallelSpec {
            steps: vec![block("b"), block("c")],
            join: lightkeel_core::Join::All,
            on_failure: lightkeel_core::OnFailure::FailFast,
        }),
    ]);
    let (task, _) = s
        .submit(
            SubmitRequest {
                queue: "q".into(),
                payload: json!({"input": 1}),
                idempotency_key: Some("t1".into()),
                plan: Some(plan),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap();
    let a = s.poll("q", 10, now).pop().unwrap();
    s.complete(
        a.id,
        a.lease_token,
        Outcome::Success { result: json!("A") },
        now,
    )
    .unwrap();
    let bc = s.poll("q", 10, now);
    assert_eq!(bc.len(), 2);
    s.checkpoint(
        bc[0].id,
        bc[0].lease_token,
        "half",
        json!({"done": 50}),
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    drop(s);

    let snap = store.load().await.unwrap();
    assert_eq!(snap.graphs.len(), 1);
    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let view = r.get(task.id).unwrap();
    let states: Vec<_> = view.blocks.unwrap().iter().map(|b| b.state).collect();
    assert_eq!(
        states,
        [
            BlockState::Succeeded,
            BlockState::Active,
            BlockState::Active
        ]
    );
    let b = r.get(bc[0].id).unwrap();
    assert_eq!(b.checkpoints[0].output, json!({"done": 50}));

    // Leases survive the restore; finish both branches with the original workers.
    for t in &bc {
        r.complete(
            t.id,
            t.lease_token,
            Outcome::Success {
                result: json!(t.block),
            },
            now,
        )
        .unwrap();
    }
    assert_eq!(r.get(task.id).unwrap().state, TaskState::Succeeded);
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let (state,): (String,) =
        sqlx::query_as("SELECT state FROM lightkeel_task_graphs WHERE id = $1")
            .bind(task.id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(state, "succeeded");

    // Idempotency of multi-block tasks survives a restart too.
    let snap = store.load().await.unwrap();
    let mut r2 = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let (again, created) = r2
        .submit(
            SubmitRequest {
                queue: "q".into(),
                idempotency_key: Some("t1".into()),
                plan: Some(block("x")),
                ..SubmitRequest::default()
            },
            now,
        )
        .unwrap();
    assert!(!created);
    assert_eq!(again.id, task.id);
}

#[tokio::test]
async fn a_decided_task_keeps_its_key_across_a_restart() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let [t1, t2] = [(); 2].map(|()| {
        let req = SubmitRequest {
            plan: Some(Step::parallel([Step::block("x"), Step::block("y")])),
            ..req(Some("acct"))
        };
        s.submit(req, now).unwrap().0.id
    });
    let leased = s.poll("q", 10, now);
    assert_eq!(leased.len(), 2, "only the first task runs");
    let fatal = || Outcome::Failure {
        error: "no".into(),
        retryable: false,
    };
    s.complete(leased[0].id, leased[0].lease_token, fatal(), now)
        .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    drop(s); // crash: t1 has failed, but its other block still runs on a worker

    let snap = store.load().await.unwrap();
    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    assert_eq!(r.get(t1).unwrap().state, TaskState::Failed);
    assert_eq!(r.get(t2).unwrap().state, TaskState::Queued);
    assert!(r.poll("q", 10, now).is_empty(), "the key is still held");
    r.complete(leased[1].id, leased[1].lease_token, fatal(), now)
        .unwrap();
    let next = r.poll("q", 10, now);
    assert_eq!(next.len(), 2);
    assert!(next.iter().all(|t| t.parent_id == Some(t2)));
}

async fn connect_again(store: &PgStore) -> PgStore {
    let opts = store.pool().connect_options();
    let base = std::env::var("DATABASE_URL").unwrap();
    let base = base.rsplit_once('/').unwrap().0;
    PgStore::connect(&format!("{base}/{}", opts.get_database().unwrap()), 4)
        .await
        .unwrap()
}

/// An orchestrator is killed while PostgreSQL commits its last batch. The next one must
/// see that batch, or a resubmitted task would clash with the row forever.
#[tokio::test]
async fn a_new_owner_sees_the_batch_that_was_being_committed() {
    let Some(old) = fresh_store().await else {
        return;
    };
    // Makes the commit itself take a second.
    for sql in [
        "CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$",
        "CREATE CONSTRAINT TRIGGER slow AFTER INSERT ON lightkeel_tasks
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION slow()",
    ] {
        sqlx::query(sql).execute(old.pool()).await.unwrap();
    }
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let id = s.submit(req(None), now).unwrap().0.id;
    let changes = s.drain_changes();
    let writer = old.clone();
    let write = tokio::spawn(async move { writer.apply(&changes).await });
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!write.is_finished(), "still committing");
    write.abort();

    let snap = connect_again(&old).await.load().await.unwrap();
    let ids: Vec<_> = snap.tasks.iter().map(|t| t.id).collect();
    assert_eq!(ids, [id]);
}

#[tokio::test]
async fn a_replaced_owner_cannot_write() {
    let Some(old) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.submit(req(None), now).unwrap();
    old.apply(&s.drain_changes()).await.unwrap();

    let new = connect_again(&old).await;
    s.submit(req(None), now).unwrap();
    let changes = s.drain_changes();
    let refused = old.apply(&changes).await;
    assert!(matches!(refused, Err(StoreError::NotOwner)), "{refused:?}");
    assert_eq!(new.load().await.unwrap().tasks.len(), 1);
    new.apply(&changes).await.unwrap();
    assert_eq!(new.load().await.unwrap().tasks.len(), 2);
}

#[tokio::test]
async fn archived_keys_are_found_until_they_expire_and_then_purged() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let rec = |key: &str, graph: bool, expires_at_ms: u64| lightkeel_core::KeyRecord {
        queue: "q".into(),
        key: key.into(),
        graph,
        task_id: uuid::Uuid::new_v4(),
        state: TaskState::Failed,
        attempt: 3,
        max_attempts: 3,
        priority: 7,
        created_at_ms: 1_000,
        finished_at_ms: 2_000,
        expires_at_ms,
    };
    let live = rec("a", false, 10_000);
    let changes = vec![
        lightkeel_core::Change::ArchiveKey(Box::new(rec("a", false, 9_000))),
        lightkeel_core::Change::ArchiveKey(Box::new(live.clone())),
        lightkeel_core::Change::ArchiveKey(Box::new(rec("a", true, 5_000))),
        lightkeel_core::Change::ArchiveKey(Box::new(rec("b", false, 5_000))),
    ];
    let batch = coalesce(changes);
    assert_eq!(batch.len(), 3, "the last record of a key wins");
    store.apply(&batch).await.unwrap();
    // Writing the same batch again is harmless.
    store.apply(&batch).await.unwrap();

    let one = |key: &str, graph: bool| vec![("q".to_owned(), key.to_owned(), graph)];
    let found = store.find_keys(one("a", false), 9_999).await.unwrap();
    assert_eq!(found, vec![live]);
    assert_eq!(
        store.find_keys(one("a", true), 4_000).await.unwrap().len(),
        1
    );
    assert!(
        store
            .find_keys(one("a", true), 5_000)
            .await
            .unwrap()
            .is_empty(),
        "expired"
    );
    let many = vec![
        ("q".to_owned(), "a".to_owned(), false),
        ("q".to_owned(), "b".to_owned(), false),
        ("q".to_owned(), "none".to_owned(), false),
        ("other".to_owned(), "a".to_owned(), false),
    ];
    assert_eq!(
        store.find_keys(many, 0).await.unwrap().len(),
        2,
        "one query, many keys"
    );

    assert_eq!(
        store.purge_keys(6_000, 1).await.unwrap(),
        1,
        "limited batch"
    );
    assert_eq!(store.purge_keys(6_000, 100).await.unwrap(), 1);
    assert_eq!(store.purge_keys(6_000, 100).await.unwrap(), 0);
    assert_eq!(store.find_keys(one("a", false), 0).await.unwrap().len(), 1);
}

/// A throwaway database's URL.
async fn fresh_url() -> Option<String> {
    let url = std::env::var("DATABASE_URL").ok()?;
    let name = format!("lightkeel_test_{}", uuid::Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .unwrap();
    let base = url.rsplit_once('/').map_or(url.as_str(), |(b, _)| b);
    Some(format!("{base}/{name}"))
}

#[tokio::test]
async fn one_leader_at_a_time_and_a_lapsed_one_is_fenced() {
    let Some(url) = fresh_url().await else {
        return;
    };
    let lease = Duration::from_millis(300);
    let mut a = PgStore::standby(&url, 2, "a", lease).await.unwrap();
    let mut b = PgStore::standby(&url, 2, "b", lease).await.unwrap();
    let mut c = PgStore::standby(&url, 2, "c", Duration::from_secs(60))
        .await
        .unwrap();
    let (a_store, mut a_lead) = a.try_lead().await.unwrap().expect("nobody leads yet");
    assert!(b.try_lead().await.unwrap().is_none(), "a leads");
    assert!(a_lead.renew().await.unwrap());
    assert!(b.try_lead().await.unwrap().is_none(), "a renewed");

    // a hangs in the middle of a write, which holds `lightkeel_owner`, and stops renewing.
    let mut hung = a_store.pool().begin().await.unwrap();
    sqlx::query("SELECT epoch FROM lightkeel_owner FOR SHARE")
        .execute(&mut *hung)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let took = Instant::now();
    let (b_store, mut b_lead) = b.try_lead().await.unwrap().expect("a's lease ran out");
    assert!(
        took.elapsed() < Duration::from_secs(1),
        "waited {:?} for the hung write",
        took.elapsed()
    );
    drop(hung); // its session was ended
    assert!(b_lead.epoch() > a_lead.epoch());
    assert!(!a_lead.renew().await.unwrap(), "a learns it was replaced");
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.submit(req(None), Instant::now()).unwrap();
    let changes = s.drain_changes();
    // The first try may meet a connection that the takeover ended.
    let mut refused = a_store.apply(&changes).await;
    if !matches!(refused, Err(StoreError::NotOwner)) {
        refused = a_store.apply(&changes).await;
    }
    assert!(matches!(refused, Err(StoreError::NotOwner)), "{refused:?}");
    b_store.apply(&changes).await.unwrap();

    // Resigning hands over at once, long before the lease would run out. Renewed first: the
    // lease began before b waited out the hung write, so little of it may be left.
    assert!(b_lead.renew().await.unwrap());
    assert!(c.try_lead().await.unwrap().is_none());
    b_lead.resign().await;
    assert!(c.try_lead().await.unwrap().is_some(), "b resigned");
}

#[tokio::test]
async fn racing_standbys_elect_one_leader() {
    let Some(url) = fresh_url().await else {
        return;
    };
    let mut standbys = Vec::new();
    for n in 0..4 {
        standbys.push(
            PgStore::standby(&url, 2, &format!("s{n}"), Duration::from_secs(60))
                .await
                .unwrap(),
        );
    }
    let rounds = standbys.iter_mut().map(|s| s.try_lead());
    let won = futures_join_all(rounds).await;
    assert_eq!(won.into_iter().filter(|w| w.is_some()).count(), 1);
}

async fn futures_join_all<F, T, E>(futures: impl Iterator<Item = F>) -> Vec<T>
where
    F: std::future::Future<Output = Result<T, E>>,
    E: std::fmt::Debug,
{
    let mut out = Vec::new();
    let pending: Vec<_> = futures.map(Box::pin).collect();
    // Polled together on one task, so their round trips interleave.
    let mut pending: Vec<_> = pending.into_iter().map(Some).collect();
    std::future::poll_fn(|cx| {
        let mut all = true;
        for slot in pending.iter_mut() {
            if let Some(f) = slot {
                match f.as_mut().poll(cx) {
                    std::task::Poll::Ready(r) => {
                        out.push(r.unwrap());
                        *slot = None;
                    }
                    std::task::Poll::Pending => all = false,
                }
            }
        }
        if all {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out
}

/// Paging in the store: page-ins by priority and key, a restore that leaves the backlog in
/// the store, claims, live key lookups, and the repair after a page-in whose answer was lost.
#[tokio::test]
async fn paging_round_trip() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            max_running: 100,
            max_per_key: 1,
            lease_ms: 60_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    s.enable_paging(2);
    let mut ids = Vec::new();
    for i in 0..10u8 {
        let r = SubmitRequest {
            priority: if i == 9 { 5 } else { 0 },
            concurrency_key: (i >= 6).then(|| "k".to_owned()),
            idempotency_key: Some(format!("i{i}")),
            ..req(None)
        };
        ids.push(s.submit(r, now).unwrap().0.id);
    }
    assert_eq!(s.task_count(), 2);
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    // Of key "k" (6, 7, 8 and the urgent 9) only the first waits to be loaded: 9 comes
    // after 6 although it is more urgent.
    let req = lightkeel_core::PageRequest {
        queue: "q".into(),
        limit: 100,
        max_per_key: 1,
    };
    let page: Vec<_> = store
        .page_in(req.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|item| match item {
            lightkeel_core::Stored::Task(r) => r.id,
            lightkeel_core::Stored::Graph(r) => r.id,
        })
        .collect();
    assert_eq!(
        page,
        ids[2..7].to_vec(),
        "priority, then seq, one of the key"
    );
    assert!(
        store.page_in(req.clone()).await.unwrap().is_empty(),
        "taken"
    );

    // The answer was lost: memory holds only the first two. Repair releases the rest.
    let released = store
        .unpage("q".into(), ids[..2].to_vec(), s.last_submit_seq())
        .await
        .unwrap();
    assert_eq!(released, 5);

    // Claims and reads of single tasks; a claimed task is not paged in again.
    let Some(lightkeel_core::Stored::Task(claimed)) = store.claim(ids[9]).await.unwrap() else {
        panic!("not claimed");
    };
    assert_eq!(claimed.id, ids[9]);
    assert!(store.claim(ids[9]).await.unwrap().is_none());
    assert!(store.claim(ids[0]).await.unwrap().is_none(), "in memory");
    assert!(store.fetch(ids[3]).await.unwrap().is_some());
    let live = store
        .find_live(vec![
            ("q".into(), "i4".into(), false),
            ("q".into(), "nope".into(), false),
        ])
        .await
        .unwrap();
    assert_eq!(live.len(), 1);

    // A restore loads what memory held and leaves waiting tasks in the store, counted.
    let snap = store.load_paged().await.unwrap();
    assert!(snap.tasks.is_empty(), "the waiting tasks were all released");
    assert_eq!(snap.paged.iter().map(|p| p.count).sum::<u64>(), 10);
    assert_eq!(snap.max_seq, s.last_submit_seq());
}

#[tokio::test]
async fn rate_limits_survive_a_restart() -> Result<(), Box<dyn std::error::Error>> {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return Ok(());
    };
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let resource = ResourceConfig {
        limit: Some(RateLimit {
            rate_per_sec: 100,
            burst: 10,
        }),
        mode: LimitMode::PerCall,
        max_in_flight: Some(5),
        breaker: Some(lightkeel_core::BreakerConfig {
            failure_percent: 50,
            window_ms: 10_000,
            min_calls: 4,
            open_ms: 2_000,
        }),
    };
    let queue = QueueConfig {
        rate_limit: Some(RateLimit {
            rate_per_sec: 5,
            burst: 1,
        }),
        resource: Some("stripe".into()),
        ..QueueConfig::default()
    };
    s.configure_resource("stripe", resource)?;
    s.configure_queue("q", queue.clone())?;
    store.apply(&coalesce(s.drain_changes())).await?;

    for snapshot in [store.load().await?, store.load_paged().await?] {
        assert_eq!(snapshot.resources, [("stripe".to_owned(), resource)]);
        assert_eq!(snapshot.queues, [("q".to_owned(), queue.clone())]);
    }
    Ok(())
}

fn nightly(handled_until_ms: u64) -> Schedule {
    Schedule {
        config: ScheduleConfig {
            cron: "0 3 * * *".into(),
            time_zone: "Europe/Berlin".into(),
            task: req(None),
            catch_up: CatchUp::All,
            overlap: Overlap::Queue,
            key: Some("{name}-{date}".into()),
            paused: false,
        },
        handled_until_ms,
        last_task: None,
        last_run_ms: None,
    }
}

#[tokio::test]
async fn a_schedule_and_its_run_survive_a_restart_together()
-> Result<(), Box<dyn std::error::Error>> {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return Ok(());
    };
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.put_schedule("nightly", nightly(1_000))?;
    s.put_schedule("hourly", nightly(1_000))?;
    store.apply(&coalesce(s.drain_changes())).await?;

    // A run: its task and the schedule's progress in one batch.
    let (task, _) = s.submit(req(None), Instant::now())?;
    let mut ran = nightly(2_000);
    ran.last_task = Some(task.id);
    ran.last_run_ms = Some(2_000);
    s.put_schedule("nightly", ran.clone())?;
    s.delete_schedule("hourly");
    store.apply(&coalesce(s.drain_changes())).await?;

    let loaded = store.load().await?;
    assert_eq!(loaded.schedules, [("nightly".to_owned(), ran.clone())]);
    assert!(loaded.tasks.iter().any(|t| t.id == task.id));
    // Paged: the waiting run stays in the store, counted.
    let paged = store.load_paged().await?;
    assert_eq!(paged.schedules, [("nightly".to_owned(), ran)]);
    assert_eq!(paged.paged.iter().map(|p| p.count).sum::<u64>(), 1);
    Ok(())
}

#[test]
fn coalesce_keeps_the_last_change_of_a_schedule() {
    use lightkeel_core::Change;
    let set = |n| Change::UpsertSchedule {
        name: "nightly".into(),
        schedule: Box::new(nightly(n)),
    };
    assert_eq!(coalesce(vec![set(1), set(2)]), [set(2)]);
    assert_eq!(
        coalesce(vec![set(1), Change::DeleteSchedule("nightly".into())]),
        [Change::DeleteSchedule("nightly".into())]
    );
    assert_eq!(
        coalesce(vec![Change::DeleteSchedule("nightly".into()), set(3)]),
        [set(3)]
    );
}

#[tokio::test]
async fn a_write_stuck_on_a_lock_fails_after_the_write_timeout() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let store = store.write_timeout(Duration::from_millis(300));
    let queue = |max_running| lightkeel_core::Change::UpsertQueue {
        name: "q".into(),
        config: QueueConfig {
            max_running,
            ..QueueConfig::default()
        },
    };
    store.apply(&[queue(1)]).await.unwrap();

    // Another session holds the queue's row.
    let mut other = store.pool().acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *other).await.unwrap();
    sqlx::query("SELECT 1 FROM lightkeel_queues WHERE name = 'q' FOR UPDATE")
        .execute(&mut *other)
        .await
        .unwrap();

    // The writer gives up instead of waiting for ever, and can retry.
    let started = Instant::now();
    let stuck = tokio::time::timeout(Duration::from_secs(10), store.apply(&[queue(2)])).await;
    let err = stuck.expect("the write hung").unwrap_err();
    assert!(matches!(err, StoreError::Database(_)), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5));

    sqlx::query("ROLLBACK").execute(&mut *other).await.unwrap();
    drop(other);
    store.apply(&[queue(2)]).await.unwrap();
    let snap = store.load().await.unwrap();
    assert_eq!(snap.queues[0].1.max_running, 2);
}

#[tokio::test]
async fn a_retried_write_stores_an_audit_entry_once() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let entry = lightkeel_core::AuditEntry {
        entry_id: uuid::Uuid::new_v4(),
        at_ms: 1,
        actor: "ops".into(),
        action: lightkeel_core::QueueAction::Pause,
        queue: "q".into(),
        reason: None,
        paused: true,
        reject_submits: false,
    };
    let batch = [lightkeel_core::Change::Audit(Box::new(entry.clone()))];
    // The first commit's answer was lost, so the writer sends the batch again.
    store.apply(&batch).await.unwrap();
    store.apply(&batch).await.unwrap();
    let query = lightkeel_store::AuditQuery {
        queue: None,
        before: None,
        limit: 10,
    };
    assert_eq!(store.audit_log(query.clone()).await.unwrap().len(), 1);

    // Another action, even an identical one, is its own entry.
    let again = lightkeel_core::Change::Audit(Box::new(lightkeel_core::AuditEntry {
        entry_id: uuid::Uuid::new_v4(),
        ..entry
    }));
    store.apply(&[again]).await.unwrap();
    assert_eq!(store.audit_log(query).await.unwrap().len(), 2);
}

/// A parent's groups of children and each child's link survive a restart, and a parent that
/// was woken after waiting for its children (queued again, attempt back to 0) is never
/// mistaken for a task that has not started: paging keeps it in memory.
#[tokio::test]
async fn children_and_their_parent_survive_a_restart() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "q",
        QueueConfig {
            lease_ms: 60_000,
            ..QueueConfig::default()
        },
    )
    .unwrap();
    s.enable_paging(1);
    let parent = s.submit(req(None), now).unwrap().0.id;
    let p = s.poll("q", 1, now).pop().unwrap();
    let ack = s
        .spawn(
            parent,
            lightkeel_core::SpawnRequest {
                lease_token: p.lease_token,
                group: "rows".into(),
                start: 0,
                children: vec![req(None), req(None), req(None)],
                on_parent_close: lightkeel_core::ParentClose::Abandon,
            },
            now,
        )
        .unwrap();
    s.await_children(
        parent,
        p.lease_token,
        "rows",
        lightkeel_core::Join::AtLeast(1),
        lightkeel_core::OnFailure::FailFast,
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    // A child in memory succeeds: the join is met and the parent is queued again.
    let child = s.poll("q", 1, now).pop().unwrap();
    s.complete(
        child.id,
        child.lease_token,
        Outcome::Success { result: json!(1) },
        now,
    )
    .unwrap();
    assert_eq!(s.get(parent).unwrap().state, TaskState::Queued);
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load_paged().await.unwrap();
    let rec = snap.tasks.iter().find(|r| r.id == parent).unwrap();
    assert_eq!((rec.state, rec.attempt), (TaskState::Queued, 0));
    let g = &rec.children[0];
    assert_eq!((g.name.as_str(), g.spawned, g.succeeded), ("rows", 3, 1));
    assert_eq!(g.outcome, Some(lightkeel_core::NodeStatus::Succeeded));
    assert_eq!(g.on_parent_close, lightkeel_core::ParentClose::Abandon);
    let linked = snap.tasks.iter().find(|r| r.id == child.id).unwrap();
    let link = linked.spawned_by.as_ref().unwrap();
    assert_eq!(
        (link.parent, link.index),
        (
            parent,
            ack.ids.iter().position(|i| *i == child.id).unwrap() as u32
        )
    );
    // A child still waiting in the store keeps its link.
    let Some(lightkeel_core::Stored::Task(other)) = store.fetch(ack.ids[2]).await.unwrap() else {
        panic!("child missing");
    };
    assert_eq!(other.spawned_by.unwrap().group, "rows");
}

#[tokio::test]
async fn signals_and_waits_survive_a_restart() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let signal = |id: &str| lightkeel_core::SignalRequest {
        id: id.into(),
        name: "go".into(),
        payload: json!({"n": id}),
    };
    // A task waits for `go`, and has one `later` pending.
    let plain = s.submit(req(None), now).unwrap().0.id;
    let t = s.poll("q", 1, now).pop().unwrap();
    let wait = lightkeel_core::AwaitSignalRequest {
        lease_token: t.lease_token,
        name: "step".into(),
        signal: "go".into(),
        timeout_ms: 60_000,
    };
    assert!(s.await_signal(plain, &wait, now).unwrap().waiting);
    let mut later = signal("l1");
    later.name = "later".into();
    s.signal(plain, later, now).unwrap();
    // A task with a plan holds a signal for its blocks.
    let mut with_plan = req(None);
    with_plan.plan = Some(Step::Block(BlockSpec {
        name: "a".into(),
        ..BlockSpec::default()
    }));
    let graph = s.submit(with_plan, now).unwrap().0.id;
    s.signal(graph, signal("g1"), now).unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load().await.unwrap();
    let mut s = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    let view = s.get(plain).unwrap();
    assert_eq!(view.state, TaskState::Sleeping);
    assert_eq!(view.awaiting_signal.as_deref(), Some("go"));
    assert_eq!(view.signals[0].id, "l1");
    assert_eq!(s.get(graph).unwrap().signals[0].payload, json!({"n": "g1"}));
    // Ids are remembered, and the wait wakes when its signal comes.
    assert!(!s.signal(graph, signal("g1"), now).unwrap().accepted);
    s.signal(plain, signal("p1"), now).unwrap();
    assert_eq!(s.get(plain).unwrap().state, TaskState::Queued);
    let t = s
        .poll("q", 2, now)
        .into_iter()
        .find(|t| t.id == plain)
        .unwrap();
    let wait = lightkeel_core::AwaitSignalRequest {
        lease_token: t.lease_token,
        ..wait
    };
    let ack = s.await_signal(plain, &wait, now).unwrap();
    assert_eq!(ack.signal.unwrap().id, "p1");
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    let snap = store.load().await.unwrap();
    let rec = snap.tasks.iter().find(|r| r.id == plain).unwrap();
    let signals = rec.signals.as_ref().unwrap();
    assert_eq!(signals.inbox.delivered, ["p1"]);
    assert!(signals.wait.is_none());
    assert_eq!(rec.checkpoints[0].output["signal"]["id"], "p1");
}

#[tokio::test]
async fn a_task_created_and_removed_in_one_batch_is_listed_once_as_finished() {
    let Some(store) = fresh_store().await else {
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_millis(1));
    let mut labelled = req(None);
    labelled.labels.insert("customer".into(), "acme".into());
    let id = s.submit(labelled, now).unwrap().0.id;
    let leased = s.poll("q", 1, now);
    s.complete(
        id,
        leased[0].lease_token,
        Outcome::Success { result: json!(1) },
        now,
    )
    .unwrap();
    s.tick(now + Duration::from_secs(1));
    // Listed at submit and again at removal: both rows go into the one write.
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let listed = store
        .tasks(lightkeel_store::TaskQuery {
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    let t = &listed[0];
    assert_eq!((t.id, t.state), (id, TaskState::Succeeded));
    assert_eq!(t.labels.get("customer").map(String::as_str), Some("acme"));
    assert!(t.finished_at_ms.is_some());
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM lightkeel_tasks")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(n, 0, "the task itself is removed");
}

/// A retry that waits for its timed-out attempt to stop keeps waiting after a restart, for
/// the same time, and the worker's word still ends the wait. The queue's choice to overlap
/// attempts is kept too.
#[tokio::test]
async fn a_wait_for_an_attempt_to_stop_survives_a_restart() {
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let ms = |n| now + Duration::from_millis(n);
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    let config = |overlap_attempts| QueueConfig {
        lease_ms: 5_000,
        retry_backoff_ms: 10,
        overlap_attempts,
        ..QueueConfig::default()
    };
    s.configure_queue("q", config(false)).unwrap();
    s.configure_queue("overlapping", config(true)).unwrap();
    let timed = SubmitRequest {
        timeout_ms: Some(100),
        max_attempts: Some(2),
        ..req(None)
    };
    let id = s.submit(timed, now).unwrap().0.id;
    let lease = s.poll("q", 1, now).pop().unwrap();
    s.tick(ms(100));
    assert!(s.get(id).unwrap().stopping);
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let stored: (Option<serde_json::Value>,) =
        sqlx::query_as("SELECT stopping FROM lightkeel_tasks WHERE id = $1")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    let stored = stored.0.expect("the wait is stored");
    assert_eq!(stored["lease_token"], json!(lease.lease_token));

    let restore = || async {
        let snap = store.load().await.unwrap();
        let overlap = snap
            .queues
            .iter()
            .find(|(name, _)| name == "overlapping")
            .map(|(_, c)| c.overlap_attempts);
        assert_eq!(overlap, Some(true));
        Scheduler::restore(
            QueueConfig::default(),
            Duration::from_secs(60),
            snap.queues,
            snap.tasks,
            snap.graphs,
            Instant::now(),
        )
        .unwrap()
    };
    let mut r = restore().await;
    let v = r.get(id).unwrap();
    assert_eq!(v.state, TaskState::RetryWait);
    assert!(v.stopping);
    r.tick(Instant::now() + Duration::from_millis(1_000));
    assert!(r.poll("q", 1, Instant::now()).is_empty(), "still waiting");

    // The worker's word ends it, and the end is stored.
    r.stopped(id, lease.lease_token, Instant::now()).unwrap();
    assert!(!r.get(id).unwrap().stopping);
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let stored: (Option<serde_json::Value>,) =
        sqlx::query_as("SELECT stopping FROM lightkeel_tasks WHERE id = $1")
            .bind(id)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(stored.0, None);
    let mut r = restore().await;
    assert!(!r.get(id).unwrap().stopping);
    let later = Instant::now() + Duration::from_millis(50);
    r.tick(later);
    assert_eq!(r.poll("q", 1, later).pop().unwrap().attempt, 2);
}

/// Every field of a ledger entry survives a restart; an expired one is deleted.
#[tokio::test]
async fn the_side_effect_ledger_round_trip() {
    use lightkeel_core::{EffectOutcome, EffectState};
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.set_effect_retention(Duration::from_secs(5));
    let id = s.submit(req(None), now).unwrap().0.id;
    let lease = s.poll("q", 1, now).pop().unwrap();
    let t = lease.lease_token;
    for key in ["begun", "sent", "paid", "refused"] {
        s.effect_begin(id, t, "bank", key, now).unwrap();
    }
    for key in ["sent", "paid", "refused"] {
        s.effect_sending(id, t, "bank", key, now).unwrap();
    }
    s.effect_decide(
        id,
        t,
        "bank",
        "paid",
        EffectOutcome::new(EffectState::Confirmed, Some(json!({"ref": "p-1"}))),
        now,
    )
    .unwrap();
    s.effect_decide(
        id,
        t,
        "bank",
        "refused",
        EffectOutcome::new(EffectState::Rejected, None),
        now,
    )
    .unwrap();
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load().await.unwrap();
    assert_eq!(snap.effects.len(), 4);
    for e in &snap.effects {
        assert_eq!(Some(e), s.effect(&e.resource, &e.key).as_ref(), "{}", e.key);
    }
    let paged = store.load_paged().await.unwrap();
    assert_eq!(paged.effects.len(), 4, "also when paging");

    // Past their retention, all but the unknown one are dropped, in the store too.
    s.tick(now + Duration::from_secs(6));
    store.apply(&coalesce(s.drain_changes())).await.unwrap();
    let left: Vec<(String, String)> =
        sqlx::query_as("SELECT key, state FROM lightkeel_effects ORDER BY key")
            .fetch_all(store.pool())
            .await
            .unwrap();
    assert_eq!(left, [("sent".to_owned(), "sent_unknown".to_owned())]);
}

#[tokio::test]
async fn waits_for_unknown_outcomes_and_their_verification_survive_a_restart() {
    use lightkeel_core::{ReconcileRequest, TaskState, Verdict, Verifies};
    let Some(store) = fresh_store().await else {
        eprintln!("DATABASE_URL not set; skipping");
        return;
    };
    let now = Instant::now();
    let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
    s.configure_queue(
        "verify",
        QueueConfig {
            verifies: Some(Verifies {
                resource: "bank".into(),
                ..Verifies::default()
            }),
            ..QueueConfig::default()
        },
    )
    .unwrap();
    let verified = s.submit(req(None), now).unwrap().0.id;
    let reconciled = s.submit(req(None), now).unwrap().0.id;
    for (id, resource) in [(verified, "bank"), (reconciled, "mail")] {
        let lease = s.poll("q", 1, now).pop().unwrap();
        assert_eq!(lease.id, id);
        let t = lease.lease_token;
        s.effect_begin(id, t, resource, "k", now).unwrap();
        s.effect_sending(id, t, resource, "k", now).unwrap();
        assert!(s.effect_await(id, t, resource, "k", now).unwrap().waiting);
    }
    store.apply(&coalesce(s.drain_changes())).await.unwrap();

    let snap = store.load().await.unwrap();
    let bank = snap.effects.iter().find(|e| e.resource == "bank").unwrap();
    let verifier = bank.verify_task_id.unwrap();
    assert!(!bank.needs_reconciliation);
    assert!(
        snap.effects
            .iter()
            .any(|e| e.resource == "mail" && e.needs_reconciliation)
    );
    let mut r = Scheduler::restore(
        QueueConfig::default(),
        Duration::from_secs(60),
        snap.queues,
        snap.tasks,
        snap.graphs,
        now,
    )
    .unwrap();
    for e in snap.effects {
        r.restore_effect(e);
    }
    r.resume_effect_waits(now);
    assert_eq!(r.get(verified).unwrap().state, TaskState::Sleeping);
    assert_eq!(
        r.get(verified).unwrap().awaiting_effect.unwrap().resource,
        "bank"
    );
    assert_eq!(
        r.get(reconciled).unwrap().state,
        TaskState::NeedsReconciliation
    );

    // The verification goes on after the restart; its answer wakes the task.
    let v = r.poll("verify", 1, now).pop().unwrap();
    assert_eq!(v.id, verifier);
    r.complete(
        v.id,
        v.lease_token,
        lightkeel_core::Outcome::Success {
            result: json!({"state": "confirmed"}),
        },
        now,
    )
    .unwrap();
    assert_eq!(r.get(verified).unwrap().state, TaskState::Queued);
    // The reconciliation is recorded in the audit log.
    r.reconcile(
        reconciled,
        ReconcileRequest {
            outcome: Verdict::Confirmed,
            value: None,
            reason: Some("sent, says the mail log".into()),
        },
        "ana",
        now,
    )
    .unwrap();
    store.apply(&coalesce(r.drain_changes())).await.unwrap();
    let audit = store
        .audit_log(lightkeel_store::AuditQuery {
            queue: Some("q".into()),
            before: None,
            limit: 10,
        })
        .await
        .unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(
        audit[0].entry.action,
        lightkeel_core::QueueAction::Reconcile
    );
    let snap = store.load().await.unwrap();
    assert!(
        snap.effects
            .iter()
            .all(|e| e.state == lightkeel_core::EffectState::Confirmed)
    );
    assert!(snap.tasks.iter().all(|t| t.awaiting_effect.is_none()));
}
