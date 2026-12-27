use std::time::{Duration, Instant};

use serde_json::json;

use crate::{
    CatchUp, Change, Error, Overlap, QueueConfig, Schedule, ScheduleConfig, Scheduler,
    SubmitRequest,
};

fn scheduler() -> Scheduler {
    Scheduler::new(QueueConfig::default(), Duration::from_secs(60))
}

fn schedule(queue: &str) -> Schedule {
    Schedule {
        config: ScheduleConfig {
            cron: "0 3 * * *".into(),
            time_zone: "UTC".into(),
            task: SubmitRequest {
                queue: queue.into(),
                payload: json!({"report": "daily"}),
                ..SubmitRequest::default()
            },
            catch_up: CatchUp::Once,
            overlap: Overlap::Skip,
            key: None,
            paused: false,
        },
        handled_until_ms: 1_000,
        last_task: None,
        last_run_ms: None,
    }
}

#[test]
fn a_set_schedule_is_persisted_and_listed() -> Result<(), Error> {
    let mut s = scheduler();
    s.put_schedule("nightly", schedule("reports"))?;
    assert_eq!(s.schedule("nightly"), Some(&schedule("reports")));
    assert_eq!(s.schedules().count(), 1);
    let changes = s.drain_changes();
    assert_eq!(
        changes,
        vec![Change::UpsertSchedule {
            name: "nightly".into(),
            schedule: Box::new(schedule("reports")),
        }]
    );
    assert!(s.drain_changes().is_empty(), "drained once");
    Ok(())
}

#[test]
fn a_deleted_schedule_is_deleted_from_the_store() -> Result<(), Error> {
    let mut s = scheduler();
    s.put_schedule("nightly", schedule("reports"))?;
    s.drain_changes();
    assert!(s.delete_schedule("nightly"));
    assert!(!s.delete_schedule("nightly"), "gone already");
    assert_eq!(
        s.drain_changes(),
        vec![Change::DeleteSchedule("nightly".into())]
    );
    assert!(s.schedule("nightly").is_none());
    Ok(())
}

#[test]
fn a_schedule_set_then_deleted_in_one_batch_is_only_deleted() -> Result<(), Error> {
    let mut s = scheduler();
    s.put_schedule("nightly", schedule("reports"))?;
    s.delete_schedule("nightly");
    assert_eq!(
        s.drain_changes(),
        vec![Change::DeleteSchedule("nightly".into())]
    );
    Ok(())
}

#[test]
fn a_run_and_its_schedule_go_to_the_store_together() -> Result<(), Error> {
    let mut s = scheduler();
    s.put_schedule("nightly", schedule("reports"))?;
    s.drain_changes();
    let (task, _) = s.submit(schedule("reports").config.task, Instant::now())?;
    let mut ran = schedule("reports");
    ran.last_task = Some(task.id);
    s.put_schedule("nightly", ran)?;
    let changes = s.drain_changes();
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, Change::UpsertSchedule { .. }))
    );
    assert!(
        changes
            .iter()
            .any(|c| matches!(c, Change::UpsertTask(r) if r.id == task.id))
    );
    Ok(())
}

#[test]
fn a_schedule_whose_task_submit_would_refuse_is_refused() {
    let mut s = scheduler();
    let mut bad_queue = schedule("no spaces");
    bad_queue.config.task.queue = "no spaces".into();
    assert!(matches!(
        s.put_schedule("nightly", bad_queue),
        Err(Error::Invalid(_))
    ));
    let mut no_plan = schedule("reports");
    no_plan.config.task.on_failure =
        serde_json::from_value(json!({"block": {"name": "cleanup"}})).ok();
    assert!(no_plan.config.task.on_failure.is_some());
    assert!(matches!(
        s.put_schedule("nightly", no_plan),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        s.put_schedule("", schedule("reports")),
        Err(Error::Invalid(_))
    ));
    assert!(s.drain_changes().is_empty());
}

#[test]
fn a_restored_schedule_is_not_written_again() {
    let mut s = scheduler();
    s.restore_schedule("nightly".into(), schedule("reports"));
    assert!(s.schedule("nightly").is_some());
    assert!(s.drain_changes().is_empty());
}

#[test]
fn a_schedule_config_takes_defaults() -> Result<(), serde_json::Error> {
    let config: ScheduleConfig =
        serde_json::from_value(json!({"cron": "*/5 * * * *", "task": {"queue": "q"}}))?;
    assert_eq!(config.time_zone, "UTC");
    assert_eq!(config.catch_up, CatchUp::Once);
    assert_eq!(config.overlap, Overlap::Skip);
    assert!(!config.paused);
    assert!(config.key.is_none());
    let config: ScheduleConfig = serde_json::from_value(json!({
        "cron": "*/5 * * * *", "task": {"queue": "q"},
        "catch_up": "all", "overlap": "cancel_previous"
    }))?;
    assert_eq!(config.catch_up, CatchUp::All);
    assert_eq!(config.overlap, Overlap::CancelPrevious);
    Ok(())
}
