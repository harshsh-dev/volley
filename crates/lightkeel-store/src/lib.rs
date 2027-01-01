//! Durable storage for the orchestrator.
//!
//! The scheduler stays the decision maker; the store keeps a durable copy of every task
//! and queue so the scheduler can be rebuilt after a restart. Changes arrive as full
//! snapshots in order, so applying a batch is idempotent and the latest write wins.

mod election;
mod postgres;

use std::future::Future;

use lightkeel_core::{
    AuditEntry, Change, DeadLetter, GraphRecord, KeyRecord, Labels, PageRequest, PagedCount,
    QueueConfig, ResourceConfig, Schedule, Stored, TaskId, TaskRecord, TaskState, TaskSummary,
};

pub use election::{Leader, Standby};
pub use postgres::{DEFAULT_WRITE_TIMEOUT, PgStore};

/// Everything needed to rebuild the scheduler.
/// Which dead letters of a queue to list, oldest failure first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeadLetterQuery {
    pub queue: String,
    /// Failed at or after (unix ms).
    pub since_ms: Option<u64>,
    /// Failed before (unix ms).
    pub until_ms: Option<u64>,
    /// The error contains this text (case ignored).
    pub error: Option<String>,
    /// Only those replayed (`true`) or never replayed (`false`).
    pub replayed: Option<bool>,
    /// Continue after this one: (failed at, id) of the last one of the previous page.
    pub after: Option<(u64, TaskId)>,
    pub limit: usize,
}

impl DeadLetterQuery {
    /// True if `entry` is one this query lists (`after` and `limit` aside).
    pub fn matches(&self, entry: &DeadLetterEntry) -> bool {
        let d = &entry.letter;
        d.queue == self.queue
            && self.since_ms.is_none_or(|s| d.failed_at_ms >= s)
            && self.until_ms.is_none_or(|u| d.failed_at_ms < u)
            && self.error.as_ref().is_none_or(|e| {
                d.error
                    .as_ref()
                    .is_some_and(|de| de.to_lowercase().contains(&e.to_lowercase()))
            })
            && self.replayed.is_none_or(|r| r == !entry.replays.is_empty())
    }
}

/// Which tasks to list, newest first. Block executions are parts of their task and never
/// listed on their own.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskQuery {
    pub queue: Option<String>,
    /// In one of these states; any state when empty.
    pub states: Vec<TaskState>,
    /// With each of these labels.
    pub labels: Labels,
    /// With an idempotency key that starts with this.
    pub idempotency_prefix: Option<String>,
    /// Created at or after (unix ms).
    pub since_ms: Option<u64>,
    /// Created before (unix ms).
    pub until_ms: Option<u64>,
    /// Continue after this one: (created at, id) of the last one of the previous page.
    pub after: Option<(u64, TaskId)>,
    pub limit: usize,
}

impl TaskQuery {
    /// True if `task` is one this query lists (`after` and `limit` aside).
    pub fn matches(&self, task: &TaskSummary) -> bool {
        self.queue.as_ref().is_none_or(|q| *q == task.queue)
            && (self.states.is_empty() || self.states.contains(&task.state))
            && self
                .labels
                .iter()
                .all(|(k, v)| task.labels.get(k) == Some(v))
            && self.idempotency_prefix.as_ref().is_none_or(|p| {
                task.idempotency_key
                    .as_ref()
                    .is_some_and(|k| k.starts_with(p.as_str()))
            })
            && self.since_ms.is_none_or(|s| task.created_at_ms >= s)
            && self.until_ms.is_none_or(|u| task.created_at_ms < u)
    }
}

/// An audit entry with its number: higher is later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditRecord {
    pub id: u64,
    pub entry: AuditEntry,
}

/// Which audit entries to list, newest first.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditQuery {
    /// Only this queue's.
    pub queue: Option<String>,
    /// Older than this entry (`id` of the last one of the previous page).
    pub before: Option<u64>,
    pub limit: usize,
}

/// A dead letter with its lineage.
#[derive(Debug, Clone, PartialEq)]
pub struct DeadLetterEntry {
    pub letter: DeadLetter,
    /// Replays made of it, oldest first.
    pub replays: Vec<TaskId>,
    /// The task it was replayed from, if it is itself a replay.
    pub replay_of: Option<TaskId>,
}

#[derive(Debug, Default, Clone)]
pub struct Snapshot {
    pub queues: Vec<(String, QueueConfig)>,
    pub resources: Vec<(String, ResourceConfig)>,
    pub schedules: Vec<(String, Schedule)>,
    pub tasks: Vec<TaskRecord>,
    pub graphs: Vec<GraphRecord>,
    /// With [`Store::load_paged`]: waiting tasks left in the store, by queue and priority.
    pub paged: Vec<PagedCount>,
    /// With [`Store::load_paged`]: the latest submit number, loaded or not.
    pub max_seq: u64,
    /// The side-effect ledger.
    pub effects: Vec<lightkeel_core::EffectRecord>,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    #[error("corrupt row for task {id}: {reason}")]
    Corrupt { id: String, reason: String },
    /// Permanent: this store will never write again.
    #[error("another orchestrator has taken over this database")]
    NotOwner,
}

/// Port for durable storage. Implementations must apply a batch atomically.
pub trait Store: Send + Sync + 'static {
    fn load(&self) -> impl Future<Output = Result<Snapshot, StoreError>> + Send;
    fn apply(&self, changes: &[Change]) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// The archived idempotency keys of removed tasks among `keys` (queue, key, has a plan),
    /// leaving out those expired by `now_ms`.
    fn find_keys(
        &self,
        keys: Vec<(String, String, bool)>,
        now_ms: u64,
    ) -> impl Future<Output = Result<Vec<KeyRecord>, StoreError>> + Send {
        let _ = (keys, now_ms);
        async { Ok(Vec::new()) }
    }

    /// Like `load`, but leaves waiting tasks that have not started in the store, to be
    /// paged in: releases those that were in memory and counts them in `paged`.
    fn load_paged(&self) -> impl Future<Output = Result<Snapshot, StoreError>> + Send {
        self.load()
    }

    /// Marks the next waiting tasks of a queue as in memory and returns them (see
    /// [`PageRequest`]).
    fn page_in(
        &self,
        request: PageRequest,
    ) -> impl Future<Output = Result<Vec<Stored>, StoreError>> + Send {
        let _ = request;
        async { Ok(Vec::new()) }
    }

    /// Marks one waiting task (or multi-block task) as in memory and returns it, if the
    /// store holds it and it is not in memory.
    fn claim(&self, id: TaskId) -> impl Future<Output = Result<Option<Stored>, StoreError>> + Send {
        let _ = id;
        async { Ok(None) }
    }

    /// A task or multi-block task as stored.
    fn fetch(&self, id: TaskId) -> impl Future<Output = Result<Option<Stored>, StoreError>> + Send {
        let _ = id;
        async { Ok(None) }
    }

    /// Stored tasks (and multi-block tasks) with these idempotency keys (queue, key, has a
    /// plan).
    fn find_live(
        &self,
        keys: Vec<(String, String, bool)>,
    ) -> impl Future<Output = Result<Vec<Stored>, StoreError>> + Send {
        let _ = keys;
        async { Ok(Vec::new()) }
    }

    /// Releases waiting tasks of `queue` marked as in memory that are not: all but `keep`,
    /// among submits up to `up_to_seq`. After a page-in whose answer was lost: the scheduler
    /// still counts those tasks as waiting in the store. Returns how many it released.
    fn unpage(
        &self,
        queue: String,
        keep: Vec<TaskId>,
        up_to_seq: u64,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        let _ = (queue, keep, up_to_seq);
        async { Ok(0) }
    }

    /// Audit entries, newest first.
    fn audit_log(
        &self,
        query: AuditQuery,
    ) -> impl Future<Output = Result<Vec<AuditRecord>, StoreError>> + Send {
        let _ = query;
        async { Ok(Vec::new()) }
    }

    /// Dead letters of a queue, oldest failure first.
    fn dead_letters(
        &self,
        query: DeadLetterQuery,
    ) -> impl Future<Output = Result<Vec<DeadLetterEntry>, StoreError>> + Send {
        let _ = query;
        async { Ok(Vec::new()) }
    }

    /// One dead letter.
    fn dead_letter(
        &self,
        id: TaskId,
    ) -> impl Future<Output = Result<Option<DeadLetterEntry>, StoreError>> + Send {
        let _ = id;
        async { Ok(None) }
    }

    /// Records that task `replay` is a replay of dead letter `original` (once).
    fn record_replay(
        &self,
        original: TaskId,
        replay: TaskId,
        now_ms: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        let _ = (original, replay, now_ms);
        async { Ok(()) }
    }

    /// The task `id` was replayed from, if it is a replay.
    fn replay_of(
        &self,
        id: TaskId,
    ) -> impl Future<Output = Result<Option<TaskId>, StoreError>> + Send {
        let _ = id;
        async { Ok(None) }
    }

    /// Deletes up to `limit` dead letters that failed before `before_ms`, and lineage
    /// recorded before it; returns how many.
    fn purge_dead_letters(
        &self,
        before_ms: u64,
        limit: u32,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        let _ = (before_ms, limit);
        async { Ok(0) }
    }

    /// Tasks, newest first.
    fn tasks(
        &self,
        query: TaskQuery,
    ) -> impl Future<Output = Result<Vec<TaskSummary>, StoreError>> + Send {
        let _ = query;
        async { Ok(Vec::new()) }
    }

    /// Deletes up to `limit` listed tasks that finished before `before_ms`; returns how many.
    fn purge_task_list(
        &self,
        before_ms: u64,
        limit: u32,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        let _ = (before_ms, limit);
        async { Ok(0) }
    }

    /// Deletes up to `limit` archived keys that expired by `now_ms`; returns how many.
    fn purge_keys(
        &self,
        now_ms: u64,
        limit: u32,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        let _ = (now_ms, limit);
        async { Ok(0) }
    }
}

/// Merges a sequence of changes into the minimal equivalent batch: the last snapshot of each
/// task (or multi-block task) wins, and a deletion cancels earlier snapshots of it.
pub fn coalesce(changes: Vec<Change>) -> Vec<Change> {
    use std::collections::HashMap;
    let mut queues: HashMap<String, QueueConfig> = HashMap::new();
    let mut resources: HashMap<String, ResourceConfig> = HashMap::new();
    // A schedule's last change wins; `None` deletes it.
    let mut schedules: HashMap<String, Option<Box<Schedule>>> = HashMap::new();
    let mut tasks: HashMap<uuid::Uuid, Option<Box<TaskRecord>>> = HashMap::new();
    let mut graphs: HashMap<uuid::Uuid, Option<Box<GraphRecord>>> = HashMap::new();
    let mut keys: HashMap<(String, String, bool), Box<KeyRecord>> = HashMap::new();
    // An effect's last change wins; `None` deletes it.
    let mut effects: HashMap<(String, String), Option<Box<lightkeel_core::EffectRecord>>> =
        HashMap::new();
    let mut order = Vec::new();
    let mut graph_order = Vec::new();
    let mut paged = Vec::new();
    for c in changes {
        match c {
            Change::UpsertQueue { name, config } => {
                queues.insert(name, config);
            }
            Change::UpsertResource { name, config } => {
                resources.insert(name, config);
            }
            Change::UpsertSchedule { name, schedule } => {
                schedules.insert(name, Some(schedule));
            }
            Change::DeleteSchedule(name) => {
                schedules.insert(name, None);
            }
            Change::UpsertTask(r) => {
                if !tasks.contains_key(&r.id) {
                    order.push(r.id);
                }
                tasks.insert(r.id, Some(r));
            }
            Change::DeleteTask(id) => {
                if !tasks.contains_key(&id) {
                    order.push(id);
                }
                tasks.insert(id, None);
            }
            Change::UpsertGraph(r) => {
                if !graphs.contains_key(&r.id) {
                    graph_order.push(r.id);
                }
                graphs.insert(r.id, Some(r));
            }
            Change::DeleteGraph(id) => {
                if !graphs.contains_key(&id) {
                    graph_order.push(id);
                }
                graphs.insert(id, None);
            }
            Change::ArchiveKey(r) => {
                keys.insert((r.queue.clone(), r.key.clone(), r.graph), r);
            }
            Change::UpsertEffect(e) => {
                effects.insert((e.resource.clone(), e.key.clone()), Some(e));
            }
            Change::DeleteEffect(resource, key) => {
                effects.insert((resource, key), None);
            }
            // New and never in memory: nothing else in the batch refers to them.
            c @ (Change::PageOutTask(_)
            | Change::PageOutGraph(_)
            | Change::DeadLetter(_)
            | Change::Audit(_)
            | Change::ListTask(_)) => {
                paged.push(c);
            }
        }
    }
    let mut out: Vec<Change> = queues
        .into_iter()
        .map(|(name, config)| Change::UpsertQueue { name, config })
        .collect();
    out.extend(
        resources
            .into_iter()
            .map(|(name, config)| Change::UpsertResource { name, config }),
    );
    out.extend(schedules.into_iter().map(|(name, s)| match s {
        Some(schedule) => Change::UpsertSchedule { name, schedule },
        None => Change::DeleteSchedule(name),
    }));
    let mut upserts = Vec::new();
    for id in graph_order {
        match graphs.remove(&id) {
            Some(Some(r)) => upserts.push(Change::UpsertGraph(r)),
            Some(None) => out.push(Change::DeleteGraph(id)),
            None => {}
        }
    }
    for id in order {
        match tasks.remove(&id) {
            Some(Some(r)) => upserts.push(Change::UpsertTask(r)),
            Some(None) => out.push(Change::DeleteTask(id)),
            None => {}
        }
    }
    out.extend(upserts);
    out.extend(paged);
    out.extend(keys.into_values().map(Change::ArchiveKey));
    out.extend(effects.into_iter().map(|((resource, key), e)| match e {
        Some(e) => Change::UpsertEffect(e),
        None => Change::DeleteEffect(resource, key),
    }));
    out
}
