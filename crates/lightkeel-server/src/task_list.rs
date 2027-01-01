//! The task list without a store: the most recent tasks, kept in memory.

use std::collections::{BTreeSet, HashMap};
use std::ops::Bound;

use lightkeel_core::{Change, TaskId, TaskSummary};
use lightkeel_store::TaskQuery;

/// Tasks as `GET /v1/tasks` lists them, up to a limit: the oldest go first.
pub struct MemoryTaskList {
    tasks: HashMap<TaskId, TaskSummary>,
    /// (created at, id), for lists newest first.
    by_created: BTreeSet<(u64, TaskId)>,
    /// (finished at, id) of finished ones, to drop them after their retention.
    by_finished: BTreeSet<(u64, TaskId)>,
    /// Most tasks kept.
    cap: usize,
}

impl MemoryTaskList {
    pub fn new(cap: usize) -> Self {
        Self {
            tasks: HashMap::new(),
            by_created: BTreeSet::new(),
            by_finished: BTreeSet::new(),
            cap,
        }
    }

    /// Takes in a new task, or the new state of a listed one.
    pub fn apply(&mut self, change: &Change) {
        match change {
            Change::ListTask(t) => self.put((**t).clone()),
            Change::UpsertTask(r) if self.tasks.contains_key(&r.id) => {
                if let Some(t) = r.summary() {
                    self.put(t);
                }
            }
            Change::UpsertGraph(r) if self.tasks.contains_key(&r.id) => self.put(r.summary()),
            _ => {}
        }
    }

    fn put(&mut self, t: TaskSummary) {
        if let Some(old) = self.tasks.get(&t.id)
            && let Some(at) = old.finished_at_ms
        {
            self.by_finished.remove(&(at, t.id));
        }
        self.by_created.insert((t.created_at_ms, t.id));
        if let Some(at) = t.finished_at_ms {
            self.by_finished.insert((at, t.id));
        }
        self.tasks.insert(t.id, t);
        while self.tasks.len() > self.cap {
            let Some((_, id)) = self.by_created.pop_first() else {
                break;
            };
            self.forget(id);
        }
    }

    fn forget(&mut self, id: TaskId) {
        if let Some(t) = self.tasks.remove(&id) {
            self.by_created.remove(&(t.created_at_ms, id));
            if let Some(at) = t.finished_at_ms {
                self.by_finished.remove(&(at, id));
            }
        }
    }

    /// Newest first.
    pub fn list(&self, q: &TaskQuery) -> Vec<TaskSummary> {
        let to = q.after.map_or(Bound::Unbounded, Bound::Excluded);
        self.by_created
            .range((Bound::Unbounded, to))
            .rev()
            .filter_map(|(_, id)| self.tasks.get(id))
            .filter(|t| q.matches(t))
            .take(q.limit)
            .cloned()
            .collect()
    }

    /// Drops those that finished before `before_ms`.
    pub fn purge(&mut self, before_ms: u64) {
        while let Some(&(at, id)) = self.by_finished.first()
            && at < before_ms
        {
            self.forget(id);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use lightkeel_core::{Labels, TaskState};

    fn task(created_at_ms: u64, queue: &str, labels: &[(&str, &str)]) -> TaskSummary {
        TaskSummary {
            id: TaskId::new_v4(),
            queue: queue.into(),
            state: TaskState::Queued,
            graph: false,
            labels: labels
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            idempotency_key: None,
            attempt: 0,
            max_attempts: 3,
            priority: 0,
            created_at_ms,
            finished_at_ms: None,
            error: None,
        }
    }

    fn query() -> TaskQuery {
        TaskQuery {
            limit: 100,
            ..TaskQuery::default()
        }
    }

    fn ids(list: &[TaskSummary]) -> Vec<TaskId> {
        list.iter().map(|t| t.id).collect()
    }

    #[test]
    fn lists_newest_first_and_pages_after_a_cursor() {
        let mut m = MemoryTaskList::new(10);
        let (a, b, c) = (task(1, "q", &[]), task(2, "q", &[]), task(3, "q", &[]));
        for t in [&a, &c, &b] {
            m.put(t.clone());
        }
        assert_eq!(ids(&m.list(&query())), vec![c.id, b.id, a.id]);
        let page = TaskQuery {
            limit: 1,
            ..query()
        };
        assert_eq!(ids(&m.list(&page)), vec![c.id]);
        let next = TaskQuery {
            after: Some((c.created_at_ms, c.id)),
            ..page
        };
        assert_eq!(ids(&m.list(&next)), vec![b.id]);
    }

    #[test]
    fn filters_by_queue_state_and_every_label() {
        let mut m = MemoryTaskList::new(10);
        let acme = task(1, "q", &[("customer", "acme"), ("tier", "gold")]);
        let other = task(2, "q", &[("customer", "other")]);
        let elsewhere = task(3, "r", &[("customer", "acme")]);
        for t in [&acme, &other, &elsewhere] {
            m.put(t.clone());
        }
        let labels: Labels = [("customer".to_owned(), "acme".to_owned())].into();
        let by_label = TaskQuery {
            labels: labels.clone(),
            ..query()
        };
        assert_eq!(ids(&m.list(&by_label)), vec![elsewhere.id, acme.id]);
        let in_queue = TaskQuery {
            queue: Some("q".into()),
            labels,
            ..query()
        };
        assert_eq!(ids(&m.list(&in_queue)), vec![acme.id]);
        let both: Labels = [
            ("customer".to_owned(), "acme".to_owned()),
            ("tier".to_owned(), "silver".to_owned()),
        ]
        .into();
        let none = TaskQuery {
            labels: both,
            ..query()
        };
        assert!(m.list(&none).is_empty());
        let failed = TaskQuery {
            states: vec![TaskState::Failed],
            ..query()
        };
        assert!(m.list(&failed).is_empty());
    }

    #[test]
    fn a_later_write_replaces_the_task_and_old_finished_ones_are_purged() {
        let mut m = MemoryTaskList::new(10);
        let running = task(1, "q", &[]);
        let done = TaskSummary {
            state: TaskState::Succeeded,
            finished_at_ms: Some(5),
            ..running.clone()
        };
        let unfinished = task(2, "q", &[]);
        m.put(running);
        m.put(done.clone());
        m.put(unfinished.clone());
        assert_eq!(m.list(&query()).len(), 2);
        assert_eq!(m.list(&query()).last(), Some(&done));
        m.purge(5);
        assert_eq!(m.list(&query()).len(), 2, "finished at 5 is not before 5");
        m.purge(6);
        assert_eq!(ids(&m.list(&query())), vec![unfinished.id]);
    }

    #[test]
    fn keeps_the_newest_up_to_the_cap() {
        let mut m = MemoryTaskList::new(2);
        let (a, b, c) = (task(1, "q", &[]), task(2, "q", &[]), task(3, "q", &[]));
        for t in [&a, &b, &c] {
            m.put(t.clone());
        }
        assert_eq!(ids(&m.list(&query())), vec![c.id, b.id]);
    }

    #[test]
    fn a_listed_task_follows_its_state_and_its_blocks_stay_out() {
        use lightkeel_core::{QueueConfig, Scheduler, Step, SubmitRequest};
        use std::time::{Duration, Instant};

        let now = Instant::now();
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
        let mut m = MemoryTaskList::new(10);
        let (plain, _) = s
            .submit(
                SubmitRequest {
                    queue: "q".into(),
                    ..SubmitRequest::default()
                },
                now,
            )
            .unwrap();
        let (graph, _) = s
            .submit(
                SubmitRequest {
                    queue: "g".into(),
                    plan: Some(Step::block("x")),
                    ..SubmitRequest::default()
                },
                now,
            )
            .unwrap();
        let apply = |s: &mut Scheduler, m: &mut MemoryTaskList| {
            for c in s.drain_changes() {
                m.apply(&c);
            }
        };
        apply(&mut s, &mut m);
        s.poll("q", 1, now);
        s.poll("g", 1, now);
        apply(&mut s, &mut m);

        let running = TaskQuery {
            states: vec![TaskState::Running],
            ..query()
        };
        let mut listed = ids(&m.list(&running));
        listed.sort();
        let mut want = vec![plain.id, graph.id];
        want.sort();
        assert_eq!(listed, want, "each once, in its live state; no block");
        let attempt = m
            .list(&query())
            .into_iter()
            .find(|t| t.id == plain.id)
            .map(|t| t.attempt);
        assert_eq!(attempt, Some(1));
    }

    #[test]
    fn a_task_dropped_at_the_cap_stays_out_when_it_changes() {
        use lightkeel_core::{Outcome, QueueConfig, Scheduler, SubmitRequest};
        use std::time::{Duration, Instant};

        let now = Instant::now();
        let mut s = Scheduler::new(QueueConfig::default(), Duration::from_secs(60));
        let mut m = MemoryTaskList::new(2);
        let mut all = Vec::new();
        for _ in 0..3 {
            let req = SubmitRequest {
                queue: "q".into(),
                ..SubmitRequest::default()
            };
            all.push(s.submit(req, now).unwrap().0.id);
        }
        let leased = s.poll("q", 3, now);
        let apply = |s: &mut Scheduler, m: &mut MemoryTaskList| {
            for c in s.drain_changes() {
                m.apply(&c);
            }
        };
        apply(&mut s, &mut m);
        let kept = ids(&m.list(&query()));
        let [dropped] = all[..]
            .iter()
            .filter(|id| !kept.contains(id))
            .copied()
            .collect::<Vec<_>>()[..]
        else {
            panic!("one of three is dropped at a cap of two");
        };
        let done = |s: &mut Scheduler, id| {
            let token = leased.iter().find(|l| l.id == id).unwrap().lease_token;
            let result = Outcome::Success {
                result: serde_json::json!(1),
            };
            s.complete(id, token, result, now).unwrap();
        };
        // One of the kept two finishes and is purged, which makes room.
        done(&mut s, kept[0]);
        apply(&mut s, &mut m);
        m.purge(u64::MAX);
        assert_eq!(ids(&m.list(&query())), vec![kept[1]]);
        // The dropped one changes, but stays out.
        done(&mut s, dropped);
        apply(&mut s, &mut m);
        assert_eq!(ids(&m.list(&query())), vec![kept[1]], "not listed again");
    }
}
