//! Signals: see [`crate::signal`].

use std::time::{Duration, Instant};

use super::{Event, Scheduler, check_sub_block_name, unix_ms, validate_name};
use crate::error::Error;
use crate::model::{Checkpoint, TaskId, TaskState};
use crate::signal::{
    AwaitSignalAck, AwaitSignalRequest, Inbox, MAX_SIGNAL_ID_LEN, MAX_SIGNALS, Signal, SignalAck,
    SignalRequest, SignalWait,
};
use crate::validate;

/// Where a task keeps its signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    /// An execution without a plan.
    Task(TaskId),
    /// A task with a plan, for all of its blocks.
    Graph(TaskId),
}

impl Scheduler {
    /// Sends a signal to task `id`: a task with a plan, an execution of one of its blocks
    /// (the signal goes to the task, for all of its blocks), or a task without. Executions
    /// that wait for a signal of that name are queued again.
    ///
    /// A signal whose id the task has seen is dropped (`accepted` is false). `NotFound` if
    /// the task is not in memory: it may wait in the store, to be loaded first.
    pub fn signal(
        &mut self,
        id: TaskId,
        req: SignalRequest,
        now: Instant,
    ) -> Result<SignalAck, Error> {
        check_signal_id(&req.id)?;
        check_signal_name(&req.name)?;
        validate::json("signal payload", &req.payload)?;
        let owner = self.owner_of(id)?;
        let queue = match owner {
            Owner::Task(t) => self.tasks.get(&t).map(|t| t.queue.clone()),
            Owner::Graph(g) => self.graphs.get(&g).map(|g| g.queue.clone()),
        }
        .ok_or(Error::NotFound(id))?;
        let inbox = self.inbox_mut(owner).ok_or(Error::NotFound(id))?;
        if inbox.knows(&req.id) {
            return Ok(SignalAck { accepted: false });
        }
        if inbox.len() >= MAX_SIGNALS {
            return Err(Error::Invalid(format!(
                "a task takes at most {MAX_SIGNALS} signals"
            )));
        }
        let name = req.name.clone();
        inbox.pending.push(Signal {
            id: req.id,
            name: req.name,
            payload: req.payload,
            sent_at_ms: unix_ms(),
        });
        self.mark_dirty(owner);
        let woke = self.wake_for_signal(owner, &name, now);
        self.events.push(Event::Signalled { queue, woke });
        self.pump(now);
        Ok(SignalAck { accepted: true })
    }

    /// Waits for a signal (see [`AwaitSignalRequest`]). Fenced by the lease token.
    ///
    /// - Recorded under `req.name` already (the handler ran again): that outcome, at once.
    /// - A signal named `req.signal` is pending: it is taken and recorded under `req.name`,
    ///   and the lease goes on.
    /// - The timeout has passed: `timed_out` is recorded the same way.
    /// - Otherwise the lease ends and the execution sleeps (`waiting`), until such a signal
    ///   comes or the timeout passes; then it is queued again and its handler runs from the
    ///   start, without using up an attempt. A cancelled execution ends as cancelled instead,
    ///   and one out of `max_duration_ms` fails. The wait ends at `max_duration_ms` at the
    ///   latest.
    pub fn await_signal(
        &mut self,
        id: TaskId,
        req: &AwaitSignalRequest,
        now: Instant,
    ) -> Result<AwaitSignalAck, Error> {
        check_sub_block_name(&req.name)?;
        check_signal_name(&req.signal)?;
        validate::delay("timeout_ms", Some(req.timeout_ms))?;
        let lease_ms = self.lease_ms_of(id)?;
        let now_ms = self.clock.ms_of(now);
        let task = self.running_task_mut(id, req.lease_token)?;
        if let Some(c) = task.checkpoints.iter().find(|c| c.name == req.name) {
            return AwaitSignalAck::from_checkpoint(&c.output).ok_or_else(|| {
                Error::Invalid(format!(
                    "{:?} was recorded by a sub-block or sleep, not by a wait for a signal",
                    req.name
                ))
            });
        }
        if task.checkpoints.len() >= super::MAX_CHECKPOINTS {
            return Err(Error::Invalid(format!(
                "an execution records at most {} sub-blocks",
                super::MAX_CHECKPOINTS
            )));
        }
        let owner = match task.parent {
            Some((g, _)) => Owner::Graph(g),
            None => Owner::Task(id),
        };
        // The deadline of this wait, kept from its first call: running again does not
        // restart the timeout.
        let deadline_ms = task
            .signals
            .as_ref()
            .and_then(|s| s.wait.as_ref())
            .filter(|w| w.name == req.name && w.signal == req.signal)
            .map_or(now_ms.saturating_add(req.timeout_ms), |w| w.deadline_ms);

        let taken = self.inbox_mut(owner).and_then(|i| i.take(&req.signal));
        let outcome = match taken {
            Some(signal) => Some(AwaitSignalAck {
                signal: Some(signal),
                ..AwaitSignalAck::default()
            }),
            None if now_ms >= deadline_ms => Some(AwaitSignalAck {
                timed_out: true,
                ..AwaitSignalAck::default()
            }),
            None => None,
        };
        if let Some(ack) = outcome {
            self.mark_dirty(owner);
            let task = self.running_task_mut(id, req.lease_token)?;
            let output = serde_json::to_value(&ack).unwrap_or_default();
            task.checkpoints.push(Checkpoint {
                name: req.name.clone(),
                output,
                attempt: task.attempt,
                at_ms: unix_ms(),
            });
            if let Some(s) = task.signals.as_mut() {
                s.wait = None;
            }
            let expires = task.lease_end(now, lease_ms);
            task.lease_expires = Some(expires);
            let (run, queue) = (task.run_ref(), task.queue.clone());
            self.leases.insert((expires, req.lease_token, id));
            self.dirty.insert(id);
            self.events.push(Event::Checkpointed {
                queue: queue.clone(),
            });
            self.events.push(Event::SignalDelivered {
                run,
                queue,
                signal: req.signal.clone(),
                timed_out: ack.timed_out,
            });
            return Ok(ack);
        }

        // Nothing yet: the lease ends.
        let task = self.running_task_mut(id, req.lease_token)?;
        task.lease_token = None;
        task.lease_expires = None;
        task.signals.get_or_insert_default().wait = Some(SignalWait {
            name: req.name.clone(),
            signal: req.signal.clone(),
            deadline_ms,
        });
        let (run, queue) = (task.run_ref(), task.queue.clone());
        let cancelled = task.cancel_requested;
        let limits = task.limits.as_deref().copied();
        self.dirty.insert(id);
        if let Some(q) = self.queues.get_mut(&queue) {
            q.running = q.running.saturating_sub(1);
        }
        if cancelled {
            self.finish(id, TaskState::Cancelled, Some("cancelled".into()), now);
        } else if let Some(l) = limits.filter(|l| l.total_passed(now)) {
            self.events.push(Event::TimedOut {
                run,
                queue,
                total: true,
            });
            self.finish(id, TaskState::Failed, Some(l.total_error()), now);
        } else {
            let mut at = now + Duration::from_millis(deadline_ms.saturating_sub(now_ms));
            if let Some(total) = limits.and_then(|l| l.total_deadline) {
                at = at.min(total);
            }
            if let Some(task) = self.tasks.get_mut(&id) {
                task.wake_at = Some(at);
            }
            self.put_to_sleep(id, &queue, at);
            self.events.push(Event::AwaitingSignal {
                run,
                queue,
                signal: req.signal.clone(),
            });
        }
        self.pump(now);
        Ok(AwaitSignalAck {
            waiting: true,
            ..AwaitSignalAck::default()
        })
    }

    /// Where the signals of task `id` go. `Ended` once it has finished.
    fn owner_of(&self, id: TaskId) -> Result<Owner, Error> {
        if let Some(g) = self.graphs.get(&id) {
            if g.state.is_terminal() {
                return Err(Error::Ended(id));
            }
            return Ok(Owner::Graph(id));
        }
        let task = self.tasks.get(&id).ok_or(Error::NotFound(id))?;
        if let Some((g, _)) = task.parent {
            return self.owner_of(g);
        }
        if task.state.is_terminal() {
            return Err(Error::Ended(id));
        }
        Ok(Owner::Task(id))
    }

    fn inbox_mut(&mut self, owner: Owner) -> Option<&mut Inbox> {
        match owner {
            Owner::Task(id) => {
                let task = self.tasks.get_mut(&id)?;
                Some(&mut task.signals.get_or_insert_default().inbox)
            }
            Owner::Graph(id) => Some(self.graphs.get_mut(&id)?.inbox.get_or_insert_default()),
        }
    }

    fn mark_dirty(&mut self, owner: Owner) {
        match owner {
            Owner::Task(id) => self.dirty.insert(id),
            Owner::Graph(id) => self.dirty_graphs.insert(id),
        };
    }

    /// Queues again the executions that sleep waiting for signal `name`: the task, or the
    /// blocks of the task with a plan. Each runs its handler again and takes the signal;
    /// any that find it taken by another wait on, to their own deadline. Returns how many.
    fn wake_for_signal(&mut self, owner: Owner, name: &str, now: Instant) -> usize {
        let executions: Vec<TaskId> = match owner {
            Owner::Task(id) => vec![id],
            Owner::Graph(id) => self
                .graphs
                .get(&id)
                .map(|g| g.runs.iter().flatten().copied().collect())
                .unwrap_or_default(),
        };
        let mut woke = 0;
        for id in executions {
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.awaiting_signal().is_none_or(|w| w.signal != name) {
                continue;
            }
            // Its timer stays in the set: it no longer matches `wake_at`, so it is skipped.
            task.wake_at = None;
            let queue = task.queue.clone();
            if let Some(q) = self.queues.get_mut(&queue) {
                q.sleeping = q.sleeping.saturating_sub(1);
            }
            self.requeue_after_wait(id, now);
            woke += 1;
        }
        woke
    }
}

fn check_signal_id(id: &str) -> Result<(), Error> {
    if id.is_empty() || id.len() > MAX_SIGNAL_ID_LEN {
        return Err(Error::Invalid(format!(
            "signal id must be 1-{MAX_SIGNAL_ID_LEN} bytes"
        )));
    }
    validate::text("signal id", id)
}

fn check_signal_name(name: &str) -> Result<(), Error> {
    validate_name(name).map_err(|_| {
        Error::Invalid(
            "signal name must be 1-128 characters: letters, digits, '-', '_' or '.'".into(),
        )
    })
}
