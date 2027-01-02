//! Calls whose outcome is unknown: looked up by the resource's verifier, or decided by a
//! person or a system with `reconcile`. Never sent again without one of the two. See
//! [`crate::effect`].

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use uuid::Uuid;

use super::{Event, Scheduler};
use crate::effect::{EffectAwaitAck, EffectState, ReconcileRequest, Verdict};
use crate::error::Error;
use crate::model::{
    AuditEntry, Change, EffectWait, Outcome, QueueAction, RetryPolicy, SubmitRequest, TaskId,
    TaskState, TaskView, Verifies,
};
use crate::packed::Packed;
use crate::validate;

/// Longest reason kept in the audit log.
const MAX_REASON_LEN: usize = 1024;

/// How the verifier's queue handles a verification's answer: `Ok` with the decision, or the
/// error its attempt fails with, and whether that is retried.
fn verdict_of(result: &Value) -> Result<(Verdict, Option<Value>), (String, bool)> {
    match result.get("state").and_then(Value::as_str) {
        Some("confirmed") => Ok((Verdict::Confirmed, result.get("outcome").cloned())),
        Some("rejected") => Ok((Verdict::Rejected, None)),
        Some("unknown") => Err(("the outcome is still unknown".into(), true)),
        _ => Err((
            "a verifier answers {\"state\": \"confirmed\" | \"rejected\" | \"unknown\"}".into(),
            false,
        )),
    }
}

impl Scheduler {
    /// The queue whose handler verifies the calls to `resource`, with its settings.
    pub(super) fn verifier_of(&self, resource: &str) -> Option<(String, Verifies)> {
        self.queues.iter().find_map(|(name, q)| {
            q.config
                .verifies
                .as_ref()
                .filter(|v| v.resource == resource)
                .map(|v| (name.clone(), v.clone()))
        })
    }

    /// Checks a queue's `verifies`: one queue per resource.
    pub(super) fn check_verifies(&self, queue: &str, v: &Verifies) -> Result<(), Error> {
        crate::effect::check_resource(&v.resource)?;
        if v.first_backoff_ms == 0
            || v.max_backoff_ms < v.first_backoff_ms
            || v.max_attempts == 0
            || v.max_attempts > validate::MAX_RETRY_ATTEMPTS
            || v.verify_within_ms == 0
        {
            return Err(Error::Invalid(
                "verifies needs first_backoff_ms > 0, max_backoff_ms >= first_backoff_ms, \
                 max_attempts between 1 and 10000 and verify_within_ms > 0"
                    .into(),
            ));
        }
        validate::delay("verifies.max_backoff_ms", Some(v.max_backoff_ms))?;
        validate::delay("verifies.verify_within_ms", Some(v.verify_within_ms))?;
        match self.verifier_of(&v.resource) {
            Some((other, _)) if other != queue => Err(Error::Invalid(format!(
                "queue {other} verifies resource {} already",
                v.resource
            ))),
            _ => Ok(()),
        }
    }

    /// The attempt `token` of execution `id` found the call to `resource` for `key` with an
    /// unknown outcome: it waits until the outcome is known, holding no worker.
    ///
    /// - Known already (decided while it ran): the outcome, at once; `not_sent` means the
    ///   call may be made again.
    /// - Otherwise the lease ends. The resource's verifier looks it up (one verification per
    ///   call, shared by all that wait); with no verifier, or once verification has run out,
    ///   the execution `needs_reconciliation`. Once decided, it is queued again and its
    ///   handler runs from the start, without using up an attempt. A cancelled execution ends
    ///   as cancelled instead, and one out of `max_duration_ms` fails.
    pub fn effect_await(
        &mut self,
        id: TaskId,
        token: u64,
        resource: &str,
        key: &str,
        now: Instant,
    ) -> Result<EffectAwaitAck, Error> {
        self.running_task_mut(id, token)?;
        let entry = self
            .effects
            .get(resource, key)
            .ok_or_else(|| Error::EffectConflict(format!("effect {resource}/{key}: not begun")))?;
        if entry.state != EffectState::SentUnknown {
            return Ok(EffectAwaitAck {
                state: entry.state,
                outcome: entry.outcome.clone(),
                waiting: false,
                needs_reconciliation: false,
            });
        }
        let task = self.running_task_mut(id, token)?;
        task.lease_token = None;
        task.lease_expires = None;
        task.awaiting_effect = Some(Box::new(EffectWait {
            resource: resource.to_owned(),
            key: key.to_owned(),
        }));
        let (run, queue) = (task.run_ref(), task.queue.clone());
        let cancelled = task.cancel_requested;
        let limits = task.limits.as_deref().copied();
        self.dirty.insert(id);
        if let Some(q) = self.queues.get_mut(&queue) {
            q.running = q.running.saturating_sub(1);
        }
        let mut needs_reconciliation = false;
        if cancelled {
            self.finish(id, TaskState::Cancelled, Some("cancelled".into()), now);
        } else if let Some(l) = limits.filter(|l| l.total_passed(now)) {
            self.events.push(Event::TimedOut {
                run,
                queue,
                total: true,
            });
            let error = format!(
                "{}; the outcome of effect {resource}/{key} is unknown",
                l.total_error()
            );
            self.finish(id, TaskState::Failed, Some(error), now);
        } else {
            self.effect_waiters
                .entry((resource.to_owned(), key.to_owned()))
                .or_default()
                .insert(id);
            needs_reconciliation = self.start_verification(resource, key, now);
            let total = limits.and_then(|l| l.total_deadline);
            if let Some(at) = total {
                self.timers.insert((at, id));
            }
            let Some(task) = self.tasks.get_mut(&id) else {
                return Err(Error::NotFound(id));
            };
            task.wake_at = total;
            task.state = if needs_reconciliation {
                TaskState::NeedsReconciliation
            } else {
                TaskState::Sleeping
            };
            if let Some(q) = self.queues.get_mut(&queue) {
                if needs_reconciliation {
                    q.needs_reconciliation += 1;
                } else {
                    q.sleeping += 1;
                }
            }
            self.events.push(Event::AwaitingEffect {
                run,
                queue,
                resource: resource.to_owned(),
                needs_reconciliation,
            });
        }
        self.pump(now);
        Ok(EffectAwaitAck {
            state: EffectState::SentUnknown,
            outcome: None,
            waiting: true,
            needs_reconciliation,
        })
    }

    /// Starts the verification of an unknown outcome, unless one runs. Returns true if none
    /// will run: the call needs reconciliation.
    fn start_verification(&mut self, resource: &str, key: &str, now: Instant) -> bool {
        let Some(entry) = self.effects.get(resource, key) else {
            return true;
        };
        if entry.needs_reconciliation {
            return true;
        }
        if entry
            .verify_task_id
            .is_some_and(|t| self.verifying.contains_key(&t))
        {
            return false;
        }
        let (task_id, sending_at_ms) = (entry.task_id, entry.sending_at_ms);
        let Some((queue, v)) = self.verifier_of(resource) else {
            self.effects.set_verification(resource, key, None, true);
            return true;
        };
        let request = SubmitRequest {
            queue,
            payload: json!({
                "resource": resource,
                "key": key,
                "task_id": task_id,
                "sending_at_ms": sending_at_ms,
            }),
            max_duration_ms: Some(v.verify_within_ms),
            retry: Some(RetryPolicy {
                initial_ms: Some(v.first_backoff_ms),
                multiplier: Some(5.0),
                max_ms: Some(v.max_backoff_ms),
                max_attempts: Some(v.max_attempts),
                ..RetryPolicy::default()
            }),
            ..SubmitRequest::default()
        };
        match self.submit(request, now) {
            Ok((view, _)) => {
                self.verifying
                    .insert(view.id, (resource.to_owned(), key.to_owned()));
                self.effects
                    .set_verification(resource, key, Some(view.id), false);
                false
            }
            // Its queue refuses new tasks, say: nobody will look it up.
            Err(_) => {
                self.effects.set_verification(resource, key, None, true);
                true
            }
        }
    }

    /// Turns a verifier's answer into the attempt's outcome: `unknown` is a failure that is
    /// retried, with the verifier's backoff, and anything else but a decision one that is not.
    pub(super) fn verifier_outcome(&self, id: TaskId, outcome: Outcome) -> Outcome {
        match outcome {
            Outcome::Success { result } if self.verifying.contains_key(&id) => {
                match verdict_of(&result) {
                    Ok(_) => Outcome::Success { result },
                    Err((error, retryable)) => Outcome::Failure { error, retryable },
                }
            }
            other => other,
        }
    }

    /// A verification task ended in `state`: its decision is applied, or the call needs
    /// reconciliation.
    pub(super) fn verification_ended(&mut self, id: TaskId, state: TaskState, now: Instant) {
        let Some((resource, key)) = self.verifying.remove(&id) else {
            return;
        };
        let Some(entry) = self.effects.get(&resource, &key) else {
            return;
        };
        if entry.state != EffectState::SentUnknown || entry.verify_task_id != Some(id) {
            return;
        }
        let decided = (state == TaskState::Succeeded)
            .then(|| {
                self.tasks
                    .get(&id)
                    .and_then(|t| t.result.as_ref().map(Packed::get))
            })
            .flatten()
            .and_then(|result| verdict_of(&result).ok());
        match decided {
            Some((verdict, value)) => {
                let _ = self.settle(&resource, &key, verdict, value, now);
            }
            None => self.needs_reconciliation(&resource, &key),
        }
    }

    /// No verifier will decide the call: those that wait for it need reconciliation.
    fn needs_reconciliation(&mut self, resource: &str, key: &str) {
        self.effects.set_verification(resource, key, None, true);
        let wait = EffectWait {
            resource: resource.to_owned(),
            key: key.to_owned(),
        };
        let ids: Vec<TaskId> = self
            .effect_waiters
            .get(&(resource.to_owned(), key.to_owned()))
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default();
        for id in ids {
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.state != TaskState::Sleeping || task.awaiting_effect.as_deref() != Some(&wait) {
                continue;
            }
            task.state = TaskState::NeedsReconciliation;
            self.dirty.insert(id);
            let (run, queue) = (task.run_ref(), task.queue.clone());
            if let Some(q) = self.queues.get_mut(&queue) {
                q.sleeping = q.sleeping.saturating_sub(1);
                q.needs_reconciliation += 1;
            }
            self.events.push(Event::AwaitingEffect {
                run,
                queue,
                resource: resource.to_owned(),
                needs_reconciliation: true,
            });
        }
    }

    /// Decides an unknown outcome from outside the attempt that made the call, and queues
    /// again all that wait for it. A verification that still runs is cancelled.
    fn settle(
        &mut self,
        resource: &str,
        key: &str,
        verdict: Verdict,
        value: Option<Value>,
        now: Instant,
    ) -> Result<EffectState, Error> {
        let verifier = self
            .effects
            .get(resource, key)
            .and_then(|e| e.verify_task_id);
        let (state, value) = match verdict {
            Verdict::Confirmed => (EffectState::Confirmed, value),
            Verdict::Rejected => (EffectState::NotSent, None),
        };
        self.effects
            .settle(resource, key, state, value, self.clock.ms_of(now))?;
        self.events.push(Event::Effect {
            resource: resource.to_owned(),
            state,
        });
        self.effect_known(resource, key, verifier, now);
        Ok(state)
    }

    /// The outcome of the call is known now (or it may be made again): the verification that
    /// looks it up is cancelled, and all that wait for it are queued again.
    pub(super) fn effect_known(
        &mut self,
        resource: &str,
        key: &str,
        verifier: Option<TaskId>,
        now: Instant,
    ) {
        if let Some(v) = verifier {
            self.verifying.remove(&v);
            if self.tasks.get(&v).is_some_and(|t| !t.state.is_terminal()) {
                let _ = self.cancel_run(v, now);
            }
        }
        let k = (resource.to_owned(), key.to_owned());
        let Some(ids) = self.effect_waiters.remove(&k) else {
            return;
        };
        let wait = EffectWait {
            resource: k.0,
            key: k.1,
        };
        for id in ids {
            let Some(task) = self.tasks.get_mut(&id) else {
                continue;
            };
            if task.awaiting_effect.as_deref() != Some(&wait) {
                continue;
            }
            let state = task.state;
            if !matches!(state, TaskState::Sleeping | TaskState::NeedsReconciliation) {
                continue;
            }
            task.awaiting_effect = None;
            // Its timer for `max_duration_ms` stays: it no longer matches, so it is skipped.
            task.wake_at = None;
            let (run, queue) = (task.run_ref(), task.queue.clone());
            if let Some(q) = self.queues.get_mut(&queue) {
                if state == TaskState::Sleeping {
                    q.sleeping = q.sleeping.saturating_sub(1);
                } else {
                    q.needs_reconciliation = q.needs_reconciliation.saturating_sub(1);
                }
            }
            self.requeue_after_wait(id, now);
            self.events.push(Event::Woke {
                run,
                queue,
                lag: Duration::ZERO,
            });
        }
    }

    /// Decides the unknown outcome that task `id` waits for (verified or not), records who
    /// did it in the audit log, and queues again every execution that waits for it.
    /// `Confirmed` gives them the value; `Rejected` (it did not take effect) lets the call
    /// be made again, under the same key. `EffectConflict` if the task waits for none.
    pub fn reconcile(
        &mut self,
        id: TaskId,
        req: ReconcileRequest,
        actor: &str,
        now: Instant,
    ) -> Result<TaskView, Error> {
        if let Some(reason) = &req.reason {
            if reason.len() > MAX_REASON_LEN {
                return Err(Error::Invalid(format!(
                    "reason is at most {MAX_REASON_LEN} bytes"
                )));
            }
            validate::text("reason", reason)?;
        }
        let task = self.tasks.get(&id).ok_or(Error::NotFound(id))?;
        let wait = task
            .awaiting_effect
            .as_deref()
            .filter(|_| {
                matches!(
                    task.state,
                    TaskState::Sleeping | TaskState::NeedsReconciliation
                )
            })
            .cloned()
            .ok_or_else(|| {
                Error::EffectConflict(format!("task {id} does not wait for the outcome of a call"))
            })?;
        let queue = task.queue.clone();
        self.settle(&wait.resource, &wait.key, req.outcome, req.value, now)?;
        let (paused, reject_submits) = self.queues.get(&queue).map_or((false, false), |q| {
            (q.config.paused, q.config.reject_submits)
        });
        let verdict = match req.outcome {
            Verdict::Confirmed => "confirmed",
            Verdict::Rejected => "rejected",
        };
        let mut reason = format!("task {id}: effect {}/{} {verdict}", wait.resource, wait.key);
        if let Some(why) = req.reason.as_deref().filter(|r| !r.is_empty()) {
            reason.push_str(": ");
            reason.push_str(why);
        }
        self.dead_letters.push(Change::Audit(Box::new(AuditEntry {
            entry_id: Uuid::new_v4(),
            at_ms: self.clock.ms_of(now),
            actor: actor.to_owned(),
            action: QueueAction::Reconcile,
            queue: queue.clone(),
            reason: Some(reason),
            paused,
            reject_submits,
        })));
        self.events.push(Event::Reconciled {
            queue,
            resource: wait.resource,
            outcome: req.outcome,
        });
        self.pump(now);
        self.tasks
            .get(&id)
            .map(|t| t.view())
            .ok_or(Error::NotFound(id))
    }

    /// After a restart, once tasks and effects are back: applies what a restart may have cut
    /// short. A verification whose task ended is applied; a wait whose call is known ends.
    pub fn resume_effect_waits(&mut self, now: Instant) {
        for (task, entry) in self.effects.verifying() {
            self.verifying
                .entry(task)
                .or_insert_with(|| (entry.resource.clone(), entry.key.clone()));
        }
        let ended: Vec<(TaskId, TaskState)> = self
            .verifying
            .keys()
            .filter_map(|t| {
                self.tasks
                    .get(t)
                    .filter(|task| task.state.is_terminal())
                    .map(|task| (*t, task.state))
            })
            .collect();
        for (t, state) in ended {
            self.verification_ended(t, state, now);
        }
        let known: Vec<(String, String)> = self
            .effect_waiters
            .keys()
            .filter(|(r, k)| {
                self.effects
                    .get(r, k)
                    .is_none_or(|e| e.state != EffectState::SentUnknown)
            })
            .cloned()
            .collect();
        for (r, k) in known {
            self.effect_known(&r, &k, None, now);
        }
        self.pump(now);
    }

    /// Executions that need reconciliation, per queue and resource.
    pub fn reconciliation_pending(&self) -> BTreeMap<(String, String), u64> {
        let mut out: BTreeMap<(String, String), u64> = BTreeMap::new();
        for ((resource, key), ids) in &self.effect_waiters {
            for id in ids {
                let Some(task) = self.tasks.get(id) else {
                    continue;
                };
                if task.state == TaskState::NeedsReconciliation
                    && task
                        .awaiting_effect
                        .as_deref()
                        .is_some_and(|w| &w.resource == resource && &w.key == key)
                {
                    *out.entry((task.queue.clone(), resource.clone()))
                        .or_default() += 1;
                }
            }
        }
        out
    }
}
