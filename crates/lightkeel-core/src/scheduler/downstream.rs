//! Downstream resources: how many tasks or calls run against one at once, and its circuit
//! breaker. Rate limits are in `ratelimit`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::{Event, QueueState, Resource, Scheduler, validate_name};
use crate::circuit::{Admit, Circuit, CircuitState};
use crate::error::Error;
use crate::model::{TaskId, TaskState};
use crate::ratelimit::{Bucket, LimitMode, ResourceConfig};

/// The answer to `acquire`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grant {
    /// Call now. With `max_in_flight`, the permit to release when the call ends; it is
    /// released anyway when the caller's lease ends.
    Granted { permit: Option<u64> },
    /// Ask again after that long, or, without one, in a little while.
    Wait(Option<Duration>),
}

/// A resource, its config and how it stands now.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceView {
    #[serde(flatten)]
    pub config: ResourceConfig,
    /// Tasks (`task_start`) or calls (`per_call`) running against it now.
    pub in_flight: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit: Option<CircuitView>,
}

/// Where a resource's circuit stands.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitView {
    pub state: CircuitState,
    /// Calls reported in the window, and how many of them failed.
    pub calls: u32,
    pub failed: u32,
    /// While open: when a probe may start, in ms since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_until_ms: Option<u64>,
}

/// Whether the resource its queue names lets a task start now: a free slot, and a circuit
/// that is closed, or half-open without a probe yet.
pub(super) fn resource_gate(
    queue: &QueueState,
    resources: &mut HashMap<String, Resource>,
    events: &mut Vec<Event>,
    now: Instant,
) -> Admit {
    let Some((name, r)) = queue
        .config
        .resource
        .as_ref()
        .and_then(|name| Some((name, resources.get_mut(name)?)))
    else {
        return Admit::Yes;
    };
    if r.config.mode == LimitMode::TaskStart
        && r.config.max_in_flight.is_some_and(|max| r.in_flight >= max)
    {
        return Admit::No(None);
    }
    let Some(c) = r.circuit.as_mut() else {
        return Admit::Yes;
    };
    if let Some(state) = c.tick(now) {
        events.push(Event::Circuit {
            resource: name.clone(),
            state,
        });
    }
    c.admit(now)
}

impl Scheduler {
    /// Creates or updates a resource. The new limits apply at once; a lower
    /// `max_in_flight` takes effect as running tasks finish.
    pub fn configure_resource(&mut self, name: &str, config: ResourceConfig) -> Result<(), Error> {
        validate_name(name)?;
        config.check().map_err(Error::Invalid)?;
        self.restore_resource(name.to_owned(), config);
        self.dirty_resources.insert(name.to_owned());
        // A higher limit, or no breaker any more, may let waiting tasks start.
        self.events.push(Event::ResourceFreed {
            resource: name.to_owned(),
        });
        Ok(())
    }

    /// Puts back a persisted resource.
    pub fn restore_resource(&mut self, name: String, config: ResourceConfig) {
        if let Some(r) = self.resources.get_mut(&name) {
            r.config = config;
            match (&config.breaker, r.circuit.as_mut()) {
                (Some(b), Some(c)) => c.reconfigure(b),
                (Some(b), None) => r.circuit = Some(Circuit::new(b)),
                (None, _) => {
                    r.circuit = None;
                    self.probing.retain(|_, n| *n != name);
                }
            }
            return;
        }
        // Tasks restored as running against it hold its slots.
        let mut in_flight = 0u32;
        if config.mode == LimitMode::TaskStart
            && self
                .queues
                .values()
                .any(|q| q.running > 0 && q.config.resource.as_ref() == Some(&name))
        {
            for task in self.tasks.values() {
                let names_it = self
                    .queues
                    .get(&task.queue)
                    .is_some_and(|q| q.config.resource.as_ref() == Some(&name));
                if task.state == TaskState::Running && names_it {
                    in_flight = in_flight.saturating_add(1);
                    self.slots.insert(task.id, name.clone());
                }
            }
        }
        self.resources.insert(
            name,
            Resource {
                config,
                bucket: Bucket::default(),
                in_flight,
                permits: HashMap::new(),
                circuit: config.breaker.as_ref().map(Circuit::new),
            },
        );
    }

    pub fn resource_config(&self, name: &str) -> Option<ResourceConfig> {
        self.resources.get(name).map(|r| r.config)
    }

    /// A resource's config and how it stands now.
    pub fn resource_view(&mut self, name: &str, now: Instant) -> Option<ResourceView> {
        self.tick_circuit(name, now);
        let r = self.resources.get(name)?;
        Some(ResourceView {
            config: r.config,
            in_flight: r.in_flight,
            circuit: r.circuit.as_ref().map(|c| {
                let (ok, failed) = c.calls(now);
                CircuitView {
                    state: c.state(),
                    calls: ok.saturating_add(failed),
                    failed,
                    open_until_ms: c.open_until().map(|t| self.clock.ms_of(t)),
                }
            }),
        })
    }

    /// Every resource: how many run against it, and its circuit's state, if it has one.
    pub fn resource_stats(&mut self, now: Instant) -> Vec<(String, u32, Option<CircuitState>)> {
        let names: Vec<String> = self.resources.keys().cloned().collect();
        for name in &names {
            self.tick_circuit(name, now);
        }
        let mut out: Vec<_> = self
            .resources
            .iter()
            .map(|(name, r)| {
                (
                    name.clone(),
                    r.in_flight,
                    r.circuit.as_ref().map(Circuit::state),
                )
            })
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn tick_circuit(&mut self, name: &str, now: Instant) {
        if let Some(state) = self
            .resources
            .get_mut(name)
            .and_then(|r| r.circuit.as_mut())
            .and_then(|c| c.tick(now))
        {
            self.events.push(Event::Circuit {
                resource: name.to_owned(),
                state,
            });
        }
    }

    /// Asks to call a resource once. A resource limiting task starts has counted the call
    /// already. In `per_call` mode: its circuit, then its `max_in_flight`, then its rate.
    /// `holder` is the running task asking and its lease token: needed with
    /// `max_in_flight`, whose permit is tied to that lease, and to probe a half-open circuit.
    pub fn acquire(
        &mut self,
        name: &str,
        holder: Option<(TaskId, u64)>,
        now: Instant,
    ) -> Result<Grant, Error> {
        if let Some((id, token)) = holder {
            self.running_task_mut(id, token)?;
        }
        let r = self
            .resources
            .get_mut(name)
            .ok_or_else(|| Error::Invalid(format!("resource {name} does not exist")))?;
        if r.config.mode == LimitMode::TaskStart {
            return Ok(Grant::Granted { permit: None });
        }
        if r.config.max_in_flight.is_some() && holder.is_none() {
            return Err(Error::Invalid(format!(
                "resource {name} limits calls in flight: acquire needs task_id and lease_token"
            )));
        }
        let task = holder.map(|(id, _)| id);
        let mut probe = false;
        if let Some(c) = r.circuit.as_mut() {
            if let Some(state) = c.tick(now) {
                self.events.push(Event::Circuit {
                    resource: name.to_owned(),
                    state,
                });
            }
            match c.admit_call(task, now) {
                Admit::Yes => {}
                Admit::Probe => probe = true,
                Admit::No(wait) => return Ok(Grant::Wait(wait)),
            }
        }
        if r.config.max_in_flight.is_some_and(|max| r.in_flight >= max) {
            return Ok(Grant::Wait(None));
        }
        if let Some(limit) = r.config.limit {
            if let Some(wait) = r.bucket.wait(limit, now) {
                return Ok(Grant::Wait(Some(wait)));
            }
            r.bucket.take();
        }
        if probe && let (Some(c), Some(id)) = (r.circuit.as_mut(), task) {
            c.set_probe(id);
            self.probing.insert(id, name.to_owned());
        }
        let permit = match (r.config.max_in_flight, task) {
            (Some(_), Some(id)) => {
                self.next_permit += 1;
                let permit = self.next_permit;
                r.permits.insert(permit, id);
                r.in_flight = r.in_flight.saturating_add(1);
                self.permits_held
                    .entry(id)
                    .or_default()
                    .push((name.to_owned(), permit));
                Some(permit)
            }
            _ => None,
        };
        Ok(Grant::Granted { permit })
    }

    /// Gives back a `per_call` permit of task `id`. False if it holds no such permit (its
    /// lease ended, which released it, or it was released already).
    pub fn release(&mut self, name: &str, id: TaskId, permit: u64) -> bool {
        let Some(r) = self.resources.get_mut(name) else {
            return false;
        };
        if r.permits.get(&permit) != Some(&id) {
            return false;
        }
        r.permits.remove(&permit);
        if let Some(held) = self.permits_held.get_mut(&id) {
            held.retain(|(n, p)| !(n == name && *p == permit));
            if held.is_empty() {
                self.permits_held.remove(&id);
            }
        }
        self.free_slot(name);
        true
    }

    /// The running task `id` reports one call to `resource`: whether it went through. Counts
    /// toward the resource's breaker; the probe's report closes or opens it again. Returns
    /// the circuit's state, if the resource has a breaker.
    pub fn report_downstream(
        &mut self,
        id: TaskId,
        token: u64,
        resource: &str,
        ok: bool,
        now: Instant,
    ) -> Result<Option<CircuitState>, Error> {
        self.running_task_mut(id, token)?;
        let r = self
            .resources
            .get_mut(resource)
            .ok_or_else(|| Error::Invalid(format!("resource {resource} does not exist")))?;
        let (Some(c), Some(config)) = (r.circuit.as_mut(), r.config.breaker) else {
            return Ok(None);
        };
        let mut changed = c.tick(now).into_iter().collect::<Vec<_>>();
        changed.extend(c.record(id, ok, &config, now));
        let state = c.state();
        if c.probe() != Some(id) {
            self.probing.remove(&id);
        }
        for state in changed {
            self.events.push(Event::Circuit {
                resource: resource.to_owned(),
                state,
            });
        }
        Ok(Some(state))
    }

    /// The running task `id` of `queue` stopped running: it finished, failed, lost its lease
    /// or went to wait. Frees its slot and permits. If it was a probe, `verdict` (it
    /// succeeded, it failed, or `None`: it only waits) decides the circuit.
    pub(super) fn stopped_running(
        &mut self,
        queue: &str,
        id: TaskId,
        verdict: Option<bool>,
        now: Instant,
    ) {
        if let Some(q) = self.queues.get_mut(queue) {
            q.running = q.running.saturating_sub(1);
        }
        if let Some(name) = self.slots.remove(&id) {
            self.free_slot(&name);
        }
        if let Some(held) = self.permits_held.remove(&id) {
            for (name, permit) in held {
                if self
                    .resources
                    .get_mut(&name)
                    .is_some_and(|r| r.permits.remove(&permit).is_some())
                {
                    self.free_slot(&name);
                }
            }
        }
        if let Some(name) = self.probing.remove(&id)
            && let Some(r) = self.resources.get_mut(&name)
            && let (Some(c), Some(config)) = (r.circuit.as_mut(), r.config.breaker)
        {
            match c.task_stopped(id, verdict, &config, now) {
                Some(state) => self.events.push(Event::Circuit {
                    resource: name,
                    state,
                }),
                // A probe that only waits: another task may probe.
                None => self.events.push(Event::ResourceFreed { resource: name }),
            }
        }
    }

    fn free_slot(&mut self, name: &str) {
        let Some(r) = self.resources.get_mut(name) else {
            return;
        };
        let was_full = r.config.max_in_flight.is_some_and(|max| r.in_flight >= max);
        r.in_flight = r.in_flight.saturating_sub(1);
        if was_full {
            self.events.push(Event::ResourceFreed {
                resource: name.to_owned(),
            });
        }
    }
}
