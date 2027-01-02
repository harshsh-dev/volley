//! Circuit breakers toward downstream systems. Handlers report each call to a resource as
//! failed or not; when too many fail, the circuit opens and the resource's tasks stay
//! queued, using up no attempts, until one probe task finds it working again.
//!
//! Not persisted, like the token buckets: after a restart a circuit starts closed, and the
//! first failures open it again.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::model::TaskId;

/// Longest `window_ms`: the counts are kept per second, one slot each.
pub const MAX_WINDOW_MS: u64 = 600_000;
/// Longest `open_ms`.
pub const MAX_OPEN_MS: u64 = 86_400_000;

/// When a resource's circuit opens, and for how long.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BreakerConfig {
    /// Opens when at least this share of the calls in the window failed, in percent (1–100).
    pub failure_percent: u8,
    /// The window the share is taken over (default 1 min, at most 10 min).
    #[serde(default = "default_window_ms")]
    pub window_ms: u64,
    /// Fewer calls than this in the window never open it (default 10).
    #[serde(default = "default_min_calls")]
    pub min_calls: u32,
    /// How long it stays open before a probe is let through (default 30 s).
    #[serde(default = "default_open_ms")]
    pub open_ms: u64,
}

fn default_window_ms() -> u64 {
    60_000
}

fn default_min_calls() -> u32 {
    10
}

fn default_open_ms() -> u64 {
    30_000
}

impl BreakerConfig {
    pub(crate) fn check(&self) -> Result<(), String> {
        if !(1..=100).contains(&self.failure_percent) {
            return Err("breaker.failure_percent must be from 1 to 100".into());
        }
        if !(1_000..=MAX_WINDOW_MS).contains(&self.window_ms) {
            return Err(format!(
                "breaker.window_ms must be from 1000 to {MAX_WINDOW_MS}"
            ));
        }
        if self.min_calls == 0 {
            return Err("breaker.min_calls must be at least 1".into());
        }
        if !(1..=MAX_OPEN_MS).contains(&self.open_ms) {
            return Err(format!("breaker.open_ms must be from 1 to {MAX_OPEN_MS}"));
        }
        Ok(())
    }

    fn seconds(&self) -> usize {
        usize::try_from(self.window_ms.div_ceil(1_000))
            .unwrap_or(1)
            .max(1)
    }
}

/// Where a circuit stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitState {
    /// Calls go through; their results are counted.
    Closed,
    /// Too many failed: the resource's tasks wait, using up no attempts.
    Open,
    /// `open_ms` passed: one task is let through as a probe, and its result decides.
    HalfOpen,
}

impl CircuitState {
    pub const ALL: [Self; 3] = [Self::Closed, Self::Open, Self::HalfOpen];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Closed => "closed",
            Self::Open => "open",
            Self::HalfOpen => "half_open",
        }
    }
}

/// Whether a task may start, or call, now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admit {
    Yes,
    /// Yes, as the probe of a half-open circuit.
    Probe,
    /// No; ask again after that long, or, without one, once something changes.
    No(Option<Duration>),
}

/// The calls of one second.
#[derive(Debug, Clone, Copy, Default)]
struct Second {
    /// Seconds since `base`, plus 1: 0 marks a slot never used.
    at: u64,
    ok: u32,
    failed: u32,
}

/// One resource's breaker: its state, and the calls of the last `window_ms`, a slot a second.
#[derive(Debug)]
pub(crate) struct Circuit {
    state: CircuitState,
    open_until: Option<Instant>,
    probe: Option<TaskId>,
    seconds: Vec<Second>,
    base: Option<Instant>,
}

impl Circuit {
    pub(crate) fn new(config: &BreakerConfig) -> Self {
        Self {
            state: CircuitState::Closed,
            open_until: None,
            probe: None,
            seconds: vec![Second::default(); config.seconds()],
            base: None,
        }
    }

    /// Takes a changed config. A different window starts its counts again.
    pub(crate) fn reconfigure(&mut self, config: &BreakerConfig) {
        if self.seconds.len() != config.seconds() {
            self.seconds = vec![Second::default(); config.seconds()];
        }
    }

    pub(crate) fn state(&self) -> CircuitState {
        self.state
    }

    pub(crate) fn probe(&self) -> Option<TaskId> {
        self.probe
    }

    pub(crate) fn open_until(&self) -> Option<Instant> {
        self.open_until
    }

    fn second(&self, now: Instant) -> u64 {
        self.base
            .map_or(1, |b| now.saturating_duration_since(b).as_secs() + 1)
    }

    /// Calls in the window: (went through, failed).
    pub(crate) fn calls(&self, now: Instant) -> (u32, u32) {
        let current = self.second(now);
        let len = self.seconds.len() as u64;
        self.seconds
            .iter()
            .filter(|s| s.at != 0 && s.at + len > current)
            .fold((0u32, 0u32), |(ok, failed), s| {
                (ok.saturating_add(s.ok), failed.saturating_add(s.failed))
            })
    }

    /// An open circuit whose time is up becomes half-open. Returns the new state if it
    /// changed.
    pub(crate) fn tick(&mut self, now: Instant) -> Option<CircuitState> {
        if self.state == CircuitState::Open && self.open_until.is_none_or(|t| t <= now) {
            self.state = CircuitState::HalfOpen;
            self.open_until = None;
            self.probe = None;
            return Some(CircuitState::HalfOpen);
        }
        None
    }

    /// Whether a task may start now: a half-open circuit lets one through, as its probe.
    pub(crate) fn admit(&self, now: Instant) -> Admit {
        match self.state {
            CircuitState::Closed => Admit::Yes,
            CircuitState::Open => {
                Admit::No(self.open_until.map(|t| t.saturating_duration_since(now)))
            }
            CircuitState::HalfOpen if self.probe.is_none() => Admit::Probe,
            CircuitState::HalfOpen => Admit::No(None),
        }
    }

    /// Whether `task`, running, may call now. The probe may; so may the first caller of a
    /// half-open circuit, which becomes its probe.
    pub(crate) fn admit_call(&self, task: Option<TaskId>, now: Instant) -> Admit {
        match self.state {
            CircuitState::HalfOpen if task.is_some() && self.probe == task => Admit::Yes,
            CircuitState::HalfOpen if task.is_none() => Admit::No(None),
            _ => self.admit(now),
        }
    }

    pub(crate) fn set_probe(&mut self, task: TaskId) {
        self.probe = Some(task);
    }

    /// Records the result of one call by `task`. Counted while closed; while half-open,
    /// the probe's decides. Returns the new state if it changed.
    pub(crate) fn record(
        &mut self,
        task: TaskId,
        ok: bool,
        config: &BreakerConfig,
        now: Instant,
    ) -> Option<CircuitState> {
        match self.state {
            CircuitState::Closed => {
                let base = *self.base.get_or_insert(now);
                let current = now.saturating_duration_since(base).as_secs() + 1;
                let len = self.seconds.len() as u64;
                let slot = self
                    .seconds
                    .get_mut(usize::try_from(current % len).unwrap_or(0))?;
                if slot.at != current {
                    *slot = Second {
                        at: current,
                        ..Second::default()
                    };
                }
                if ok {
                    slot.ok = slot.ok.saturating_add(1);
                    return None;
                }
                slot.failed = slot.failed.saturating_add(1);
                let (went, failed) = self.calls(now);
                let total = u64::from(went) + u64::from(failed);
                let over = u64::from(failed) * 100 >= u64::from(config.failure_percent) * total;
                if total >= u64::from(config.min_calls) && over {
                    self.open(config, now);
                    return Some(CircuitState::Open);
                }
                None
            }
            CircuitState::HalfOpen if self.probe == Some(task) => {
                Some(self.decide(ok, config, now))
            }
            CircuitState::HalfOpen | CircuitState::Open => None,
        }
    }

    /// The task stopped running. If it was the probe, its result decides: `Some(true)`
    /// closes the circuit, `Some(false)` opens it again, `None` (it is only waiting) lets
    /// another task be the probe. Returns the new state if it changed.
    pub(crate) fn task_stopped(
        &mut self,
        task: TaskId,
        verdict: Option<bool>,
        config: &BreakerConfig,
        now: Instant,
    ) -> Option<CircuitState> {
        if self.state != CircuitState::HalfOpen || self.probe != Some(task) {
            return None;
        }
        match verdict {
            Some(ok) => Some(self.decide(ok, config, now)),
            None => {
                self.probe = None;
                None
            }
        }
    }

    fn decide(&mut self, ok: bool, config: &BreakerConfig, now: Instant) -> CircuitState {
        if ok {
            self.state = CircuitState::Closed;
            self.open_until = None;
            self.probe = None;
            self.seconds.iter_mut().for_each(|s| *s = Second::default());
        } else {
            self.open(config, now);
        }
        self.state
    }

    fn open(&mut self, config: &BreakerConfig, now: Instant) {
        self.state = CircuitState::Open;
        self.open_until = Some(now + Duration::from_millis(config.open_ms));
        self.probe = None;
    }
}
