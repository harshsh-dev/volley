//! Rate limits toward downstream systems: token buckets, per queue or per named resource.

use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::circuit::BreakerConfig;

/// Highest accepted `rate_per_sec` and `burst`.
pub const MAX_RATE: u32 = 100_000;

/// While someone waits, tokens worth this much time are kept beyond `burst`, so that a
/// waiter waking a little late does not lower the rate.
const LATE_SLACK_SECS: f64 = 0.05;
/// Most tokens kept that way, so that a high rate does not turn the slack into a big burst.
const LATE_SLACK_TOKENS: f64 = 10.0;
/// How long past its retry time a refused caller still counts as waiting.
const WAIT_GRACE: Duration = Duration::from_millis(100);

/// A rate: `rate_per_sec` on average, at most `burst` at once (up to 10 more while callers
/// are waiting for tokens).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RateLimit {
    pub rate_per_sec: u32,
    #[serde(default = "one")]
    pub burst: u32,
}

fn one() -> u32 {
    1
}

/// When a resource's token is taken.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitMode {
    /// When a task of a queue using the resource is handed to a worker.
    #[default]
    TaskStart,
    /// When a handler asks for it, just before calling the downstream system.
    PerCall,
}

/// Highest accepted `max_in_flight`.
pub const MAX_IN_FLIGHT: u32 = 1_000_000;

/// A named downstream system that several queues may share: how fast, how much at once,
/// and when to stop calling it. On the wire its rate is flat: `rate_per_sec`, `burst`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "WireResource", into = "WireResource")]
pub struct ResourceConfig {
    /// Calls per second; none: no rate limit.
    pub limit: Option<RateLimit>,
    pub mode: LimitMode,
    /// Most tasks (`task_start`) or calls (`per_call`) at once, across every queue naming
    /// it; none: no limit.
    pub max_in_flight: Option<u32>,
    /// When to stop calling it for a while; none: never.
    pub breaker: Option<BreakerConfig>,
}

impl ResourceConfig {
    pub(crate) fn check(&self) -> Result<(), String> {
        if let Some(limit) = self.limit {
            let allowed = 1..=MAX_RATE;
            if !allowed.contains(&limit.rate_per_sec) || !allowed.contains(&limit.burst) {
                return Err(format!(
                    "rate_per_sec and burst must be from 1 to {MAX_RATE}"
                ));
            }
        }
        if self
            .max_in_flight
            .is_some_and(|m| !(1..=MAX_IN_FLIGHT).contains(&m))
        {
            return Err(format!("max_in_flight must be from 1 to {MAX_IN_FLIGHT}"));
        }
        if let Some(b) = &self.breaker {
            b.check()?;
        }
        if self.limit.is_none() && self.max_in_flight.is_none() && self.breaker.is_none() {
            return Err("give a resource rate_per_sec, max_in_flight or a breaker".into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct WireResource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rate_per_sec: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    burst: Option<u32>,
    #[serde(default)]
    mode: LimitMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_in_flight: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    breaker: Option<BreakerConfig>,
}

impl TryFrom<WireResource> for ResourceConfig {
    type Error = String;

    fn try_from(w: WireResource) -> Result<Self, String> {
        let limit = match (w.rate_per_sec, w.burst) {
            (Some(rate_per_sec), burst) => Some(RateLimit {
                rate_per_sec,
                burst: burst.unwrap_or(1),
            }),
            (None, Some(_)) => return Err("burst needs rate_per_sec".into()),
            (None, None) => None,
        };
        Ok(Self {
            limit,
            mode: w.mode,
            max_in_flight: w.max_in_flight,
            breaker: w.breaker,
        })
    }
}

impl From<ResourceConfig> for WireResource {
    fn from(c: ResourceConfig) -> Self {
        Self {
            rate_per_sec: c.limit.map(|l| l.rate_per_sec),
            burst: c.limit.map(|l| l.burst),
            mode: c.mode,
            max_in_flight: c.max_in_flight,
            breaker: c.breaker,
        }
    }
}

/// The state of one token bucket. Not persisted: after a restart it holds one token.
#[derive(Debug, Clone)]
pub(crate) struct Bucket {
    tokens: f64,
    updated: Option<Instant>,
    waited_until: Option<Instant>,
}

impl Default for Bucket {
    fn default() -> Self {
        Self {
            tokens: 1.0,
            updated: None,
            waited_until: None,
        }
    }
}

impl Bucket {
    /// `None` if a token is there to take; otherwise how long until one is.
    pub(crate) fn wait(&mut self, limit: RateLimit, now: Instant) -> Option<Duration> {
        let rate = f64::from(limit.rate_per_sec.max(1));
        let elapsed = self
            .updated
            .map_or(Duration::ZERO, |t| now.saturating_duration_since(t));
        let mut cap = f64::from(limit.burst.max(1));
        if self.waited_until.is_some_and(|t| now <= t) {
            cap += (rate * LATE_SLACK_SECS).min(LATE_SLACK_TOKENS);
        }
        self.tokens = (self.tokens + elapsed.as_secs_f64() * rate).min(cap);
        self.updated = Some(self.updated.map_or(now, |t| t.max(now)));
        // Tolerates rounding in the sum above.
        if self.tokens >= 1.0 - 1e-6 {
            return None;
        }
        let wait = Duration::from_secs_f64((1.0 - self.tokens) / rate);
        self.waited_until = Some(now + wait + WAIT_GRACE);
        Some(wait)
    }

    /// Takes the token that `wait` found.
    pub(crate) fn take(&mut self) {
        self.tokens -= 1.0;
    }
}
