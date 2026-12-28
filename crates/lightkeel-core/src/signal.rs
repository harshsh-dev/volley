//! Signals: data sent to a task from outside, which its handler waits for by name.
//!
//! ```text
//! POST /v1/tasks/{id}/signals {id, name, payload} ─▶ inbox (durable, each id once)
//!                                                     │
//! handler: ctx.await_signal(step, name, timeout) ─────┤ one there: taken, recorded under step
//!                                                     └ none: lease ends, `sleeping` until
//!                                                       a signal of that name or the timeout
//! ```
//!
//! A task with a plan has one inbox, which all of its blocks take from. Taking a signal and
//! recording it as a checkpoint of the execution happen in one store batch, so a signal is
//! delivered once: a handler that runs again finds it in its checkpoints.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Most signals one task takes in its life, delivered or not. Keeps the inbox, and the ids
/// it remembers to drop repeats, bounded.
pub const MAX_SIGNALS: usize = 1_000;

/// Longest signal id.
pub const MAX_SIGNAL_ID_LEN: usize = 256;

/// A signal to send to a task.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignalRequest {
    /// Chosen by the sender. A signal sent again with the same id is dropped, so a sender
    /// can retry safely.
    pub id: String,
    /// What the handler waits for.
    pub name: String,
    #[serde(default)]
    pub payload: Value,
}

/// A signal a task has taken.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Signal {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub payload: Value,
    pub sent_at_ms: u64,
}

/// Answer to sending a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalAck {
    /// False if a signal with this id was sent to the task before: this one was dropped.
    pub accepted: bool,
}

/// Signals a task has taken: those not yet delivered, and the ids of those delivered.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Inbox {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<Signal>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub delivered: Vec<String>,
}

impl Inbox {
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.delivered.is_empty()
    }

    pub(crate) fn knows(&self, id: &str) -> bool {
        self.pending.iter().any(|s| s.id == id) || self.delivered.iter().any(|d| d == id)
    }

    pub(crate) fn len(&self) -> usize {
        self.pending.len() + self.delivered.len()
    }

    /// Takes the oldest pending signal named `name`, and remembers its id.
    pub(crate) fn take(&mut self, name: &str) -> Option<Signal> {
        let i = self.pending.iter().position(|s| s.name == name)?;
        let signal = self.pending.remove(i);
        self.delivered.push(signal.id.clone());
        Some(signal)
    }
}

/// What an execution waits for: a signal named `signal`, recorded under the step `name`,
/// until `deadline_ms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalWait {
    pub name: String,
    pub signal: String,
    pub deadline_ms: u64,
}

/// The signals of an execution, as stored with it: its inbox (a block of a task with a plan
/// uses its task's instead), and what it waits for.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TaskSignals {
    #[serde(default, skip_serializing_if = "Inbox::is_empty")]
    pub inbox: Inbox,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<SignalWait>,
}

impl TaskSignals {
    pub fn is_empty(&self) -> bool {
        self.inbox.is_empty() && self.wait.is_none()
    }
}

/// A handler's wait for a signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitSignalRequest {
    pub lease_token: u64,
    /// The step: the signal is recorded under this name, shared with sub-blocks and sleeps.
    pub name: String,
    /// The signal's name.
    pub signal: String,
    /// How long to wait at most: 1 ms to 365 days.
    pub timeout_ms: u64,
}

/// Answer to a wait for a signal, and what a checkpoint of one holds.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AwaitSignalAck {
    /// The signal, if one came.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<Signal>,
    /// No signal came within the timeout.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub timed_out: bool,
    /// None yet: the lease has ended, and the execution runs again when one comes or the
    /// timeout passes. Never in a checkpoint.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub waiting: bool,
}

impl AwaitSignalAck {
    /// The outcome a checkpoint holds, if a wait for a signal recorded it: not a sub-block's
    /// output or a sleep's.
    pub fn from_checkpoint(output: &Value) -> Option<Self> {
        let map = output.as_object()?;
        let recorded = match (map.get("signal"), map.get("timed_out")) {
            (Some(s), None) => s.is_object(),
            (None, Some(t)) => t == &Value::Bool(true),
            _ => false,
        };
        if !recorded || map.len() != 1 {
            return None;
        }
        serde_json::from_value(output.clone()).ok()
    }
}
