//! The side-effect ledger: a durable record of each call to an outside system, kept by the
//! business occurrence it is for, so that the call is never made twice by accident.
//!
//! ```text
//!            begin                    sending()                  outcome
//!  (none) ──────────▶ not_sent ──────────────────▶ sent_unknown ──────────▶ confirmed
//!                        ▲                              │        └───────▶ rejected
//!                        └──────── not_sent ◀───────────┘  (nothing went out after all)
//! ```
//!
//! An entry is keyed by `(resource, key)` across all tasks: the key names the occurrence
//! (`order-123:2027-01`), not the task or the attempt. Only `not_sent` is ever called again.
//! `sent_unknown` is never retried by itself; `confirmed` and `rejected` return what was
//! saved. Each write is fenced by the lease token of the attempt that owns the entry.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Error, TaskId, validate};

/// Longest resource name.
pub const MAX_RESOURCE_LEN: usize = 128;
/// Longest key.
pub const MAX_KEY_LEN: usize = 512;
/// How long an entry is kept after its last change, unless set otherwise: 30 days. An entry
/// whose outcome is unknown is kept until it is decided.
pub const DEFAULT_RETENTION_MS: u64 = 30 * 24 * 3_600_000;

/// Where a call to an outside system stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EffectState {
    /// Recorded, and nothing went out: always safe to call.
    NotSent,
    /// The request may have gone out, and no answer says what came of it. Never called
    /// again by itself.
    SentUnknown,
    /// The outside system did it.
    Confirmed,
    /// The outside system refused it.
    Rejected,
}

impl EffectState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotSent => "not_sent",
            Self::SentUnknown => "sent_unknown",
            Self::Confirmed => "confirmed",
            Self::Rejected => "rejected",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "not_sent" => Self::NotSent,
            "sent_unknown" => Self::SentUnknown,
            "confirmed" => Self::Confirmed,
            "rejected" => Self::Rejected,
            _ => return None,
        })
    }

    /// Its outcome is known: it returns what was saved.
    pub fn decided(self) -> bool {
        matches!(self, Self::Confirmed | Self::Rejected)
    }
}

/// One entry of the ledger, as stored and as listed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectRecord {
    pub resource: String,
    pub key: String,
    pub state: EffectState,
    /// The execution (task or block) that owns it, and the attempt and lease it had.
    pub task_id: TaskId,
    pub attempt: u32,
    pub lease_token: u64,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    /// When it was marked `sent_unknown`: the request was about to go out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sending_at_ms: Option<u64>,
    /// When its outcome was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at_ms: Option<u64>,
    /// What the handler saved with the outcome, returned to later attempts and tasks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Value>,
    /// When it is dropped; `None` while its outcome is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    /// The task of the resource's verifier that looks its outcome up, while one runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_task_id: Option<TaskId>,
    /// Its outcome is unknown and no verifier will find it: a person or a system decides it
    /// with `reconcile`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub needs_reconciliation: bool,
}

/// What came of a call, as the attempt that made it reports it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectOutcome {
    /// `confirmed`, `rejected`, or `not_sent` when nothing went out after all.
    pub state: EffectState,
    /// Saved with a confirmation or rejection, and returned to later attempts.
    #[serde(default)]
    pub outcome: Option<Value>,
}

impl EffectOutcome {
    pub fn new(state: EffectState, outcome: Option<Value>) -> Self {
        Self { state, outcome }
    }
}

/// The answer to `effect_await`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectAwaitAck {
    pub state: EffectState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Value>,
    /// True: the outcome is unknown, so the lease ended. The execution runs again once it is
    /// decided, without using up an attempt.
    pub waiting: bool,
    /// While it waits: no verifier will decide it, so it waits for `reconcile`.
    #[serde(default)]
    pub needs_reconciliation: bool,
}

/// A decision on an unknown outcome, by a verifier or by `reconcile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// It took effect: the waiting executions get `confirmed`, with the value.
    Confirmed,
    /// It did not take effect: the call is made again, under the same key.
    Rejected,
}

/// `POST /v1/tasks/{id}/reconcile`: decides the unknown outcome that the task waits for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconcileRequest {
    pub outcome: Verdict,
    /// Saved with a confirmation, and returned to the handler.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Value>,
    /// Why, for the audit log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// The answer to `begin`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EffectBegun {
    pub state: EffectState,
    /// True: this attempt owns the entry and may make the call. False: do not call;
    /// `state` and `outcome` say what happened before.
    pub call: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Value>,
    /// The execution that made the call, when it is not this one.
    pub task_id: TaskId,
}

/// Who asks: an execution and the lease of its current attempt.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Owner {
    pub task_id: TaskId,
    pub attempt: u32,
    pub lease_token: u64,
}

type EffectKey = (String, String);

#[derive(Debug)]
pub(crate) struct Ledger {
    entries: HashMap<EffectKey, EffectRecord>,
    /// When entries are dropped; lazily cleaned: an entry counts only if its time matches.
    expiry: BTreeSet<(u64, EffectKey)>,
    /// Entries changed since the last drain: written if still there, deleted if not.
    dirty: BTreeSet<EffectKey>,
    retention_ms: u64,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            expiry: BTreeSet::new(),
            dirty: BTreeSet::new(),
            retention_ms: DEFAULT_RETENTION_MS,
        }
    }
}

/// A resource name, as a verifier's queue names it.
pub(crate) fn check_resource(resource: &str) -> Result<(), Error> {
    check_names(resource, "-")
}

fn check_names(resource: &str, key: &str) -> Result<(), Error> {
    for (what, s, max) in [
        ("resource", resource, MAX_RESOURCE_LEN),
        ("key", key, MAX_KEY_LEN),
    ] {
        if s.is_empty() || s.len() > max {
            return Err(Error::Invalid(format!(
                "an effect's {what} has 1 to {max} bytes"
            )));
        }
        if s.chars().any(char::is_control) {
            return Err(Error::Invalid(format!(
                "an effect's {what} has no control characters"
            )));
        }
    }
    Ok(())
}

fn conflict(resource: &str, key: &str, why: &str) -> Error {
    Error::EffectConflict(format!("effect {resource}/{key}: {why}"))
}

impl Ledger {
    pub(crate) fn set_retention(&mut self, retention_ms: u64) {
        self.retention_ms = retention_ms.max(1);
    }

    pub(crate) fn get(&self, resource: &str, key: &str) -> Option<&EffectRecord> {
        self.entries.get(&(resource.to_owned(), key.to_owned()))
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Entries in key order, filtered, after `after` (resource, key), at most `limit`.
    pub(crate) fn list(
        &self,
        resource: Option<&str>,
        state: Option<EffectState>,
        after: Option<(&str, &str)>,
        limit: usize,
    ) -> Vec<EffectRecord> {
        let mut out: Vec<&EffectRecord> = self
            .entries
            .values()
            .filter(|e| resource.is_none_or(|r| e.resource == r))
            .filter(|e| state.is_none_or(|s| e.state == s))
            .filter(|e| after.is_none_or(|(r, k)| (e.resource.as_str(), e.key.as_str()) > (r, k)))
            .collect();
        out.sort_by(|a, b| (&a.resource, &a.key).cmp(&(&b.resource, &b.key)));
        out.into_iter().take(limit).cloned().collect()
    }

    /// Per resource: how many entries are in each state, and when the oldest entry whose
    /// outcome is unknown was sent (unix ms).
    pub(crate) fn stats(&self) -> BTreeMap<String, EffectStats> {
        let mut out: BTreeMap<String, EffectStats> = BTreeMap::new();
        for e in self.entries.values() {
            let s = out.entry(e.resource.clone()).or_default();
            match e.state {
                EffectState::NotSent => s.not_sent += 1,
                EffectState::SentUnknown => {
                    s.sent_unknown += 1;
                    let at = e.sending_at_ms.unwrap_or(e.updated_at_ms);
                    s.oldest_unknown_ms = Some(s.oldest_unknown_ms.map_or(at, |o| o.min(at)));
                }
                EffectState::Confirmed => s.confirmed += 1,
                EffectState::Rejected => s.rejected += 1,
            }
        }
        out
    }

    /// Records that `who` is about to make the call, unless it must not: see [`EffectBegun`].
    /// `live` tells whether an execution still holds the lease it had.
    pub(crate) fn begin(
        &mut self,
        resource: &str,
        key: &str,
        who: Owner,
        now_ms: u64,
        live: impl Fn(TaskId, u64) -> bool,
    ) -> Result<EffectBegun, Error> {
        check_names(resource, key)?;
        let k = (resource.to_owned(), key.to_owned());
        if let Some(e) = self.entries.get(&k) {
            if e.state != EffectState::NotSent {
                return Ok(EffectBegun {
                    state: e.state,
                    call: false,
                    outcome: e.outcome.clone(),
                    task_id: e.task_id,
                });
            }
            let mine = e.task_id == who.task_id && e.lease_token == who.lease_token;
            if !mine && e.task_id != who.task_id && live(e.task_id, e.lease_token) {
                // Another execution is about to make this call: wait for it.
                return Err(Error::EffectBusy(format!(
                    "effect {resource}/{key} is being sent by task {}",
                    e.task_id
                )));
            }
            if mine {
                return Ok(EffectBegun {
                    state: EffectState::NotSent,
                    call: true,
                    outcome: None,
                    task_id: who.task_id,
                });
            }
        }
        let created_at_ms = self.entries.get(&k).map_or(now_ms, |e| e.created_at_ms);
        self.put(EffectRecord {
            resource: k.0.clone(),
            key: k.1.clone(),
            state: EffectState::NotSent,
            task_id: who.task_id,
            attempt: who.attempt,
            lease_token: who.lease_token,
            created_at_ms,
            updated_at_ms: now_ms,
            sending_at_ms: None,
            decided_at_ms: None,
            outcome: None,
            expires_at_ms: None,
            verify_task_id: None,
            needs_reconciliation: false,
        });
        Ok(EffectBegun {
            state: EffectState::NotSent,
            call: true,
            outcome: None,
            task_id: who.task_id,
        })
    }

    /// The request is about to go out: from now on its outcome is unknown until decided.
    pub(crate) fn sending(
        &mut self,
        resource: &str,
        key: &str,
        who: Owner,
        now_ms: u64,
    ) -> Result<(), Error> {
        check_names(resource, key)?;
        let k = (resource.to_owned(), key.to_owned());
        let e = self
            .entries
            .get(&k)
            .ok_or_else(|| conflict(resource, key, "not begun"))?;
        if e.task_id != who.task_id || e.lease_token != who.lease_token {
            return Err(conflict(resource, key, "owned by another attempt"));
        }
        match e.state {
            EffectState::NotSent => {}
            EffectState::SentUnknown => return Ok(()),
            _ => return Err(conflict(resource, key, "already decided")),
        }
        let mut e = e.clone();
        e.state = EffectState::SentUnknown;
        e.sending_at_ms = Some(now_ms);
        e.updated_at_ms = now_ms;
        self.put(e);
        Ok(())
    }

    /// Records the outcome: `confirmed`, `rejected`, or `not_sent` when it turned out that
    /// nothing went out. Only the attempt that owns the entry may, even after its lease.
    pub(crate) fn decide(
        &mut self,
        resource: &str,
        key: &str,
        who: Owner,
        state: EffectState,
        outcome: Option<Value>,
        now_ms: u64,
    ) -> Result<(), Error> {
        check_names(resource, key)?;
        if state == EffectState::SentUnknown {
            return Err(Error::Invalid(
                "an outcome is confirmed, rejected or not_sent".into(),
            ));
        }
        if let Some(v) = &outcome {
            validate::json("an effect's outcome", v)?;
        }
        let k = (resource.to_owned(), key.to_owned());
        let e = self
            .entries
            .get(&k)
            .ok_or_else(|| conflict(resource, key, "not begun"))?;
        if e.task_id != who.task_id || e.lease_token != who.lease_token {
            return Err(conflict(resource, key, "owned by another attempt"));
        }
        if e.state.decided() {
            // Sent again, say after a lost answer: the same outcome is fine.
            return if e.state == state && e.outcome == outcome {
                Ok(())
            } else {
                Err(conflict(resource, key, "already decided otherwise"))
            };
        }
        let mut e = e.clone();
        e.state = state;
        e.outcome = if state.decided() { outcome } else { None };
        e.decided_at_ms = state.decided().then_some(now_ms);
        if state == EffectState::NotSent {
            e.sending_at_ms = None;
        }
        e.verify_task_id = None;
        e.needs_reconciliation = false;
        e.updated_at_ms = now_ms;
        self.put(e);
        Ok(())
    }

    /// Decides an unknown outcome from outside the attempt that made the call: by the
    /// resource's verifier, or by `reconcile`. `Confirmed` saves `outcome`, which later
    /// attempts get; `NotSent` (it did not take effect) lets the call be made again.
    pub(crate) fn settle(
        &mut self,
        resource: &str,
        key: &str,
        state: EffectState,
        outcome: Option<Value>,
        now_ms: u64,
    ) -> Result<(), Error> {
        if !matches!(state, EffectState::Confirmed | EffectState::NotSent) {
            return Err(Error::Invalid(
                "an unknown outcome is settled as confirmed, or as not taken effect".into(),
            ));
        }
        if let Some(v) = &outcome {
            validate::json("an effect's outcome", v)?;
        }
        let k = (resource.to_owned(), key.to_owned());
        let e = self
            .entries
            .get(&k)
            .ok_or_else(|| conflict(resource, key, "not begun"))?;
        if e.state != EffectState::SentUnknown {
            return Err(conflict(resource, key, "its outcome is not unknown"));
        }
        let mut e = e.clone();
        e.state = state;
        e.outcome = if state.decided() { outcome } else { None };
        e.decided_at_ms = state.decided().then_some(now_ms);
        if state == EffectState::NotSent {
            e.sending_at_ms = None;
        }
        e.verify_task_id = None;
        e.needs_reconciliation = false;
        e.updated_at_ms = now_ms;
        self.put(e);
        Ok(())
    }

    /// While its outcome is unknown: the verification that runs for it, or that none will
    /// and it needs reconciliation.
    pub(crate) fn set_verification(
        &mut self,
        resource: &str,
        key: &str,
        verify_task_id: Option<TaskId>,
        needs_reconciliation: bool,
    ) {
        let k = (resource.to_owned(), key.to_owned());
        let Some(e) = self.entries.get_mut(&k) else {
            return;
        };
        if e.state != EffectState::SentUnknown
            || (e.verify_task_id == verify_task_id
                && e.needs_reconciliation == needs_reconciliation)
        {
            return;
        }
        e.verify_task_id = verify_task_id;
        e.needs_reconciliation = needs_reconciliation;
        self.dirty.insert(k);
    }

    /// The entries whose verification task runs, with that task.
    pub(crate) fn verifying(&self) -> impl Iterator<Item = (TaskId, &EffectRecord)> {
        self.entries
            .values()
            .filter_map(|e| e.verify_task_id.map(|t| (t, e)))
    }

    /// Stores `e` and (re)sets when it is dropped.
    fn put(&mut self, mut e: EffectRecord) {
        e.expires_at_ms = (e.state != EffectState::SentUnknown)
            .then(|| e.updated_at_ms.saturating_add(self.retention_ms));
        let k = (e.resource.clone(), e.key.clone());
        if let Some(at) = e.expires_at_ms {
            self.expiry.insert((at, k.clone()));
        }
        self.dirty.insert(k.clone());
        self.entries.insert(k, e);
    }

    /// After a restart.
    pub(crate) fn restore(&mut self, e: EffectRecord) {
        let k = (e.resource.clone(), e.key.clone());
        if let Some(at) = e.expires_at_ms {
            self.expiry.insert((at, k.clone()));
        }
        self.entries.insert(k, e);
    }

    /// Drops entries whose time is up. Returns how many.
    pub(crate) fn expire(&mut self, now_ms: u64) -> usize {
        let mut dropped = 0;
        while let Some((at, _)) = self.expiry.first() {
            if *at > now_ms {
                break;
            }
            let Some((at, k)) = self.expiry.pop_first() else {
                break;
            };
            if self.entries.get(&k).and_then(|e| e.expires_at_ms) == Some(at) {
                self.entries.remove(&k);
                self.dirty.insert(k);
                dropped += 1;
            }
        }
        dropped
    }

    /// Changed entries since the last call: `Ok` to write, `Err` (resource, key) to delete.
    pub(crate) fn drain(&mut self) -> Vec<Result<EffectRecord, (String, String)>> {
        std::mem::take(&mut self.dirty)
            .into_iter()
            .map(|k| self.entries.get(&k).cloned().ok_or(k))
            .collect()
    }
}

/// Counts of one resource's entries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EffectStats {
    pub not_sent: u64,
    pub sent_unknown: u64,
    pub confirmed: u64,
    pub rejected: u64,
    /// When the oldest entry whose outcome is unknown was sent (unix ms).
    pub oldest_unknown_ms: Option<u64>,
}
