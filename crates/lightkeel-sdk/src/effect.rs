//! Calls to outside systems, recorded in the orchestrator's side-effect ledger before they
//! are made, so that a retry never makes a call that may already have gone out.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use lightkeel_core::{EffectState, TaskId};
use serde_json::Value;

use crate::client::Client;
use crate::worker::{HandlerError, TaskContext, call_failure, timeout_within};

/// What the call came to, as the handler tells it.
#[derive(Debug, Clone, PartialEq)]
pub enum Decided {
    /// The outside system did it. The value is saved and returned to later attempts.
    Confirmed(Value),
    /// The outside system refused it. Saved like a confirmation.
    Rejected(Value),
    /// Nothing went out after all (the connection failed, say): it may be called again.
    NotSent,
}

/// What came of a call: now, or in an earlier attempt or task.
#[derive(Debug, Clone, PartialEq)]
pub enum EffectResult {
    Confirmed(Value),
    Rejected(Value),
}

/// Handed to the function that makes the call: tells the ledger when the request goes out.
#[derive(Clone)]
pub struct EffectCall {
    client: Client,
    id: TaskId,
    token: u64,
    resource: String,
    key: String,
    deadline: Option<tokio::time::Instant>,
    calls: reqwest::Client,
    phase: Arc<Phase>,
}

#[derive(Default)]
struct Phase {
    /// `sending()` was recorded: from now on, the outcome is unknown until decided.
    sent: AtomicBool,
    /// It turned out that nothing went out.
    not_sent: AtomicBool,
}

impl EffectCall {
    /// Call right before the request goes out. It returns once the orchestrator has
    /// recorded that the outcome may from now on be unknown; until then nothing may be sent.
    /// After an error here, nothing was sent.
    pub async fn sending(&self) -> Result<(), HandlerError> {
        if self.phase.sent.load(Ordering::Acquire) {
            return Ok(());
        }
        self.client
            .effect_sending(self.id, self.token, &self.resource, &self.key)
            .await
            .map_err(|err| {
                if err.is_lease_lost() {
                    HandlerError::lease_lost()
                } else {
                    HandlerError::retryable(format!(
                        "could not record that effect {}/{} is sending: {err}",
                        self.resource, self.key
                    ))
                }
            })?;
        self.phase.sent.store(true, Ordering::Release);
        Ok(())
    }

    /// Nothing went out after all: the call may be made again, by a later attempt.
    pub fn not_sent(&self) {
        self.phase.not_sent.store(true, Ordering::Release);
    }

    /// Sends an HTTP request as the call, with the attempt's deadline like
    /// [`TaskContext::send`]: records [`Self::sending`] first, and [`Self::not_sent`] if the
    /// connection could not be made. Any other failure leaves the outcome unknown.
    pub async fn send(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Duration,
    ) -> Result<reqwest::Response, HandlerError> {
        let timeout = timeout_within(self.deadline, timeout)?;
        let request = request
            .timeout(timeout)
            .build()
            .map_err(|e| HandlerError::fatal(format!("invalid request: {e}")))?;
        let target = format!("{} {}", request.method(), request.url());
        self.sending().await?;
        self.calls.execute(request).await.map_err(|e| {
            if e.is_connect() && !e.is_timeout() {
                self.not_sent();
            }
            HandlerError::retryable(call_failure(&target, timeout, &e))
        })
    }

    /// The occurrence this call is for.
    pub fn key(&self) -> &str {
        &self.key
    }
}

impl TaskContext {
    /// Makes a call to an outside system at most once for one business occurrence:
    /// `resource` names the system (`"payments"`), `key` the occurrence
    /// (`"order-123:2027-01"`), the same for every attempt and every task that is about it.
    ///
    /// The call is recorded before `f` runs. `f` calls [`EffectCall::sending`] (or uses
    /// [`EffectCall::send`]) right before the request goes out, and says what came of it.
    /// - An error before `sending()` leaves the call `not_sent`: the attempt's retry calls
    ///   again.
    /// - After `sending()`, an error, a timeout, a cancel or a crash leaves the outcome
    ///   unknown, and it is never called again by itself. The execution then waits, holding
    ///   no worker, until the outcome is known: the resource's verifier looks it up (see
    ///   `QueueConfig::verifies`), or, with none, a person or a system decides it with
    ///   [`Client::reconcile`](crate::Client::reconcile). This returns an error that ends the
    ///   attempt, like [`TaskContext::sleep`]: let it pass. Every later attempt or task for
    ///   the same occurrence waits the same way.
    /// - Once known, the handler runs again from the start, without using up an attempt:
    ///   confirmed, it gets the saved result; not taken effect, `f` is run again.
    /// - Once confirmed or rejected, `f` is not run again: later attempts and tasks get the
    ///   saved result.
    ///
    /// While another execution may be sending the same occurrence, this fails with a
    /// retryable error.
    pub async fn effect<F, Fut>(
        &self,
        resource: &str,
        key: &str,
        f: F,
    ) -> Result<EffectResult, HandlerError>
    where
        F: FnOnce(EffectCall) -> Fut,
        Fut: Future<Output = Result<Decided, HandlerError>>,
    {
        let begun = self
            .client
            .effect_begin(self.id, self.fencing_token, resource, key)
            .await
            .map_err(|err| {
                if err.is_lease_lost() {
                    HandlerError::lease_lost()
                } else if matches!(&err, crate::ClientError::Api { code, .. } if code == "effect_busy")
                {
                    HandlerError::retryable(err.to_string())
                } else if err.is_rejected() {
                    HandlerError::fatal(format!("effect {resource}/{key}: {err}"))
                } else {
                    HandlerError::retryable(format!("effect {resource}/{key}: {err}"))
                }
            })?;
        if !begun.call {
            let saved = begun.outcome.unwrap_or(Value::Null);
            return match begun.state {
                EffectState::Confirmed => Ok(EffectResult::Confirmed(saved)),
                EffectState::Rejected => Ok(EffectResult::Rejected(saved)),
                EffectState::SentUnknown | EffectState::NotSent => {
                    let why = format!("sent by task {} with no known outcome", begun.task_id);
                    self.wait_for_outcome(resource, key, &why).await
                }
            };
        }
        let call = EffectCall {
            client: self.client.clone(),
            id: self.id,
            token: self.fencing_token,
            resource: resource.to_owned(),
            key: key.to_owned(),
            deadline: self.deadline(),
            calls: self.calls.clone(),
            phase: Arc::default(),
        };
        let phase = Arc::clone(&call.phase);
        let out = f(call).await;
        let sent = phase.sent.load(Ordering::Acquire);
        let not_sent = phase.not_sent.load(Ordering::Acquire);
        let decided = match &out {
            Ok(Decided::Confirmed(v)) => Some((EffectState::Confirmed, Some(v.clone()))),
            Ok(Decided::Rejected(v)) => Some((EffectState::Rejected, Some(v.clone()))),
            Ok(Decided::NotSent) => Some((EffectState::NotSent, None)),
            Err(_) if sent && not_sent => Some((EffectState::NotSent, None)),
            Err(_) => None,
        };
        if let Some((state, outcome)) = &decided
            && (sent || *state != EffectState::NotSent)
        {
            self.record(resource, key, *state, outcome.as_ref()).await;
        }
        match (out, decided) {
            (Ok(Decided::Confirmed(v)), _) => Ok(EffectResult::Confirmed(v)),
            (Ok(Decided::Rejected(v)), _) => Ok(EffectResult::Rejected(v)),
            (Ok(Decided::NotSent), _) => Err(HandlerError::retryable(format!(
                "effect {resource}/{key} was not sent; the next attempt sends it"
            ))),
            (Err(e), _) if e.lease_is_lost() => Err(e),
            (Err(e), None) if sent => self.wait_for_outcome(resource, key, &e.message).await,
            (Err(e), _) => Err(e),
        }
    }

    /// The outcome of the call is unknown: waits until it is known, holding no worker.
    async fn wait_for_outcome(
        &self,
        resource: &str,
        key: &str,
        why: &str,
    ) -> Result<EffectResult, HandlerError> {
        let ack = self
            .client
            .effect_await(self.id, self.fencing_token, resource, key)
            .await
            .map_err(|err| {
                if err.is_lease_lost() {
                    HandlerError::lease_lost()
                } else if err.is_rejected() {
                    unknown(resource, key, &format!("{why}; {err}"))
                } else {
                    // The next attempt finds it unknown, and waits.
                    HandlerError::retryable(format!("effect {resource}/{key}: {err}"))
                }
            })?;
        if ack.waiting {
            if ack.needs_reconciliation {
                tracing::warn!(
                    resource,
                    key,
                    why,
                    "the outcome of a call is unknown: the task waits for reconcile"
                );
            }
            return Err(HandlerError::sleeping());
        }
        let saved = ack.outcome.unwrap_or(Value::Null);
        match ack.state {
            EffectState::Confirmed => Ok(EffectResult::Confirmed(saved)),
            EffectState::Rejected => Ok(EffectResult::Rejected(saved)),
            EffectState::NotSent => Err(HandlerError::retryable(format!(
                "effect {resource}/{key} did not take effect; the next attempt sends it"
            ))),
            EffectState::SentUnknown => Err(unknown(resource, key, why)),
        }
    }

    /// Saves the outcome. Tried a few times: without it the entry stays `sent_unknown`,
    /// which is safe but needs someone to look at it.
    async fn record(&self, resource: &str, key: &str, state: EffectState, outcome: Option<&Value>) {
        let mut backoff = Duration::from_millis(100);
        for tries in 1..=5 {
            match self
                .client
                .effect_outcome(self.id, self.fencing_token, resource, key, state, outcome)
                .await
            {
                Ok(()) => return,
                Err(err) if err.is_rejected() || tries == 5 => {
                    tracing::warn!(%err, resource, key, "could not record the effect's outcome; it stays sent_unknown");
                    return;
                }
                Err(err) => {
                    tracing::warn!(%err, resource, key, "recording the effect's outcome failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }
}

fn unknown(resource: &str, key: &str, why: &str) -> HandlerError {
    HandlerError::fatal(format!(
        "effect {resource}/{key} may have gone out, with no known outcome ({why}); \
         it is not sent again until its outcome is known"
    ))
}
