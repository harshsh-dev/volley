use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use std::collections::HashMap;

use lightkeel_core::{
    AwaitRequest, AwaitSignalAck, AwaitSignalRequest, ChildGroup, Failure, Join, LeasedTask,
    MAX_SPAWN_BATCH, OnFailure, Outcome, ParentClose, Signal, SpawnRequest, SubmitRequest, TaskId,
    TaskView,
};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::sync::{Semaphore, watch};
use tracing::{Instrument, field};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::client::Client;
use crate::propagation;

/// Same as `lightkeel_telemetry::HISTORY`; the SDK does not depend on that crate.
const HISTORY: &str = "lightkeel::history";

/// Time kept back from an outgoing call's timeout, so that the call fails before the attempt
/// does and the handler can still report why.
pub const CALL_MARGIN: Duration = Duration::from_millis(50);

/// What a handler receives for one execution.
#[derive(Debug, Clone)]
pub struct TaskContext {
    /// Id of this execution. Stable across retries.
    pub id: TaskId,
    pub queue: String,
    /// 1 for the first execution, 2 for the first retry, and so on.
    pub attempt: u32,
    pub payload: Value,
    /// For a block of a multi-block task: the task's id.
    pub parent_id: Option<TaskId>,
    /// For a block of a multi-block task: the block's name. Dispatch on it.
    pub block: Option<String>,
    /// For a block: the task's input.
    pub task_payload: Value,
    /// For a block: results of the task's blocks that already succeeded, by name.
    pub results: Map<String, Value>,
    /// For a block of the task's `on_failure` steps: what went wrong.
    pub failure: Option<Failure>,
    /// Lease token of this attempt, also usable as a fencing token downstream: it is
    /// strictly larger for every new lease, so a system that remembers the largest token
    /// it has seen can reject writes from a stale worker.
    pub fencing_token: u64,
    pub(crate) checkpoints: HashMap<String, Value>,
    /// Children spawned per group by this run of the handler: where its next spawn starts.
    spawned: HashMap<String, u32>,
    pub(crate) client: Client,
    cancel: watch::Receiver<bool>,
    /// When the attempt times out, on this worker's clock.
    deadline: Option<tokio::time::Instant>,
    /// Threads for [`TaskContext::run_blocking`], shared by the worker's executions.
    blocking: Arc<Semaphore>,
    /// For [`TaskContext::send`]: separate from the orchestrator's client.
    pub(crate) calls: reqwest::Client,
}

impl TaskContext {
    /// Runs one sub-block: a step whose completion is recorded durably before the handler
    /// moves on. If an earlier attempt already completed it, `f` is not run and the saved
    /// output is returned instead, so a retried execution resumes after its last
    /// completed sub-block.
    ///
    /// `f` receives an idempotency key that is the same on every attempt. Pass it to the
    /// system the sub-block writes to: if the worker crashes after the write but before
    /// the checkpoint is saved, the sub-block runs again and the key lets that system
    /// drop the duplicate.
    ///
    /// Sub-blocks of one execution run one after another (this takes `&mut self`), and
    /// their names must be unique within the execution.
    pub async fn sub_block<T, F, Fut>(&mut self, name: &str, f: F) -> Result<T, HandlerError>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce(String) -> Fut,
        Fut: Future<Output = Result<T, HandlerError>>,
    {
        if let Some(saved) = self.checkpoints.get(name) {
            tracing::debug!(sub_block = name, "sub-block already completed; skipping");
            return serde_json::from_value(saved.clone()).map_err(|e| {
                HandlerError::fatal(format!("checkpoint {name} does not decode: {e}"))
            });
        }
        let span = tracing::info_span!(
            "task.sub_block",
            otel.name = format!("sub-block {name}"),
            sub_block = name
        );
        let out = f(self.idempotency_key(name)).instrument(span).await?;
        let value = serde_json::to_value(&out)
            .map_err(|e| HandlerError::fatal(format!("sub-block {name} output: {e}")))?;
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match self
                .client
                .checkpoint(self.id, self.fencing_token, name, &value)
                .await
            {
                Ok(_) => break,
                Err(err) if err.is_lease_lost() => {
                    return Err(HandlerError::lease_lost());
                }
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "checkpoint {name} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not save checkpoint {name}: {err}"
                        )));
                    }
                    tracing::warn!(%err, sub_block = name, "checkpoint failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
        self.checkpoints.insert(name.to_owned(), value);
        Ok(out)
    }

    /// Sleeps durably: the orchestrator ends this attempt's lease, frees the worker and runs
    /// the handler again from the start once `duration` has passed, also across restarts of
    /// the orchestrator or the worker. Return the error at once, with `?`:
    ///
    /// ```ignore
    /// ctx.sleep("cool-down", Duration::from_secs(600)).await?;
    /// ```
    ///
    /// When the handler runs again, this sleep is recorded under `name`, so the call returns
    /// `Ok(())` at once; put work that must not repeat before it into sub-blocks. Names are
    /// shared with sub-blocks and must be unique within the execution. A sleep does not use
    /// up an attempt, and the execution keeps its concurrency key while it sleeps.
    pub async fn sleep(&mut self, name: &str, duration: Duration) -> Result<(), HandlerError> {
        if self.checkpoints.contains_key(name) {
            return Ok(());
        }
        let ms = u64::try_from(duration.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match self
                .client
                .sleep(self.id, self.fencing_token, name, ms)
                .await
            {
                // Asleep, or ended; either way this attempt is over.
                Ok(_) => return Err(HandlerError::sleeping()),
                // A lost answer to an earlier try that put it to sleep also ends up here.
                Err(err) if err.is_lease_lost() => return Err(HandlerError::lease_lost()),
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "sleep {name} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not start sleep {name}: {err}"
                        )));
                    }
                    tracing::warn!(%err, sleep = name, "sleep failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Waits for a signal named `signal`, sent to this task with [`crate::Client::signal`],
    /// for at most `timeout`. Returns it, or `None` if none came in time:
    ///
    /// ```ignore
    /// match ctx.await_signal("approval", "approve", Duration::from_secs(86_400)).await? {
    ///     Some(signal) => approve(signal.payload).await?,
    ///     None => escalate().await?,
    /// }
    /// ```
    ///
    /// A signal sent earlier is taken at once. Otherwise the orchestrator ends this attempt's
    /// lease and frees the worker, like [`Self::sleep`]: return the error with `?`, and the
    /// handler runs again from the start once a signal comes or the timeout passes, also
    /// across restarts. The outcome is recorded under the step `name` (shared with sub-blocks
    /// and sleeps), so when the handler runs again this call returns it at once; each signal
    /// is delivered once. The timeout counts from the first call. A task with a plan has one
    /// set of signals, for all of its blocks.
    pub async fn await_signal(
        &mut self,
        name: &str,
        signal: &str,
        timeout: Duration,
    ) -> Result<Option<Signal>, HandlerError> {
        if let Some(saved) = self.checkpoints.get(name) {
            let ack = AwaitSignalAck::from_checkpoint(saved).ok_or_else(|| {
                HandlerError::fatal(format!(
                    "step {name} was recorded by a sub-block or sleep, not by a wait for a signal"
                ))
            })?;
            return Ok(ack.signal);
        }
        let req = AwaitSignalRequest {
            lease_token: self.fencing_token,
            name: name.to_owned(),
            signal: signal.to_owned(),
            timeout_ms: u64::try_from(timeout.as_millis())
                .unwrap_or(u64::MAX)
                .max(1),
        };
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match self.client.await_signal(self.id, &req).await {
                Ok(ack) if ack.waiting => return Err(HandlerError::sleeping()),
                Ok(ack) => {
                    let value = serde_json::to_value(&ack).unwrap_or_default();
                    self.checkpoints.insert(name.to_owned(), value);
                    return Ok(ack.signal);
                }
                // A lost answer to an earlier try that started the wait also ends up here.
                Err(err) if err.is_lease_lost() => return Err(HandlerError::lease_lost()),
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "waiting for signal {signal} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not wait for signal {signal}: {err}"
                        )));
                    }
                    tracing::warn!(%err, signal, "waiting for a signal failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Waits for permission to call the resource `name` once (its rate, `max_in_flight` and
    /// circuit, in `per_call` mode). Call it right before each call, and keep the permit
    /// until the call is done: dropping it gives the slot back. It returns at once if the
    /// resource limits task starts instead, so the mode can be changed without changing
    /// handlers. The task keeps its worker slot while it waits.
    pub async fn acquire(&self, name: &str) -> Result<Permit, HandlerError> {
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            if self.is_cancelled() {
                return Err(HandlerError::fatal(
                    "cancelled while waiting for a rate limit",
                ));
            }
            let holder = Some((self.id, self.fencing_token));
            match self
                .client
                .acquire_for(name, Duration::from_secs(5), holder)
                .await
            {
                Ok((true, permit)) => {
                    return Ok(Permit {
                        client: self.client.clone(),
                        resource: name.to_owned(),
                        task: self.id,
                        permit,
                    });
                }
                Ok((false, _)) => tries = 0,
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!(
                        "acquiring {name} was rejected: {err}"
                    )));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!(
                            "could not acquire {name}: {err}"
                        )));
                    }
                    tracing::warn!(%err, resource = name, "acquire failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Reports that a call to the downstream resource `name` went through, for its circuit
    /// breaker. See [`Self::downstream_failed`].
    pub async fn downstream_ok(&self, name: &str) {
        self.report_downstream(name, true).await;
    }

    /// Reports that a call to the downstream resource `name` failed: an error or a timeout
    /// of the other system, not a bad request of this one. When too many of a resource's
    /// calls fail, its circuit opens and its tasks wait, using up no attempts, until a probe
    /// goes through. A failed report is logged, not returned.
    pub async fn downstream_failed(&self, name: &str) {
        self.report_downstream(name, false).await;
    }

    async fn report_downstream(&self, name: &str, ok: bool) {
        match self
            .client
            .report_downstream(self.id, self.fencing_token, name, ok)
            .await
        {
            Ok(Some(lightkeel_core::CircuitState::Open)) if !ok => {
                tracing::warn!(resource = name, "the circuit of the resource is open");
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(%err, resource = name, "reporting a call failed"),
        }
    }

    /// Starts child tasks: ordinary tasks, with or without a plan, in any queue. Each call
    /// adds them to group `group`, numbered in the order given. Returns their ids once they
    /// are durable.
    ///
    /// Spawning is idempotent: when the handler runs again (after a wait, a crash or a
    /// retry), repeating the same calls in the same order creates no child twice. So keep
    /// what a run spawns the same on every run, and spawn before awaiting the group. A large
    /// list is sent in calls of 1,000, each its own store transaction.
    ///
    /// Unfinished children are cancelled when this execution ends; see [`Self::spawn_with`].
    pub async fn spawn(
        &mut self,
        group: &str,
        children: Vec<SubmitRequest>,
    ) -> Result<Vec<TaskId>, HandlerError> {
        self.spawn_with(group, children, ParentClose::Cancel).await
    }

    /// Like [`Self::spawn`], with what happens to unfinished children when this execution
    /// ends: `Cancel` them (the default) or `Abandon` them to run on.
    pub async fn spawn_with(
        &mut self,
        group: &str,
        children: Vec<SubmitRequest>,
        on_parent_close: ParentClose,
    ) -> Result<Vec<TaskId>, HandlerError> {
        let mut ids = Vec::with_capacity(children.len());
        let mut start = self.spawned.get(group).copied().unwrap_or(0);
        let mut rest = children.into_iter().peekable();
        while rest.peek().is_some() {
            let chunk: Vec<SubmitRequest> = rest.by_ref().take(MAX_SPAWN_BATCH).collect();
            let len = u32::try_from(chunk.len()).unwrap_or(u32::MAX);
            let request = SpawnRequest {
                lease_token: self.fencing_token,
                group: group.to_owned(),
                start,
                children: chunk,
                on_parent_close,
            };
            let ack = self
                .durably(&format!("spawn into {group}"), || {
                    self.client.spawn(self.id, &request)
                })
                .await?;
            ids.extend(ack.ids);
            start = start.saturating_add(len);
            self.spawned.insert(group.to_owned(), start);
        }
        Ok(ids)
    }

    /// Waits until every child of `group` succeeded, or one failed (the rest are then
    /// cancelled). Return the error at once, with `?`:
    ///
    /// ```ignore
    /// let ids = ctx.spawn("rows", rows).await?;
    /// let group = ctx.await_all("rows").await?;
    /// if group.outcome == Some(NodeStatus::Failed) { /* ... */ }
    /// ```
    ///
    /// If the join is not decided yet, the lease ends, the worker is freed, and the handler
    /// runs again from the start once it is; its spawns then answer from what is recorded and
    /// this call returns the group. The wait does not use up an attempt, and the execution
    /// keeps its concurrency key meanwhile. Put work that must not repeat before it into
    /// sub-blocks.
    pub async fn await_all(&self, group: &str) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::All, OnFailure::FailFast)
            .await
    }

    /// Waits for the first child of `group` to succeed; the rest are then cancelled.
    pub async fn await_any(&self, group: &str) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::Any, OnFailure::FailFast)
            .await
    }

    /// Waits until `n` children of `group` succeeded; the rest are then cancelled.
    pub async fn await_at_least(&self, group: &str, n: u32) -> Result<ChildGroup, HandlerError> {
        self.await_children(group, Join::AtLeast(n), OnFailure::FailFast)
            .await
    }

    /// Waits for a group of children with any join (see [`Self::await_all`]). The first
    /// await of a group fixes its join and closes it to new children.
    pub async fn await_children(
        &self,
        group: &str,
        join: Join,
        on_failure: OnFailure,
    ) -> Result<ChildGroup, HandlerError> {
        let request = AwaitRequest {
            lease_token: self.fencing_token,
            group: group.to_owned(),
            join,
            on_failure,
        };
        let group_now = self
            .durably(&format!("await {group}"), || {
                self.client.await_children(self.id, &request)
            })
            .await?;
        if group_now.outcome.is_some() {
            Ok(group_now)
        } else {
            // Waiting, or ended (it was cancelled); either way this attempt is over.
            Err(HandlerError::waiting())
        }
    }

    /// The children of `group`, in the order they were spawned, with their results.
    pub async fn children(&self, group: &str) -> Result<Vec<TaskView>, HandlerError> {
        let mut out = Vec::new();
        let mut start = 0;
        loop {
            let page = self
                .client
                .children(self.id, group, start, 1_000)
                .await
                .map_err(|e| HandlerError::retryable(format!("could not list {group}: {e}")))?;
            out.extend(page.children);
            match page.next {
                Some(next) => start = next,
                None => return Ok(out),
            }
        }
    }

    /// Sends a request that must be durable before the handler goes on, retrying brief
    /// outages. A lost lease or a refusal ends the attempt.
    async fn durably<T, F, Fut>(&self, what: &str, mut send: F) -> Result<T, HandlerError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, crate::client::ClientError>>,
    {
        let mut backoff = Duration::from_millis(100);
        let mut tries = 0;
        loop {
            match send().await {
                Ok(v) => return Ok(v),
                Err(err) if err.is_lease_lost() => return Err(HandlerError::lease_lost()),
                Err(err) if err.is_rejected() => {
                    return Err(HandlerError::fatal(format!("{what} was rejected: {err}")));
                }
                Err(err) => {
                    tries += 1;
                    if tries >= 5 {
                        return Err(HandlerError::retryable(format!("could not {what}: {err}")));
                    }
                    tracing::warn!(%err, ?backoff, "{what} failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff *= 2;
                }
            }
        }
    }

    /// Output of a sub-block completed by this or an earlier attempt.
    pub fn checkpoint(&self, name: &str) -> Option<&Value> {
        self.checkpoints.get(name)
    }

    /// Idempotency key for a sub-block: identical on every attempt of this execution.
    pub fn idempotency_key(&self, sub_block: &str) -> String {
        format!("{}:{sub_block}", self.id)
    }

    /// When this attempt times out: the earlier of its `timeout_ms` and the end of its
    /// `max_duration_ms`. `None` without a time limit. At this instant the worker stops the
    /// handler (drops its future) without waiting to hear it from the orchestrator.
    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.deadline
    }

    /// Time left until [`Self::deadline`]; zero once it has passed.
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
    }

    /// The timeout to give an outgoing call that would take `own` on its own: never longer
    /// than the time left, less [`CALL_MARGIN`], so the call ends before the attempt does.
    /// Fails, without making the call, when less than the margin is left.
    pub fn timeout_for(&self, own: Duration) -> Result<Duration, HandlerError> {
        timeout_within(self.deadline, own)
    }

    /// The HTTP client for outside calls, to build requests for [`Self::send`]:
    /// `ctx.send(ctx.http().get(url), Duration::from_secs(10))`.
    pub fn http(&self) -> &reqwest::Client {
        &self.calls
    }

    /// Sends an HTTP request with a timeout of at most `timeout`, cut to the time left in
    /// the attempt (see [`Self::timeout_for`]). A timeout, or a failure to connect or send,
    /// comes back as a retryable error that says which.
    pub async fn send(
        &self,
        request: reqwest::RequestBuilder,
        timeout: Duration,
    ) -> Result<reqwest::Response, HandlerError> {
        let timeout = self.timeout_for(timeout)?;
        let request = request
            .timeout(timeout)
            .build()
            .map_err(|e| HandlerError::fatal(format!("invalid request: {e}")))?;
        let target = format!("{} {}", request.method(), request.url());
        self.calls
            .execute(request)
            .await
            .map_err(|e| HandlerError::retryable(call_failure(&target, timeout, &e)))
    }

    /// Runs blocking code (a synchronous client, heavy computation) on the worker's pool of
    /// blocking threads, of at most [`WorkerConfig::blocking_threads`], instead of the async
    /// runtime, where it would stop heartbeats and deadlines.
    ///
    /// A thread cannot be stopped: at the deadline the handler stops waiting and its result
    /// is dropped, but `f` runs on until it returns, holding its thread.
    pub async fn run_blocking<T, F>(&self, f: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        if self.blocking.available_permits() == 0 {
            tracing::warn!("all blocking threads are busy; waiting for one");
        }
        let permit = Arc::clone(&self.blocking)
            .acquire_owned()
            .await
            .map_err(|_| HandlerError::retryable("the worker is stopping"))?;
        tokio::task::spawn_blocking(move || {
            let out = f();
            drop(permit);
            out
        })
        .await
        .map_err(|e| HandlerError::retryable(format!("blocking code panicked: {e}")))
    }

    /// True once the task's cancellation was requested. Handlers should stop early when possible.
    pub fn is_cancelled(&self) -> bool {
        *self.cancel.borrow()
    }

    /// Resolves when cancellation is requested.
    pub async fn cancelled(&mut self) {
        let _ = self.cancel.wait_for(|c| *c).await;
    }
}

/// A handler failure. Retryable failures are retried with backoff until attempts run out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerError {
    pub message: String,
    pub retryable: bool,
    /// The lease was lost: another worker may own the execution now, so this one must
    /// stop without reporting.
    lease_lost: bool,
    /// The execution went to sleep: stop without reporting.
    sleeping: bool,
    /// The execution waits for its children: stop without reporting.
    waiting: bool,
}

impl HandlerError {
    pub(crate) fn lease_is_lost(&self) -> bool {
        self.lease_lost
    }

    pub(crate) fn lease_lost() -> Self {
        Self {
            lease_lost: true,
            ..Self::retryable("lease lost")
        }
    }

    pub(crate) fn sleeping() -> Self {
        Self {
            sleeping: true,
            ..Self::retryable("sleeping")
        }
    }

    fn waiting() -> Self {
        Self {
            waiting: true,
            ..Self::retryable("waiting for children")
        }
    }

    pub fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
            lease_lost: false,
            sleeping: false,
            waiting: false,
        }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            retryable: false,
            ..Self::retryable(message)
        }
    }
}

/// See [`TaskContext::timeout_for`].
pub(crate) fn timeout_within(
    deadline: Option<tokio::time::Instant>,
    own: Duration,
) -> Result<Duration, HandlerError> {
    let Some(left) = deadline.map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
    else {
        return Ok(own);
    };
    match left.checked_sub(CALL_MARGIN) {
        Some(usable) if !usable.is_zero() => Ok(own.min(usable)),
        _ => Err(HandlerError::retryable(format!(
            "not enough time left in the attempt for the call: {} ms",
            left.as_millis()
        ))),
    }
}

pub(crate) fn call_failure(target: &str, timeout: Duration, e: &reqwest::Error) -> String {
    let what = if e.is_timeout() {
        format!("timed out after {} ms", timeout.as_millis())
    } else if e.is_connect() {
        "could not connect".to_owned()
    } else {
        "failed".to_owned()
    };
    format!("{target}: {what}: {e}")
}

/// Task logic. Implemented by the integrating service.
pub trait Handler: Send + Sync + 'static {
    fn handle(&self, ctx: TaskContext) -> impl Future<Output = Result<Value, HandlerError>> + Send;
}

/// Worker settings.
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    pub queue: String,
    pub worker_id: String,
    /// Executions this worker runs at once. This is the worker's own capacity; the queue's
    /// `max_running` is the global limit across all workers.
    pub concurrency: usize,
    /// Most tasks taken in one poll.
    pub max_batch: usize,
    /// Long-poll duration when no work is available.
    pub poll_wait: Duration,
    /// How long to wait for in-flight executions on shutdown.
    pub drain_timeout: Duration,
    /// Most threads running [`TaskContext::run_blocking`] code at once.
    pub blocking_threads: usize,
    /// The client [`TaskContext::send`] uses, for example with TLS settings of your own.
    /// By default a plain `reqwest::Client`, never the orchestrator's client.
    pub http_client: Option<reqwest::Client>,
}

impl WorkerConfig {
    pub fn new(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            worker_id: format!("worker-{}", std::process::id()),
            concurrency: 100,
            max_batch: 64,
            poll_wait: Duration::from_secs(20),
            drain_timeout: Duration::from_secs(30),
            blocking_threads: 16,
            http_client: None,
        }
    }
}

/// Pulls tasks of one queue and runs them on a [`Handler`].
///
/// Flow control: the worker only asks for as many tasks as it has free slots ("credits"),
/// so it can never be overloaded by the orchestrator.
pub struct Worker {
    client: Client,
    config: WorkerConfig,
}

impl Worker {
    pub fn new(client: Client, config: WorkerConfig) -> Self {
        Self { client, config }
    }

    /// Runs until `shutdown` resolves, then waits up to `drain_timeout` for in-flight work.
    pub async fn run<H: Handler>(self, handler: Arc<H>, shutdown: impl Future<Output = ()>) {
        let concurrency = self.config.concurrency.max(1);
        let slots = Arc::new(Semaphore::new(concurrency));
        let mut backoff = Duration::from_millis(200);
        let worker_id: Arc<str> = self.config.worker_id.as_str().into();
        let blocking = Arc::new(Semaphore::new(self.config.blocking_threads.max(1)));
        let calls = self.config.http_client.clone().unwrap_or_default();
        tokio::pin!(shutdown);
        tracing::info!(queue = %self.config.queue, worker = %self.config.worker_id, concurrency, "worker started");

        loop {
            let first = tokio::select! {
                permit = Arc::clone(&slots).acquire_owned() => match permit {
                    Ok(p) => p,
                    Err(_) => break,
                },
                () = &mut shutdown => break,
            };
            let credits = 1 + slots
                .available_permits()
                .min(self.config.max_batch.saturating_sub(1));
            let polled = tokio::select! {
                r = self.client.poll(&self.config.queue, &self.config.worker_id, credits, self.config.poll_wait) => r,
                () = &mut shutdown => break,
            };
            let tasks = match polled {
                Ok(tasks) => {
                    backoff = Duration::from_millis(200);
                    tasks
                }
                Err(err) => {
                    tracing::warn!(%err, ?backoff, "poll failed; retrying");
                    drop(first);
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
            };
            let mut first = Some(first);
            for task in tasks {
                let permit = match first.take() {
                    Some(p) => p,
                    None => match Arc::clone(&slots).acquire_owned().await {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };
                let client = self.client.clone();
                let handler = Arc::clone(&handler);
                let worker_id = Arc::clone(&worker_id);
                let blocking = Arc::clone(&blocking);
                let calls = calls.clone();
                tokio::spawn(async move {
                    execute(client, handler, task, worker_id, blocking, calls).await;
                    drop(permit);
                });
            }
        }

        tracing::info!("worker draining");
        let all = u32::try_from(concurrency).unwrap_or(u32::MAX);
        if tokio::time::timeout(self.config.drain_timeout, slots.acquire_many(all))
            .await
            .is_err()
        {
            tracing::warn!(
                "drain timed out; unfinished tasks will be retried after their leases expire"
            );
        }
        tracing::info!("worker stopped");
    }
}

async fn execute<H: Handler>(
    client: Client,
    handler: Arc<H>,
    task: LeasedTask,
    worker_id: Arc<str>,
    blocking: Arc<Semaphore>,
    calls: reqwest::Client,
) {
    let granted = tokio::time::Instant::now();
    let span = tracing::info_span!(
        "task.execute",
        otel.name = match &task.block {
            Some(b) => format!("execute {} {b}", task.queue),
            None => format!("execute {}", task.queue),
        },
        workflow.id = %task.parent_id.unwrap_or(task.id),
        activity = task.block.as_deref().unwrap_or(&task.queue),
        otel.kind = "consumer",
        task.id = %task.id,
        task.queue = %task.queue,
        attempt = task.attempt,
        task.outcome = field::Empty,
        otel.status_code = field::Empty,
    );
    if let Some(tp) = &task.trace_context
        && let Err(err) = span.set_parent(propagation::context_from_traceparent(tp))
    {
        tracing::debug!(?err, "could not set trace parent");
    }

    async move {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let started = tokio::time::Instant::now();
        tracing::info!(
            target: HISTORY,
            status = "running",
            worker = &*worker_id,
            queue_wait_ms = task.queue_wait_ms,
            "activity started"
        );
        if !task.checkpoints.is_empty() {
            tracing::info!(
                completed = task.checkpoints.len(),
                "resuming after earlier attempts"
            );
        }
        let ctx = TaskContext {
            id: task.id,
            queue: task.queue.clone(),
            attempt: task.attempt,
            payload: task.payload.clone(),
            parent_id: task.parent_id,
            block: task.block.clone(),
            task_payload: task.task_payload.clone(),
            results: task.results.clone(),
            failure: task.failure.clone(),
            fencing_token: task.lease_token,
            checkpoints: task
                .checkpoints
                .iter()
                .map(|c| (c.name.clone(), c.output.clone()))
                .collect(),
            spawned: HashMap::new(),
            client: client.clone(),
            cancel: cancel_rx,
            deadline: task
                .deadline_in_ms
                .map(|ms| granted + Duration::from_millis(ms)),
            blocking,
            calls,
        };
        let deadline = ctx.deadline;
        let lease = Duration::from_millis(task.lease_ms);
        let every = (lease / 3).max(Duration::from_millis(100));
        let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
        // Its own task, so that code which blocks a thread cannot also stop heartbeats and
        // deadlines; aborted (at its next `.await`) when the attempt has to stop.
        let handler_task = {
            let handler = Arc::clone(&handler);
            AbortOnDrop(tokio::spawn(
                async move { handler.handle(ctx).await }.in_current_span(),
            ))
        };
        let mut work = handler_task;
        // The lease is only known to be held up to `lease` after the last acknowledged
        // heartbeat; past that, another worker may have the execution. Measured here from
        // when the lease arrived, or a heartbeat was sent, the orchestrator's lease started a
        // little earlier: stopping with a tenth of it left keeps the two from overlapping.
        let fence = lease * 9 / 10;
        let mut held_until = granted + fence;

        let result = loop {
            tokio::select! {
                r = &mut work.0 => break Some(r.unwrap_or_else(|e| Err(HandlerError::retryable(
                    if e.is_panic() { format!("handler panicked: {e}") } else { format!("handler stopped: {e}") },
                )))),
                () = sleep_until_some(deadline) => {
                    tracing::warn!(
                        target: HISTORY,
                        status = "timed_out",
                        worker = &*worker_id,
                        duration_ms = granted.elapsed().as_millis() as u64,
                        "attempt stopped at its deadline"
                    );
                    tracing::Span::current().record("otel.status_code", "ERROR");
                    tracing::Span::current().record("task.outcome", "timed_out");
                    break None;
                }
                () = tokio::time::sleep_until(held_until) => {
                    tracing::warn!(
                        lease_ms = task.lease_ms,
                        "no heartbeat acknowledged within the lease; stopping, as another worker may have the execution"
                    );
                    break None;
                }
                _ = heartbeat.tick() => {
                    let sent = tokio::time::Instant::now();
                    // A heartbeat that hangs must not hold up the deadline or the fence.
                    let limit = deadline.map_or(held_until, |d| d.min(held_until));
                    let beat = client.heartbeat(task.id, task.lease_token);
                    match tokio::time::timeout_at(limit, beat).await {
                        Ok(Ok(cancel)) => {
                            held_until = sent + fence;
                            if cancel {
                                let _ = cancel_tx.send(true);
                            }
                        }
                        Ok(Err(err)) if err.is_lease_lost() => {
                            tracing::warn!("lease lost; abandoning execution");
                            break None;
                        }
                        Ok(Err(err)) => tracing::warn!(%err, "heartbeat failed"),
                        Err(_) => tracing::warn!("heartbeat got no answer in time"),
                    }
                }
            }
        };
        drop(work);
        let Some(result) = result else {
            // The handler is stopped: its retry need not wait for the lease to run out.
            confirm_stopped(&client, &task).await;
            return;
        };

        let span = tracing::Span::current();
        if let Err(e) = &result
            && e.sleeping
        {
            tracing::info!(
                target: HISTORY,
                status = "sleeping",
                worker = &*worker_id,
                "activity sleeps; the worker is free"
            );
            return;
        }
        if let Err(e) = &result
            && e.waiting
        {
            tracing::info!(
                target: HISTORY,
                status = "waiting",
                worker = &*worker_id,
                "activity waits for its children; the worker is free"
            );
            return;
        }
        if let Err(e) = &result
            && e.lease_lost
        {
            tracing::warn!("lease lost during a sub-block; abandoning execution");
            confirm_stopped(&client, &task).await;
            return;
        }
        let duration_ms = started.elapsed().as_millis() as u64;
        let outcome = match result {
            Ok(value) => {
                tracing::info!(
                    target: HISTORY,
                    status = "completed",
                    worker = &*worker_id,
                    duration_ms,
                    "activity completed"
                );
                span.record("task.outcome", "success");
                Outcome::Success { result: value }
            }
            Err(e) => {
                span.record(
                    "task.outcome",
                    if e.retryable {
                        "retryable_error"
                    } else {
                        "fatal_error"
                    },
                );
                span.record("otel.status_code", "ERROR");
                tracing::warn!(
                    target: HISTORY,
                    status = "failed",
                    worker = &*worker_id,
                    duration_ms,
                    error = %e.message,
                    retryable = e.retryable,
                    "attempt failed"
                );
                Outcome::Failure {
                    // The orchestrator refuses NUL characters, which it cannot store.
                    error: e.message.replace('\0', "\u{FFFD}"),
                    retryable: e.retryable,
                }
            }
        };
        report(&client, &task, outcome).await;
    }
    .instrument(span)
    .await;
}

/// Tells the orchestrator that this attempt has stopped without an outcome. Best effort: when
/// it cannot be reached, the attempt counts as stopped once its lease has run out.
async fn confirm_stopped(client: &Client, task: &LeasedTask) {
    if let Err(err) = client.stopped(task.id, task.lease_token).await {
        tracing::debug!(%err, "could not say the attempt stopped; its lease runs out instead");
    }
}

/// Aborts the handler's task when dropped: when the attempt stops early, and when the
/// execution itself is dropped (the worker shuts down).
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn sleep_until_some(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Reports an outcome. Finished work must not be lost to a brief outage, so this retries
/// for as long as the lease can still be held. If the orchestrator refuses the outcome
/// itself, the execution is reported as failed instead of running again to the same end.
async fn report(client: &Client, task: &LeasedTask, mut outcome: Outcome) {
    let give_up = tokio::time::Instant::now() + Duration::from_millis(task.lease_ms);
    let mut backoff = Duration::from_millis(100);
    let mut retried = false;
    let mut rejected = false;
    loop {
        match client.complete(task.id, task.lease_token, &outcome).await {
            Ok(_) => return,
            Err(err) if err.is_lease_lost() => {
                if retried {
                    tracing::info!("lease no longer held; an earlier report was probably recorded");
                } else {
                    tracing::warn!("lease lost before the outcome was reported");
                    // It timed out meanwhile, say: the handler has stopped all the same.
                    confirm_stopped(client, task).await;
                }
                return;
            }
            Err(err) if err.is_rejected() => {
                tracing::warn!(%err, "the orchestrator rejected the outcome");
                if rejected {
                    return;
                }
                rejected = true;
                outcome = Outcome::Failure {
                    error: format!("outcome rejected: {err}"),
                    retryable: matches!(
                        outcome,
                        Outcome::Failure {
                            retryable: true,
                            ..
                        }
                    ),
                };
            }
            Err(err) => {
                if tokio::time::Instant::now() + backoff >= give_up {
                    tracing::warn!(%err, "could not report completion; the task will be retried after its lease expires");
                    return;
                }
                tracing::warn!(%err, ?backoff, "could not report completion; retrying");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(2));
                retried = true;
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn ctx(deadline_in: Option<Duration>, blocking_threads: usize) -> TaskContext {
        let (_tx, cancel) = watch::channel(false);
        TaskContext {
            id: TaskId::new_v4(),
            queue: "q".into(),
            attempt: 1,
            payload: Value::Null,
            parent_id: None,
            block: None,
            task_payload: Value::Null,
            results: Map::new(),
            failure: None,
            fencing_token: 1,
            checkpoints: HashMap::new(),
            spawned: HashMap::new(),
            client: Client::new("http://127.0.0.1:1").unwrap(),
            cancel,
            deadline: deadline_in.map(|d| tokio::time::Instant::now() + d),
            blocking: Arc::new(Semaphore::new(blocking_threads)),
            calls: reqwest::Client::new(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_deadline_a_call_keeps_its_own_timeout() {
        let c = ctx(None, 1);
        assert_eq!((c.deadline(), c.remaining()), (None, None));
        assert_eq!(
            c.timeout_for(Duration::from_secs(90)).unwrap(),
            Duration::from_secs(90)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_gets_the_shorter_of_its_timeout_and_the_time_left() {
        let c = ctx(Some(Duration::from_secs(10)), 1);
        assert_eq!(
            c.timeout_for(Duration::from_secs(1)).unwrap(),
            Duration::from_secs(1)
        );
        assert_eq!(
            c.timeout_for(Duration::from_secs(60)).unwrap(),
            Duration::from_secs(10) - CALL_MARGIN
        );
        tokio::time::advance(Duration::from_secs(4)).await;
        assert_eq!(c.remaining(), Some(Duration::from_secs(6)));
        assert_eq!(
            c.timeout_for(Duration::from_secs(60)).unwrap(),
            Duration::from_secs(6) - CALL_MARGIN
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_call_is_made_with_less_than_the_margin_left() {
        let c = ctx(Some(CALL_MARGIN + Duration::from_millis(1)), 1);
        assert_eq!(
            c.timeout_for(Duration::from_secs(1)).unwrap(),
            Duration::from_millis(1)
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        let err = c.timeout_for(Duration::from_secs(1)).unwrap_err();
        assert!(
            err.retryable && err.message.contains("not enough time left"),
            "{err:?}"
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(c.remaining(), Some(Duration::ZERO), "never negative");
        assert!(c.timeout_for(Duration::from_secs(1)).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_that_cannot_be_made_in_time_is_not_sent() {
        let c = ctx(Some(Duration::from_millis(10)), 1);
        let err = c
            .send(
                c.http().get("http://127.0.0.1:1/never"),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err();
        assert!(err.message.contains("not enough time left"), "{err:?}");
    }

    #[tokio::test]
    async fn a_refused_connection_says_so_and_can_be_retried() {
        let c = ctx(Some(Duration::from_secs(5)), 1);
        let err = c
            .send(c.http().get("http://127.0.0.1:1/x"), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(err.retryable, "{err:?}");
        assert!(
            err.message
                .starts_with("GET http://127.0.0.1:1/x: could not connect"),
            "{err:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocking_code_runs_on_a_bounded_pool() {
        let c = Arc::new(ctx(None, 1));
        let started = std::time::Instant::now();
        let nap = || {
            std::thread::sleep(Duration::from_millis(150));
            7
        };
        let (a, b) = tokio::join!(c.run_blocking(nap), c.run_blocking(nap));
        assert_eq!((a.unwrap(), b.unwrap()), (7, 7));
        assert!(
            started.elapsed() >= Duration::from_millis(300),
            "one thread: one after the other, took {:?}",
            started.elapsed()
        );
        assert_eq!(
            c.blocking.available_permits(),
            1,
            "the thread is given back"
        );
    }

    #[tokio::test]
    async fn a_panic_in_blocking_code_is_a_retryable_error() {
        let c = ctx(None, 1);
        let err = c
            .run_blocking(|| -> u8 { panic!("boom") })
            .await
            .unwrap_err();
        assert!(err.retryable && err.message.contains("panicked"), "{err:?}");
        assert_eq!(c.blocking.available_permits(), 1);
    }
}

/// Permission to call a resource, from [`TaskContext::acquire`]. For a resource with
/// `max_in_flight` it holds one of its slots: dropping it, or [`Permit::release`], gives the
/// slot back. It is given back anyway when the task's lease ends.
#[must_use = "the slot is given back when the permit is dropped: keep it until the call is done"]
#[derive(Debug)]
pub struct Permit {
    client: Client,
    resource: String,
    task: TaskId,
    permit: Option<u64>,
}

impl Permit {
    /// Gives the slot back now, and waits until the orchestrator has it.
    pub async fn release(mut self) {
        if let Some(permit) = self.permit.take()
            && let Err(err) = self.client.release(&self.resource, self.task, permit).await
        {
            tracing::warn!(%err, resource = %self.resource, "releasing a permit failed; it ends with the lease");
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(permit) = self.permit.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return; // it ends with the lease
        };
        let (client, resource, task) = (self.client.clone(), self.resource.clone(), self.task);
        runtime.spawn(async move {
            if let Err(err) = client.release(&resource, task, permit).await {
                tracing::warn!(%err, %resource, "releasing a permit failed; it ends with the lease");
            }
        });
    }
}
