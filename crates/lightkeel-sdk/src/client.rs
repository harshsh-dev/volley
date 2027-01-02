use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use lightkeel_core::{
    AwaitSignalAck, AwaitSignalRequest, LeasedTask, Outcome, QueueConfig, QueueStats,
    ResourceConfig, ScheduleConfig, ScheduleView, SignalAck, SignalRequest, SubmitRequest,
    TaskFilter, TaskId, TaskPage, TaskView,
};
use reqwest::header::{AUTHORIZATION, HeaderValue};
use reqwest::{RequestBuilder, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::propagation;

/// Errors from the orchestrator API.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("the API token contains characters that cannot be sent")]
    InvalidToken,
    #[error("orchestrator returned {status} ({code}): {message}")]
    Api {
        status: StatusCode,
        code: String,
        message: String,
    },
}

impl ClientError {
    /// True if the worker's lease was lost (the task was re-leased or finished elsewhere).
    pub fn is_lease_lost(&self) -> bool {
        matches!(self, ClientError::Api { code, .. } if code == "lease_lost")
    }

    /// True if the orchestrator at this address does not lead (a standby, or one being replaced).
    pub fn is_not_leader(&self) -> bool {
        matches!(self, ClientError::Api { code, .. } if code == "not_leader")
    }

    /// True if the orchestrator refused the request itself, so sending it again is useless.
    pub(crate) fn is_rejected(&self) -> bool {
        matches!(self, ClientError::Api { status, .. } if status.is_client_error()
            && *status != StatusCode::REQUEST_TIMEOUT
            && *status != StatusCode::TOO_MANY_REQUESTS)
    }
}

/// How long a submit keeps retrying: longer than a failover to a standby takes.
const SUBMIT_RETRY: Duration = Duration::from_secs(15);

/// `request`, with a random idempotency key if it has none, so that sending it again cannot
/// create a second task. That key is kept only as long as the task.
fn retry_safe(request: &SubmitRequest) -> std::borrow::Cow<'_, SubmitRequest> {
    if request.idempotency_key.is_some() {
        return std::borrow::Cow::Borrowed(request);
    }
    let mut request = request.clone();
    request.idempotency_key = Some(uuid::Uuid::new_v4().simple().to_string());
    request.idempotency_ttl_ms.get_or_insert(0);
    std::borrow::Cow::Owned(request)
}

/// Tasks per batch request at most, as the orchestrator accepts.
const BATCH_MAX: usize = 1_000;

#[derive(Deserialize)]
struct BatchResponse {
    results: Vec<BatchItem>,
}

#[derive(Deserialize)]
struct BatchItem {
    status: u16,
    task: Option<TaskView>,
    error: Option<ErrorDetail>,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorDetail,
}

#[derive(Deserialize)]
struct ErrorDetail {
    code: String,
    message: String,
}

#[derive(Deserialize)]
struct PollResponse {
    tasks: Vec<LeasedTask>,
}

#[derive(Deserialize)]
struct HeartbeatResponse {
    cancel_requested: bool,
}

/// A worker that could not reach the orchestrator to say it stopped an attempt does not wait
/// long: the lease runs out by itself.
const STOPPED_TIMEOUT: Duration = Duration::from_secs(2);

/// HTTP client for the orchestrator. Cheap to clone.
#[derive(Clone, Debug)]
pub struct Client {
    http: reqwest::Client,
    /// Addresses of the orchestrators of one database: the leader and its standbys.
    bases: Arc<[String]>,
    /// Index of the address that answered last.
    current: Arc<AtomicUsize>,
    /// `Authorization` header; marked sensitive, so it never shows up in debug output.
    auth: Option<HeaderValue>,
}

impl Client {
    /// `base_url` like `http://localhost:8080`. With a leader and standbys, list their
    /// addresses separated by commas: requests go to the one that leads, and move on when it
    /// cannot be reached or answers that it does not lead.
    pub fn new(base_url: impl Into<String>) -> Result<Self, ClientError> {
        let http = reqwest::Client::builder()
            // Keep connections of a busy worker open between requests: closing and reopening
            // them uses up local ports under load.
            .pool_max_idle_per_host(4_096)
            .timeout(Duration::from_secs(40)) // above the server's 30 s long-poll cap
            .build()?;
        let bases: Vec<String> = base_url
            .into()
            .split(',')
            .map(|b| b.trim().trim_end_matches('/').to_owned())
            .filter(|b| !b.is_empty())
            .collect();
        Ok(Self {
            http,
            bases: if bases.is_empty() {
                vec![String::new()].into()
            } else {
                bases.into()
            },
            current: Arc::default(),
            auth: None,
        })
    }

    /// Sends `token` with every request, for an orchestrator started with `API_TOKEN`.
    pub fn with_token(mut self, token: &str) -> Result<Self, ClientError> {
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| ClientError::InvalidToken)?;
        auth.set_sensitive(true);
        self.auth = Some(auth);
        Ok(self)
    }

    /// Like [`Client::new`], with the token from the environment variable `API_TOKEN` if set.
    pub fn from_env(base_url: impl Into<String>) -> Result<Self, ClientError> {
        let client = Self::new(base_url)?;
        match std::env::var("API_TOKEN") {
            Ok(token) => client.with_token(&token),
            Err(_) => Ok(client),
        }
    }

    /// The address requests go to now.
    pub fn base_url(&self) -> &str {
        self.base(self.current_index())
    }

    /// Index of the current address; `bases` is never empty (see `new`).
    fn current_index(&self) -> usize {
        self.current.load(Ordering::Relaxed) % self.bases.len().max(1)
    }

    fn base(&self, i: usize) -> &str {
        self.bases.get(i).map_or("", String::as_str)
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url(), path)
    }

    /// Sends `req`, built against the current address, to each address in turn until one
    /// leads. Moves on only when the request cannot have had an effect: no connection, or an
    /// answer that the orchestrator there does not lead.
    async fn execute(&self, req: RequestBuilder) -> Result<reqwest::Response, ClientError> {
        let req = req.build()?;
        let first = self.current_index();
        let path = path_after(req.url(), self.base(first));
        let mut last = None;
        for step in 0..self.bases.len() {
            let i = (first + step) % self.bases.len().max(1);
            // Bodies here are JSON, which clones; a streamed body could go only once.
            let Some(mut attempt) = req.try_clone() else {
                return Ok(self.http.execute(req).await?);
            };
            if i != first {
                match reqwest::Url::parse(&format!("{}{}", self.base(i), path)) {
                    Ok(url) => *attempt.url_mut() = url,
                    Err(_) => continue,
                }
            }
            match self.http.execute(attempt).await {
                Err(err) if err.is_connect() && self.bases.len() > 1 => last = Some(err.into()),
                Err(err) => return Err(err.into()),
                Ok(resp)
                    if resp.status() == StatusCode::SERVICE_UNAVAILABLE
                        && self.bases.len() > 1
                        && step + 1 < self.bases.len() =>
                {
                    let status = resp.status();
                    let body = resp.json::<ErrorBody>().await.ok();
                    let code = body
                        .as_ref()
                        .map_or("unknown", |b| b.error.code.as_str())
                        .to_owned();
                    if code != "not_leader" {
                        let message = body.map(|b| b.error.message).unwrap_or_default();
                        return Err(ClientError::Api {
                            status,
                            code,
                            message,
                        });
                    }
                    last = Some(ClientError::Api {
                        status,
                        code,
                        message: String::new(),
                    });
                }
                Ok(resp) => {
                    self.current.store(i, Ordering::Relaxed);
                    return Ok(resp);
                }
            }
        }
        Err(last.unwrap_or(ClientError::Api {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "not_leader".into(),
            message: "no orchestrator leads".into(),
        }))
    }

    async fn send<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
    ) -> Result<(StatusCode, T), ClientError> {
        let mut req = req;
        if let Some(auth) = &self.auth {
            req = req.header(AUTHORIZATION, auth.clone());
        }
        for (k, v) in propagation::current_headers() {
            req = req.header(k, v);
        }
        let resp = self.execute(req).await?;
        let status = resp.status();
        if status.is_success() {
            return Ok((status, resp.json().await?));
        }
        let (code, message) = match resp.json::<ErrorBody>().await {
            Ok(body) => (body.error.code, body.error.message),
            Err(_) => ("unknown".to_owned(), String::new()),
        };
        Err(ClientError::Api {
            status,
            code,
            message,
        })
    }

    /// Creates or updates a queue.
    pub async fn configure_queue(
        &self,
        name: &str,
        config: &QueueConfig,
    ) -> Result<QueueConfig, ClientError> {
        let req = self
            .http
            .put(self.url(&format!("/v1/queues/{name}")))
            .json(config);
        Ok(self.send(req).await?.1)
    }

    /// A resource's config, how many tasks or calls run against it now, and its circuit.
    pub async fn resource(&self, name: &str) -> Result<lightkeel_core::ResourceView, ClientError> {
        let req = self.http.get(self.url(&format!("/v1/resources/{name}")));
        Ok(self.send(req).await?.1)
    }

    /// Creates or updates a downstream resource that queues can share: its rate,
    /// `max_in_flight` and circuit breaker.
    pub async fn configure_resource(
        &self,
        name: &str,
        config: &ResourceConfig,
    ) -> Result<ResourceConfig, ClientError> {
        let req = self
            .http
            .put(self.url(&format!("/v1/resources/{name}")))
            .json(config);
        Ok(self.send(req).await?.1)
    }

    /// Creates or replaces a schedule: its task is submitted whenever the cron expression
    /// comes due. Either way it counts from now.
    pub async fn put_schedule(
        &self,
        name: &str,
        config: &ScheduleConfig,
    ) -> Result<ScheduleView, ClientError> {
        let req = self
            .http
            .put(self.url(&format!("/v1/schedules/{name}")))
            .json(config);
        Ok(self.send(req).await?.1)
    }

    /// A schedule, with when it last ran and runs next.
    pub async fn schedule(&self, name: &str) -> Result<ScheduleView, ClientError> {
        let req = self.http.get(self.url(&format!("/v1/schedules/{name}")));
        Ok(self.send(req).await?.1)
    }

    /// Every schedule, by name.
    pub async fn schedules(&self) -> Result<Vec<ScheduleView>, ClientError> {
        let req = self.http.get(self.url("/v1/schedules"));
        Ok(self.send(req).await?.1)
    }

    /// Deletes a schedule and returns it as it was. Runs it started go on.
    pub async fn delete_schedule(&self, name: &str) -> Result<ScheduleView, ClientError> {
        let req = self.http.delete(self.url(&format!("/v1/schedules/{name}")));
        Ok(self.send(req).await?.1)
    }

    /// Waits up to `wait` (max 30 s) for permission to call a resource once. False: not yet.
    /// A resource with `max_in_flight` needs a running task's lease: see
    /// [`crate::TaskContext::acquire`].
    pub async fn acquire(&self, name: &str, wait: Duration) -> Result<bool, ClientError> {
        Ok(self.acquire_for(name, wait, None).await?.0)
    }

    /// `acquire` for the running task `holder` (id and lease token). Also returns the permit
    /// to release, for a resource with `max_in_flight`.
    pub(crate) async fn acquire_for(
        &self,
        name: &str,
        wait: Duration,
        holder: Option<(TaskId, u64)>,
    ) -> Result<(bool, Option<u64>), ClientError> {
        #[derive(Deserialize)]
        struct Answer {
            granted: bool,
            permit: Option<u64>,
        }
        let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        let mut body = serde_json::json!({ "wait_ms": ms });
        if let (Some((id, token)), Some(b)) = (holder, body.as_object_mut()) {
            b.insert("task_id".into(), serde_json::json!(id));
            b.insert("lease_token".into(), serde_json::json!(token));
        }
        let req = self
            .http
            .post(self.url(&format!("/v1/resources/{name}/acquire")))
            .json(&body);
        let (_, answer): (_, Answer) = self.send(req).await?;
        Ok((answer.granted, answer.permit))
    }

    /// Gives back a permit of task `id`. False: it no longer held it (its lease ended).
    pub(crate) async fn release(
        &self,
        name: &str,
        id: TaskId,
        permit: u64,
    ) -> Result<bool, ClientError> {
        #[derive(Deserialize)]
        struct Answer {
            released: bool,
        }
        let req = self
            .http
            .post(self.url(&format!("/v1/resources/{name}/release")))
            .json(&serde_json::json!({ "task_id": id, "permit": permit }));
        let (_, answer): (_, Answer) = self.send(req).await?;
        Ok(answer.released)
    }

    /// Reports one call of task `id` to `resource`, for its circuit breaker. Returns the
    /// circuit's state, if the resource has a breaker.
    pub(crate) async fn report_downstream(
        &self,
        id: TaskId,
        lease_token: u64,
        resource: &str,
        ok: bool,
    ) -> Result<Option<lightkeel_core::CircuitState>, ClientError> {
        #[derive(Deserialize)]
        struct Answer {
            circuit: Option<lightkeel_core::CircuitState>,
        }
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/downstream")))
            .json(&serde_json::json!({
                "lease_token": lease_token, "resource": resource, "ok": ok,
            }));
        let (_, answer): (_, Answer) = self.send(req).await?;
        Ok(answer.circuit)
    }

    pub async fn queues(&self) -> Result<Vec<QueueStats>, ClientError> {
        Ok(self.send(self.http.get(self.url("/v1/queues"))).await?.1)
    }

    /// Submits a task and returns at once.
    ///
    /// Connection problems and a failover are retried for up to 15 s. That cannot create a
    /// second task: without an `idempotency_key` a random one is sent, kept only as long as
    /// the task.
    #[tracing::instrument(name = "task.submit", skip_all, fields(queue = %request.queue, otel.kind = "client"))]
    pub async fn submit(&self, request: &SubmitRequest) -> Result<TaskView, ClientError> {
        let body = serde_json::to_value(retry_safe(request)).unwrap_or_default();
        self.submit_retrying(&body).await
    }

    /// Submits a task and waits up to `wait` (max 30 s) for it to finish.
    /// Returns the task in whatever state it reached; check `state.is_terminal()`.
    #[tracing::instrument(name = "task.submit_and_wait", skip_all, fields(queue = %request.queue, otel.kind = "client"))]
    pub async fn submit_and_wait(
        &self,
        request: &SubmitRequest,
        wait: Duration,
    ) -> Result<TaskView, ClientError> {
        let mut body = serde_json::to_value(retry_safe(request)).unwrap_or_default();
        if let Some(obj) = body.as_object_mut() {
            let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
            obj.insert("wait_ms".into(), ms.into());
        }
        self.submit_retrying(&body).await
    }

    async fn submit_retrying(&self, body: &serde_json::Value) -> Result<TaskView, ClientError> {
        let give_up = tokio::time::Instant::now() + SUBMIT_RETRY;
        let mut backoff = Duration::from_millis(100);
        loop {
            let req = self.http.post(self.url("/v1/tasks")).json(body);
            match self.send(req).await {
                Ok((_, task)) => return Ok(task),
                Err(err)
                    if err.is_rejected()
                        || matches!(err, ClientError::InvalidToken)
                        || tokio::time::Instant::now() + backoff > give_up =>
                {
                    return Err(err);
                }
                Err(err) => tracing::debug!(%err, "submit failed; trying again"),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }

    /// Submits many tasks with few requests (1,000 per request). Returns one result per
    /// request, in order: the task, or why it was refused. Like [`Client::submit`], retries
    /// what failed for a transient reason (also `429` of single tasks) for a while, and sends
    /// tasks without an idempotency key with a random one, so that a retry creates nothing
    /// twice. Errs only if a whole request was refused or never got through.
    #[tracing::instrument(name = "task.submit_batch", skip_all, fields(count = requests.len(), otel.kind = "client"))]
    pub async fn submit_batch(
        &self,
        requests: &[SubmitRequest],
    ) -> Result<Vec<Result<TaskView, ClientError>>, ClientError> {
        let mut out = Vec::with_capacity(requests.len());
        for chunk in requests.chunks(BATCH_MAX) {
            let tasks: Vec<_> = chunk
                .iter()
                .map(|r| serde_json::to_value(retry_safe(r)).unwrap_or_default())
                .collect();
            out.extend(self.submit_chunk(tasks).await?);
        }
        Ok(out)
    }

    async fn submit_chunk(
        &self,
        tasks: Vec<serde_json::Value>,
    ) -> Result<Vec<Result<TaskView, ClientError>>, ClientError> {
        let give_up = tokio::time::Instant::now() + SUBMIT_RETRY;
        let mut backoff = Duration::from_millis(100);
        let mut results: Vec<Option<Result<TaskView, ClientError>>> =
            (0..tasks.len()).map(|_| None).collect();
        let mut pending: Vec<usize> = (0..tasks.len()).collect();
        loop {
            let body = serde_json::json!({
                "tasks": pending.iter().filter_map(|&i| tasks.get(i)).collect::<Vec<_>>()
            });
            let req = self.http.post(self.url("/v1/tasks:batch")).json(&body);
            let late = tokio::time::Instant::now() + backoff > give_up;
            match self.send::<BatchResponse>(req).await {
                Ok((_, batch)) => {
                    let mut again = Vec::new();
                    for (i, item) in pending.iter().copied().zip(batch.results) {
                        let status = StatusCode::from_u16(item.status)
                            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                        let outcome = match (item.task, item.error) {
                            (Some(task), _) if status.is_success() => Ok(task),
                            _ if status == StatusCode::TOO_MANY_REQUESTS && !late => {
                                again.push(i);
                                continue;
                            }
                            (_, error) => {
                                let error = error.unwrap_or(ErrorDetail {
                                    code: "unknown".into(),
                                    message: String::new(),
                                });
                                Err(ClientError::Api {
                                    status,
                                    code: error.code,
                                    message: error.message,
                                })
                            }
                        };
                        if let Some(slot) = results.get_mut(i) {
                            *slot = Some(outcome);
                        }
                    }
                    if again.is_empty() {
                        return Ok(results.into_iter().flatten().collect());
                    }
                    tracing::debug!(
                        count = again.len(),
                        "tasks of a batch were refused for now; trying again"
                    );
                    pending = again;
                }
                Err(err)
                    if err.is_rejected() || matches!(err, ClientError::InvalidToken) || late =>
                {
                    return Err(err);
                }
                Err(err) => tracing::debug!(%err, "batch submit failed; trying again"),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(1));
        }
    }

    pub async fn get(&self, id: TaskId) -> Result<TaskView, ClientError> {
        Ok(self
            .send(self.http.get(self.url(&format!("/v1/tasks/{id}"))))
            .await?
            .1)
    }

    pub async fn cancel(&self, id: TaskId) -> Result<TaskView, ClientError> {
        Ok(self
            .send(self.http.post(self.url(&format!("/v1/tasks/{id}/cancel"))))
            .await?
            .1)
    }

    /// Sends a signal to a task: one with a plan (for all of its blocks), or without. Returns
    /// once it is durable, so a handler waiting for it gets it even if its worker is down
    /// now. Sending again with the same `id` is safe: the repeat is dropped, and `accepted`
    /// is false. Refused with `task_ended` once the task has finished.
    pub async fn signal(
        &self,
        id: TaskId,
        signal: &SignalRequest,
    ) -> Result<SignalAck, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/signals")))
            .json(signal);
        Ok(self.send(req).await?.1)
    }

    /// Waits for a signal: see [`crate::TaskContext::await_signal`].
    pub(crate) async fn await_signal(
        &self,
        id: TaskId,
        req: &AwaitSignalRequest,
    ) -> Result<AwaitSignalAck, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/await-signal")))
            .json(req);
        Ok(self.send(req).await?.1)
    }

    pub(crate) async fn poll(
        &self,
        queue: &str,
        worker_id: &str,
        max_tasks: usize,
        wait: Duration,
    ) -> Result<Vec<LeasedTask>, ClientError> {
        let body = serde_json::json!({
            "queue": queue,
            "worker_id": worker_id,
            "max_tasks": max_tasks,
            "wait_ms": u64::try_from(wait.as_millis()).unwrap_or(30_000),
        });
        let req = self.http.post(self.url("/v1/workers/poll")).json(&body);
        Ok(self.send::<PollResponse>(req).await?.1.tasks)
    }

    pub(crate) async fn heartbeat(
        &self,
        id: TaskId,
        lease_token: u64,
    ) -> Result<bool, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/heartbeat")))
            .json(&serde_json::json!({ "lease_token": lease_token }));
        Ok(self
            .send::<HeartbeatResponse>(req)
            .await?
            .1
            .cancel_requested)
    }

    /// Tells the orchestrator that this worker stopped an attempt without an outcome, so its
    /// retry need not wait for the lease to run out.
    pub(crate) async fn stopped(&self, id: TaskId, lease_token: u64) -> Result<(), ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/stopped")))
            .json(&serde_json::json!({ "lease_token": lease_token }))
            .timeout(STOPPED_TIMEOUT);
        self.send::<serde_json::Value>(req).await.map(|_| ())
    }

    pub(crate) async fn effect_begin(
        &self,
        id: TaskId,
        lease_token: u64,
        resource: &str,
        key: &str,
    ) -> Result<lightkeel_core::EffectBegun, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/effects")))
            .json(&serde_json::json!({
                "lease_token": lease_token, "resource": resource, "key": key,
            }));
        Ok(self.send(req).await?.1)
    }

    pub(crate) async fn effect_sending(
        &self,
        id: TaskId,
        lease_token: u64,
        resource: &str,
        key: &str,
    ) -> Result<(), ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/effects/sending")))
            .json(&serde_json::json!({
                "lease_token": lease_token, "resource": resource, "key": key,
            }));
        self.send::<serde_json::Value>(req).await.map(|_| ())
    }

    pub(crate) async fn effect_outcome(
        &self,
        id: TaskId,
        lease_token: u64,
        resource: &str,
        key: &str,
        state: lightkeel_core::EffectState,
        outcome: Option<&serde_json::Value>,
    ) -> Result<(), ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/effects/outcome")))
            .json(&serde_json::json!({
                "lease_token": lease_token, "resource": resource, "key": key,
                "state": state, "outcome": outcome,
            }));
        self.send::<serde_json::Value>(req).await.map(|_| ())
    }

    pub(crate) async fn effect_await(
        &self,
        id: TaskId,
        lease_token: u64,
        resource: &str,
        key: &str,
    ) -> Result<lightkeel_core::EffectAwaitAck, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/effects/await")))
            .json(&serde_json::json!({
                "lease_token": lease_token, "resource": resource, "key": key,
            }));
        Ok(self.send(req).await?.1)
    }

    /// Decides the unknown outcome of the call that task `id` waits for, as `actor` (kept in
    /// the audit log with `req.reason`). `Confirmed` gives every execution that waits for the
    /// call the value; `Rejected` (it did not take effect) lets the call be made again,
    /// under the same key. Fails with `effect_conflict` if the task waits for no call.
    pub async fn reconcile(
        &self,
        id: TaskId,
        req: &lightkeel_core::ReconcileRequest,
        actor: &str,
    ) -> Result<TaskView, ClientError> {
        let mut body = serde_json::to_value(req).unwrap_or_default();
        if let Some(body) = body.as_object_mut() {
            body.insert("actor".into(), serde_json::Value::from(actor));
        }
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/reconcile")))
            .json(&body);
        Ok(self.send(req).await?.1)
    }

    /// One entry of the side-effect ledger, if there is one.
    pub async fn effect(
        &self,
        resource: &str,
        key: &str,
    ) -> Result<Option<lightkeel_core::EffectRecord>, ClientError> {
        let mut url =
            reqwest::Url::parse(&self.url("/v1/effects/")).map_err(|e| ClientError::Api {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request".into(),
                message: e.to_string(),
            })?;
        url.path_segments_mut()
            .map_err(|()| ClientError::Api {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request".into(),
                message: "the orchestrator's address cannot take a path".into(),
            })?
            .pop_if_empty()
            .push(resource)
            .push(key);
        match self.send(self.http.get(url)).await {
            Ok((_, e)) => Ok(Some(e)),
            Err(ClientError::Api { status, .. }) if status == StatusCode::NOT_FOUND => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Records a completed sub-block. Returns whether cancellation was requested.
    pub(crate) async fn checkpoint(
        &self,
        id: TaskId,
        lease_token: u64,
        name: &str,
        output: &serde_json::Value,
    ) -> Result<bool, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/checkpoint")))
            .json(&serde_json::json!({
                "lease_token": lease_token,
                "name": name,
                "output": output,
            }));
        Ok(self
            .send::<HeartbeatResponse>(req)
            .await?
            .1
            .cancel_requested)
    }

    /// Puts the execution to sleep; its lease ends. Returns when it wakes up, or `None` if
    /// it ended instead (cancelled, or out of `max_duration_ms`).
    pub(crate) async fn sleep(
        &self,
        id: TaskId,
        lease_token: u64,
        name: &str,
        duration_ms: u64,
    ) -> Result<Option<u64>, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/sleep")))
            .json(&serde_json::json!({
                "lease_token": lease_token,
                "name": name,
                "duration_ms": duration_ms,
            }));
        Ok(self
            .send::<lightkeel_core::SleepAck>(req)
            .await?
            .1
            .wake_at_ms)
    }

    /// Starts child tasks of a running execution (at most `MAX_SPAWN_BATCH` per call).
    pub(crate) async fn spawn(
        &self,
        id: TaskId,
        request: &lightkeel_core::SpawnRequest,
    ) -> Result<lightkeel_core::SpawnAck, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/spawn")))
            .json(request);
        Ok(self.send(req).await?.1)
    }

    /// Waits for a group of children of a running execution.
    pub(crate) async fn await_children(
        &self,
        id: TaskId,
        request: &lightkeel_core::AwaitRequest,
    ) -> Result<lightkeel_core::ChildGroup, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/await")))
            .json(request);
        Ok(self.send::<lightkeel_core::AwaitAck>(req).await?.1.group)
    }

    /// Tasks that match `filter`, newest first, up to `limit` (at most 1,000). Pass the
    /// page's `next` as `after` for the next page. Finished tasks stay listed for the
    /// server's `TASK_LIST_RETENTION_SECS` (7 days by default).
    pub async fn tasks(
        &self,
        filter: &TaskFilter,
        after: Option<&str>,
        limit: u32,
    ) -> Result<TaskPage, ClientError> {
        let mut url =
            reqwest::Url::parse(&self.url("/v1/tasks")).map_err(|e| ClientError::Api {
                status: StatusCode::BAD_REQUEST,
                code: "invalid_request".into(),
                message: e.to_string(),
            })?;
        {
            let mut query = url.query_pairs_mut();
            for (name, value) in filter.query_pairs() {
                query.append_pair(&name, &value);
            }
            if let Some(after) = after {
                query.append_pair("after", after);
            }
            query.append_pair("limit", &limit.to_string());
        }
        Ok(self.send(self.http.get(url)).await?.1)
    }

    /// A page of the children of group `group` of execution `id`, from child number `start`.
    pub async fn children(
        &self,
        id: TaskId,
        group: &str,
        start: u32,
        limit: u32,
    ) -> Result<lightkeel_core::ChildrenPage, ClientError> {
        let mut url =
            reqwest::Url::parse(&self.url(&format!("/v1/tasks/{id}/children"))).map_err(|e| {
                ClientError::Api {
                    status: StatusCode::BAD_REQUEST,
                    code: "invalid_request".into(),
                    message: e.to_string(),
                }
            })?;
        url.query_pairs_mut()
            .append_pair("group", group)
            .append_pair("start", &start.to_string())
            .append_pair("limit", &limit.to_string());
        Ok(self.send(self.http.get(url)).await?.1)
    }

    pub(crate) async fn complete(
        &self,
        id: TaskId,
        lease_token: u64,
        outcome: &Outcome,
    ) -> Result<TaskView, ClientError> {
        let req = self
            .http
            .post(self.url(&format!("/v1/tasks/{id}/complete")))
            .json(&serde_json::json!({ "lease_token": lease_token, "outcome": outcome }));
        Ok(self.send(req).await?.1)
    }
}

/// The part of `url` after the address `base` it was built on: path and query. Read from the
/// parsed URL, since parsing may rewrite the address (drop a default port, lower-case the
/// scheme, tidy slashes), so the text of `base` is not a prefix of the URL's text.
fn path_after(url: &reqwest::Url, base: &str) -> String {
    let base_path = reqwest::Url::parse(base)
        .map(|b| b.path().trim_end_matches('/').to_owned())
        .unwrap_or_default();
    let path = url.path();
    let rest = path.strip_prefix(base_path.as_str()).unwrap_or(path);
    match url.query() {
        Some(q) => format!("{rest}?{q}"),
        None => rest.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::path_after;

    fn url(s: &str) -> reqwest::Url {
        reqwest::Url::parse(s).unwrap()
    }

    #[test]
    fn the_path_survives_however_the_address_was_written() {
        // Parsing drops the default port and lower-cases the scheme.
        let u = url("HTTP://Host:80/v1/tasks/7");
        assert_eq!(path_after(&u, "HTTP://Host:80"), "/v1/tasks/7");
        // The query string is kept.
        let u = url("http://h:8080/v1/tasks?state=queued&limit=5");
        assert_eq!(
            path_after(&u, "http://h:8080"),
            "/v1/tasks?state=queued&limit=5"
        );
        // An address with a path of its own (behind a proxy): only what follows it.
        let u = url("http://h/orchestrator/v1/queues");
        assert_eq!(path_after(&u, "http://h/orchestrator/"), "/v1/queues");
        // An address that does not parse leaves the whole path.
        assert_eq!(path_after(&u, ""), "/orchestrator/v1/queues");
    }
}
