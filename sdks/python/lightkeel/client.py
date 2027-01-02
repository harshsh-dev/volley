from __future__ import annotations

import http.client
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union
from urllib.parse import quote, urlencode, urlsplit

from .plan import Step, _step

#: Longest the server lets one request wait for a result.
_MAX_WAIT = 30.0
# How long a submit keeps retrying: longer than a failover to a standby takes.
_SUBMIT_RETRY_SECS = 15.0


class OrchestratorError(Exception):
    """Base of all errors of this package."""


class TransportError(OrchestratorError):
    """The orchestrator could not be reached, or the connection broke."""


class ApiError(OrchestratorError):
    """The orchestrator answered with an error."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(f"orchestrator returned {status} ({code}): {message}")
        self.status = status
        self.code = code
        self.message = message

    @property
    def lease_lost(self) -> bool:
        return self.code == "lease_lost"

    @property
    def rejected(self) -> bool:
        """The request itself was refused, so sending it again is useless."""
        return 400 <= self.status < 500 and self.status not in (408, 429)


class TaskFailed(OrchestratorError):
    """The task ended without success. ``task`` has the details."""

    def __init__(self, task: Task):
        super().__init__(f"task {task.id} {task.state}: {task.error}")
        self.task = task


class TaskTimeout(OrchestratorError):
    """The task was not finished in time. It keeps running."""

    def __init__(self, task: Task):
        super().__init__(f"task {task.id} is still {task.state}")
        self.task = task


@dataclass(frozen=True)
class Task:
    id: str
    queue: str
    #: queued, running, retry_wait, sleeping, succeeded, failed, cancelled or expired
    state: str
    attempt: int
    #: Of a task with a plan: the results of its blocks by name.
    result: Any = None
    error: Optional[str] = None
    blocks: List[Dict[str, Any]] = field(default_factory=list)
    #: False if the idempotency key matched an earlier task, which is returned instead.
    created: bool = True
    #: True if that earlier task was already removed: its state is final, but its result,
    #: error and blocks are no longer kept.
    archived: bool = False
    #: The retry policy in effect, every field resolved (in task details).
    retry: Optional[Dict[str, Any]] = None
    #: While the task waits for a retry: when it starts, in ms since the Unix epoch.
    next_retry_at_ms: Optional[int] = None
    #: The name of the signal it waits for, if it does.
    awaiting_signal: Optional[str] = None
    #: The call whose unknown outcome it waits for (``resource`` and ``key``), if it does.
    awaiting_effect: Optional[Dict[str, str]] = None
    #: Its labels, see :meth:`Client.submit`.
    labels: Dict[str, str] = field(default_factory=dict)

    @property
    def done(self) -> bool:
        return self.state in ("succeeded", "failed", "cancelled", "expired")

    @staticmethod
    def _of(v: Dict[str, Any]) -> Task:
        return Task(
            id=v["id"],
            queue=v["queue"],
            state=v["state"],
            attempt=v["attempt"],
            result=v.get("result"),
            error=v.get("error"),
            blocks=v.get("blocks") or [],
            created=v.get("created", True),
            archived=v.get("archived", False),
            retry=v.get("retry"),
            next_retry_at_ms=v.get("next_retry_at_ms"),
            awaiting_signal=v.get("awaiting_signal"),
            awaiting_effect=v.get("awaiting_effect"),
            labels=v.get("labels") or {},
        )


@dataclass(frozen=True)
class TaskSummary:
    """A task as :meth:`Client.tasks` lists it, kept for days after the task is removed."""

    id: str
    queue: str
    state: str
    attempt: int
    max_attempts: int
    priority: int
    #: In ms since the Unix epoch.
    created_at_ms: int
    #: True for a task with a plan.
    graph: bool = False
    labels: Dict[str, str] = field(default_factory=dict)
    idempotency_key: Optional[str] = None
    finished_at_ms: Optional[int] = None
    error: Optional[str] = None

    @staticmethod
    def _of(v: Dict[str, Any]) -> TaskSummary:
        return TaskSummary(
            id=v["id"],
            queue=v["queue"],
            state=v["state"],
            attempt=v["attempt"],
            max_attempts=v["max_attempts"],
            priority=v["priority"],
            created_at_ms=v["created_at_ms"],
            graph=v.get("graph", False),
            labels=v.get("labels") or {},
            idempotency_key=v.get("idempotency_key"),
            finished_at_ms=v.get("finished_at_ms"),
            error=v.get("error"),
        )


@dataclass(frozen=True)
class TaskPage:
    """A page of :meth:`Client.tasks`."""

    #: Newest first.
    tasks: List[TaskSummary]
    #: Pass as ``after`` for the next page; None on the last one.
    next: Optional[str] = None


@dataclass(frozen=True)
class Signal:
    """A signal a task took, see :meth:`Context.await_signal`."""

    #: Chosen by the sender.
    id: str
    name: str
    payload: Any
    #: When the orchestrator took it, in ms since the Unix epoch.
    sent_at_ms: int

    @staticmethod
    def _of(v: Dict[str, Any]) -> Signal:
        return Signal(id=v["id"], name=v["name"], payload=v.get("payload"), sent_at_ms=v["sent_at_ms"])



#: Tasks per batch request at most, as the orchestrator accepts.
_BATCH_MAX = 1000


def _submit_body(
    queue: str,
    payload: Any = None,
    *,
    plan: Optional[Step] = None,
    on_failure: Optional[Step] = None,
    concurrency_key: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    idempotency_ttl_ms: Optional[int] = None,
    priority: int = 0,
    max_attempts: Optional[int] = None,
    start_deadline_ms: Optional[int] = None,
    delay_ms: Optional[int] = None,
    timeout_ms: Optional[int] = None,
    max_duration_ms: Optional[int] = None,
    retry: Optional[Dict[str, Any]] = None,
    labels: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    if not idempotency_key and idempotency_ttl_ms is None:
        idempotency_ttl_ms = 0  # a random key only makes retries safe
    body = {
        "queue": queue,
        "payload": payload,
        "plan": None if plan is None else _step(plan),
        "on_failure": None if on_failure is None else _step(on_failure),
        "concurrency_key": concurrency_key,
        "idempotency_key": idempotency_key or str(uuid.uuid4()),
        "idempotency_ttl_ms": idempotency_ttl_ms,
        "priority": priority,
        "max_attempts": max_attempts,
        "start_deadline_ms": start_deadline_ms,
        "delay_ms": delay_ms,
        "timeout_ms": timeout_ms,
        "max_duration_ms": max_duration_ms,
        "retry": retry,
        "labels": labels or None,
    }
    return {k: v for k, v in body.items() if v is not None}

class Client:
    """Talks to the orchestrator. Safe to share between threads.

    With a leader and standbys, give all their addresses separated by commas: requests go to
    the one that leads, and move on when it cannot be reached or answers that it does not lead.
    """

    def __init__(
        self,
        url: str = "http://localhost:8080",
        *,
        token: Optional[str] = None,
        timeout: float = 40.0,
    ):
        self._bases: List[Tuple[str, int, str]] = []
        schemes = set()
        for one in url.split(","):
            parts = urlsplit(one.strip())
            if parts.scheme not in ("http", "https") or not parts.hostname:
                raise ValueError(f"not an http(s) address: {one!r}")
            schemes.add(parts.scheme)
            port = parts.port or (443 if parts.scheme == "https" else 80)
            self._bases.append((parts.hostname, port, parts.path.rstrip("/")))
        if len(schemes) > 1:
            raise ValueError("use either http or https for all addresses")
        self._tls = schemes == {"https"}
        self._current = 0
        self._timeout = timeout
        self._headers = {"content-type": "application/json"}
        if token is not None:
            self._headers["authorization"] = f"Bearer {token}"
        self._idle: List[http.client.HTTPConnection] = []
        self._lock = threading.Lock()

    @classmethod
    def from_env(cls) -> Client:
        """Address from ``ORCH_URL`` and token from ``API_TOKEN``."""
        url = os.environ.get("ORCH_URL", "http://localhost:8080")
        return cls(url, token=os.environ.get("API_TOKEN"))

    def configure_queue(self, name: str, **config: Any) -> Dict[str, Any]:
        """Creates or replaces a queue's settings: ``max_running``, ``max_per_key``,
        ``lease_ms``, ``max_attempts``, ``retry_backoff_ms``, ``idempotency_ttl_ms``,
        ``overlap_attempts`` and ``verifies``. What is left out gets its default.

        ``verifies={"resource": "payments"}`` makes the queue's handler the verifier of the
        calls to ``payments`` whose outcome is unknown: it gets ``{"resource", "key",
        "task_id", "sending_at_ms"}`` and answers ``{"state": "confirmed", "outcome": ...}``,
        ``{"state": "rejected"}`` (it did not take effect: it is sent again) or ``{"state":
        "unknown"}`` (looked up again later). Also ``first_backoff_ms`` (1 min, then 5 times
        longer each time), ``max_backoff_ms`` (2 h), ``max_attempts`` (10) and
        ``verify_within_ms`` (1 day); then the call needs reconciliation.

        ``overlap_attempts=True`` lets a retry start while the attempt before it may still
        run. By default a retry waits until its worker says the attempt stopped, or its
        lease ran out."""
        return self._call("PUT", f"/v1/queues/{quote(name, safe='')}", config)

    def configure_resource(self, name: str, **config: Any) -> Dict[str, Any]:
        """Creates or updates a downstream resource that queues name with ``resource=``:
        ``rate_per_sec`` and ``burst``, ``mode`` (``task_start`` or ``per_call``),
        ``max_in_flight`` (most tasks or calls at once, across its queues) and ``breaker``
        (``{"failure_percent": 50, "window_ms": 60000, "min_calls": 10, "open_ms": 30000}``:
        when that share of the calls in the window failed, its tasks wait, using up no
        attempts, until a probe goes through). Changes apply at once."""
        return self._call("PUT", f"/v1/resources/{quote(name, safe='')}", config)

    def resource(self, name: str) -> Dict[str, Any]:
        """A resource's config, ``in_flight`` (running against it now) and ``circuit``."""
        return self._call("GET", f"/v1/resources/{quote(name, safe='')}")

    def queues(self) -> List[Dict[str, Any]]:
        return self._call("GET", "/v1/queues")

    def submit(
        self,
        queue: str,
        payload: Any = None,
        *,
        plan: Optional[Step] = None,
        on_failure: Optional[Step] = None,
        concurrency_key: Optional[str] = None,
        idempotency_key: Optional[str] = None,
        idempotency_ttl_ms: Optional[int] = None,
        priority: int = 0,
        max_attempts: Optional[int] = None,
        start_deadline_ms: Optional[int] = None,
        delay_ms: Optional[int] = None,
        timeout_ms: Optional[int] = None,
        max_duration_ms: Optional[int] = None,
        retry: Optional[Dict[str, Any]] = None,
        labels: Optional[Dict[str, str]] = None,
        traceparent: Optional[str] = None,
        _wait: Optional[float] = None,
    ) -> Task:
        """Submits a task and returns at once. On return the task is stored durably.

        The steps of ``on_failure`` run if the plan fails, or is cancelled after it began.
        They start when all its blocks have stopped, and find the reason in
        :attr:`Context.failure`. The task still ends as failed or cancelled.

        Connection problems are retried. That cannot create a second task: without an
        ``idempotency_key`` a random one is used, kept only as long as the task.

        ``idempotency_ttl_ms``: how long after the task finished its key still returns it,
        instead of the queue's setting (7 days by default).

        ``timeout_ms``: longest one attempt may run, even while its worker heartbeats; then
        it fails and is retried. ``max_duration_ms``: longest all attempts together may take,
        from the first start; then the task fails. With a plan, both are defaults of its blocks.

        ``delay_ms``: start the task this long after the submit; until then it is
        ``sleeping`` and holds nothing.

        ``retry``: how failed attempts are retried (see :func:`retry_policy`); with a plan,
        the default of its blocks.

        ``labels``: names and values to find the task by with :meth:`tasks`, such as
        ``{"customer": "acme"}``; at most 16.
        """
        body = _submit_body(
            queue,
            payload,
            plan=plan,
            on_failure=on_failure,
            concurrency_key=concurrency_key,
            idempotency_key=idempotency_key,
            idempotency_ttl_ms=idempotency_ttl_ms,
            priority=priority,
            max_attempts=max_attempts,
            start_deadline_ms=start_deadline_ms,
            delay_ms=delay_ms,
            timeout_ms=timeout_ms,
            max_duration_ms=max_duration_ms,
            retry=retry,
            labels=labels,
        )
        if _wait is not None:
            body["wait_ms"] = int(_wait * 1000)
        # Long enough to ride out a failover to a standby.
        backoff, give_up = 0.1, time.monotonic() + _SUBMIT_RETRY_SECS
        while True:
            try:
                return Task._of(self._call("POST", "/v1/tasks", body, traceparent))
            except OrchestratorError as err:
                if time.monotonic() + backoff > give_up or (isinstance(err, ApiError) and err.rejected):
                    raise
            time.sleep(backoff)
            backoff = min(backoff * 2, 1.0)

    def submit_batch(
        self, tasks: Iterable[Dict[str, Any]], *, traceparent: Optional[str] = None
    ) -> List[Union[Task, ApiError]]:
        """Submits many tasks with few requests (1,000 per request). Each task is a dict of
        the arguments of :meth:`submit` (``queue``, ``payload``, ``concurrency_key``, ...).

        Returns one entry per task, in order: the :class:`Task`, or the :class:`ApiError`
        it was refused with. Like :meth:`submit`, retries what failed for a transient
        reason (also ``429`` of single tasks) for a while; tasks without an idempotency key
        get a random one, so a retry creates nothing twice. Raises only if a whole request
        was refused or never got through.
        """
        bodies = [_submit_body(**t) for t in tasks]
        out: List[Union[Task, ApiError]] = []
        for start in range(0, len(bodies), _BATCH_MAX):
            out.extend(self._submit_chunk(bodies[start : start + _BATCH_MAX], traceparent))
        return out

    def _submit_chunk(
        self, bodies: List[Dict[str, Any]], traceparent: Optional[str]
    ) -> List[Union[Task, ApiError]]:
        results: List[Optional[Union[Task, ApiError]]] = [None] * len(bodies)
        pending = list(range(len(bodies)))
        backoff, give_up = 0.1, time.monotonic() + _SUBMIT_RETRY_SECS
        while True:
            late = time.monotonic() + backoff > give_up
            try:
                answer = self._call("POST", "/v1/tasks:batch", {"tasks": [bodies[i] for i in pending]}, traceparent)
            except OrchestratorError as err:
                if late or (isinstance(err, ApiError) and err.rejected):
                    raise
            else:
                again = []
                for i, item in zip(pending, answer["results"]):
                    status = item["status"]
                    if 200 <= status < 300:
                        results[i] = Task._of({**item["task"], "created": item.get("created", True)})
                    elif status == 429 and not late:
                        again.append(i)
                    else:
                        error = item.get("error") or {}
                        results[i] = ApiError(status, error.get("code", "unknown"), error.get("message", ""))
                if not again:
                    return [r for r in results if r is not None]
                pending = again
            time.sleep(backoff)
            backoff = min(backoff * 2, 1.0)

    def run(self, queue: str, payload: Any = None, *, timeout: float = 30.0, **options: Any) -> Task:
        """Submits a task, waits until it is finished and returns it. Takes the options of
        :meth:`submit`. Raises :class:`TaskFailed` or :class:`TaskTimeout`."""
        end = time.monotonic() + timeout
        task = self.submit(queue, payload, _wait=min(max(timeout, 0), _MAX_WAIT), **options)
        pause = 0.05
        while not task.done:
            left = end - time.monotonic()
            if left <= 0:
                raise TaskTimeout(task)
            time.sleep(min(pause, left))
            pause = min(pause * 2, 1.0)
            try:
                task = self.get(task.id)
            except OrchestratorError as err:
                if isinstance(err, ApiError) and err.rejected:
                    raise
        if task.state != "succeeded":
            raise TaskFailed(task)
        return task

    def get(self, task_id: str) -> Task:
        """The task's current state. Finished tasks are kept for a limited time."""
        return Task._of(self._call("GET", f"/v1/tasks/{quote(task_id, safe='')}"))

    def effect(self, resource: str, key: str) -> Optional[Dict[str, Any]]:
        """One entry of the side-effect ledger, or None: ``state`` (``not_sent``,
        ``sent_unknown``, ``confirmed``, ``rejected``), ``task_id``, ``outcome`` and times."""
        try:
            return self._call("GET", f"/v1/effects/{quote(resource, safe='')}/{quote(key, safe='')}")
        except ApiError as err:
            if err.status == 404:
                return None
            raise

    def tasks(
        self,
        *,
        queue: Optional[str] = None,
        states: Iterable[str] = (),
        labels: Optional[Dict[str, str]] = None,
        idempotency_prefix: Optional[str] = None,
        since_ms: Optional[int] = None,
        until_ms: Optional[int] = None,
        after: Optional[str] = None,
        limit: int = 100,
    ) -> TaskPage:
        """Tasks that match every filter given, newest first, up to ``limit`` (at most
        1,000). Pass the page's ``next`` as ``after`` for the next page. Finished tasks stay
        listed for the server's ``TASK_LIST_RETENTION_SECS`` (7 days by default).

        ``states``: any of these; ``labels``: each of these; ``since_ms`` and ``until_ms``:
        created in that range, in ms since the Unix epoch.
        """
        params: List[Tuple[str, str]] = []
        if queue is not None:
            params.append(("queue", queue))
        states = list(states)
        if states:
            params.append(("state", ",".join(states)))
        for name, value in (labels or {}).items():
            params.append((f"label.{name}", value))
        if idempotency_prefix is not None:
            params.append(("idempotency_prefix", idempotency_prefix))
        if since_ms is not None:
            params.append(("since_ms", str(since_ms)))
        if until_ms is not None:
            params.append(("until_ms", str(until_ms)))
        if after is not None:
            params.append(("after", after))
        params.append(("limit", str(limit)))
        page = self._call("GET", "/v1/tasks?" + urlencode(params))
        return TaskPage(tasks=[TaskSummary._of(t) for t in page["tasks"]], next=page.get("next"))

    def cancel(self, task_id: str) -> Task:
        return Task._of(self._call("POST", f"/v1/tasks/{quote(task_id, safe='')}/cancel"))

    def reconcile(
        self,
        task_id: str,
        outcome: str,
        value: Any = None,
        *,
        actor: str,
        reason: Optional[str] = None,
    ) -> Task:
        """Decides the unknown outcome of the call that the task waits for, and wakes every
        execution that waits for it. ``outcome`` is ``"confirmed"`` (it took effect; ``value``
        is saved and returned to the handler) or ``"rejected"`` (it did not: the call is made
        again, under the same key). ``actor`` and ``reason`` go to the audit log. A task that
        waits for no call gets an :class:`ApiError` (``effect_conflict``)."""
        body: Dict[str, Any] = {"outcome": outcome, "actor": actor}
        if value is not None:
            body["value"] = value
        if reason is not None:
            body["reason"] = reason
        return Task._of(self._call("POST", f"/v1/tasks/{quote(task_id, safe='')}/reconcile", body))

    def signal(self, task_id: str, name: str, payload: Any = None, *, id: str) -> bool:
        """Sends the signal ``name`` to a task: one with a plan (for all of its blocks), or
        without. Returns once it is durable, so a handler waiting for it gets it even if its
        worker is down now.

        ``id`` is yours to choose, 1 to 256 bytes. A signal sent again with an id the task has
        seen is dropped, so retrying is safe: then this returns False. Raises :class:`ApiError`
        with code ``task_ended`` once the task has finished.
        """
        body = {"id": id, "name": name, "payload": payload}
        return self._call("POST", f"/v1/tasks/{quote(task_id, safe='')}/signals", body)["accepted"]

    def close(self) -> None:
        with self._lock:
            idle, self._idle = self._idle, []
        for conn in idle:
            conn.close()

    def _connect(self) -> http.client.HTTPConnection:
        kind = http.client.HTTPSConnection if self._tls else http.client.HTTPConnection
        host, port, _ = self._bases[self._current]
        return kind(host, port, timeout=self._timeout)

    def _aim(self, conn: http.client.HTTPConnection, at: int) -> None:
        """Points a connection at address ``at``, closing it if it is open to another."""
        host, port, _ = self._bases[at]
        if (conn.host, conn.port) != (host, port):
            conn.close()
            conn.host, conn.port = host, port

    def _next_address(self, used: int) -> None:
        """Moves on from address ``used``, unless another thread already did."""
        with self._lock:
            if self._current != used:
                return
            self._current = (used + 1) % len(self._bases)
            idle, self._idle = self._idle, []
        for conn in idle:  # they point at the address left behind
            conn.close()

    def _call(
        self,
        method: str,
        path: str,
        body: Any = None,
        traceparent: Optional[str] = None,
        conn: Optional[http.client.HTTPConnection] = None,
        broken_off: Optional[threading.Event] = None,
    ) -> Any:
        """One request, at each address in turn until one leads. Uses ``conn`` if given, else
        one of the open connections. Once ``broken_off`` is set, a failure is the caller
        closing ``conn``, not the address."""
        for step in range(len(self._bases)):
            used = self._current
            try:
                return self._call_once(used, method, path, body, traceparent, conn)
            except (TransportError, ApiError) as err:
                elsewhere = isinstance(err, TransportError) or err.code == "not_leader"
                if not elsewhere or step + 1 == len(self._bases):
                    raise
                if broken_off is not None and broken_off.is_set():
                    raise
                self._next_address(used)
        raise AssertionError("unreachable")

    def _call_once(
        self,
        at: int,
        method: str,
        path: str,
        body: Any,
        traceparent: Optional[str],
        conn: Optional[http.client.HTTPConnection],
    ) -> Any:
        data = None
        if body is not None:
            # NaN and Infinity are not JSON; refuse them here with a clear error.
            data = json.dumps(body, allow_nan=False, separators=(",", ":")).encode()
        headers = self._headers
        if traceparent:
            headers = {**headers, "traceparent": traceparent}
        own = conn is None
        if conn is None:
            with self._lock:
                conn = self._idle.pop() if self._idle else None
            conn = conn or self._connect()
        self._aim(conn, at)  # a pooled connection may be open to an address left behind
        prefix = self._bases[at][2]
        try:
            conn.request(method, prefix + path, data, headers)
            response = conn.getresponse()
            status, raw = response.status, response.read()
        except (OSError, http.client.HTTPException, AttributeError, ValueError) as err:
            # AttributeError and ValueError: another thread closed the connection.
            conn.close()
            if own:
                self.close()  # the others are probably broken too
            raise TransportError(f"{method} {path}: {err!r}") from err
        if own:
            with self._lock:
                self._idle.append(conn)
        if 200 <= status < 300:
            return json.loads(raw)
        try:
            detail = json.loads(raw)["error"]
            code, message = detail["code"], detail["message"]
        except (ValueError, KeyError, TypeError):
            code, message = "unknown", raw[:200].decode(errors="replace")
        raise ApiError(status, code, message)
