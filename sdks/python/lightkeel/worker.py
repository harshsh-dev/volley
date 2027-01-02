from __future__ import annotations

import asyncio
import heapq
import inspect
import itertools
import json
import logging
import os
import signal
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, Union

from .client import ApiError, Client, OrchestratorError, Signal

if TYPE_CHECKING:
    from .effect import EffectCall, EffectResult

log = logging.getLogger("lightkeel")

Handler = Callable[["Context"], Any]


class FatalError(Exception):
    """Raise it from a handler when trying again is useless. Any other exception is
    retried until the attempts run out."""


class LeaseLost(Exception):
    """Another worker may run this execution now. Let it pass through the handler."""


#: Kept back from an outgoing call's timeout (seconds), so that the call fails before the
#: attempt does and the handler can still report why.
CALL_MARGIN = 0.05


class Sleeping(LeaseLost):
    """Raised by :meth:`Context.sleep` once the execution sleeps, and by
    :meth:`Context.await_signal` once it waits. Let it pass through the handler: the worker
    then drops this attempt without reporting, and the handler runs again when the sleep or
    the wait is over."""


@dataclass(frozen=True)
class FailedBlock:
    """A block that started and did not succeed. Its work may be done in part or, if only
    the answer got lost, completely."""

    name: str
    #: failed or cancelled
    state: str
    #: The block's execution, see :meth:`idempotency_key`.
    run_id: str
    #: How many times a worker took it. 0: it never ran.
    attempts: int
    error: Optional[str]
    #: Results of the sub-blocks it completed, by name.
    sub_blocks: Dict[str, Any]

    def idempotency_key(self, name: str) -> str:
        """The key its sub-block ran with, to look up or reverse what it did."""
        return f"{self.run_id}:{name}"


@dataclass(frozen=True)
class Failure:
    """Why the plan did not succeed."""

    #: The task was cancelled; otherwise a block failed.
    cancelled: bool
    error: Optional[str]
    blocks: List[FailedBlock]

    @staticmethod
    def _of(v: Dict[str, Any]) -> Failure:
        blocks = [
            FailedBlock(
                name=b["name"],
                state=b["state"],
                run_id=b["run_id"],
                attempts=b["attempts"],
                error=b.get("error"),
                sub_blocks=_outputs(b),
            )
            for b in v["blocks"]
        ]
        return Failure(v["cancelled"], v.get("error"), blocks)


def _outputs(v: Dict[str, Any]) -> Dict[str, Any]:
    return {c["name"]: c.get("output") for c in v.get("checkpoints") or []}


def _signal_outcome(output: Any) -> Tuple[bool, Optional[Signal]]:
    """What a checkpoint recorded by a wait for a signal holds: ``(True, signal)``, or
    ``(True, None)`` for a timeout. ``(False, None)`` for a sub-block's output or a sleep's."""
    if not isinstance(output, dict) or len(output) != 1:
        return False, None
    if isinstance(output.get("signal"), dict):
        try:
            return True, Signal._of(output["signal"])
        except (KeyError, TypeError):
            return False, None
    return output.get("timed_out") is True, None


class Context:
    """What a handler gets for one execution."""

    def __init__(self, client: Client, leased: Dict[str, Any]):
        self._client = client
        #: Id of this execution, the same on every attempt.
        self.id: str = leased["id"]
        self.queue: str = leased["queue"]
        #: 1 for the first try.
        self.attempt: int = leased["attempt"]
        #: Name of the block, or None for a task without a plan.
        self.block: Optional[str] = leased.get("block")
        #: Id of the task this block belongs to, or of the task itself.
        self.task_id: str = leased.get("parent_id") or self.id
        #: The block's own payload, or the task's if it has no plan.
        self.payload: Any = leased.get("payload")
        #: What the task was submitted with.
        self.input: Any = leased.get("task_payload") if self.block else self.payload
        #: Results of the blocks that are already done, by name.
        self.results: Dict[str, Any] = leased.get("results") or {}
        #: In a step of ``on_failure``: what went wrong. Else None.
        self.failure: Optional[Failure] = (
            Failure._of(leased["failure"]) if leased.get("failure") else None
        )
        #: Grows with every attempt. Systems that remember the largest one they saw can
        #: refuse a worker that was given up.
        self.fencing_token: int = leased["lease_token"]
        self.traceparent: Optional[str] = leased.get("trace_context")
        self._lease = leased["lease_ms"] / 1000
        self._saved = _outputs(leased)
        self._stop = threading.Event()
        self._lost = False
        self._timed_out = False
        received = time.monotonic()
        left = leased.get("deadline_in_ms")
        #: When this attempt times out, on :func:`time.monotonic`: the earlier of its
        #: ``timeout_ms`` and the end of its ``max_duration_ms``. None without a limit. Then
        #: :attr:`cancelled` and :attr:`timed_out` turn true, and an ``async`` handler is
        #: stopped.
        self.deadline: Optional[float] = None if left is None else received + left / 1000
        # The lease is only known to be held up to this, after the last answered heartbeat.
        # Measured here, the orchestrator's lease started a little earlier: stopping with a
        # tenth of it left keeps the two from overlapping.
        self._fence = self._lease * 0.9
        self._held_until = received + self._fence
        # The handler stopped without an outcome: its retry need not wait for the lease.
        self._abandoned = False

    @property
    def cancelled(self) -> bool:
        """The task was cancelled, the lease was lost or the attempt timed out: a long
        handler should stop."""
        return self._stop.is_set() or self.timed_out

    def wait_cancelled(self, seconds: float) -> bool:
        """Sleeps, but wakes up when the task is cancelled. Returns :attr:`cancelled`."""
        return self._stop.wait(seconds)

    @property
    def timed_out(self) -> bool:
        """The attempt has passed its :attr:`deadline`. The orchestrator records the timeout,
        so an exception that the handler raises from then on is not reported."""
        return self._timed_out or (self.deadline is not None and time.monotonic() >= self.deadline)

    def remaining(self) -> Optional[float]:
        """Seconds left until :attr:`deadline`, never below 0. None without a limit."""
        if self.deadline is None:
            return None
        return max(self.deadline - time.monotonic(), 0.0)

    def timeout_for(self, seconds: float) -> float:
        """The timeout to give an outgoing call that would take ``seconds`` on its own:
        never longer than the time left, less :data:`CALL_MARGIN`, so that the call ends
        before the attempt does::

            requests.post(url, json=body, timeout=ctx.timeout_for(10))

        Raises :class:`TimeoutError`, which is retried, when less than the margin is left:
        then make no call."""
        left = self.remaining()
        if left is None:
            return seconds
        usable = left - CALL_MARGIN
        if usable <= 0:
            raise TimeoutError(f"not enough time left in the attempt for the call: {int(left * 1000)} ms")
        return min(seconds, usable)

    def idempotency_key(self, name: str) -> str:
        """The same on every attempt. Pass it to the system you call."""
        return f"{self.id}:{name}"

    def sub_block(self, name: str, run: Callable[[str], Any]) -> Any:
        """Runs a step whose result is saved before this returns. If an earlier attempt
        finished it, its saved result is returned and ``run`` is not called.

        ``run`` gets :meth:`idempotency_key`, because it can run twice if the worker dies
        before the result is saved. The result must be JSON.
        """
        if name in self._saved:
            return self._saved[name]
        output = run(self.idempotency_key(name))
        if inspect.iscoroutine(output):
            output.close()
            raise FatalError(f"sub-block {name}: use a plain function, not a coroutine")
        try:
            json.dumps(output, allow_nan=False)
        except (TypeError, ValueError) as err:
            raise FatalError(f"sub-block {name} returned something that is not JSON: {err}") from err
        backoff = 0.1
        for last in (False, False, False, False, True):
            try:
                self._post("checkpoint", name=name, output=output)
                break
            except OrchestratorError as err:
                if isinstance(err, ApiError) and err.lease_lost:
                    self._lose()
                    raise LeaseLost() from err
                if isinstance(err, ApiError) and err.rejected:
                    raise FatalError(f"sub-block {name} was refused: {err}") from err
                if last:
                    raise
            time.sleep(backoff)
            backoff *= 2
        # As a later attempt would see it: tuples become lists, keys strings.
        self._saved[name] = json.loads(json.dumps(output))
        return self._saved[name]

    def sleep(self, name: str, seconds: Union[float, timedelta]) -> None:
        """Sleeps durably, holding no worker: the orchestrator ends this attempt and runs the
        handler again from the start once the time is up, also across restarts of the
        orchestrator or the worker. Raises :class:`Sleeping`; let it pass.

        When the handler runs again this sleep is recorded under ``name`` and returns at
        once, so put work that must not repeat before it into sub-blocks. Names are shared
        with sub-blocks. A sleep does not use up an attempt, and the execution keeps its
        concurrency key while it sleeps.
        """
        if name in self._saved:
            return
        if isinstance(seconds, timedelta):
            seconds = seconds.total_seconds()
        ms = max(1, round(seconds * 1000))
        backoff = 0.1
        for last in (False, False, False, False, True):
            try:
                self._post("sleep", name=name, duration_ms=ms)
                break
            except OrchestratorError as err:
                # Also a lost answer to an earlier try that did put it to sleep.
                if isinstance(err, ApiError) and err.lease_lost:
                    break
                if isinstance(err, ApiError) and err.rejected:
                    raise FatalError(f"sleep {name} was refused: {err}") from err
                if last:
                    raise
            time.sleep(backoff)
            backoff *= 2
        self._lose()
        raise Sleeping()

    def await_signal(self, name: str, signal: str, timeout: Union[float, timedelta]) -> Optional[Signal]:
        """Waits for a signal named ``signal``, sent to this task with :meth:`Client.signal`,
        for at most ``timeout`` (seconds, or a timedelta). Returns it, or None if none came in
        time::

            got = ctx.await_signal("approval", "approve", timedelta(days=1))
            if got is None:
                return escalate()
            ship(got.payload)

        A signal sent earlier is taken at once. Otherwise the orchestrator ends this attempt
        and frees the worker, like :meth:`sleep`: this raises :class:`Sleeping`, let it pass.
        The handler runs again from the start once a signal comes or the timeout passes, also
        across restarts. The outcome is recorded under the step ``name`` (shared with
        sub-blocks and sleeps), so when the handler runs again this returns it at once; each
        signal is delivered once. The timeout counts from the first call. A task with a plan
        has one set of signals, for all of its blocks.
        """
        if name in self._saved:
            recorded, got = _signal_outcome(self._saved[name])
            if not recorded:
                raise FatalError(f"step {name} was recorded by a sub-block or sleep, not by a wait for a signal")
            return got
        if isinstance(timeout, timedelta):
            timeout = timeout.total_seconds()
        ms = max(1, round(timeout * 1000))
        ack = self._await_signal_call(name, signal, ms)
        if ack.get("waiting"):
            self._lose()
            raise Sleeping()
        self._saved[name] = ack
        return _signal_outcome(ack)[1]

    def _await_signal_call(self, name: str, signal: str, ms: int) -> Dict[str, Any]:
        backoff = 0.1
        for last in (False, False, False, False, True):
            try:
                return self._post("await-signal", name=name, signal=signal, timeout_ms=ms)
            except OrchestratorError as err:
                # Also a lost answer to an earlier try that started the wait.
                if isinstance(err, ApiError) and err.lease_lost:
                    self._lose()
                    raise LeaseLost() from err
                if isinstance(err, ApiError) and err.rejected:
                    raise FatalError(f"waiting for signal {signal} was refused: {err}") from err
                if last:
                    raise
            time.sleep(backoff)
            backoff *= 2
        raise AssertionError("unreachable")

    def _lose(self) -> None:
        self._lost = True
        self._stop.set()

    def _time_out(self) -> None:
        self._timed_out = True
        self._stop.set()

    def effect(self, resource: str, key: str, fn: Callable[["EffectCall"], Any]) -> "EffectResult":
        """Makes a call to an outside system at most once for one business occurrence:
        ``resource`` names the system (``"payments"``), ``key`` the occurrence
        (``"order-123:2027-01"``), the same for every attempt and every task that is about it.

        The call is recorded before ``fn(call)`` runs. ``fn`` calls ``call.sending()`` right
        before the request goes out, and returns ``Confirmed(value)``, ``Rejected(value)`` or
        ``NotSent()``::

            def pay(call):
                call.sending()
                try:
                    resp = requests.post(url, timeout=ctx.timeout_for(10))
                except requests.ConnectionError:
                    call.not_sent()  # could not connect: nothing went out
                    raise
                return Confirmed(resp.json()) if resp.ok else Rejected(resp.status_code)

            result = ctx.effect("payments", f"order-{order}", pay)

        - An exception before ``sending()`` leaves the call not sent: the retry calls again.
        - After ``sending()``, an exception, a deadline or a crash leaves the outcome unknown,
          and it is never called again by itself. The execution then waits, holding no
          worker, until the outcome is known: the resource's verifier looks it up (a queue
          configured with ``verifies``), or, with none, someone decides it with
          :meth:`Client.reconcile`. This raises :class:`Sleeping`: let it pass. Then the
          handler runs again from the start, without using up an attempt. Every later
          attempt or task for the same occurrence waits the same way.
        - Once confirmed or rejected, ``fn`` is not run again: later attempts and tasks get
          the saved :class:`EffectResult`.

        While another execution may be sending the same occurrence, this raises an
        :class:`ApiError` (``effect_busy``), which is retried."""
        from .effect import run_effect

        return run_effect(self, resource, key, fn)

    def _stopped(self) -> None:
        """Tells the orchestrator that this attempt has stopped without an outcome. Best
        effort: when it cannot be reached, the attempt counts as stopped once its lease has
        run out."""
        try:
            self._post("stopped")
        except Exception as err:  # noqa: BLE001 - nothing more to do about it
            log.debug("could not say %s stopped; its lease runs out instead: %s", self.id, err)

    def downstream_ok(self, resource: str) -> None:
        """Reports that a call to the downstream ``resource`` went through, for its circuit
        breaker. See :meth:`downstream_failed`."""
        self._report_downstream(resource, True)

    def downstream_failed(self, resource: str) -> None:
        """Reports that a call to the downstream ``resource`` failed: an error or a timeout of
        the other system, not a bad request of this one. When too many of a resource's calls
        fail, its circuit opens and its tasks wait, using up no attempts, until a probe goes
        through. A failed report is logged, not raised."""
        self._report_downstream(resource, False)

    def _report_downstream(self, resource: str, ok: bool) -> None:
        try:
            ack = self._post("downstream", resource=resource, ok=ok)
        except Exception as err:  # noqa: BLE001 - a report must not fail the handler
            log.warning("reporting a call to %s failed: %s", resource, err)
            return
        if not ok and (ack or {}).get("circuit") == "open":
            log.warning("the circuit of %s is open", resource)

    def _post(self, action: str, **body: Any) -> Any:
        body["lease_token"] = self.fencing_token
        return self._client._call("POST", f"/v1/tasks/{self.id}/{action}", body, self.traceparent)


class Worker:
    """Takes tasks of one queue and runs them in threads.

    It asks only for as many tasks as it has free threads, and keeps their leases while
    they run::

        worker = Worker(client, "orders")

        @worker.on("load")
        def load(ctx):
            return {"order": ctx.input["order_id"]}

        worker.run()
    """

    def __init__(
        self,
        client: Client,
        queue: str,
        *,
        concurrency: int = 50,
        worker_id: Optional[str] = None,
        poll_wait: float = 20.0,
        drain_timeout: float = 30.0,
    ):
        self._client = client
        self.queue = queue
        self.concurrency = max(1, concurrency)
        self.worker_id = worker_id or f"{socket.gethostname()}-{os.getpid()}"
        self._poll_wait = poll_wait
        self._drain_timeout = drain_timeout
        self._handlers: Dict[str, Handler] = {}
        self._stopping = threading.Event()
        self._changed = threading.Condition()
        self._running = 0
        self._thread: Optional[threading.Thread] = None
        self._poll_conn: Any = None

    def on(self, name: str, handler: Optional[Handler] = None) -> Any:
        """Registers the handler of a block. Tasks without a plan go to the handler with
        the queue's name. Also works as a decorator. Handlers may be ``async``."""
        if handler is None:
            return lambda f: self.on(name, f)
        self._handlers[name] = handler
        return handler

    def run(self) -> None:
        """Works until SIGINT or SIGTERM, then finishes what is running."""
        stop = threading.Event()
        before = {s: signal.signal(s, lambda *_: stop.set()) for s in (signal.SIGINT, signal.SIGTERM)}
        try:
            self.start()
            while not stop.wait(0.5):
                pass
        finally:
            self.stop()
            for s, handler in before.items():
                signal.signal(s, handler)

    def start(self) -> Worker:
        """Works in the background until :meth:`stop`."""
        if self._thread:
            raise RuntimeError("the worker was already started")
        self._pool = ThreadPoolExecutor(self.concurrency, f"lightkeel-{self.queue}")
        self._heartbeats = _Heartbeats()
        self._thread = threading.Thread(target=self._loop, name=f"lightkeel-poll-{self.queue}", daemon=True)
        self._thread.start()
        return self

    def stop(self) -> bool:
        """Takes no more tasks and waits for the running ones, up to ``drain_timeout``.
        Returns whether all finished; the others are retried once their lease ends."""
        self._stopping.set()
        with self._changed:
            self._changed.notify_all()
        sock = getattr(self._poll_conn, "sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes up the waiting poll
            except OSError:
                pass
        end = time.monotonic() + self._drain_timeout
        if self._thread:
            self._thread.join(self._drain_timeout)
            with self._changed:
                while self._running and time.monotonic() < end:
                    self._changed.wait(end - time.monotonic())
            self._heartbeats.stop()
            self._pool.shutdown(wait=False)
        return self._running == 0

    def __enter__(self) -> Worker:
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.stop()

    def _loop(self) -> None:
        backoff = 0.2
        # Its own connection, so that stop() can break off the waiting request.
        self._poll_conn = self._client._connect()
        while True:
            with self._changed:
                while self._running >= self.concurrency and not self._stopping.is_set():
                    self._changed.wait()
                free = self.concurrency - self._running
            if self._stopping.is_set():
                break
            request = {
                "queue": self.queue,
                "worker_id": self.worker_id,
                "max_tasks": min(free, 64),
                "wait_ms": int(self._poll_wait * 1000),
            }
            try:
                tasks = self._client._call(
                    "POST", "/v1/workers/poll", request, conn=self._poll_conn, broken_off=self._stopping
                )["tasks"]
                backoff = 0.2
            except OrchestratorError as err:
                if self._stopping.is_set():
                    break
                log.warning("poll failed, trying again in %.1f s: %s", backoff, err)
                self._stopping.wait(backoff)
                backoff = min(backoff * 2, 10.0)
                continue
            with self._changed:
                self._running += len(tasks)
            for leased in tasks:
                self._pool.submit(self._execute, leased)
        self._poll_conn.close()

    def _execute(self, leased: Dict[str, Any]) -> None:
        try:
            ctx = Context(self._client, leased)
            beat = self._heartbeats.add(ctx)
            try:
                outcome = self._outcome(ctx)
                if outcome is not None:
                    self._report(ctx, outcome)
            finally:
                self._heartbeats.remove(beat)
            if ctx._abandoned:
                ctx._stopped()
        except Exception:
            log.exception("unexpected error; the task is retried once its lease ends")
        finally:
            with self._changed:
                self._running -= 1
                self._changed.notify_all()

    def _outcome(self, ctx: Context) -> Optional[Dict[str, Any]]:
        name = ctx.block or ctx.queue
        where = {"task_id": ctx.task_id, "activity": name, "attempt": ctx.attempt}
        try:
            handler = self._handlers.get(name)
            if handler is None:
                raise LookupError(f"this worker has no handler for {name!r}")
            result = handler(ctx)
            if inspect.iscoroutine(result):
                result = asyncio.run(_within(result, ctx.remaining()))
            try:
                json.dumps(result, allow_nan=False)
            except (TypeError, ValueError) as err:
                raise FatalError(f"{name} returned something that is not JSON: {err}") from err
            return {"status": "success", "result": result}
        except Sleeping:
            log.info("%s sleeps; the worker is free", name, extra=where)
            return None
        except LeaseLost:
            ctx._abandoned = True
            return None
        except Exception as err:
            if ctx.timed_out:
                log.warning("%s timed out (attempt %d): %r", name, ctx.attempt, err, extra=where)
                ctx._abandoned = True
                return None
            fatal = isinstance(err, FatalError)
            log.warning("%s failed (attempt %d): %r", name, ctx.attempt, err, extra=where, exc_info=not fatal)
            message = str(err) if fatal else f"{type(err).__name__}: {err}"
            # The orchestrator cannot store NUL characters or lone surrogates.
            message = message.replace("\0", "\ufffd").encode(errors="replace").decode()
            return {"status": "failure", "error": message, "retryable": not fatal}

    def _report(self, ctx: Context, outcome: Dict[str, Any]) -> None:
        """Finished work must not be lost to a short outage: tries as long as the lease
        can still be held."""
        give_up = time.monotonic() + ctx._lease
        backoff, refused = 0.1, False
        while not ctx._lost:
            try:
                ctx._post("complete", outcome=outcome)
                return
            except OrchestratorError as err:
                if isinstance(err, ApiError) and err.lease_lost:
                    # It timed out meanwhile, say: the handler has stopped all the same.
                    ctx._abandoned = True
                    return
                if isinstance(err, ApiError) and err.rejected:
                    log.warning("the orchestrator refused the outcome: %s", err)
                    if refused:
                        return
                    refused = True
                    retryable = outcome.get("retryable", False)
                    outcome = {"status": "failure", "error": f"outcome refused: {err}", "retryable": retryable}
                    continue
                if time.monotonic() + backoff >= give_up:
                    log.warning("could not report; the task is retried once its lease ends: %s", err)
                    return
            time.sleep(backoff)
            backoff = min(backoff * 2, 2.0)
        # The lease was lost before the outcome got through: the attempt has stopped.
        ctx._abandoned = True


async def _within(work: Any, seconds: Optional[float]) -> Any:
    if seconds is None:
        return await work
    return await asyncio.wait_for(work, seconds)


_BEAT, _DEADLINE = 0, 1


class _Heartbeats:
    """Extends the leases of all running executions from a few threads, and tells each at
    its deadline, and when its lease can no longer be known to be held."""

    def __init__(self) -> None:
        self._due: List[Tuple[float, int, int, int]] = []
        self._active: Dict[int, Context] = {}
        self._ids = itertools.count()
        self._seq = itertools.count()
        self._changed = threading.Condition()
        self._stopped = False
        for i in range(4):
            threading.Thread(target=self._loop, name=f"lightkeel-heartbeat-{i}", daemon=True).start()

    def add(self, ctx: Context) -> int:
        with self._changed:
            i = next(self._ids)
            self._active[i] = ctx
            self._push(time.monotonic() + self._every(ctx), i, _BEAT)
            if ctx.deadline is not None:
                self._push(ctx.deadline, i, _DEADLINE)
            return i

    def _push(self, at: float, i: int, kind: int) -> None:
        heapq.heappush(self._due, (at, next(self._seq), i, kind))
        if self._due[0][2] == i:
            self._changed.notify()

    def remove(self, i: int) -> None:
        with self._changed:
            self._active.pop(i, None)
            # Entries of finished executions leave the heap when they come up; do not let
            # them pile up under fast tasks with long leases.
            if len(self._due) > 1000 and len(self._due) > 4 * len(self._active):
                self._due = [d for d in self._due if d[1] in self._active]
                heapq.heapify(self._due)

    def stop(self) -> None:
        with self._changed:
            self._stopped = True
            self._changed.notify_all()

    @staticmethod
    def _every(ctx: Context) -> float:
        # Condition.wait() cannot take more than this.
        return min(max(ctx._lease / 3, 0.1), 3600.0)

    def _loop(self) -> None:
        while True:
            with self._changed:
                while not self._stopped:
                    left = self._due[0][0] - time.monotonic() if self._due else None
                    if left is not None and left <= 0:
                        break
                    self._changed.wait(left)
                if self._stopped:
                    return
                _, _, i, kind = heapq.heappop(self._due)
                ctx = self._active.get(i)
                if ctx is None:
                    continue
                if kind == _DEADLINE:
                    log.warning("%s reached its deadline; stopping it", ctx.id)
                    ctx._time_out()
                    continue
                if time.monotonic() >= ctx._held_until:
                    log.warning(
                        "no heartbeat of %s answered within the lease; stopping it, as another worker may have it",
                        ctx.id,
                    )
                    ctx._lose()
                    continue
            lost, sent = False, time.monotonic()
            try:
                if ctx._post("heartbeat").get("cancel_requested"):
                    ctx._stop.set()
                ctx._held_until = sent + ctx._fence
            except OrchestratorError as err:
                lost = isinstance(err, ApiError) and err.lease_lost
                log.warning("heartbeat of %s failed: %s", ctx.id, err)
            with self._changed:
                if lost:
                    if i in self._active:
                        ctx._lose()
                elif i in self._active:
                    # A failed heartbeat is tried again, at the latest when the lease ends.
                    self._push(min(time.monotonic() + self._every(ctx), ctx._held_until), i, _BEAT)
