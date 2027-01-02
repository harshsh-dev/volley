"""Calls to outside systems, recorded in the orchestrator's side-effect ledger before they
are made, so that a retry never makes a call that may already have gone out."""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, NamedTuple, Optional, Union

from .client import ApiError, OrchestratorError

log = logging.getLogger("lightkeel.effect")

NOT_SENT = "not_sent"
SENT_UNKNOWN = "sent_unknown"
CONFIRMED = "confirmed"
REJECTED = "rejected"


class Confirmed(NamedTuple):
    """The outside system did it. ``value`` is saved and returned to later attempts."""

    value: Any = None


class Rejected(NamedTuple):
    """The outside system refused it. Saved like a confirmation."""

    value: Any = None


class NotSent(NamedTuple):
    """Nothing went out after all (the connection failed, say): the next attempt calls again."""


Decided = Union[Confirmed, Rejected, NotSent]


class EffectResult(NamedTuple):
    """What came of a call: now, or in an earlier attempt or task. ``state`` is
    ``"confirmed"`` or ``"rejected"``, ``value`` what was saved with it."""

    state: str
    value: Any


class EffectCall:
    """Handed to the function that makes the call: tells the ledger when the request goes out."""

    def __init__(self, ctx: Any, resource: str, key: str):
        self._ctx = ctx
        self.resource = resource
        #: The occurrence the call is for.
        self.key = key
        self._sent = False
        self._not_sent = False

    def sending(self) -> None:
        """Call right before the request goes out. It returns once the orchestrator has
        recorded that the outcome may from now on be unknown; until then nothing may be sent.
        After an exception here, nothing was sent."""
        if self._sent:
            return
        from .worker import LeaseLost

        try:
            self._ctx._post("effects/sending", resource=self.resource, key=self.key)
        except ApiError as err:
            if err.lease_lost:
                raise LeaseLost() from err
            raise
        self._sent = True

    def not_sent(self) -> None:
        """Nothing went out after all: the next attempt calls again."""
        self._not_sent = True


def run_effect(ctx: Any, resource: str, key: str, fn: Callable[[EffectCall], Decided]) -> EffectResult:
    """See :meth:`Context.effect`."""
    from .worker import FatalError, LeaseLost

    try:
        begun = ctx._post("effects", resource=resource, key=key)
    except ApiError as err:
        if err.lease_lost:
            raise LeaseLost() from err
        if err.rejected and err.code != "effect_busy":
            raise FatalError(f"effect {resource}/{key}: {err}") from err
        raise
    if not begun["call"]:
        if begun["state"] in (CONFIRMED, REJECTED):
            return EffectResult(begun["state"], begun.get("outcome"))
        return _wait_for_outcome(ctx, resource, key, f"sent by task {begun['task_id']} with no known outcome")
    call = EffectCall(ctx, resource, key)
    try:
        decided = fn(call)
    except LeaseLost:
        raise
    except BaseException as err:
        if not call._sent:
            raise
        if not call._not_sent:
            return _wait_for_outcome(ctx, resource, key, repr(err))
        _record(ctx, resource, key, NOT_SENT, None)
        raise
    if isinstance(decided, NotSent):
        if call._sent:
            _record(ctx, resource, key, NOT_SENT, None)
        raise RuntimeError(f"effect {resource}/{key} was not sent; the next attempt sends it")
    if isinstance(decided, Confirmed):
        state = CONFIRMED
    elif isinstance(decided, Rejected):
        state = REJECTED
    else:
        raise FatalError("the function gave no outcome: return Confirmed, Rejected or NotSent")
    _record(ctx, resource, key, state, decided.value)
    return EffectResult(state, decided.value)


def _wait_for_outcome(ctx: Any, resource: str, key: str, why: str) -> EffectResult:
    """The outcome of the call is unknown: the execution waits until it is known, holding no
    worker. The resource's verifier looks it up, or, with none, someone decides it with
    :meth:`Client.reconcile`. Then the handler runs again from the start, without using up an
    attempt. Raises :class:`Sleeping` while it waits."""
    from .worker import LeaseLost, Sleeping

    try:
        ack = ctx._post("effects/await", resource=resource, key=key)
    except ApiError as err:
        if err.lease_lost:
            raise LeaseLost() from err
        if err.rejected:
            raise _unknown(resource, key, f"{why}; {err}") from err
        raise
    if ack.get("waiting"):
        if ack.get("needs_reconciliation"):
            log.warning("the outcome of %s/%s is unknown (%s): the task waits for reconcile", resource, key, why)
        ctx._lose()
        raise Sleeping()
    if ack["state"] in (CONFIRMED, REJECTED):
        return EffectResult(ack["state"], ack.get("outcome"))
    if ack["state"] == NOT_SENT:
        raise RuntimeError(f"effect {resource}/{key} did not take effect; the next attempt sends it")
    raise _unknown(resource, key, why)


def _record(ctx: Any, resource: str, key: str, state: str, value: Optional[Any]) -> None:
    """Saves the outcome. Tried a few times: without it the entry stays sent_unknown, which
    is safe but needs someone to look at it."""
    backoff = 0.1
    for tries in range(1, 6):
        try:
            ctx._post("effects/outcome", resource=resource, key=key, state=state, outcome=value)
            return
        except OrchestratorError as err:
            if (isinstance(err, ApiError) and err.rejected) or tries == 5:
                log.warning("could not record the outcome of %s/%s; it stays sent_unknown: %s", resource, key, err)
                return
            time.sleep(backoff)
            backoff *= 2


def _unknown(resource: str, key: str, why: str) -> Exception:
    from .worker import FatalError

    return FatalError(
        f"effect {resource}/{key} may have gone out, with no known outcome ({why}); "
        "it is not sent again until its outcome is known"
    )
