"""Protocol client for the robot-side debug agent.

The agent answers JSON requests on ``<prefix>/Req`` with JSON on
``<prefix>/Resp`` and advances ``<prefix>/Beat`` once per robot loop. This
module owns the client half: process-unique request ids, request/response
correlation, and the diagnosis that turns silence into an actionable answer.
It deliberately contains no FastMCP code; the tools delegate here.

A timeout is never reported bare. The client takes a ``Beat`` baseline before
writing the request and compares it after the wait, and reads the retained
``ActiveRequest`` marker the agent publishes while handling a request:

=========================================  ====================================
Observation                               Response ``error``
=========================================  ====================================
``ActiveRequest`` names this request      ``still_running`` (handling began)
no ``Beat`` value at all                  ``agent_not_installed``
``Beat`` changed between snapshots        ``still_running``
``Beat`` snapshots equal, no match        ``loop_stalled`` (inconclusive)
=========================================  ====================================

The failure carries ``request_started`` (a boolean, true only for the exact
match above) instead of echoing the marker's raw value, which may be arbitrary
foreign data.

``loop_stalled`` keeps its historical code name but is no longer a claim that
the loop is dead: executing a request blocks the same thread that advances
``Beat``, so equal snapshots are indistinguishable from a long op. A missing
marker (an older agent) or a marker naming another request is an observation
only. A matching marker proves the request *entered* handling, not that it is
still executing or that it will finish. No timeout is a reason to resend a
potentially side-effecting request. For completion, a retained ``Resp`` reply
whose id matches is evidence; ``request_started`` only proves entry,
``nt_debug_status`` measures loop liveness (not a specific request) and logs
are supporting clues.

Just before a diagnosis is returned, an already-published ``Resp`` is read once
and accepted only if its id matches and its timestamp is newer than the
pre-write snapshot; the reply may land just after the wait expired.

``status`` is the exception: it only distinguishes an absent agent from a
plain ``timeout``, so a short status probe does not claim the loop is blocked.
A retained, non-empty ``Resp`` value that is not a JSON object is reported as
``invalid_response`` instead of being folded into a loop diagnosis.

Every return value carries ``connected``, ``op``, ``id``, ``state`` and
``duration_ms``; failures also carry ``error`` and ``message`` and, when the
wait timed out, ``elapsed_seconds`` (advisory — the first read of a
never-published topic can take longer than the requested timeout).
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import time
import uuid
import weakref
from typing import Any

from .nt_manager import NTManager

__all__ = [
    "DebugClient",
    "MAX_REQUEST_BYTES",
    "ERROR_AGENT_NOT_INSTALLED",
    "ERROR_UNAUTHORIZED",
    "ERROR_LOOP_STALLED",
    "ERROR_STILL_RUNNING",
    "ERROR_DUPLICATE_REQUEST_ID",
    "ERROR_BUSY",
    "ERROR_INVALID_REQUEST",
    "ERROR_REQUEST_TOO_LARGE",
    "ERROR_INVALID_RESPONSE",
    "ERROR_UNKNOWN_OP",
    "ERROR_TIMEOUT",
    "ERROR_NOT_CONNECTED",
]

ERROR_AGENT_NOT_INSTALLED = "agent_not_installed"
ERROR_UNAUTHORIZED = "unauthorized"
ERROR_LOOP_STALLED = "loop_stalled"
ERROR_STILL_RUNNING = "still_running"
ERROR_DUPLICATE_REQUEST_ID = "duplicate_request_id"
ERROR_BUSY = "busy"
ERROR_INVALID_REQUEST = "invalid_request"
ERROR_REQUEST_TOO_LARGE = "request_too_large"
ERROR_INVALID_RESPONSE = "invalid_response"
ERROR_UNKNOWN_OP = "unknown_op"
ERROR_TIMEOUT = "timeout"
ERROR_NOT_CONNECTED = "not_connected"

MAX_REQUEST_BYTES = 640 * 1024

# ``nt_debug_patch`` accepts source up to 512 KiB (512 * 1024 source bytes).
# That is not the same as 512 KiB on the wire: JSON escaping can inflate
# quotes, backslashes, control characters and non-ASCII text by up to ~6x, so
# an escape-heavy maximum-size source hits this request ceiling first and is
# reported as ``request_too_large``. The tool says so instead of promising
# that anything it accepts reaches the agent.

# A random per-process session prefix plus a counter. The prefix is random
# rather than clock-derived because two servers starting in the same
# millisecond (or across a clock step) must not mint the same ids: a colliding
# id could otherwise be answered by a retained reply from the earlier server.
_SESSION_PREFIX = uuid.uuid4().hex[:12]
_REQUEST_COUNTER = itertools.count(1)

# One lock per running event loop, shared by every ``DebugClient`` in this
# process: the agent reads only the latest retained ``/Debug/Req`` value, so
# two concurrent writes would silently discard the earlier request and leave
# its caller waiting for a reply that can never come. Keyed by loop because a
# lock created at import binds to whatever loop existed then. ``asyncio.Lock``
# caches its loop, so each entry keeps that loop alive: this holds one lock
# per event loop the process ever creates, not one per live loop. Production
# uses a single loop; the test suite creates a fresh loop per case, so the
# retained (closed) loops are a test-runtime cost, not a production leak. This
# serializes within one MCP server process/event loop; two separate processes
# driving the same robot can still collide, which is a documented operating
# rule, not something this transport can guarantee.
_REQUEST_LOCKS: weakref.WeakKeyDictionary[Any, asyncio.Lock] = (
    weakref.WeakKeyDictionary()
)


def _request_lock() -> asyncio.Lock:
    """Return the request lock owned by the running event loop."""
    loop = asyncio.get_running_loop()
    lock = _REQUEST_LOCKS.get(loop)
    if lock is None:
        lock = asyncio.Lock()
        _REQUEST_LOCKS[loop] = lock
    return lock


def _elapsed_ms(started: float) -> float:
    return round((time.perf_counter() - started) * 1000.0, 3)


def _response_id(value: Any) -> str | None:
    """Return the request id carried by a raw ``Resp`` value, if any."""
    if not isinstance(value, str):
        return None
    try:
        payload = json.loads(value)
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    request_id = payload.get("id")
    return request_id if isinstance(request_id, str) else None


def _unusable_reply(value: Any) -> str | None:
    """Return a retained reply's raw text when it is present but unusable.

    ``None`` means "no retained reply" (an absent topic) or a valid JSON
    object (which may simply belong to an older request). A non-empty value
    that is not a JSON object is a protocol fault, not a loop diagnosis.
    """
    if value is None:
        return None
    if isinstance(value, str):
        if not value.strip():
            return None
        try:
            payload = json.loads(value)
        except (TypeError, ValueError):
            return value
        return None if isinstance(payload, dict) else value
    return str(value)


class DebugClient:
    """Send requests to :class:`~nt_mcp_server.debug_agent.DebugAgent`."""

    def __init__(
        self,
        manager: NTManager,
        *,
        token: str | None = None,
        prefix: str = "/Debug",
    ) -> None:
        self.manager = manager
        self._token = token if token is not None else os.environ.get("NT_DEBUG_TOKEN")
        trimmed = str(prefix).strip("/")
        self.prefix = f"/{trimmed}" if trimmed else ""
        self._req_topic = self._topic("Req")
        self._resp_topic = self._topic("Resp")
        self._beat_topic = self._topic("Beat")
        self._active_topic = self._topic("ActiveRequest")

    def next_request_id(self) -> str:
        """Return a process-unique request id (``<session>-<counter>``)."""
        return f"{_SESSION_PREFIX}-{next(_REQUEST_COUNTER)}"

    def _topic(self, name: str) -> str:
        return f"{self.prefix}/{name}"

    # -- public API --------------------------------------------------------

    async def request(
        self,
        op: str,
        args: dict | None = None,
        *,
        timeout: float,
    ) -> dict:
        """Send ``op`` and return the correlated agent response.

        On silence, the result names the cause instead of reporting a bare
        timeout: ``agent_not_installed``, ``loop_stalled`` or
        ``still_running``.
        """
        return await self._perform(op, args, timeout=timeout, mode="request")

    async def status(self, *, timeout: float = 2.0) -> dict:
        """Ask the agent for its status; failures distinguish absence."""
        response = await self._perform(
            "status", None, timeout=timeout, mode="status"
        )
        if response.get("state") == "ok":
            response["agent_present"] = True
        return response

    # -- protocol ----------------------------------------------------------

    async def _perform(
        self,
        op: str,
        args: dict | None,
        *,
        timeout: float,
        mode: str,
    ) -> dict:
        started = time.perf_counter()
        # Queueing for the channel and waiting for the reply share one
        # deadline: a tool promises at most ``timeout`` seconds end to end,
        # so time spent behind another request is not handed back to the wait.
        deadline = started + timeout
        request_id = self.next_request_id()
        connected = self.manager.is_connected()
        base = {"connected": connected, "op": op, "id": request_id}

        if not connected:
            return self._failure(
                base,
                ERROR_NOT_CONNECTED,
                "the NT client is not connected to a server; call nt_connect first",
                started=started,
            )

        # Start the topics-only subscription before the wait so asynchronous
        # topic announcements (the retained ActiveRequest marker) are in the
        # store by the time a timeout diagnosis asks ``get_info`` about them.
        self.manager.ensure_topic_store()

        payload, problem, problem_code = self._encode(request_id, op, args)
        if problem is not None:
            return self._failure(base, problem_code, problem, started=started)

        # A retained ``Resp`` must never answer this request. Remember its
        # timestamp and require a strictly newer snapshot below; the id alone
        # cannot do that if a previous server minted the same id.
        #
        # Everything from the Beat baseline to the diagnosis is one critical
        # section: only one request may be in flight, because the agent keeps
        # just the latest retained ``Req`` value. The baseline is taken here,
        # not before the lock, so a request that queued behind a long one
        # measures the loop over its own wait rather than a stale window.
        #
        # Waiting for the channel counts against this request's own timeout: a
        # 2 s status probe must not spend 10 s queueing behind a patch and then
        # another 2 s waiting, which would contradict the tool's timeout. A
        # request that cannot get the channel in time reports ``busy``.
        lock = _request_lock()
        acquired = False
        try:
            try:
                await asyncio.wait_for(lock.acquire(), timeout=timeout)
            except asyncio.TimeoutError:
                return self._failure(
                    base,
                    ERROR_BUSY,
                    "another debug request is still in flight on this server; "
                    f"retry after it finishes (waited {timeout:g}s for the "
                    "request channel)",
                    started=started,
                )
            acquired = True

            # Compare heartbeat snapshots on timeout. An unchanged snapshot is
            # ambiguous because request handling itself can pause the loop.
            # ``status`` skips the baseline; it does not diagnose a stall.
            beat_before: Any = None
            if mode == "request":
                beat_before, _ = await self.manager.get_value_with_time(
                    self._beat_topic
                )

            _, resp_time = await self.manager.get_value_with_time(self._resp_topic)

            write = self.manager.set(self._req_topic, payload)
            if not write.get("ok"):
                detail = write.get("warning")
                message = "the NT client refused to publish the request"
                if detail:
                    message = f"{message}: {detail}"
                connected = self.manager.is_connected()
                base["connected"] = connected
                return self._failure(
                    base,
                    ERROR_NOT_CONNECTED if not connected else ERROR_INVALID_REQUEST,
                    message,
                    started=started,
                )

            wait = await self.manager.wait_for_value(
                self._resp_topic,
                timeout=max(0.0, deadline - time.perf_counter()),
                until=lambda value: _response_id(value) == request_id,
                after_time_us=resp_time or None,
            )
            if wait["found"]:
                return self._reply(base, wait["value"], started=started)

            # A malformed retained reply is a protocol fault, not a loop
            # symptom; do not hide it behind "stalled" merely because the id
            # never matched.
            unusable = _unusable_reply(wait["value"])
            if unusable is not None:
                return self._failure(
                    base,
                    ERROR_INVALID_RESPONSE,
                    f"the retained {self._resp_topic} value was not a JSON "
                    f"object: {unusable[:200]!r}",
                    started=started,
                    elapsed_seconds=round(float(wait["elapsed_seconds"]), 3),
                )

            beat_after, _ = await self.manager.get_value_with_time(self._beat_topic)
            # An exact marker match is positive evidence that the agent began
            # handling this request; it never proves completion or that the
            # loop is still executing it. ``get_info`` is a pure store read, so
            # an older agent without the topic costs no blocking value lookup
            # on the timeout path.
            request_started = False
            if mode == "request":
                if await self.manager.get_info(self._active_topic) is not None:
                    active, _ = await self.manager.get_value_with_time(
                        self._active_topic
                    )
                    request_started = (
                        isinstance(active, str) and active == request_id
                    )
                # The reply may have landed just after the wait expired. A
                # retained Resp whose id matches *and* whose timestamp is newer
                # than the pre-write snapshot is completion. Read it only when
                # the topic is already published, so an absent/older agent does
                # not add a blocking value lookup to the timeout path.
                if await self.manager.get_info(self._resp_topic) is not None:
                    late_value, late_time = await self.manager.get_value_with_time(
                        self._resp_topic
                    )
                    if (
                        _response_id(late_value) == request_id
                        and late_time > (resp_time or 0)
                    ):
                        return self._reply(base, late_value, started=started)
            code, message, hint = self._diagnose(
                mode,
                beat_before,
                beat_after,
                timeout=timeout,
                request_started=request_started,
            )
            extra: dict[str, Any] = {
                "beat_before": beat_before,
                "beat_after": beat_after,
            }
            if mode == "request":
                extra["request_started"] = request_started
            return self._failure(
                base,
                code,
                message,
                hint=hint,
                started=started,
                elapsed_seconds=round(float(wait["elapsed_seconds"]), 3),
                **extra,
            )
        finally:
            # Cancellation while waiting for the lock cannot hold it; the
            # ``finally`` covers everything after the acquire, so a cancelled
            # or failed request never leaves the channel locked.
            if acquired:
                lock.release()

    def _encode(
        self, request_id: str, op: str, args: dict | None
    ) -> tuple[str | None, str | None, str]:
        """Return ``(payload, problem, code)``.

        ``problem`` is set (and ``payload`` is None) when the request is
        invalid; ``code`` names the failure so an oversized request is not
        reported as a generic invalid request.
        """
        if not isinstance(op, str) or not op:
            return None, "'op' must be a non-empty string", ERROR_INVALID_REQUEST
        if args is None:
            args = {}
        if not isinstance(args, dict):
            return None, "'args' must be an object", ERROR_INVALID_REQUEST
        request = {"id": request_id, "op": op, "args": args, "token": self._token}
        try:
            payload = json.dumps(request)
        except (TypeError, ValueError) as exc:
            return (
                None,
                "the request was not JSON-serializable: "
                f"{type(exc).__name__}: {exc}",
                ERROR_INVALID_REQUEST,
            )
        size = len(payload.encode("utf-8"))
        if size > MAX_REQUEST_BYTES:
            return (
                None,
                f"the request JSON is {size} bytes; "
                f"the limit is {MAX_REQUEST_BYTES} bytes. JSON escaping of "
                "quotes, backslashes, control characters or non-ASCII source "
                "can inflate the request well beyond its source size",
                ERROR_REQUEST_TOO_LARGE,
            )
        return payload, None, ERROR_INVALID_REQUEST

    def _reply(self, base: dict, raw: Any, *, started: float) -> dict:
        try:
            payload = json.loads(raw) if isinstance(raw, str) else None
        except (TypeError, ValueError):
            payload = None
        if not isinstance(payload, dict):
            return self._failure(
                base,
                ERROR_INVALID_RESPONSE,
                f"the agent response was not a JSON object: {str(raw)[:200]!r}",
                started=started,
            )

        response = dict(payload)
        response["connected"] = self.manager.is_connected()
        response.setdefault("op", base["op"])
        response.setdefault("id", base["id"])
        response.setdefault("state", "ok")
        if response["state"] == "error":
            response.setdefault("error", "internal_error")
            response.setdefault(
                "message", "the agent returned an error without a message"
            )
        response.setdefault("duration_ms", _elapsed_ms(started))
        return response

    def _diagnose(
        self,
        mode: str,
        beat_before: Any,
        beat_after: Any,
        *,
        timeout: float,
        request_started: bool = False,
    ) -> tuple[str, str, str]:
        """Name why no matching response arrived.

        ``Beat`` snapshots alone cannot distinguish a blocked loop from a long
        op: the loop thread is also blocked while it executes a request.
        ``request_started`` is true only when the retained ``ActiveRequest``
        named this exact request when the wait expired. That proves handling
        began -- not that the loop is still executing it now, and not that the
        reply will arrive -- and it is checked before the absent-``Beat``
        branch. A missing or different marker is an observation only, so the
        legacy codes stay unchanged in that case. No timeout here is grounds
        for resending a request that may have taken effect: callers are told to
        check for completion first.
        """
        beat = self._beat_topic
        check_first = (
            "check for completion first: a retained "
            f"{self._resp_topic} reply with this id is completion; "
            "request_started only proves entry. nt_debug_status measures loop "
            "liveness, not this request; logs are supporting clues"
        )

        if request_started:
            return (
                ERROR_STILL_RUNNING,
                f"{self._active_topic} named this request when the wait "
                f"expired; the last {beat} snapshot was {beat_after!r}. The "
                "agent had started handling it, which does not prove it is "
                "still executing or that the reply will arrive",
                f"{check_first}. A matching {self._active_topic} proves only "
                "that the request entered handling",
            )

        if beat_after is None:
            return (
                ERROR_AGENT_NOT_INSTALLED,
                f"no {beat} value appeared while waiting {timeout:g}s "
                "for a response",
                "the robot is connected but nt-debug-agent is not installed "
                "or is disabled; add DebugAgent to robot.py (or enable it) "
                "and redeploy",
            )

        if mode == "status":
            return (
                ERROR_TIMEOUT,
                f"the agent is publishing {beat} but did not answer status "
                f"within {timeout:g}s",
                "retry the status probe; if it keeps timing out, inspect the "
                "robot's stderr and /Debug/Resp",
            )

        if beat_before is None or beat_after != beat_before:
            return (
                ERROR_STILL_RUNNING,
                f"{beat} changed from {beat_before!r} to {beat_after!r} "
                "between the snapshots around the wait, so the op is probably "
                "still running",
                f"{check_first}. Do not resend a run, patch or revert merely "
                "because this wait expired",
            )

        return (
            ERROR_LOOP_STALLED,
            f"the two {beat} snapshots were equal ({beat_after!r}); a frozen "
            "heartbeat does not prove the loop is dead -- it may be blocked "
            "or still executing a long op",
            f"{check_first}. The marker is absent on older agents and empty "
            "between requests. Restart only after confirming the loop is "
            "actually stuck",
        )

    @staticmethod
    def _failure(
        base: dict,
        code: str,
        message: str,
        *,
        started: float,
        hint: str | None = None,
        elapsed_seconds: float | None = None,
        **extra: Any,
    ) -> dict:
        response = dict(base)
        response["state"] = "error"
        response["error"] = code
        response["message"] = message
        response["duration_ms"] = _elapsed_ms(started)
        if hint is not None:
            response["hint"] = hint
        if elapsed_seconds is not None:
            response["elapsed_seconds"] = elapsed_seconds
        response.update(extra)
        return response
