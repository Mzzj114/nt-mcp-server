"""Client-level tests for :mod:`nt_mcp_server.nt_debug`.

Each test owns a real in-process NT4 server on ``127.0.0.1:5810`` (the
loopback recipe from ``tests/test_nt_manager.py``), while the module-level
``nt_mcp_server.manager`` connects as a genuine cross-instance client. A real
:class:`~nt_mcp_server.debug_agent.DebugAgent` is installed on that server and
serviced from a background task, so the wire protocol is exercised exactly as
it is on a robot.

The server is function-scoped on purpose: a module-scoped server keeps the
previous agent's ``/Debug`` topics (and their last values) alive for the next
test, which would make the agent-absent and stalled-loop cases impossible to
set up. The fixture body otherwise matches ``tests/test_nt_manager.py``; this
repo deliberately has no ``conftest.py``, so ``FakeRobot`` and the server
fixture are duplicated here.

These tests drive :class:`~nt_mcp_server.nt_debug.DebugClient` directly for the
protocol cases, and the MCP tool wrappers (``nt_debug_*``) for the layer an
agent actually calls. A client test must be able to pass independently of the
tools; the tool tests assert the wrapper's validation and pass-through. Each
call builds a fresh client over the module-level manager.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import sys
import threading
import time
import types
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import ntcore
import pytest

import nt_mcp_server
from nt_mcp_server import _trim_debug_response
from nt_mcp_server.debug_agent import AGENT_VERSION, DebugAgent
from nt_mcp_server.nt_debug import MAX_REQUEST_BYTES, DebugClient

PORT = 5810


@pytest.fixture()
def nt_server() -> Iterator[ntcore.NetworkTableInstance]:
    """In-process NT4 server on port 5810; each test gets a clean one."""
    inst = ntcore.NetworkTableInstance.create()
    inst.startServer()
    yield inst
    inst.stopServer()
    ntcore.NetworkTableInstance.destroy(inst)


class FakeDriver:
    def __init__(self) -> None:
        self.value = 0.0


class FakeRobot:
    def __init__(self) -> None:
        self.driver = FakeDriver()

    def robotPeriodic(self) -> None:
        self.driver.value += 1.0

    def isEnabled(self) -> bool:
        return True

    def isDisabled(self) -> bool:
        return False

    def isAutonomous(self) -> bool:
        return False

    def isTeleop(self) -> bool:
        return True


class AgentDriver:
    """Calls DebugAgent.periodic() until paused, like a robot loop would."""

    def __init__(self, agent: DebugAgent) -> None:
        self.agent = agent
        self.running = True
        self.task: asyncio.Task | None = None

    async def _loop(self) -> None:
        while True:
            if self.running:
                self.agent.periodic()
            await asyncio.sleep(0.01)

    def start(self) -> None:
        self.task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self.task is not None:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task


def client(**kwargs) -> DebugClient:
    """Build a client over the module manager, as the MCP tools will."""
    return DebugClient(nt_mcp_server.manager, **kwargs)


async def connect() -> None:
    response = await nt_mcp_server.nt_connect(
        server_ip="127.0.0.1", server_port=PORT, identity="debug-test"
    )
    assert response["connected"] is True, response


@pytest.fixture()
async def debug_session(nt_server) -> AsyncIterator[AgentDriver]:
    await connect()
    driver = AgentDriver(DebugAgent(FakeRobot(), nt_instance=nt_server))
    driver.agent.periodic()  # publish Beat once so "stalled" has a baseline
    driver.start()
    try:
        yield driver
    finally:
        await driver.stop()
        nt_mcp_server.nt_disconnect()


@pytest.fixture()
async def token_session(nt_server) -> AsyncIterator[AgentDriver]:
    """An agent whose non-status ops require ``s3cret``."""
    await connect()
    driver = AgentDriver(
        DebugAgent(FakeRobot(), token="s3cret", nt_instance=nt_server)
    )
    driver.agent.periodic()
    driver.start()
    try:
        yield driver
    finally:
        await driver.stop()
        nt_mcp_server.nt_disconnect()


@pytest.fixture()
async def bare_session(nt_server) -> AsyncIterator[None]:
    """Connected, but no agent: the agent-absent diagnosis path."""
    await connect()
    try:
        yield None
    finally:
        nt_mcp_server.nt_disconnect()


@pytest.mark.anyio
async def test_status_reports_the_agent(debug_session: AgentDriver) -> None:
    response = await client().status()

    assert response["connected"] is True
    assert response["op"] == "status"
    assert response["state"] == "ok"
    assert response["agent_version"] == AGENT_VERSION
    assert response["agent_present"] is True


@pytest.mark.anyio
async def test_missing_agent_is_diagnosed_not_timed_out(bare_session: None) -> None:
    response = await client().request("run", {"code": "1"}, timeout=0.5)

    assert response["connected"] is True
    assert response["state"] == "error"
    assert response["error"] == "agent_not_installed"
    assert response["message"]
    assert response["id"]


@pytest.mark.anyio
async def test_identical_command_twice_runs_twice(
    debug_session: AgentDriver,
) -> None:
    """The same code text must execute twice; no same-value/id suppression."""
    code = "marker = globals().get('marker', 0) + 1"
    first = await client().request("run", {"code": code}, timeout=5.0)
    second = await client().request("run", {"code": code}, timeout=5.0)
    result = await client().request("run", {"code": "marker"}, timeout=5.0)

    assert first["state"] == "ok"
    assert second["state"] == "ok"
    assert result["result_repr"] == "2"
    assert len({first["id"], second["id"], result["id"]}) == 3


@pytest.mark.anyio
async def test_stalled_loop_is_reported_as_loop_stalled(
    debug_session: AgentDriver,
) -> None:
    """Beat exists but never advances: the agent is alive-ish but not iterating."""
    debug_session.running = False

    response = await client().request("run", {"code": "1"}, timeout=1.5)

    assert response["state"] == "error"
    # The legacy code is preserved; only the wording is honest now.
    assert response["error"] == "loop_stalled"
    assert response["request_started"] is False
    assert "check for completion" in response["hint"]
    assert "Restart only after confirming" in response["hint"]
    assert "has to be restarted" not in response["hint"]
    assert "must be restarted" not in response["message"]
    assert response["elapsed_seconds"] >= 1.0


def _reply_id(value: object) -> str | None:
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


@pytest.mark.anyio
async def test_held_op_with_a_frozen_beat_is_still_running_not_stalled(
    nt_server: ntcore.NetworkTableInstance,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A long op freezes ``Beat``; ``ActiveRequest`` proves the loop runs it.

    The agent is driven from a real thread so the held ``run`` blocks that
    thread's loop while this test's event loop keeps polling the retained
    topics. A frozen ``Beat`` alone is ambiguous, so this is exactly the case
    that used to be reported as ``loop_stalled`` (restart required).
    """
    await connect()
    entered = threading.Event()
    release = threading.Event()
    stop = threading.Event()
    agent = DebugAgent(FakeRobot(), nt_instance=nt_server)
    agent._namespace["entered"] = entered
    agent._namespace["release_gate"] = release
    agent.periodic()  # initial Beat and an empty ActiveRequest

    def servo() -> None:
        while not stop.is_set():
            agent.periodic()
            stop.wait(0.01)

    # The loop is started only after *our* request has reached the agent's own
    # server instance, so the first iteration consumes it and blocks before it
    # can advance ``Beat``. That makes the frozen heartbeat deterministic.
    # The manager's NT client republishes its locally retained ``Req`` value
    # after connecting, so watching that topic for "non-empty" would start the
    # loop on a stale request; the write hook names our payload exactly.
    written = threading.Event()
    payloads: list[str] = []
    original_set = nt_mcp_server.manager.set

    def spy_set(topic: str, value: str) -> dict:
        result = original_set(topic, value)
        if topic == "/Debug/Req":
            payloads.append(value)
            written.set()
        return result

    monkeypatch.setattr(nt_mcp_server.manager, "set", spy_set)
    request_entry = nt_server.getEntry("/Debug/Req")
    loop_thread = threading.Thread(target=servo, name="debug-agent-loop")
    loop_started = False
    request = asyncio.create_task(
        client().request(
            "run",
            {"code": "(entered.set(), release_gate.wait(30))[1]"},
            timeout=2.0,
        )
    )
    try:
        deadline = time.monotonic() + 5.0
        while not written.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert written.is_set(), "the request was never published to /Debug/Req"
        payload = payloads[-1]
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if request_entry.getString("") == payload:
                break
            await asyncio.sleep(0.01)
        assert request_entry.getString("") == payload, (
            "the agent's server instance never received the request"
        )
        loop_thread.start()
        loop_started = True

        deadline = time.monotonic() + 5.0
        while not entered.is_set() and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert entered.is_set(), "the agent did not enter the held op"

        beat_entry = nt_server.getEntry("/Debug/Beat")
        beat_first = beat_entry.getDouble(0.0)
        await asyncio.sleep(0.2)
        beat_second = beat_entry.getDouble(0.0)
        assert beat_second == beat_first, "the held op must freeze Beat"

        response = await request
        assert response["state"] == "error"
        assert response["error"] == "still_running", (
            "the retained request id proves the loop is executing this op; "
            f"loop_stalled would claim it is dead: {response}"
        )
        assert response["request_started"] is True
        assert response["beat_before"] == response["beat_after"] == beat_first

        active, _ = await nt_mcp_server.manager.get_value_with_time(
            "/Debug/ActiveRequest"
        )
        assert active == response["id"], "the marker still names the held request"

        release.set()
        found = await nt_mcp_server.manager.wait_for_value(
            "/Debug/Resp",
            timeout=5.0,
            until=lambda value: _reply_id(value) == response["id"],
        )
        assert found["found"], found
        final = json.loads(found["value"])
        assert final["state"] == "ok"
        assert final["result_repr"] == "True"

        deadline = time.monotonic() + 5.0
        cleared: object = None
        while time.monotonic() < deadline:
            cleared, _ = await nt_mcp_server.manager.get_value_with_time(
                "/Debug/ActiveRequest"
            )
            if cleared == "":
                break
            await asyncio.sleep(0.01)
        assert cleared == "", "the marker must clear once the reply is published"
    finally:
        release.set()
        stop.set()
        if not request.done():
            request.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await request
        if loop_started:
            loop_thread.join(timeout=5.0)
        nt_mcp_server.nt_disconnect()
    assert loop_started and not loop_thread.is_alive()


@pytest.mark.anyio
async def test_a_foreign_active_request_is_only_an_observation(
    nt_server: ntcore.NetworkTableInstance, bare_session: None
) -> None:
    """A marker naming another request is not evidence and is never echoed."""
    foreign = "x" * 65_000
    nt_server.getEntry("/Debug/Beat").setDouble(5.0)
    nt_server.getEntry("/Debug/ActiveRequest").setString(foreign)

    response = await client().request("run", {"code": "1"}, timeout=0.5)

    assert response["error"] == "loop_stalled"
    assert response["request_started"] is False
    assert "active_request" not in response
    assert "check for completion" in response["hint"]
    serialized = json.dumps(response)
    assert foreign not in serialized
    assert len(serialized) < 5_000


@pytest.mark.anyio
async def test_matching_marker_with_an_advancing_beat_is_still_running(
    nt_server: ntcore.NetworkTableInstance, bare_session: None
) -> None:
    """A matching marker is checked before the Beat comparison.

    No agent is installed; a helper republishes the request id as the marker
    while ``Beat`` advances. The message must report the two snapshots rather
    than claim the heartbeat was frozen during this op.
    """
    beat_entry = nt_server.getEntry("/Debug/Beat")
    marker_entry = nt_server.getEntry("/Debug/ActiveRequest")
    beat_entry.setDouble(0.0)
    stop = False

    async def mimic() -> None:
        value = 0.0
        seen = None
        while not stop:
            raw, _ = await nt_mcp_server.manager.get_value_with_time("/Debug/Req")
            if isinstance(raw, str) and raw and raw != seen:
                seen = raw
                try:
                    marker_entry.setString(json.loads(raw)["id"])
                except (TypeError, ValueError, KeyError):
                    pass
            value += 1.0
            beat_entry.setDouble(value)
            await asyncio.sleep(0.01)

    task = asyncio.create_task(mimic())
    try:
        response = await client().request("run", {"code": "1"}, timeout=0.8)
    finally:
        stop = True
        await task

    assert response["state"] == "error"
    assert response["error"] == "still_running"
    assert response["request_started"] is True
    assert "did not advance" not in response["message"]
    assert "last /Debug/Beat snapshot was" in response["message"]


@pytest.mark.anyio
async def test_matching_marker_without_any_beat_is_positive_evidence(
    nt_server: ntcore.NetworkTableInstance, bare_session: None
) -> None:
    """Positive marker evidence precedes the absent-Beat branch.

    Without an agent there is no ``Beat``; a helper publishes this request's
    id as the marker. The exact match must yield ``still_running``, not
    ``agent_not_installed``.
    """
    marker_entry = nt_server.getEntry("/Debug/ActiveRequest")
    stop = False

    async def mimic() -> None:
        seen = None
        while not stop:
            raw, _ = await nt_mcp_server.manager.get_value_with_time("/Debug/Req")
            if isinstance(raw, str) and raw and raw != seen:
                seen = raw
                try:
                    marker_entry.setString(json.loads(raw)["id"])
                except (TypeError, ValueError, KeyError):
                    pass
            await asyncio.sleep(0.01)

    task = asyncio.create_task(mimic())
    try:
        response = await client().request("run", {"code": "1"}, timeout=3.0)
    finally:
        stop = True
        await task

    assert response["state"] == "error"
    assert response["error"] == "still_running"
    assert response["request_started"] is True
    assert "no /Debug/Beat value appeared" not in response["message"]


@pytest.mark.anyio
async def test_status_without_an_agent_is_diagnosed(bare_session: None) -> None:
    response = await client().status(timeout=0.5)

    assert response["connected"] is True
    assert response["op"] == "status"
    assert response["state"] == "error"
    assert response["error"] == "agent_not_installed"


@pytest.mark.anyio
async def test_advancing_beat_without_a_reply_is_still_running(
    nt_server: ntcore.NetworkTableInstance, bare_session: None
) -> None:
    """A live loop that never answers must not be reported as a bare timeout."""
    entry = nt_server.getEntry("/Debug/Beat")
    entry.setDouble(0.0)
    running = True

    async def beat() -> None:
        value = 0.0
        while running:
            value += 1.0
            entry.setDouble(value)
            await asyncio.sleep(0.01)

    task = asyncio.create_task(beat())
    try:
        response = await client().request("run", {"code": "1"}, timeout=0.6)
    finally:
        running = False
        await task

    assert response["state"] == "error"
    assert response["error"] == "still_running"
    assert response["elapsed_seconds"] >= 0.5


@pytest.mark.anyio
async def test_unparseable_retained_reply_is_not_a_loop_diagnosis(
    nt_server: ntcore.NetworkTableInstance, bare_session: None
) -> None:
    """A malformed /Debug/Resp is a protocol fault, not a stalled loop."""
    raw = "not-json:" + "x" * 300
    nt_server.getEntry("/Debug/Resp").setString(raw)

    response = await client().request("run", {"code": "1"}, timeout=0.4)

    assert response["state"] == "error"
    assert response["error"] == "invalid_response"
    assert raw[:200] in response["message"]
    assert raw not in response["message"]


@pytest.mark.anyio
async def test_token_refusal_is_not_reported_as_an_absent_agent(
    token_session: AgentDriver, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("NT_DEBUG_TOKEN", raising=False)

    denied = await client().request("run", {"code": "1"}, timeout=2.0)

    assert denied["state"] == "error"
    assert denied["error"] == "unauthorized"

    monkeypatch.setenv("NT_DEBUG_TOKEN", "s3cret")
    allowed = await client().request("run", {"code": "1"}, timeout=2.0)

    assert allowed["state"] == "ok"
    assert allowed["result_repr"] == "1"


@pytest.mark.anyio
async def test_oversized_request_is_refused_before_writing(
    debug_session: AgentDriver,
) -> None:
    before_req = await nt_mcp_server.manager.get_value_with_time("/Debug/Req")
    before_resp = await nt_mcp_server.manager.get_value_with_time("/Debug/Resp")

    response = await client().request(
        "run", {"code": "1", "pad": "x" * MAX_REQUEST_BYTES}, timeout=0.5
    )

    assert response["state"] == "error"
    assert response["error"] == "request_too_large"
    assert "limit" in response["message"]

    after_req = await nt_mcp_server.manager.get_value_with_time("/Debug/Req")
    after_resp = await nt_mcp_server.manager.get_value_with_time("/Debug/Resp")
    assert after_req == before_req, "the rejected request must not be published"
    assert after_resp == before_resp, "no reply can exist for a request never sent"


class BlockingManager:
    """Minimal ``NTManager`` stand-in that holds the first wait open.

    The real agent retains only the latest ``Req`` value, so two writes before
    it services a request would lose the first; this stub exposes that by
    recording every write and waiting until the test releases it.
    """

    def __init__(self) -> None:
        self.writes: list[dict] = []
        self.first_write = asyncio.Event()
        self.release = asyncio.Event()

    def is_connected(self) -> bool:
        return True

    def ensure_topic_store(self) -> None:
        pass

    def set(self, topic: str, value: str) -> dict:
        self.writes.append(json.loads(value))
        self.first_write.set()
        return {"ok": True}

    async def get_value_with_time(self, topic: str) -> tuple[None, None]:
        return None, None

    async def wait_for_value(self, topic, *, timeout, until, after_time_us):
        await self.release.wait()
        payload = self.writes[-1]
        return {
            "found": True,
            "value": json.dumps({"id": payload["id"], "state": "ok"}),
            "elapsed_seconds": 0.0,
        }


@pytest.mark.anyio
async def test_concurrent_requests_are_serialized_across_client_instances() -> None:
    """Two tool calls must not overwrite each other's retained request."""
    manager = BlockingManager()
    first = asyncio.create_task(
        DebugClient(manager).request("run", {"code": "1"}, timeout=5.0)
    )
    await asyncio.wait_for(manager.first_write.wait(), timeout=5.0)

    second = asyncio.create_task(
        DebugClient(manager).request("run", {"code": "2"}, timeout=5.0)
    )
    for _ in range(5):
        await asyncio.sleep(0)

    assert len(manager.writes) == 1, "the second write must wait for the first"

    manager.release.set()
    first_response, second_response = await asyncio.gather(first, second)

    assert first_response["state"] == "ok"
    assert second_response["state"] == "ok"
    assert [write["args"]["code"] for write in manager.writes] == ["1", "2"]


@pytest.mark.anyio
async def test_queued_probe_reports_busy_within_its_own_timeout() -> None:
    """A probe must not spend the holder's timeout plus its own."""
    manager = BlockingManager()
    first = asyncio.create_task(
        DebugClient(manager).request(
            "patch", {"module": "m", "source": ""}, timeout=5.0
        )
    )
    await asyncio.wait_for(manager.first_write.wait(), timeout=5.0)

    started = time.perf_counter()
    # The outer bound turns a regression (queueing behind the 5 s holder) into
    # a failure instead of a hung test run.
    probe = await asyncio.wait_for(
        DebugClient(manager).status(timeout=0.1), timeout=2.0
    )
    elapsed = time.perf_counter() - started

    assert probe["state"] == "error"
    assert probe["error"] == "busy"
    assert "in flight" in probe["message"]
    assert elapsed < 1.0, f"the probe waited {elapsed:.2f}s behind a 5s request"
    assert len(manager.writes) == 1, "a probe that never got the channel must not write"

    manager.release.set()
    response = await first
    assert response["state"] == "ok"
    assert manager.writes[0]["op"] == "patch"


class LateReplyManager:
    """Minimal manager whose ``Resp`` lands between the wait and the recheck.

    ``wait_for_value`` reports a timeout and the following recheck read then
    sees a retained reply, which is exactly the race the client has to resolve
    in the caller's favour.
    """

    def __init__(self, *, reply_time: int = 50, before_time: int = 0) -> None:
        self.reply_time = reply_time
        self.before_time = before_time
        self.request_id: str | None = None
        self._late: str | None = None

    def is_connected(self) -> bool:
        return True

    def ensure_topic_store(self) -> None:
        pass

    def set(self, topic: str, value: str) -> dict:
        if topic == "/Debug/Req":
            self.request_id = json.loads(value)["id"]
            self._late = json.dumps(
                {
                    "id": self.request_id,
                    "op": "run",
                    "state": "ok",
                    "result_repr": "late",
                }
            )
        return {"ok": True}

    async def get_value_with_time(self, topic: str) -> tuple:
        if topic == "/Debug/Resp":
            if self._late is not None:
                return self._late, self.reply_time
            if self.before_time:
                return json.dumps({"id": "older", "state": "ok"}), self.before_time
            return None, 0
        if topic == "/Debug/Beat":
            return 1.0, 10
        return None, 0

    async def get_info(self, topic: str) -> dict | None:
        return {"name": topic}

    async def wait_for_value(
        self, topic: str, *, timeout: float, until, after_time_us
    ) -> dict:
        return {"found": False, "value": None, "elapsed_seconds": 0.5}


@pytest.mark.anyio
async def test_a_reply_published_after_the_wait_is_still_returned() -> None:
    """The reply may land just after the deadline; a matching id is completion."""
    manager = LateReplyManager()

    response = await DebugClient(manager).request("run", {"code": "1"}, timeout=1.0)

    assert response["state"] == "ok"
    assert response["result_repr"] == "late"
    assert response["id"] == manager.request_id


@pytest.mark.anyio
async def test_the_recheck_refuses_a_reply_older_than_the_pre_write_snapshot() -> None:
    """Retained-reply protection survives the late recheck."""
    manager = LateReplyManager(reply_time=5, before_time=10)

    response = await DebugClient(manager).request("run", {"code": "1"}, timeout=1.0)

    assert response["state"] == "error"
    assert response["error"] == "loop_stalled"


# -- MCP tools -------------------------------------------------------------

PATCH_MODULE = "patch_target_demo"

SOURCE_V1 = """
class Greeter:
    def greet(self):
        return "v1"

    def leave(self):
        return "bye"
"""

SOURCE_V2 = """
class Greeter:
    def greet(self):
        return "v2"
"""


def install_live_module(tmp_path: Path, module: str, source: str) -> types.ModuleType:
    """Register ``source`` as a real sys.modules entry with a real __file__."""
    path = tmp_path / (module.replace(".", "/") + ".py")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    live = types.ModuleType(module)
    live.__file__ = str(path)
    sys.modules[module] = live
    exec(compile(source, str(path), "exec"), live.__dict__)
    return live


def live_greeter() -> object:
    return sys.modules[PATCH_MODULE].Greeter()


@pytest.fixture()
def laptop_project(tmp_path: Path) -> Path:
    install_live_module(tmp_path, PATCH_MODULE, SOURCE_V1)
    return tmp_path


@pytest.mark.anyio
async def test_status_tool_reports_the_agent(debug_session: AgentDriver) -> None:
    response = await nt_mcp_server.nt_debug_status()

    assert response["connected"] is True
    assert response["state"] == "ok"
    assert response["agent_present"] is True
    assert response["agent_version"] == AGENT_VERSION
    assert response["token_required"] is False


@pytest.mark.anyio
async def test_status_tool_diagnoses_an_absent_agent(bare_session: None) -> None:
    response = await nt_mcp_server.nt_debug_status(timeout_seconds=0.5)

    assert response["connected"] is True
    assert response["state"] == "error"
    assert response["error"] == "agent_not_installed"
    assert "DebugAgent" in response["hint"]


@pytest.mark.anyio
async def test_run_tool_returns_a_structured_result(
    debug_session: AgentDriver,
) -> None:
    response = await nt_mcp_server.nt_debug_run("1 + 1")

    assert response["state"] == "ok"
    assert response["result_repr"] == "2"
    assert response["exception"] is None

    failure = await nt_mcp_server.nt_debug_run("1 / 0")
    assert failure["state"] == "ok"
    assert failure["exception"]["type"] == "ZeroDivisionError"


@pytest.mark.anyio
async def test_run_tool_passes_clear_logs_through(debug_session: AgentDriver) -> None:
    await nt_mcp_server.nt_debug_run("print('collected')", clear_logs=False)
    drained = await nt_mcp_server.nt_debug_run("1", clear_logs=True)

    assert any("collected" in record["text"] for record in drained["logs"])
    after = await nt_mcp_server.nt_debug_logs()
    assert after["records"] == []


def fill_log_ring(agent: DebugAgent) -> None:
    """200 near-2 KB records, the most the ring can hold; newest is 199."""
    for index in range(200):
        agent._append_log("stdout", f"record {index:03d} " + "y" * 1900)


@pytest.mark.anyio
async def test_logs_tool_bounds_the_response_and_keeps_the_newest(
    debug_session: AgentDriver,
) -> None:
    fill_log_ring(debug_session.agent)

    response = await nt_mcp_server.nt_debug_logs(limit=200)

    assert response["truncated"] is True
    assert len(json.dumps(response)) < 60_000
    texts = [record["text"] for record in response["records"]]
    assert len(texts) < 200
    assert "record 199" in texts[-1], "the newest record must survive the clip"


@pytest.mark.anyio
async def test_run_tool_bounds_the_logs_it_drains(
    debug_session: AgentDriver,
) -> None:
    fill_log_ring(debug_session.agent)

    response = await nt_mcp_server.nt_debug_run("1", clear_logs=True)

    assert response["state"] == "ok"
    assert response["truncated"] is True
    assert response["logs_truncated"] is True
    assert len(json.dumps(response)) < 60_000
    assert "record 199" in response["logs"][-1]["text"]


@pytest.mark.anyio
async def test_run_tool_bounds_escaped_output_and_keeps_the_drained_record(
    debug_session: AgentDriver,
) -> None:
    """8192 control characters per stream escape to ~98K, over the ceiling."""
    await nt_mcp_server.nt_debug_run("print('marker record')", clear_logs=False)

    response = await nt_mcp_server.nt_debug_run(
        "print('\\x01' * 8192); import sys; "
        "print('\\x01' * 8192, file=sys.stderr)",
        clear_logs=True,
    )

    assert response["state"] == "ok"
    assert len(json.dumps(response)) <= 60_000
    assert response["truncated"] is True
    # Only stdout/stderr were shortened: the drained record needed no trim.
    assert "logs_truncated" not in response
    assert any("marker record" in record["text"] for record in response["logs"])


@pytest.mark.anyio
async def test_inspect_and_logs_tools_round_trip(debug_session: AgentDriver) -> None:
    await nt_mcp_server.nt_debug_run("print('seen it')")
    logs = await nt_mcp_server.nt_debug_logs(limit=10)
    assert any("seen it" in record["text"] for record in logs["records"])

    inspected = await nt_mcp_server.nt_debug_inspect(target="robot", members=True)
    assert inspected["type"].endswith("FakeRobot")
    assert "driver" in inspected["members"]


@pytest.mark.anyio
async def test_inspect_tool_bounds_a_huge_member_list(
    debug_session: AgentDriver,
) -> None:
    await nt_mcp_server.nt_debug_run(
        "import types; big = types.SimpleNamespace("
        "**{f'a{i:05d}': i for i in range(8000)})"
    )

    response = await nt_mcp_server.nt_debug_inspect(target="big", members=True)

    assert response["state"] == "ok", response
    assert response["members"], "the reply should still carry some members"
    assert len(json.dumps(response)) <= 60_000
    assert response["truncated"] is True, response


@pytest.mark.anyio
async def test_inspect_tool_bounds_a_huge_signature(
    debug_session: AgentDriver,
) -> None:
    await nt_mcp_server.nt_debug_run("huge = lambda x='x' * 70000: None")

    response = await nt_mcp_server.nt_debug_inspect(target="huge")

    assert response["state"] == "ok", response
    assert len(json.dumps(response)) <= 60_000
    assert response["truncated"] is True
    assert len(response["signature"]) < 70_000


@pytest.mark.anyio
async def test_patch_reads_the_laptop_file(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    (laptop_project / f"{PATCH_MODULE}.py").write_text(SOURCE_V2, encoding="utf-8")

    response = await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py", project_root=str(laptop_project)
    )

    assert response["applied"] is True
    assert response["module"] == PATCH_MODULE
    assert str(laptop_project / f"{PATCH_MODULE}.py") == response["source_path"]
    assert live_greeter().greet() == "v2"


@pytest.mark.anyio
async def test_patch_with_an_explicit_source_overrides_the_file(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py",
        source=SOURCE_V2,
        project_root=str(laptop_project),
    )

    assert response["applied"] is True
    assert "source_path" not in response
    assert live_greeter().greet() == "v2"


@pytest.mark.anyio
async def test_patch_rejects_a_path_outside_the_project(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        path="../outside.py", project_root=str(laptop_project)
    )

    assert response["connected"] is True
    assert response["state"] == "error"
    assert response["error"] == "path_outside_project"
    assert response["id"] is None
    assert response["duration_ms"] == 0.0


@pytest.mark.anyio
async def test_patch_without_path_or_source_is_refused(
    debug_session: AgentDriver,
) -> None:
    response = await nt_mcp_server.nt_debug_patch()

    assert response["connected"] is True
    assert response["error"] == "missing_source"


@pytest.mark.anyio
async def test_patch_requires_a_module_when_source_is_given(
    debug_session: AgentDriver,
) -> None:
    response = await nt_mcp_server.nt_debug_patch(source=SOURCE_V2)

    assert response["error"] == "missing_module"


@pytest.mark.anyio
async def test_patch_missing_file_is_reported(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        path="not_there.py", project_root=str(laptop_project)
    )

    assert response["error"] == "file_not_found"
    assert "not_there.py" in response["message"]


@pytest.mark.anyio
async def test_patch_source_one_byte_over_the_cap_is_refused(
    debug_session: AgentDriver,
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        source="x" * (512 * 1024 + 1), module="anything"
    )

    assert response["error"] == "source_too_large"
    assert "512" in response["message"]


@pytest.mark.anyio
async def test_patch_source_at_the_cap_reaches_the_agent(
    debug_session: AgentDriver,
) -> None:
    """A maximum-size source must not be re-refused by the request-size cap."""
    source = "x" * (512 * 1024)

    response = await nt_mcp_server.nt_debug_patch(
        source=source, module="never_imported_module"
    )

    assert response.get("error") != "source_too_large"
    assert response["error"] == "module_not_loaded", response


@pytest.mark.anyio
async def test_patch_syntax_error_is_an_error_envelope(
    debug_session: AgentDriver,
) -> None:
    """A refused patch must not look successful to a client reading state/ok."""
    response = await nt_mcp_server.nt_debug_patch(
        source="def broken(", module=PATCH_MODULE
    )

    assert response["state"] == "error"
    assert response["ok"] is False
    assert response["error"] == "syntax_error"
    assert response["applied"] is False
    assert response["compile_ok"] is False
    # The report fields survive the refusal.
    assert response["classes"] == {}
    assert response["module_names"] == {"added": [], "changed": []}
    assert response["warnings"] == []
    assert response["undo_depth"] == 0
    assert response["module"] == PATCH_MODULE
    assert "duration_ms" in response


@pytest.mark.anyio
async def test_patch_of_an_unloaded_module_is_an_error_envelope(
    debug_session: AgentDriver,
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        source=SOURCE_V2, module="never_imported_module"
    )

    assert response["state"] == "error"
    assert response["ok"] is False
    assert response["error"] == "module_not_loaded"
    assert response["message"]
    assert response["applied"] is False
    assert response["compile_ok"] is False
    assert response["classes"] == {}
    assert "loaded_project_modules" in response


@pytest.mark.anyio
async def test_patch_escape_heavy_source_is_request_too_large(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    """Source under the 512 KB cap can still overflow 640 KB once JSON-escaped."""
    source = "#" + '"' * 400_000
    assert len(source.encode("utf-8")) < 512 * 1024

    response = await nt_mcp_server.nt_debug_patch(
        source=source, module=PATCH_MODULE
    )

    assert response["error"] == "request_too_large", response
    assert response["error"] not in {"invalid_request", "source_too_large"}
    match = re.search(r"the request JSON is (\d+) bytes", response["message"])
    assert match is not None, response["message"]
    assert int(match.group(1)) > MAX_REQUEST_BYTES


@pytest.mark.anyio
async def test_patch_huge_failure_text_stays_under_the_ceiling(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        source='raise ValueError("x" * 100_000)\n', module=PATCH_MODULE
    )

    assert response["truncated"] is True, response.keys()
    assert len(json.dumps(response)) <= 60_000
    assert response["error"].startswith("ValueError")
    assert "x" in response["error"]


def test_trimmer_bounds_an_oversized_inspect_signature() -> None:
    """``signature`` embeds default values verbatim; it must be halved too."""
    response = {
        "state": "ok",
        "repr": "<function f>",
        "signature": "(x='" + "x" * 70_000 + "')",
        "doc": None,
    }
    original_length = len(response["signature"])

    trimmed = _trim_debug_response(response)

    assert len(json.dumps(trimmed)) <= 60_000
    assert trimmed["truncated"] is True
    assert len(trimmed["signature"]) < original_length


def test_trimmer_keeps_short_error_codes_intact() -> None:
    """Codes are machine-readable: passes driven by other fields must not halve them."""
    response = {
        "state": "error",
        "error": "module_not_loaded",
        "message": "module 'patch_target_demo' is not loaded",
        "warnings": [f"warning {index} " + "w" * 200 for index in range(4000)],
        "classes": {
            f"C{index}": {"added": ["m"], "changed": [], "removed": []}
            for index in range(2000)
        },
    }

    trimmed = _trim_debug_response(response)

    assert len(json.dumps(trimmed)) <= 60_000
    assert trimmed["truncated"] is True
    assert trimmed["error"] == "module_not_loaded"
    assert trimmed["message"] == "module 'patch_target_demo' is not loaded"


@pytest.mark.anyio
async def test_patch_clips_member_and_module_name_lists(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    methods = "".join(
        f"    def m{index}(self):\n        return {index}\n\n" for index in range(150)
    )
    names = "".join(f"NAME_{index} = {index}\n" for index in range(150))

    response = await nt_mcp_server.nt_debug_patch(
        source=f"class Greeter:\n{methods}\n{names}",
        module=PATCH_MODULE,
        project_root=str(laptop_project),
    )

    assert response["applied"] is True
    assert len(response["classes"]["Greeter"]["added"]) == 100
    assert response["classes_truncated"] is True
    assert len(response["module_names"]["added"]) == 100
    assert response["module_names_truncated"] is True


def many_class_source(version: int, methods: int = 0) -> str:
    classes = []
    for index in range(200):
        body = (
            "".join(
                f"    def m{method}(self):\n        return {method + version}\n\n"
                for method in range(methods)
            )
            or "    pass\n"
        )
        classes.append(f"class C{index}:\n{body}\n")
    return "".join(classes)


@pytest.mark.anyio
async def test_patch_tool_bounds_many_classes(
    debug_session: AgentDriver, tmp_path: Path
) -> None:
    module = "many_classes_demo"
    # 200 classes x 50 members: the removed-name lists alone exceed the ceiling,
    # with no rebinding work (removing members needs no guard or reference scan).
    install_live_module(tmp_path, module, many_class_source(0, methods=50))

    response = await nt_mcp_server.nt_debug_patch(
        source=many_class_source(0), module=module, project_root=str(tmp_path)
    )

    assert response.get("applied") is True, response
    assert len(json.dumps(response)) <= 60_000
    assert response["truncated"] is True, response
    assert response["classes_truncated"] is True, response


@pytest.mark.anyio
async def test_patch_uses_nt_project_root_when_the_argument_is_omitted(
    debug_session: AgentDriver,
    laptop_project: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (laptop_project / f"{PATCH_MODULE}.py").write_text(SOURCE_V2, encoding="utf-8")
    monkeypatch.setenv("NT_PROJECT_ROOT", str(laptop_project))

    response = await nt_mcp_server.nt_debug_patch(path=f"{PATCH_MODULE}.py")

    assert response["applied"] is True
    assert response["source_path"] == str(laptop_project / f"{PATCH_MODULE}.py")
    assert live_greeter().greet() == "v2"


@pytest.mark.anyio
async def test_patch_derives_a_dotted_module_from_a_nested_path(
    debug_session: AgentDriver, tmp_path: Path
) -> None:
    nested = "subsystems.swerve_drive"
    install_live_module(tmp_path, nested, SOURCE_V1)

    response = await nt_mcp_server.nt_debug_patch(
        path="subsystems/swerve_drive.py", project_root=str(tmp_path)
    )

    assert response["module"] == nested
    assert response["applied"] is True
    assert sys.modules[nested].Greeter().greet() == "v1"


@pytest.mark.anyio
async def test_patch_dry_run_reports_without_applying(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py",
        dry_run=True,
        project_root=str(laptop_project),
    )

    assert response["compile_ok"] is True
    assert response["applied"] is False
    assert live_greeter().greet() == "v1"


@pytest.mark.anyio
async def test_revert_tool_restores_the_previous_bindings(
    debug_session: AgentDriver, laptop_project: Path
) -> None:
    (laptop_project / f"{PATCH_MODULE}.py").write_text(SOURCE_V2, encoding="utf-8")
    await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py", project_root=str(laptop_project)
    )

    second = await nt_mcp_server.nt_debug_revert(module=PATCH_MODULE)

    assert second["modules"] == [PATCH_MODULE]
    assert live_greeter().greet() == "v1"  # new instances use the restored class


@pytest.mark.anyio
async def test_debug_tools_refuse_when_disconnected() -> None:
    nt_mcp_server.nt_disconnect()
    responses = await asyncio.gather(
        nt_mcp_server.nt_debug_status(),
        nt_mcp_server.nt_debug_run("1"),
        nt_mcp_server.nt_debug_inspect("robot"),
        nt_mcp_server.nt_debug_logs(),
        nt_mcp_server.nt_debug_patch(source="x = 1", module="m"),
        nt_mcp_server.nt_debug_revert(),
    )

    for response in responses:
        assert response == {"connected": False, "error": "NT server disconnected"}
