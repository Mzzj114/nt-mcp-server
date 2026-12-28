"""Integration tests for the robot-side debug agent.

The agent talks to ``ntcore`` directly, so every transport test uses a real
in-process NT4 server (``NetworkTableInstance.create()`` + ``startServer()``),
the same shape as ``tests/test_nt_manager.py``. The fixture is duplicated here
on purpose: this repo has no ``conftest.py``.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterator

import ntcore
import pytest

from nt_mcp_server.debug_agent import AGENT_VERSION, DebugAgent


@pytest.fixture(scope="module")
def nt_server() -> Iterator[ntcore.NetworkTableInstance]:
    """In-process NT4 server on port 5810; the agent shares this instance."""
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


def make_agent(**kwargs) -> DebugAgent:
    return DebugAgent(FakeRobot(), **kwargs)


def test_status_reports_agent_and_loop_state() -> None:
    agent = make_agent()
    response = agent._handle_request({"id": "1-1", "op": "status"})
    assert response["state"] == "ok"
    assert response["id"] == "1-1"
    assert response["agent_version"] == AGENT_VERSION
    assert response["token_required"] is False
    assert response["robot_class"] == "FakeRobot"


def test_run_evaluates_an_expression() -> None:
    agent = make_agent()
    agent._handle_request({"id": "1-2", "op": "run", "args": {"code": "1 + 1"}})
    response = agent._handle_request(
        {"id": "1-3", "op": "run", "args": {"code": "1 + 1"}}
    )
    assert response["state"] == "ok"
    assert response["result_repr"] == "2"
    assert response["exception"] is None
    assert response["truncated"] is False


def test_run_namespace_persists_between_requests() -> None:
    agent = make_agent()
    agent._handle_request({"id": "1-4", "op": "run", "args": {"code": "x = 41"}})
    response = agent._handle_request(
        {"id": "1-5", "op": "run", "args": {"code": "x + 1"}}
    )
    assert response["result_repr"] == "42"


def test_run_reports_an_exception_and_captures_print() -> None:
    agent = make_agent()
    response = agent._handle_request(
        {
            "id": "1-6",
            "op": "run",
            "args": {"code": "print('hello'); 1 / 0"},
        }
    )
    assert response["state"] == "ok"
    assert "hello" in response["stdout"]
    assert response["exception"]["type"] == "ZeroDivisionError"
    assert "ZeroDivisionError" in response["exception"]["traceback"]


def test_run_can_leave_output_on_the_robot(capsys) -> None:
    agent = make_agent(capture_stdout=False)
    status = agent._handle_request({"id": "status", "op": "status"})
    assert status["config"]["capture_stdout"] is False
    capsys.readouterr()  # Discard the agent startup warning.
    response = agent._handle_request({
        "id": "run", "op": "run",
        "args": {"code": "import sys; print('out'); print('err', file=sys.stderr)"},
    })
    assert response["stdout"] == response["stderr"] == ""
    captured = capsys.readouterr()
    assert captured.out == "out\n"
    assert captured.err == "err\n"


def test_run_truncates_an_oversized_result() -> None:
    agent = make_agent()
    response = agent._handle_request(
        {"id": "1-7", "op": "run", "args": {"code": "'x' * 100_000"}}
    )
    assert response["truncated"] is True
    assert len(response["result_repr"]) <= 8 * 1024


def test_run_truncates_flooded_stdout() -> None:
    """A command that floods print() must not blow the NT value limit."""
    agent = make_agent()
    response = agent._handle_request(
        {
            "id": "1-7b",
            "op": "run",
            "args": {"code": "print('y' * 200_000)"},
        }
    )
    assert response["truncated"] is True
    assert len(response["stdout"]) <= 8 * 1024


def test_periodic_publishes_beat_and_loop_timing(nt_server) -> None:
    agent = make_agent(nt_instance=nt_server)
    for _ in range(3):
        agent.periodic()
    assert nt_server.getEntry("/Debug/Beat").getDouble(0.0) >= 3.0
    assert nt_server.getEntry("/Debug/LoopMs").getDouble(0.0) >= 0.0


def test_enabled_agent_publishes_an_empty_active_request(nt_server) -> None:
    make_agent(nt_instance=nt_server)
    entry = nt_server.getEntry("/Debug/ActiveRequest")
    assert entry.getValue().isValid()
    assert entry.getString("unset") == ""


def test_active_request_names_then_clears_the_handled_request(nt_server) -> None:
    agent = make_agent(nt_instance=nt_server)
    entry = nt_server.getEntry("/Debug/ActiveRequest")

    # ``run`` executes inside the marker window; probe the retained topic from
    # the executed code instead of racing the robot loop from the test thread.
    agent._namespace["probe"] = lambda: entry.getString("")
    request_entry = nt_server.getEntry("/Debug/Req")
    request_entry.setString(
        json.dumps(
            {"id": "active-1", "op": "run", "args": {"code": "probe()"}}
        )
    )
    agent.periodic()

    response = json.loads(nt_server.getEntry("/Debug/Resp").getString(""))
    assert response["id"] == "active-1"
    assert response["result_repr"] == "'active-1'"
    assert entry.getString("unset") == "", "the marker must clear after publishing"



def test_duplicate_request_id_is_refused() -> None:
    agent = make_agent()
    first = agent._handle_request({"id": "1-8", "op": "status"})
    second = agent._handle_request({"id": "1-8", "op": "status"})
    assert first["state"] == "ok"
    assert second["state"] == "error"
    assert second["error"] == "duplicate_request_id"


def test_unseen_non_monotonic_id_executes() -> None:
    """Ids are identity, not ordering: an older-looking id still runs."""
    agent = make_agent()
    agent._handle_request({"id": "9-9", "op": "status"})
    response = agent._handle_request({"id": "1-1", "op": "status"})
    assert response["state"] == "ok"


def test_unknown_op_lists_available_ops() -> None:
    agent = make_agent()
    response = agent._handle_request({"id": "1-10", "op": "frobnicate"})
    assert response["error"] == "unknown_op"
    assert "run" in response["available_ops"]


def test_token_mismatch_is_unauthorized() -> None:
    agent = make_agent(token="secret")
    assert agent._handle_request({"id": "1-11", "op": "status"})["state"] == "ok"
    response = agent._handle_request({"id": "1-12", "op": "run", "args": {"code": "1"}})
    assert response["error"] == "unauthorized"


def test_matching_token_is_authorized() -> None:
    agent = make_agent(token="secret")
    response = agent._handle_request(
        {"id": "1-12b", "op": "run", "token": "secret", "args": {"code": "1 + 1"}}
    )
    assert response["state"] == "ok"
    assert response["result_repr"] == "2"


def test_request_while_busy_is_refused() -> None:
    agent = make_agent()
    agent._busy = True
    response = agent._handle_request({"id": "1-13", "op": "run", "args": {"code": "1"}})
    assert response["state"] == "error"
    assert response["error"] == "busy"


def test_recent_ids_are_bounded_to_32() -> None:
    agent = make_agent()
    for index in range(33):
        response = agent._handle_request({"id": f"bound-{index}", "op": "status"})
        assert response["state"] == "ok"

    # The oldest id has been evicted, so it executes again...
    assert agent._handle_request({"id": "bound-0", "op": "status"})["state"] == "ok"
    # ...while an id still in the window is refused.
    response = agent._handle_request({"id": "bound-32", "op": "status"})
    assert response["error"] == "duplicate_request_id"


def test_periodic_executes_a_request_written_to_nt(nt_server) -> None:
    agent = make_agent(nt_instance=nt_server)
    entry = nt_server.getEntry("/Debug/Req")
    entry.setString(json.dumps({"id": "2-1", "op": "run", "args": {"code": "'pong'"}}))
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        agent.periodic()
        reply = nt_server.getEntry("/Debug/Resp").getString("")
        if reply:
            break
        time.sleep(0.01)
    assert json.loads(reply)["result_repr"] == "'pong'"


def test_duplicate_id_with_new_body_publishes_an_error(nt_server) -> None:
    """A repeated id must be answered, never silently skipped.

    If the agent went quiet, `/Debug/Resp` would keep the reply to the first
    request and the client would read a stale answer for code that never ran.
    """
    agent = make_agent(nt_instance=nt_server)
    request_entry = nt_server.getEntry("/Debug/Req")
    response_entry = nt_server.getEntry("/Debug/Resp")

    request_entry.setString(
        json.dumps({"id": "dup-1", "op": "run", "args": {"code": "1"}})
    )
    agent.periodic()
    first = json.loads(response_entry.getString(""))
    assert first["id"] == "dup-1"
    assert first["state"] == "ok"

    request_entry.setString(
        json.dumps({"id": "dup-1", "op": "run", "args": {"code": "2"}})
    )
    agent.periodic()
    second = json.loads(response_entry.getString(""))
    assert second["id"] == "dup-1"
    assert second["state"] == "error"
    assert second["error"] == "duplicate_request_id"


def test_run_exception_is_not_an_error_envelope() -> None:
    """``run`` reports a raised exception as data; the request still succeeded."""
    agent = make_agent()

    response = agent._handle_request(
        {"id": "env-2", "op": "run", "args": {"code": "1 / 0"}}
    )

    assert response["state"] == "ok"
    assert response["ok"] is True
    assert "error" not in response
    assert response["exception"]["type"] == "ZeroDivisionError"


# -- runtime guard, log ring, `logs` and `inspect` (Task 4) ----------------


def test_guarded_exception_is_captured_not_raised() -> None:
    agent = make_agent()

    def boom() -> None:
        raise ValueError("guarded failure")

    guarded = agent._guard(boom)
    assert guarded() is None

    logs = agent._logs()
    texts = [record["text"] for record in logs["records"]]
    assert any("ValueError" in text for text in texts)


def test_repeated_identical_errors_coalesce() -> None:
    agent = make_agent()

    def boom() -> None:
        raise ValueError("guarded failure")

    guarded = agent._guard(boom)
    guarded()
    guarded()

    records = agent._logs()["records"]
    errors = [record for record in records if "ValueError" in record["text"]]
    assert len(errors) == 1
    assert errors[0]["count"] == 2


def test_same_exception_from_different_callbacks_is_not_coalesced() -> None:
    """Two call sites raising identical text are two records, not one.

    The old coalescing key was ``(type name, final traceback line)``, so two
    callbacks raising the same exception were indistinguishable. The full
    traceback (digested to keep the key bounded) tells them apart.
    """
    agent = make_agent()

    def first() -> None:
        raise RuntimeError("same failure")

    def second() -> None:
        raise RuntimeError("same failure")

    guarded_first = agent._guard(first)
    guarded_second = agent._guard(second)
    guarded_first()
    guarded_first()
    guarded_second()

    errors = [r for r in agent._logs()["records"] if r["kind"] == "error"]
    assert len(errors) == 2
    by_location: dict[str, dict] = {}
    for record in errors:
        if "in first" in record["text"]:
            by_location["first"] = record
        elif "in second" in record["text"]:
            by_location["second"] = record
    assert set(by_location) == {"first", "second"}, [r["text"] for r in errors]
    assert by_location["first"]["count"] == 2
    assert by_location["second"]["count"] == 1
    # Both tracebacks end with the same line, which is exactly why the legacy
    # key merged them: the location, not the message, has to distinguish them.
    legacy_keys = {record["text"].splitlines()[-1] for record in errors}
    assert legacy_keys == {"RuntimeError: same failure"}



def test_swallow_false_reraises() -> None:
    agent = make_agent(swallow=False)

    def boom() -> None:
        raise ValueError("guarded failure")

    guarded = agent._guard(boom)
    with pytest.raises(ValueError):
        guarded()


def test_robot_periodic_exception_is_captured(nt_server) -> None:
    class BoomRobot(FakeRobot):
        def robotPeriodic(self) -> None:
            raise RuntimeError("periodic boom")

    robot = BoomRobot()
    # A real server instance, not the default one: the guard now services a
    # request from the exception path, and publishing to the default instance
    # would leave stale /Debug values for later client tests in this process.
    agent = DebugAgent(robot, nt_instance=nt_server)

    robot.robotPeriodic()  # must not raise

    assert any("periodic boom" in record["text"] for record in agent._logs()["records"])


def test_loop_guard_is_installed_once_per_class() -> None:
    """Many agents over one robot class must not stack guard layers.

    Stacked guards still swallow, but the *innermost* one records the error, so
    the newest agent's ring would stay empty and the coalescing tests would lie
    about what the robot reported.
    """

    class CountingRobot(FakeRobot):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def teleopPeriodic(self) -> None:
            self.calls += 1
            raise RuntimeError("teleop boom")

    first = DebugAgent(CountingRobot())
    second = DebugAgent(CountingRobot())
    robot = CountingRobot()

    # Exactly one guard layer sits on the class.
    installed = CountingRobot.__dict__["teleopPeriodic"]
    assert getattr(installed, "__debug_agent_guard__", False) is True
    assert not getattr(
        getattr(installed, "__wrapped__", None), "__debug_agent_guard__", False
    )

    robot.teleopPeriodic()
    robot.teleopPeriodic()
    assert robot.calls == 2

    boom = [r for r in second._logs()["records"] if "teleop boom" in r["text"]]
    assert len(boom) == 1
    assert boom[0]["count"] == 2
    assert first._logs()["records"] == []


def test_robot_periodic_guard_services_a_request_after_a_failure(nt_server) -> None:
    """The channel must not die when robotPeriodic raises before periodic()."""

    class CrashBeforeServiceRobot(FakeRobot):
        def robotPeriodic(self) -> None:
            raise RuntimeError("boom before servicing")

    robot = CrashBeforeServiceRobot()
    agent = DebugAgent(
        robot, prefix="/DebugGuardCrash", nt_instance=nt_server
    )
    req = nt_server.getEntry("/DebugGuardCrash/Req")
    resp = nt_server.getEntry("/DebugGuardCrash/Resp")
    beat = nt_server.getEntry("/DebugGuardCrash/Beat")
    req.setString(
        json.dumps(
            {"id": "guard-1", "op": "run", "args": {"code": "1 + 1"}}
        )
    )

    robot.robotPeriodic()  # must not raise

    assert beat.getDouble(0.0) == 1.0, "Beat must advance despite the failure"
    payload = json.loads(resp.getString(""))
    assert payload["id"] == "guard-1"
    assert payload["result_repr"] == "2"
    assert any(
        "boom before servicing" in record["text"]
        for record in agent._logs()["records"]
    )


def test_robot_periodic_guard_does_not_service_twice(nt_server) -> None:
    """A body that already called periodic() must not be serviced again."""

    class ServicingRobot(FakeRobot):
        def __init__(self) -> None:
            super().__init__()
            self.agent: DebugAgent | None = None

        def robotPeriodic(self) -> None:
            assert self.agent is not None
            self.agent.periodic()

    robot = ServicingRobot()
    agent = DebugAgent(robot, prefix="/DebugGuardOnce", nt_instance=nt_server)
    robot.agent = agent

    robot.robotPeriodic()

    assert agent._service_count == 1


def test_robot_periodic_guard_services_before_reraising(nt_server) -> None:
    class ExplodingRobot(FakeRobot):
        def robotPeriodic(self) -> None:
            raise RuntimeError("explode")

    robot = ExplodingRobot()
    agent = DebugAgent(
        robot, swallow=False, prefix="/DebugGuardRaise", nt_instance=nt_server
    )

    with pytest.raises(RuntimeError):
        robot.robotPeriodic()

    assert agent._service_count == 1
    assert nt_server.getEntry("/DebugGuardRaise/Beat").getDouble(0.0) == 1.0


def test_logs_since_cursor_and_clear() -> None:
    agent = make_agent()
    first = agent._logs()
    agent._handle_request({"id": "3-1", "op": "run", "args": {"code": "print('one')"}})
    incremental = agent._logs(since=first["next_seq"])
    assert any("one" in record["text"] for record in incremental["records"])
    drained = agent._logs(clear=True)
    assert drained["records"] != []
    assert agent._logs()["records"] == []


def test_run_output_is_recorded_as_a_log_record() -> None:
    agent = make_agent()
    response = agent._handle_request(
        {"id": "4-1", "op": "run", "args": {"code": "print('stdout line')"}}
    )
    assert response["state"] == "ok"

    records = agent._logs()["records"]
    assert [record["kind"] for record in records] == ["stdout"]
    assert "stdout line" in records[0]["text"]


def test_run_with_clear_logs_drains_the_ring_into_the_response() -> None:
    """``clear_logs`` returns what has accumulated, without eating this run."""
    agent = make_agent()
    first = agent._handle_request(
        {"id": "clear-1", "op": "run", "args": {"code": "print('kept for logs')"}}
    )
    assert first["state"] == "ok"
    # The records were already in the ring, so this call drained nothing and
    # its own output stays readable through nt_debug_logs.
    assert first["logs"] == []
    assert any(
        "kept for logs" in record["text"] for record in agent._logs()["records"]
    )

    second = agent._handle_request(
        {"id": "clear-2", "op": "run", "args": {"code": "1", "clear_logs": True}}
    )
    assert second["state"] == "ok"
    assert [record["kind"] for record in second["logs"]] == ["stdout"]
    assert "kept for logs" in second["logs"][0]["text"]
    assert agent._logs()["records"] == []


def test_run_without_clear_logs_leaves_the_ring_untouched() -> None:
    agent = make_agent()
    agent._handle_request(
        {"id": "clear-3", "op": "run", "args": {"code": "print('stay')"}}
    )
    before = agent._logs()

    response = agent._handle_request(
        {"id": "clear-4", "op": "run", "args": {"code": "2", "clear_logs": False}}
    )

    assert response["logs"] == []
    assert agent._logs() == before


def test_run_rejects_a_non_boolean_clear_logs() -> None:
    agent = make_agent()
    response = agent._handle_request(
        {"id": "clear-5", "op": "run", "args": {"code": "1", "clear_logs": "yes"}}
    )

    assert response["state"] == "error"
    assert response["error"] == "invalid_args"


def test_inspect_returns_signature_and_doc() -> None:
    agent = make_agent()
    response = agent._inspect("robot", members=True)
    assert response["type"].endswith("FakeRobot")
    assert "driver" in response["members"]


def test_inspect_reports_signature_and_doc_only_for_callables() -> None:
    agent = make_agent()

    callable_info = agent._inspect("math.sqrt")
    assert "x" in callable_info["signature"]
    assert callable_info["doc"]
    assert callable_info["members"] == []

    plain_info = agent._inspect("robot.driver")
    assert plain_info["type"].endswith("FakeDriver")
    assert plain_info["signature"] is None
    assert plain_info["doc"] is None


def test_inspect_rejects_unknown_attribute() -> None:
    agent = make_agent()
    response = agent._inspect("robot.nope")
    assert response.get("error") == "unknown_target"


def test_logs_and_inspect_ops_dispatch() -> None:
    agent = make_agent()
    agent._record_error(RuntimeError("op visible"))

    logs = agent._handle_request({"id": "4-2", "op": "logs", "args": {"limit": 5}})
    assert logs["state"] == "ok"
    assert any("op visible" in record["text"] for record in logs["records"])
    assert isinstance(logs["next_seq"], int)

    inspected = agent._handle_request(
        {"id": "4-3", "op": "inspect", "args": {"target": "robot.driver"}}
    )
    assert inspected["state"] == "ok"
    assert inspected["type"].endswith("FakeDriver")

    missing = agent._handle_request(
        {"id": "4-4", "op": "inspect", "args": {"target": "robot.nope"}}
    )
    assert missing["state"] == "error"
    assert missing["error"] == "unknown_target"

    bad_limit = agent._handle_request({"id": "4-5", "op": "logs", "args": {"limit": 0}})
    assert bad_limit["error"] == "invalid_args"


def test_disabled_agent_installs_nothing(nt_server) -> None:
    robot = FakeRobot()
    installed_before = FakeRobot.__dict__["robotPeriodic"]
    beat = nt_server.getEntry("/Debug/Beat")
    resp = nt_server.getEntry("/Debug/Resp")
    active = nt_server.getEntry("/Debug/ActiveRequest")
    # The module-scoped server is shared with earlier tests, so "nothing was
    # published" is measured as "the entries are unchanged", not "never set".
    before = (
        beat.getValue().isValid(),
        beat.getDouble(0.0),
        resp.getValue().isValid(),
        resp.getString(""),
        active.getValue().isValid(),
        active.getString(""),
    )

    agent = DebugAgent(robot, enabled=False, nt_instance=nt_server)

    assert FakeRobot.__dict__["robotPeriodic"] is installed_before
    agent.periodic()
    after = (
        beat.getValue().isValid(),
        beat.getDouble(0.0),
        resp.getValue().isValid(),
        resp.getString(""),
        active.getValue().isValid(),
        active.getString(""),
    )
    assert after == before


def test_log_ring_is_bounded() -> None:
    agent = make_agent()
    for index in range(250):
        agent._record_error(RuntimeError(f"unique failure {index}"))
    assert len(agent._logs(limit=1000)["records"]) == 200
