"""Integration tests for the robot-side debug agent.

The agent talks to ``ntcore`` directly, so every transport test uses a real
in-process NT4 server (``NetworkTableInstance.create()`` + ``startServer()``),
the same shape as ``tests/test_nt_manager.py``. The fixture is duplicated here
on purpose: this repo has no ``conftest.py``.
"""

from __future__ import annotations

import json
import linecache
import sys
import textwrap
import time
import traceback
import types
from collections.abc import Iterator
from pathlib import Path

import ntcore
import pytest

from nt_mcp_server.debug_agent import AGENT_VERSION, DebugAgent, _FunctionRebuilder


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


# -- patching and revert ---------------------------------------------------

PATCH_MODULE = "patch_target_demo"

SOURCE_V1 = '''
class Greeter:
    def greet(self):
        return "v1"

    def leave(self):
        return "bye"

LIMIT = 1
'''

SOURCE_V2 = '''
class Greeter:
    def greet(self):
        return "v2"

LIMIT = 2
'''

SOURCE_SYNTAX_ERROR = "class Greeter(:\n    pass\n"

SOURCE_RAISES_AT_IMPORT = '''
raise RuntimeError("boom at import")

class Greeter:
    def greet(self):
        return "never"
'''

SOURCE_ADDING_NAME = SOURCE_V2 + '\nADDED = 3\n'

SOURCE_INIT_V1 = '''
class Greeter:
    def __init__(self):
        self.tag = "v1"

    def greet(self):
        return self.tag
'''

SOURCE_INIT_V3 = '''
class Greeter:
    def __init__(self):
        self.tag = "v3"

    def greet(self):
        return self.tag
'''

SOURCE_RAISING_METHOD = '''
class Greeter:
    def greet(self):
        raise ValueError("greet failed")
'''

SOURCE_TWO_RAISERS = '''
class Greeter:
    def first(self):
        raise RuntimeError("same failure")

    def second(self):
        raise RuntimeError("same failure")
'''

SOURCE_CLASS_REPLACED_BY_CONSTANT = '''
Greeter = "not a class"
'''

SOURCE_ISINSTANCE_CHECK = '''
class Greeter:
    def greet(self):
        return isinstance(self, Greeter)
'''

SOURCE_RAISING_MODULE_FUNCTION = '''
def entry_point():
    raise RuntimeError("module entry failed")

class Greeter:
    def greet(self):
        return "v1"
'''

SOURCE_ADDING_HELPER_CLASS = '''
COUNTER = 0

class _Helper:
    def run(self):
        global COUNTER
        COUNTER += 1
        return "helped:" + str(COUNTER)

class Greeter:
    def greet(self):
        return _Helper().run()

    def leave(self):
        return "bye"
'''


def install_target(source: str = SOURCE_V1):
    module = types.ModuleType(PATCH_MODULE)
    sys.modules[PATCH_MODULE] = module
    exec(compile(source, f"<{PATCH_MODULE}>", "exec"), module.__dict__)
    return module


def test_patch_changes_an_existing_instance() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_V2)

    assert report["applied"] is True
    assert greeter.greet() == "v2"
    # Removed methods are reported but must keep working while patched.
    assert greeter.leave() == "bye"
    assert report["classes"]["Greeter"]["changed"] == ["greet"]
    assert report["classes"]["Greeter"]["removed"] == ["leave"]
    assert report["module_names"]["changed"] == ["LIMIT"]


def test_patch_preserves_class_identity() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_V2)

    assert type(greeter) is module.Greeter
    assert isinstance(greeter, module.Greeter)


def test_patch_does_not_apply_unimported_modules() -> None:
    agent = make_agent()
    report = agent._apply_patch("never_imported_module", SOURCE_V2)
    assert report["applied"] is False
    assert report["error"] == "module_not_loaded"


def test_syntax_error_leaves_the_live_class_untouched() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_SYNTAX_ERROR)

    assert report["applied"] is False
    assert report["compile_ok"] is False
    assert greeter.greet() == "v1"


def test_import_time_error_leaves_the_live_class_untouched() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_RAISES_AT_IMPORT)

    assert report["applied"] is False
    # The source compiled; only loading its body failed.
    assert report["compile_ok"] is True
    assert "boom at import" in report["error"]
    assert greeter.greet() == "v1"


def test_dry_run_changes_nothing() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_V2, dry_run=True)

    assert report["compile_ok"] is True
    assert report["applied"] is False
    assert greeter.greet() == "v1"


def test_revert_restores_methods_and_module_names_and_drops_added_ones() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_ADDING_NAME)
    assert hasattr(module, "ADDED")

    report = agent._revert(PATCH_MODULE)

    assert report["modules"] == [PATCH_MODULE]
    assert greeter.greet() == "v1"
    assert greeter.leave() == "bye"
    assert not hasattr(module, "ADDED")
    assert module.LIMIT == 1


def test_patched_traceback_shows_the_new_source_line() -> None:
    """linecache must make tracebacks quote the patched text, not the old text."""
    install_target()
    agent = make_agent(swallow=False)
    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    greeter = sys.modules[PATCH_MODULE].Greeter()
    try:
        greeter.greet()
    except ValueError:
        tb = traceback.format_exc()
    assert 'raise ValueError("greet failed")' in tb


def test_init_changes_do_not_apply_to_existing_instances() -> None:
    module = install_target(SOURCE_INIT_V1)
    existing = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_INIT_V3)

    assert existing.greet() == "v1"
    assert module.Greeter().greet() == "v3"


def test_bound_method_captured_before_the_patch_keeps_the_old_code() -> None:
    module = install_target()
    greeter = module.Greeter()
    callback = greeter.greet
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_V2)

    assert callback() == "v1"
    assert any("bound-method" in warning for warning in report["warnings"])


def test_undo_depth_is_bounded() -> None:
    install_target()
    agent = make_agent()
    for _ in range(12):
        report = agent._apply_patch(PATCH_MODULE, SOURCE_V2)
    assert report["undo_depth"] == 10


# -- guard and undo bookkeeping (Task 3 extras) ----------------------------


def test_patched_method_exception_is_recorded_and_swallowed() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    assert greeter.greet() is None
    records = list(agent._log_ring)
    assert len(records) == 1
    assert records[0]["kind"] == "error"
    assert "ValueError" in records[0]["text"]
    assert records[0]["seq"] == 1
    assert records[0]["count"] == 1


def test_repeated_identical_patched_errors_coalesce() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()
    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    greeter.greet()
    greeter.greet()

    records = list(agent._log_ring)
    assert len(records) == 1
    assert records[0]["count"] == 2


def test_revert_walks_back_one_patch_at_a_time() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_V2)
    agent._apply_patch(PATCH_MODULE, SOURCE_V1)
    assert greeter.greet() == "v1"

    agent._revert()  # newest module, newest patch
    assert greeter.greet() == "v2"

    agent._revert(PATCH_MODULE)
    assert greeter.greet() == "v1"


def test_patch_and_revert_ops_dispatch() -> None:
    install_target()
    agent = make_agent()

    patched = agent._handle_request(
        {
            "id": "patch-1",
            "op": "patch",
            "args": {"module": PATCH_MODULE, "source": SOURCE_V2},
        }
    )
    assert patched["state"] == "ok"
    assert patched["applied"] is True
    assert patched["revision"] == 1

    reverted = agent._handle_request(
        {"id": "revert-1", "op": "revert", "args": {"module": PATCH_MODULE}}
    )
    assert reverted["state"] == "ok"
    assert reverted["modules"] == [PATCH_MODULE]


# -- review fixes ----------------------------------------------------------


def test_patch_cannot_replace_a_live_class_with_a_non_class() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_CLASS_REPLACED_BY_CONSTANT)

    assert module.Greeter is type(greeter)
    assert isinstance(greeter, module.Greeter)
    assert greeter.greet() == "v1"
    assert any("Greeter" in warning for warning in report["warnings"])


def test_patched_functions_see_the_live_class_not_a_throwaway() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_ISINSTANCE_CHECK)

    assert greeter.greet() is True


SOURCE_COUNTER_V1 = '''
COUNTER = 0

def read_counter():
    return COUNTER

class Greeter:
    def bump(self):
        global COUNTER
        COUNTER += 1
        return COUNTER
'''

SOURCE_COUNTER_V2 = '''
COUNTER = 0

def read_counter():
    return COUNTER

class Greeter:
    def bump(self):
        global COUNTER
        COUNTER += 1
        return COUNTER

    def peek(self):
        return COUNTER
'''


def test_patched_functions_use_the_live_module_globals() -> None:
    """A patch exec'd into a namespace copy must not split module state."""
    module = install_target(SOURCE_COUNTER_V1)
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_COUNTER_V2)

    assert report["applied"] is True
    assert greeter.bump() == 1
    assert module.COUNTER == 1, "the live module global must be the one updated"
    assert greeter.peek() == 1, "another patched method must see the same state"
    assert module.read_counter() == 1, "module-level code must see the same state"

    module.COUNTER = 5
    assert greeter.peek() == 5, "a module assignment must be visible to the patch"
    assert greeter.bump() == 6


SOURCE_DECORATED_V1 = '''
import functools

CALLS = 0
COUNT = 0

def counted(fn):
    @functools.wraps(fn)
    def wrapper(self):
        global CALLS
        CALLS += 1
        return fn(self)
    return wrapper

class Greeter:
    @counted
    def greet(self):
        return "v1"
'''

SOURCE_DECORATED_V2 = '''
import functools

CALLS = 0
COUNT = 0

def counted(fn):
    @functools.wraps(fn)
    def wrapper(self):
        global CALLS
        CALLS += 1
        return fn(self)
    return wrapper

class Greeter:
    @counted
    def greet(self):
        global COUNT
        COUNT += 1
        return "v2:" + str(COUNT)
'''


def test_patched_decorated_method_reads_and_writes_live_globals() -> None:
    """A decorator closes over the staged function, not the live one.

    Rebuilding only the wrapper's ``__globals__`` leaves the captured cell
    pointing at the staged function, whose own globals are the staged module
    copy, so the wrapped body writes state the live module never sees.
    """
    module = install_target(SOURCE_DECORATED_V1)
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_DECORATED_V2)

    assert report["applied"] is True
    assert greeter.greet() == "v2:1"
    assert module.COUNT == 1, "the wrapped method must update the live module"
    assert module.CALLS == 1, "the wrapper must update the live module"
    assert greeter.greet() == "v2:2"
    assert module.COUNT == 2
    assert module.CALLS == 2
    wrapper = module.Greeter.__dict__["greet"].__wrapped__
    assert wrapper.__wrapped__.__globals__ is vars(module)


SOURCE_LIBRARY_DECORATED_V1 = '''
from decorator_lib_demo import counted

COUNT = 0

class Greeter:
    @counted
    def greet(self):
        return "v1"
'''

SOURCE_LIBRARY_DECORATED_V2 = '''
from decorator_lib_demo import counted

COUNT = 0

class Greeter:
    @counted
    def greet(self):
        global COUNT
        COUNT += 1
        return "v2:" + str(COUNT)
'''


def install_decorator_library() -> types.ModuleType:
    """A decorator owned by another module: its globals must not move."""
    module = types.ModuleType("decorator_lib_demo")
    sys.modules["decorator_lib_demo"] = module
    exec(
        compile(
            '''
import functools

def counted(fn):
    @functools.wraps(fn)
    def wrapper(self):
        return "wrapped:" + fn(self)
    return wrapper

def loud(fn):
    def wrapper():
        return "loud:" + fn()
    return wrapper
''',
            "<decorator_lib_demo>",
            "exec",
        ),
        module.__dict__,
    )
    return module


def test_patched_decorator_from_another_module_keeps_its_globals() -> None:
    library = install_decorator_library()
    module = install_target(SOURCE_LIBRARY_DECORATED_V1)
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_LIBRARY_DECORATED_V2)

    assert report["applied"] is True
    assert greeter.greet() == "wrapped:v2:1"
    assert module.COUNT == 1
    wrapper = module.Greeter.__dict__["greet"].__wrapped__
    assert wrapper.__globals__ is vars(library), "library globals must not move"
    assert wrapper.__wrapped__.__globals__ is vars(module)


SOURCE_MODULE_WRAPPER_V1 = '''
from decorator_lib_demo import loud

COUNT = 0

def bump():
    return "v1"

main = loud(bump)
'''

SOURCE_MODULE_WRAPPER_V2 = '''
from decorator_lib_demo import loud
from textwrap import dedent

COUNT = 0

def bump():
    global COUNT
    COUNT += 1
    return "v2:" + str(COUNT)

main = loud(bump)
alias_dedent = dedent
'''


def test_module_wrapper_from_another_module_without_wraps_is_rebuilt() -> None:
    """The ``__module__`` filter used to skip an external wrapper with no wraps.

    ``loud`` defines its wrapper in another module without ``functools.wraps``,
    so the wrapper's ``__module__`` is that home module rather than the patched
    one. It still closes over the staged ``bump``; retargeting only same-module
    functions left live state split. An unchanged imported function must keep
    its identity and stay unguarded.
    """
    library = install_decorator_library()
    module = install_target(SOURCE_MODULE_WRAPPER_V1)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_MODULE_WRAPPER_V2)

    assert report["applied"] is True
    assert module.main() == "loud:v2:1"
    assert module.COUNT == 1, "the captured staged function must read live globals"
    assert getattr(module.main, "__debug_agent_guard__", False) is True
    assert module.alias_dedent is textwrap.dedent
    assert not getattr(module.alias_dedent, "__debug_agent_guard__", False)
    assert module.alias_dedent("  a\n  b") == "a\nb"
    wrapper = module.main.__wrapped__
    assert wrapper.__globals__ is vars(library), "library globals must not move"
    assert wrapper.__closure__[0].cell_contents.__globals__ is vars(module)


SOURCE_STACKED_V1 = '''
import functools

OUTER = 0
CALLS = 0
COUNT = 0

def outer(fn):
    @functools.wraps(fn)
    def wrapper(self):
        global OUTER
        OUTER += 1
        return "[" + fn(self) + "]"
    return wrapper

def counted(fn):
    @functools.wraps(fn)
    def wrapper(self):
        global CALLS
        CALLS += 1
        return fn(self)
    return wrapper

class Greeter:
    @outer
    @counted
    def greet(self):
        return "v1"
'''

SOURCE_STACKED_V2 = SOURCE_STACKED_V1.replace(
    '''    def greet(self):
        return "v1"''',
    '''    def greet(self):
        global COUNT
        COUNT += 1
        return "v2:" + str(COUNT)''',
)


def test_patch_rebuilds_every_layer_of_a_stacked_decorator() -> None:
    module = install_target(SOURCE_STACKED_V1)
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_STACKED_V2)

    assert greeter.greet() == "[v2:1]"
    assert module.COUNT == 1
    assert module.CALLS == 1
    assert module.OUTER == 1
    outer_wrapper = module.Greeter.__dict__["greet"].__wrapped__
    counted_wrapper = outer_wrapper.__wrapped__
    assert outer_wrapper.__globals__ is vars(module)
    assert counted_wrapper.__globals__ is vars(module)
    assert counted_wrapper.__wrapped__.__globals__ is vars(module)


SOURCE_SHARED_CELLS_V1 = '''
COUNT = 0

def pair(fn):
    shared = [0]

    def left(self):
        shared[0] += 1
        return fn(self)

    def right(self):
        return str(shared[0]) + ":" + fn(self)

    return left, right

def recursive(fn):
    def wrapper(self, depth=0):
        if depth:
            return wrapper(self, depth - 1)
        return fn(self)

    return wrapper

class Greeter:
    def greet(self):
        return "v1"

    tracked, peek = pair(greet)

    @recursive
    def counted(self, depth=0):
        return "v1"
'''

SOURCE_SHARED_CELLS_V2 = '''
COUNT = 0

def pair(fn):
    shared = [0]

    def left(self):
        shared[0] += 1
        return fn(self)

    def right(self):
        return str(shared[0]) + ":" + fn(self)

    return left, right

def recursive(fn):
    def wrapper(self, depth=0):
        if depth:
            return wrapper(self, depth - 1)
        return fn(self)

    return wrapper

class Greeter:
    def greet(self):
        global COUNT
        COUNT += 1
        return "v2:" + str(COUNT)

    tracked, peek = pair(greet)

    @recursive
    def counted(self, depth=0):
        global COUNT
        COUNT += 1
        return "rec:" + str(COUNT)
'''


def test_patch_rebuilds_shared_and_cyclic_decorator_cells() -> None:
    """Rebuilding a graph must keep shared cells shared and cycles closed."""
    module = install_target(SOURCE_SHARED_CELLS_V1)
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_SHARED_CELLS_V2)

    assert greeter.tracked() == "v2:1"
    assert module.COUNT == 1
    assert greeter.peek() == "1:v2:2", "the two wrappers share nonlocal state"
    tracked = module.Greeter.__dict__["tracked"].__wrapped__
    peek = module.Greeter.__dict__["peek"].__wrapped__
    assert tracked.__closure__[0] is peek.__closure__[0], (
        "a function captured by two wrappers must use one replacement cell"
    )
    counted = module.Greeter.__dict__["counted"].__wrapped__
    assert any(
        cell.cell_contents is counted for cell in counted.__closure__ or ()
    ), "a self-referential wrapper's cell must point at the rebuilt wrapper"
    assert greeter.counted(2) == "rec:3"
    assert module.COUNT == 3


def test_retargeting_an_unrelated_root_keeps_a_mutated_cell() -> None:
    """A later root must not re-backfill a cell an earlier build materialised.

    ``read`` and ``switch`` share the ``active`` cell. Once the replacement
    cell exists, ``switch`` replaces its contents at runtime; a later
    ``retarget`` of an unrelated function used to backfill every known cell
    again and silently reset the mutation.
    """
    staged: dict = {"__builtins__": __builtins__}
    exec(
        compile(
            '''
def make_pair():
    active = lambda: "original"

    def read():
        return active()

    def switch():
        nonlocal active
        active = lambda: "switched"

    return read, switch

read, switch = make_pair()

def unrelated():
    return "unrelated"
''',
            "<staged>",
            "exec",
        ),
        staged,
    )
    plan = _FunctionRebuilder(staged, {})
    rebuilt_read = plan.retarget(staged["read"])
    rebuilt_switch = plan.retarget(staged["switch"])

    assert rebuilt_read() == "original"
    rebuilt_switch()
    assert rebuilt_read() == "switched"

    unrelated = plan.retarget(staged["unrelated"])

    assert unrelated() == "unrelated"
    assert rebuilt_read() == "switched", "the runtime mutation must survive"
    assert plan.retarget(staged["read"]) is rebuilt_read, (
        "retargeting a rebuilt root must not rebuild it again"
    )


def test_patch_defined_classes_are_reachable_from_patched_methods() -> None:
    """A class the patch defines must enter the live module, not vanish with it.

    Rebound methods keep the *live* module globals as ``__globals__``, so a
    helper class the patch defines has to be installed there too; otherwise the
    call raises ``NameError`` and the guard swallows it into a silent ``None``.
    """
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_ADDING_HELPER_CLASS)

    assert report["applied"] is True
    assert "_Helper" in report["module_names"]["added"]
    assert isinstance(module._Helper, type)
    # Not None: the helper was reachable and its method was not guarded.
    assert greeter.greet() == "helped:1"
    assert module.COUNTER == 1, "the helper must update live module state"
    assert greeter.greet() == "helped:2"

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert not hasattr(module, "_Helper")
    assert greeter.greet() == "v1"


def test_helper_class_keeps_identity_across_two_patches_and_reverts() -> None:
    """A class added by patch 1 is redefined in place by patch 2, not replaced."""
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_ADDING_HELPER_CLASS)
    first_helper = module._Helper
    agent._apply_patch(PATCH_MODULE, SOURCE_ADDING_HELPER_CLASS)

    assert module._Helper is first_helper, "a live class name keeps its identity"

    agent._revert(PATCH_MODULE)
    assert module._Helper is first_helper
    assert greeter.greet() == "helped:1"

    agent._revert(PATCH_MODULE)
    assert not hasattr(module, "_Helper")
    assert greeter.greet() == "v1"


SOURCE_BASE_ONLY = '''
class Base:
    def label(self):
        return "base-v1"
'''

SOURCE_BASE_AND_CHILD = '''
class Base:
    def label(self):
        return "base-v2"

class Child(Base):
    def run(self):
        return self.label()
'''

SOURCE_BASE_WITH_MIXIN = '''
class Mixin:
    def tag(self):
        return "mixin"

class Base:
    def label(self):
        return "base-v2"

class Child(Base, Mixin):
    def run(self):
        return self.label() + "/" + self.tag()
'''


def test_new_subclass_of_a_redeclared_base_inherits_the_live_base() -> None:
    """A patch-added subclass must inherit the live base, not the staged copy.

    The patch redeclares ``Base`` as a second object while the live ``Base``
    keeps its identity and receives the rebinds. Left unreconciled, ``Child``
    would inherit the discarded staged implementation and ``issubclass`` /
    ``isinstance`` would be false.
    """
    module = install_target(SOURCE_BASE_ONLY)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_BASE_AND_CHILD)

    assert report["applied"] is True
    assert report["classes"]["Base"]["changed"] == ["label"]
    assert module.Child.__bases__ == (module.Base,)
    assert issubclass(module.Child, module.Base)
    assert isinstance(module.Child(), module.Base)
    assert module.Child().run() == "base-v2"

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert not hasattr(module, "Child")
    assert module.Base().label() == "base-v1"


def test_rebase_leaves_a_patch_defined_mixin_base_alone() -> None:
    """Only the staged base is remapped; the patch's own mixin stays staged-live."""
    module = install_target(SOURCE_BASE_ONLY)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_BASE_WITH_MIXIN)

    assert report["applied"] is True
    assert module.Child.__bases__ == (module.Base, module.Mixin)
    assert module.Child().run() == "base-v2/mixin"


SOURCE_SLOTTED_BASE_V1 = '''
class Base:
    __slots__ = ("a",)
'''

SOURCE_SLOTTED_BASE_WITH_CHILD = '''
class Base:
    __slots__ = ()

class Child(Base):
    pass
'''


def test_rebase_layout_conflict_refuses_the_whole_patch() -> None:
    """A subclass whose live base changes the layout is refused, not published."""
    module = install_target(SOURCE_SLOTTED_BASE_V1)
    agent = make_agent()

    dry = agent._apply_patch(
        PATCH_MODULE, SOURCE_SLOTTED_BASE_WITH_CHILD, dry_run=True
    )
    assert dry["applied"] is False
    assert dry["error"] == "class_rebase_failed"

    report = agent._apply_patch(PATCH_MODULE, SOURCE_SLOTTED_BASE_WITH_CHILD)

    assert report["compile_ok"] is True
    assert report["applied"] is False
    assert report["error"] == "class_rebase_failed"
    assert "Child" in report["message"]
    assert "Base" in report["message"]
    # Nothing was published or rebound.
    assert not hasattr(module, "Child")
    assert module.Base.__slots__ == ("a",)


SOURCE_IMPORTING_CLASS = '''
from collections import Counter

class Greeter:
    def greet(self):
        return "v1"

    def count(self):
        return Counter("aaab")["a"]
'''

SOURCE_WITH_TALLY = '''
Tally = 0

class Greeter:
    def greet(self):
        return "v1"
'''

SOURCE_IMPORTING_ALIAS = '''
from collections import Counter as Tally

class Greeter:
    def greet(self):
        return "v1"

    def tally(self):
        return Tally("abb")["b"]
'''


def test_imported_class_binding_is_published_to_the_live_module() -> None:
    """``from collections import Counter`` must not die with the staging dict.

    Rebound methods use ``live.__dict__`` as ``__globals__``, so an imported
    class left in the discarded staging namespace raises ``NameError`` on the
    first call and the guard swallows it into a silent ``None``.
    """
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_IMPORTING_CLASS)

    assert report["applied"] is True
    assert isinstance(module.Counter, type)
    assert "Counter" in report["module_names"]["added"]
    assert greeter.count() == 3, "not None: the rebound method must see the import"

    agent._revert(PATCH_MODULE)

    assert not hasattr(module, "Counter")
    assert not hasattr(greeter, "count")
    assert greeter.greet() == "v1"


def test_imported_class_alias_replaces_and_reverts_a_non_class_binding() -> None:
    module = install_target(SOURCE_WITH_TALLY)
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_IMPORTING_ALIAS)

    assert report["applied"] is True
    assert "Tally" in report["module_names"]["changed"]
    assert isinstance(module.Tally, type)
    assert greeter.tally() == 2

    agent._revert(PATCH_MODULE)

    assert module.Tally == 0, "revert restores the replaced non-class value"


SOURCE_SLOTTED_V1 = '''
class Slotted:
    __slots__ = ("x",)

    def value(self):
        return self.x
'''

SOURCE_SLOTTED_V2 = '''
class Slotted:
    __slots__ = ("x",)

    def value(self):
        return self.x * 2
'''

SOURCE_SLOTTED_MORE_SLOTS = '''
class Slotted:
    __slots__ = ("x", "y")

    def value(self):
        return self.x * 2
'''


def test_patch_leaves_slot_descriptors_and_existing_instances_alone() -> None:
    """A staged class's slot descriptor must never be rebound onto the live one."""
    module = install_target(SOURCE_SLOTTED_V1)
    instance = module.Slotted()
    instance.x = 7
    live_descriptor = module.Slotted.__dict__["x"]
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_SLOTTED_V2)

    assert report["applied"] is True
    assert report["classes"]["Slotted"]["changed"] == ["value"]
    assert report["classes"]["Slotted"]["added"] == []
    assert report["classes"]["Slotted"]["removed"] == []
    assert module.Slotted.__dict__["x"] is live_descriptor
    assert instance.x == 7
    instance.x = 9
    assert instance.x == 9
    assert instance.value() == 18
    assert not any("__slots__" in warning for warning in report["warnings"])


def test_changed_slots_warn_and_keep_the_existing_layout() -> None:
    module = install_target(SOURCE_SLOTTED_V1)
    instance = module.Slotted()
    instance.x = 7
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_SLOTTED_MORE_SLOTS)

    assert report["applied"] is True
    assert any("__slots__" in warning for warning in report["warnings"])
    assert instance.x == 7
    instance.x = 8
    assert instance.x == 8
    assert instance.value() == 16
    assert "y" not in module.Slotted.__dict__
    with pytest.raises(AttributeError):
        instance.y = 1


SOURCE_ENUM_V1 = '''
import enum

class State(enum.Enum):
    IDLE = 0
    RUN = 1

    def label(self):
        return self.name

    def pick(self):
        return State.IDLE.name

class Greeter:
    def greet(self):
        return "v1"
'''

SOURCE_ENUM_V2 = '''
import enum

class State(enum.Enum):
    IDLE = 0
    RUN = 1

    def label(self):
        return "state:" + self.name

    def pick(self):
        return State.RUN.name

class Greeter:
    def greet(self):
        return "v2"
'''

SOURCE_ENUM_DROPS_RUN = '''
import enum

class State(enum.Enum):
    IDLE = 0

    def label(self):
        return "state:" + self.name

    def pick(self):
        return State.IDLE.name

class Greeter:
    def greet(self):
        return "v2"
'''


def test_patch_of_an_enum_rebinds_methods_and_leaves_members_alone() -> None:
    module = install_target(SOURCE_ENUM_V1)
    greeter = module.Greeter()
    idle = module.State.IDLE
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_ENUM_V2)

    assert report["applied"] is True
    assert greeter.greet() == "v2"
    # Members are not rebound: the same objects, with their original values.
    assert module.State.IDLE is idle
    assert module.State.IDLE.value == 0
    assert idle.label() == "state:IDLE"
    # A patched enum method resolves State through the live module globals.
    assert module.State.RUN.pick() == "RUN"
    assert report["classes"]["State"]["changed"] == ["label", "pick"]
    for members in report["classes"]["State"].values():
        assert "IDLE" not in members and "RUN" not in members
    assert any(
        "enum member" in warning and "IDLE" in warning and "RUN" in warning
        for warning in report["warnings"]
    )

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert greeter.greet() == "v1"
    assert module.State.IDLE.label() == "IDLE"
    assert module.State.RUN.pick() == "IDLE"


def test_enum_member_dropped_by_the_patch_stays_live_with_a_warning() -> None:
    """A runtime patch cannot remove enum members; it must say so, not be silent."""
    module = install_target(SOURCE_ENUM_V1)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_ENUM_DROPS_RUN)

    assert report["applied"] is True
    # RUN is gone from the source, but the live member survives.
    assert module.State.RUN.value == 1
    assert module.State.RUN.name == "RUN"
    assert any(
        "missing from the patched source" in warning and "RUN" in warning
        for warning in report["warnings"]
    ), report["warnings"]
    # IDLE was redeclared, so the existing warning still fires too.
    assert any(
        "redeclared" in warning and "IDLE" in warning
        for warning in report["warnings"]
    ), report["warnings"]


SOURCE_ENUM_VALUES_V1 = '''
import enum

class State(enum.Enum):
    IDLE = 0
    RUN = 1

DEFAULT_STATE = State.IDLE
CHOICES = [State.IDLE, State.RUN]
BY_STATE = {State.IDLE: "idle", State.RUN: "run"}
NESTED = (State.IDLE, [State.RUN])

class C:
    DEFAULT = State.IDLE

    def pick(self, state=State.IDLE):
        return state

class Greeter:
    def greet(self):
        return "v1"
'''

SOURCE_ENUM_VALUES_V2 = SOURCE_ENUM_VALUES_V1.replace(
    'return "v1"', 'return "v2"'
)


def test_patch_remaps_staged_enum_members_in_published_values() -> None:
    """A constant holding ``State.IDLE`` must keep comparing true after a patch.

    The patch keeps the live ``State`` class (and its members) while the exec'd
    body builds a staged copy, so every module constant, class default and
    function default that captured a staged member has to be rewritten to the
    live member: enum equality is identity.
    """
    module = install_target(SOURCE_ENUM_VALUES_V1)
    idle = module.State.IDLE
    run = module.State.RUN
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_ENUM_VALUES_V2)

    assert report["applied"] is True
    assert module.Greeter().greet() == "v2"
    # The remapped member is the live value, so the name needs no rewrite.
    assert "DEFAULT_STATE" not in report["module_names"]["changed"]
    assert module.DEFAULT_STATE is module.State.IDLE
    assert module.DEFAULT_STATE == module.State.IDLE
    assert module.CHOICES[0] is module.State.IDLE
    assert module.CHOICES[1] is module.State.RUN
    assert module.BY_STATE[module.State.IDLE] == "idle"
    assert module.NESTED[0] is module.State.IDLE
    assert module.NESTED[1][0] is module.State.RUN
    assert module.C.DEFAULT is module.State.IDLE
    assert module.C().pick() is module.State.IDLE
    assert module.C().pick(module.State.RUN) is module.State.RUN

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert module.Greeter().greet() == "v1"
    assert module.DEFAULT_STATE is idle
    assert module.CHOICES[0] is idle
    assert module.CHOICES[1] is run
    assert idle in module.BY_STATE
    assert module.NESTED[0] is idle
    assert module.C.DEFAULT is idle
    assert module.C().pick() is idle


SOURCE_DATACLASS_V1 = '''
import functools
import math
import textwrap
from dataclasses import dataclass

@dataclass
class Reading:
    value: float = 0.0
    label: str = "idle"

    def describe(self):
        return self.label

class TextTools:
    sqrt = staticmethod(math.sqrt)
    dedent = staticmethod(textwrap.dedent)

    @functools.cached_property
    def cached(self):
        return 42

class Greeter:
    def greet(self):
        return "v1"
'''

SOURCE_DATACLASS_V2 = SOURCE_DATACLASS_V1.replace(
    'return "v1"', 'return "v2"'
)


def test_patch_keeps_library_generated_class_members_working() -> None:
    """Retargeting globals must not rewrite functions owned by other modules.

    ``@dataclass`` installs a ``reprlib``-wrapped ``__repr__``; moving it onto
    this module's globals strips ``get_ident`` and the guard swallows the
    ``NameError`` into ``TypeError: __repr__ returned non-string``.
    """
    module = install_target(SOURCE_DATACLASS_V1)
    reading = module.Reading(1.5, "x")
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_DATACLASS_V2)

    assert report["applied"] is True
    assert module.Greeter().greet() == "v2"
    printed = repr(reading)
    assert printed.startswith("Reading(")
    assert "value=1.5" in printed
    assert "label='x'" in printed
    assert not list(agent._log_ring), "repr must not have raised inside the guard"
    # A pure-Python library function used as a class attribute still sees its
    # own module's globals; a builtin and a library descriptor still work.
    assert module.TextTools.dedent("  a\n  b") == "a\nb"
    assert module.TextTools.sqrt(9.0) == 3.0
    assert module.TextTools().cached == 42


def test_revert_restores_the_cached_source(tmp_path: Path) -> None:
    path = tmp_path / "disk_target.py"
    path.write_text(SOURCE_V1, encoding="utf-8")
    module = types.ModuleType("disk_target")
    module.__file__ = str(path)
    sys.modules["disk_target"] = module
    exec(compile(SOURCE_V1, str(path), "exec"), module.__dict__)
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch("disk_target", SOURCE_RAISING_METHOD)
    assert any("greet failed" in line for line in linecache.getlines(str(path)))

    agent._revert("disk_target")

    lines = linecache.getlines(str(path))
    assert not any("greet failed" in line for line in lines)
    assert greeter.greet() == "v1"


def test_dry_run_does_not_replace_the_cached_source(tmp_path: Path) -> None:
    path = tmp_path / "dry_target.py"
    path.write_text(SOURCE_V1, encoding="utf-8")
    module = types.ModuleType("dry_target")
    module.__file__ = str(path)
    sys.modules["dry_target"] = module
    exec(compile(SOURCE_V1, str(path), "exec"), module.__dict__)
    agent = make_agent()

    report = agent._apply_patch("dry_target", SOURCE_RAISING_METHOD, dry_run=True)

    assert report["compile_ok"] is True
    assert report["applied"] is False
    assert not any("greet failed" in line for line in linecache.getlines(str(path)))


def test_patched_module_level_function_is_guarded() -> None:
    install_target()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_MODULE_FUNCTION)

    module = sys.modules[PATCH_MODULE]
    assert module.entry_point() is None
    assert any(
        "module entry failed" in record["text"] for record in agent._log_ring
    )


def test_patch_warns_when_a_class_is_skipped_for_a_module_mismatch() -> None:
    module = types.ModuleType("alias_target")
    sys.modules["alias_target"] = module
    module.__dict__["__name__"] = "real_target"
    exec(compile(SOURCE_V1, "<real_target>", "exec"), module.__dict__)
    greeter = module.Greeter()
    agent = make_agent()

    report = agent._apply_patch("alias_target", SOURCE_V2)

    assert report["applied"] is True
    assert report["classes"] == {}
    assert any("skipped class" in warning for warning in report["warnings"])
    assert greeter.greet() == "v1"


# -- nested classes --------------------------------------------------------

SOURCE_NESTED_V1 = '''
import enum

class Controller:
    class State(enum.Enum):
        IDLE = 0
        RUN = 1

    def __init__(self):
        self.state = self.State.IDLE

    def reset(self):
        self.state = self.State.IDLE

    def is_idle(self):
        return self.state == self.State.IDLE

    def step(self):
        return "v1"

DEFAULT = Controller.State.IDLE
'''

SOURCE_NESTED_V2 = SOURCE_NESTED_V1.replace('return "v1"', 'return "v2"')

SOURCE_NESTED_METHODS_V1 = '''
import enum

class Controller:
    class State(enum.Enum):
        IDLE = 0
        RUN = 1

        def label(self):
            return self.name

    def __init__(self):
        self.state = self.State.IDLE

    def reset(self):
        self.state = self.State.IDLE

    def is_idle(self):
        return self.state == self.State.IDLE

    def step(self):
        return "v1"
'''

SOURCE_NESTED_METHODS_V2 = '''
import enum

class Controller:
    class State(enum.Enum):
        IDLE = 0
        RUN = 1

        def label(self):
            return "patched:" + self.name

    def __init__(self):
        self.state = self.State.IDLE

    def reset(self):
        self.state = self.State.IDLE

    def is_idle(self):
        return self.state == self.State.IDLE

    def step(self):
        return "v2"
'''

SOURCE_NESTED_PLAIN_V1 = '''
class Controller:
    class Helper:
        def tag(self):
            return "v1"

    def __init__(self):
        self.helper = self.Helper()

    def peek(self):
        return "v1"

    def describe(self):
        return self.helper.tag()
'''

SOURCE_NESTED_PLAIN_V2 = SOURCE_NESTED_PLAIN_V1.replace('return "v1"', 'return "v2"')


def test_patch_preserves_nested_class_identity() -> None:
    """An unchanged nested enum must keep its identity, or states stop matching."""
    module = install_target(SOURCE_NESTED_V1)
    nested_state = module.Controller.State
    idle = nested_state.IDLE
    controller = module.Controller()
    controller.reset()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_NESTED_V2)

    assert report["applied"] is True
    assert report["compile_ok"] is True
    # The live nested class is the same object, and so is its member.
    assert module.Controller.State is nested_state
    assert nested_state.IDLE is idle
    assert controller.state is idle
    assert controller.state == controller.State.IDLE
    assert controller.is_idle() is True
    assert controller.step() == "v2"
    # A member that is a nested class is not a rebind, so the enum's own
    # report claims nothing changed and the parent does not list it.
    assert report["classes"]["Controller.State"] == {
        "added": [],
        "changed": [],
        "removed": [],
    }
    for members in report["classes"]["Controller"].values():
        assert "State" not in members
    # A module constant holding a nested enum member is remapped to the live
    # member, so it still compares true.
    assert module.DEFAULT is idle
    assert "DEFAULT" not in report["module_names"]["changed"]

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert module.Controller.State is nested_state
    assert module.DEFAULT is idle
    assert controller.is_idle() is True


SOURCE_NESTED_ENUM_DROPS_RUN = SOURCE_NESTED_V1.replace(
    "        RUN = 1\n", ""
)


def test_nested_enum_member_warnings_name_the_dotted_path() -> None:
    module = install_target(SOURCE_NESTED_V1)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_NESTED_ENUM_DROPS_RUN)

    assert report["applied"] is True
    # A runtime patch cannot remove a live member, nested or not.
    assert module.Controller.State.RUN.value == 1
    assert any(
        "Controller.State" in warning
        and "missing from the patched source" in warning
        and "RUN" in warning
        for warning in report["warnings"]
    ), report["warnings"]


def test_patch_rebinds_methods_on_nested_and_parent_classes() -> None:
    module = install_target(SOURCE_NESTED_METHODS_V1)
    live_state = module.Controller.State
    controller = module.Controller()
    controller.reset()
    assert controller.state.label() == "IDLE"
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_NESTED_METHODS_V2)

    assert report["applied"] is True
    assert module.Controller.State is live_state
    assert controller.state.label() == "patched:IDLE"
    assert controller.step() == "v2"
    assert "label" in report["classes"]["Controller.State"]["changed"]
    assert "step" in report["classes"]["Controller"]["changed"]

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert module.Controller.State is live_state
    assert controller.state.label() == "IDLE"
    assert controller.step() == "v1"


def test_patch_preserves_a_nested_plain_class_identity() -> None:
    module = install_target(SOURCE_NESTED_PLAIN_V1)
    live_helper = module.Controller.Helper
    controller = module.Controller()
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_NESTED_PLAIN_V2)

    assert report["applied"] is True
    assert module.Controller.Helper is live_helper
    assert controller.describe() == "v2"
    assert controller.peek() == "v2"
    assert "tag" in report["classes"]["Controller.Helper"]["changed"]
    for members in report["classes"]["Controller"].values():
        assert "Helper" not in members

    agent._revert(PATCH_MODULE)

    assert module.Controller.Helper is live_helper
    assert controller.describe() == "v1"
    assert controller.peek() == "v1"


SOURCE_NESTED_ADDED_V1 = '''
COUNTER = 0

class Base:
    def label(self):
        return "base-v1"

class Outer:
    def __init__(self):
        self.tag = "outer"
'''

SOURCE_NESTED_ADDED_V2 = '''
COUNTER = 0

class Base:
    def label(self):
        return "base-v2"

    def bump(self):
        global COUNTER
        COUNTER += 1
        return COUNTER

class Outer:
    def __init__(self):
        self.tag = "outer"

    class Helper(Base):
        def run(self):
            global COUNTER
            COUNTER += 1
            return self.label() + ":" + str(COUNTER)
'''


def test_class_added_inside_an_existing_class_uses_the_live_base_and_globals() -> None:
    """A new nested class must be prepared like a new module-level class."""
    module = install_target(SOURCE_NESTED_ADDED_V1)
    agent = make_agent()

    report = agent._apply_patch(PATCH_MODULE, SOURCE_NESTED_ADDED_V2)

    assert report["applied"] is True
    assert "class_rebase_failed" not in report
    assert hasattr(module.Outer, "Helper")
    helper = module.Outer.Helper()
    # The staged base was re-based onto the live class...
    assert isinstance(helper, module.Base)
    assert isinstance(module.Outer.Helper(), module.Base)
    # ...so the inherited method is the patched live one, and the new method
    # writes the live module globals instead of the discarded staged copy.
    assert helper.run() == "base-v2:1"
    assert module.COUNTER == 1

    reverted = agent._revert(PATCH_MODULE)

    assert reverted["modules"] == [PATCH_MODULE]
    assert not hasattr(module.Outer, "Helper")
    assert module.Base().label() == "base-v1"


# -- refusal envelope ------------------------------------------------------
def test_refused_patch_is_reported_as_an_error_envelope() -> None:
    """A patch that changes nothing must not come back with state 'ok'."""
    agent = make_agent()

    response = agent._handle_request(
        {
            "id": "env-1",
            "op": "patch",
            "args": {"module": "never_imported_module", "source": SOURCE_V2},
        }
    )

    assert response["state"] == "error"
    assert response["ok"] is False
    assert response["error"] == "module_not_loaded"
    assert response["message"]
    assert response["applied"] is False
    assert response["compile_ok"] is False
    assert response["classes"] == {}
    assert "module_names" in response
    assert "warnings" in response
    assert "undo_depth" in response
    assert "duration_ms" in response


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


def test_patched_method_exception_is_captured_not_raised() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()

    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)
    assert greeter.greet() is None

    logs = agent._logs()
    texts = [record["text"] for record in logs["records"]]
    assert any("ValueError" in text for text in texts)


def test_repeated_identical_errors_coalesce() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()
    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    greeter.greet()
    greeter.greet()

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
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent()
    agent._apply_patch(PATCH_MODULE, SOURCE_TWO_RAISERS)

    greeter.first()
    greeter.first()
    greeter.second()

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
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent(swallow=False)
    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    with pytest.raises(ValueError):
        greeter.greet()


def test_robot_periodic_exception_is_captured(nt_server) -> None:
    class BoomRobot(FakeRobot):
        def robotPeriodic(self) -> None:
            raise RuntimeError("periodic boom")

    robot = BoomRobot()
    # A real server instance, not the default one: the guard now services a
    # request from the exception path, and publishing to the default instance
    # would leave stale /Debug values for later client tests in this process.
    agent = DebugAgent(robot, nt_instance=nt_server)

    assert "robotPeriodic" in agent._wrapped_loop_methods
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

    assert set(first._wrapped_loop_methods) == {"robotPeriodic", "teleopPeriodic"}
    assert set(second._wrapped_loop_methods) == {"robotPeriodic", "teleopPeriodic"}

    # Exactly one guard layer sits on the class.
    installed = CountingRobot.__dict__["teleopPeriodic"]
    assert getattr(installed, "__debug_agent_guard__", False) is True
    assert not getattr(
        getattr(installed, "__wrapped__", None), "__debug_agent_guard__", False
    )

    robot.teleopPeriodic()
    robot.teleopPeriodic()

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


LOOP_ROBOT_MODULE = "patch_target_loop_robot"

LOOP_ROBOT_V1 = '''
class Robot:
    def __init__(self):
        self.debug = None

    def robotPeriodic(self):
        raise RuntimeError("patched loop boom v1")
        self.debug.periodic()
'''

LOOP_ROBOT_V2 = '''
class Robot:
    def __init__(self):
        self.debug = None

    def robotPeriodic(self):
        raise RuntimeError("patched loop boom v2")
        self.debug.periodic()
'''


def test_patch_of_robot_periodic_keeps_the_servicing_loop_guard(nt_server) -> None:
    """A patch must not downgrade ``robotPeriodic`` to the generic guard.

    Replacing the guarded member with the generic guard still swallows, but a
    body that raises before ``periodic()`` then never services a request and
    ``Beat`` freezes. Even byte-identical source installs a fresh wrapper, so
    the patch path has to pick the loop guard for loop callback names.
    """

    def install_loop_robot(source: str = LOOP_ROBOT_V1):
        module = types.ModuleType(LOOP_ROBOT_MODULE)
        sys.modules[LOOP_ROBOT_MODULE] = module
        exec(compile(source, f"<{LOOP_ROBOT_MODULE}>", "exec"), module.__dict__)
        return module

    module = install_loop_robot()
    robot = module.Robot()
    agent = DebugAgent(robot, prefix="/DebugPatchedLoop", nt_instance=nt_server)
    assert "robotPeriodic" in agent._wrapped_loop_methods

    report = agent._apply_patch(LOOP_ROBOT_MODULE, LOOP_ROBOT_V2)
    assert report["applied"] is True

    installed = module.Robot.__dict__["robotPeriodic"]
    assert getattr(installed, "__debug_agent_guard__", False) is True

    req = nt_server.getEntry("/DebugPatchedLoop/Req")
    resp = nt_server.getEntry("/DebugPatchedLoop/Resp")
    beat = nt_server.getEntry("/DebugPatchedLoop/Beat")
    req.setString(
        json.dumps({"id": "patched-loop-1", "op": "run", "args": {"code": "1 + 1"}})
    )

    robot.robotPeriodic()  # must not raise

    assert beat.getDouble(0.0) == 1.0, "Beat must advance despite the failure"
    payload = json.loads(resp.getString(""))
    assert payload["id"] == "patched-loop-1"
    assert payload["result_repr"] == "2"
    assert agent._service_count == 1
    assert any(
        "patched loop boom v2" in record["text"]
        for record in agent._logs()["records"]
    )

    # A second patch replaces the wrapper; guards must not stack.
    agent._apply_patch(LOOP_ROBOT_MODULE, LOOP_ROBOT_V2)
    installed = module.Robot.__dict__["robotPeriodic"]
    assert getattr(installed, "__debug_agent_guard__", False) is True
    assert not getattr(
        getattr(installed, "__wrapped__", None), "__debug_agent_guard__", False
    )
    robot.robotPeriodic()
    assert agent._service_count == 2
    assert beat.getDouble(0.0) == 2.0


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

    assert agent._wrapped_loop_methods == []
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
