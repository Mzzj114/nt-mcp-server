# Live Robot Debug Agent Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give agents a dedicated over-NetworkTables debug channel that runs code on a live robot and swaps new module source into running objects in memory, with trustworthy correlated results and visible tracebacks.

**Architecture:** A single self-contained `debug_agent.py` runs on the robot (vendored into the robot project, shipped inside this package for tests and install), speaks JSON request/response with unique ids on `/Debug/Req` + `/Debug/Resp`, publishes `/Debug/Beat` + `/Debug/LoopMs`, and applies patches by `setattr`-ing freshly-compiled source onto the *existing* class objects so live instances change behavior. A new client module `nt_debug.py` owns ids, waiting, and failure classification; six MCP tools delegate to it.

**Tech Stack:** Python ≥3.10, `pyntcore==2026.2.2`, `fastmcp==3.4.7`, pytest + anyio, `uv run` for everything.

**Spec:** `docs/superpowers/specs/2026-11-29-live-robot-debug-design.md`

## Global Constraints

- Nothing is ever written to the robot filesystem. Patches live in memory only.
- No new network port; everything rides the existing NT4 server.
- `debug_agent.py` imports only stdlib plus (optionally, guarded) `ntcore`/`wpilib`. It must never import `nt_mcp_server`.
- Bounds: patch source ≤ 512 KB; `run` result/stdout/stderr ≤ 8 KB each; log ring 200 records × 2 KB; 32-entry recent-id set.
- Runtime exceptions from patched code are **swallowed and recorded** by default; `DebugAgent(..., swallow=False)` re-raises.
- The debug token comes from the `NT_DEBUG_TOKEN` environment variable, never a tool parameter.
- The agent is off by default in the sense that it must be explicitly instantiated; it prints a test-only warning at init.
- Every live tool response carries a top-level `connected` flag; disconnected returns `{"connected": false, "error": ...}`.
- `requires-python = ">=3.10"`; dev venv is 3.14; run tools with `uv run`.
- Tests use a real in-process `ntcore` NT4 server on `127.0.0.1:5810`. No `conftest.py`: each new test module defines its own fixtures.

## Review Focus

1. **The same command sent twice back-to-back.** NT drops an identical string write, so the second must still execute. Every request carries a fresh id; the robot must never treat an unseen id as a duplicate.
2. **Patching a module that is not imported on the robot.** A reasonable person expects a clear refusal, not a silent success that changes nothing.
3. **A patch whose module body raises while loading** (e.g. a module-level `rev.SparkMax(...)` → `SparkMax instance already created`). The live class must be left untouched and the error returned.
4. **An exception thrown by a rebound method on the HAL Notifier thread.** The robot loop must survive and the traceback must be retrievable through `nt_debug_logs`.
5. **An oversized result** (a huge `repr`, or a command that floods stdout). The response must stay intact and report `truncated: true` rather than being dropped by NT's value memory limit.

---

### Task 1: Changed-value wait primitive in `NTManager`

The existing read path waits for a *valid* value, not a *new* one, which is the root cause of stale answers. This task adds the primitive the protocol client needs.

**Files:**
- Modify: `nt_mcp_server/nt_manager.py` (add two methods after `get_multiple_with_metadata`)
- Test: `tests/test_nt_manager.py` (append; reuse the module's existing loopback fixture)

**Interfaces:**
- Produces:
  - `async NTManager.get_value_with_time(topic: str) -> tuple[Any, int]` — JSON-normalized value (`None` when invalid) and the snapshot's `local_time` in microseconds (`0` when invalid).
  - `async NTManager.wait_for_value(topic: str, *, timeout: float, until: Callable[[Any], bool] | None = None, poll_interval: float = 0.01) -> dict` — returns `{"found": bool, "value": Any, "time_us": int, "elapsed_seconds": float}`. Subscribes to the topic if needed (reuse `_get_value`'s subscription behavior), polls until `until(value)` is true or the deadline passes, and always returns the last observed value.

- [ ] **Step 1: Write the failing test**

```python
@pytest.mark.anyio
async def test_wait_for_value_detects_a_new_value(nt_server) -> None:
    """wait_for_value returns once the value changes, not merely when it is valid."""
    manager = NTManager()
    manager.connect(server_ip="127.0.0.1", server_port=PORT, identity="wait-test")
    try:
        entry = nt_server.getEntry("/Debug/Probe")
        entry.setString("first")
        assert (await manager.get_value_with_time("/Debug/Probe"))[0] == "first"

        async def write_second() -> None:
            await asyncio.sleep(0.15)
            entry.setString("second")

        task = asyncio.create_task(write_second())
        result = await manager.wait_for_value(
            "/Debug/Probe", timeout=3.0, until=lambda value: value == "second"
        )
        await task
        assert result["found"] is True
        assert result["value"] == "second"
        assert result["time_us"] > 0
    finally:
        manager.disconnect()


@pytest.mark.anyio
async def test_wait_for_value_times_out_with_the_last_value(nt_server) -> None:
    manager = NTManager()
    manager.connect(server_ip="127.0.0.1", server_port=PORT, identity="wait-test")
    try:
        nt_server.getEntry("/Debug/Stale").setString("only")
        result = await manager.wait_for_value(
            "/Debug/Stale", timeout=0.3, until=lambda value: value == "never"
        )
        assert result["found"] is False
        assert result["value"] == "only"
    finally:
        manager.disconnect()
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_nt_manager.py -k wait_for_value -v`
Expected: FAIL — `AttributeError: 'NTManager' object has no attribute 'wait_for_value'`

- [ ] **Step 3: Implement both methods**

`get_value_with_time` returns `to_jsonable(snapshot.value())` or `None` plus `snapshot.time() if valid else 0`, mirroring `get`.

`wait_for_value` loops `until` the deadline using `asyncio.sleep(poll_interval)`, re-reading the snapshot each iteration, and records `elapsed_seconds` from `time.monotonic()`. When `until` is `None`, return as soon as a valid value is seen. Always return the last observed value even on timeout.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_nt_manager.py -k wait_for_value -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/nt_manager.py tests/test_nt_manager.py
git commit -m "feat(nt): add changed-value wait primitive for request/response channels"
```

---

### Task 2: Agent core — transport, ids, `status` and `run`

**Files:**
- Create: `nt_mcp_server/debug_agent.py`
- Test: `tests/test_debug_agent.py`

**Interfaces:**
- Consumes: nothing from earlier tasks.
- Produces:
  - `AGENT_VERSION = "1.0"` (module constant)
  - `class DebugAgent(robot, *, enabled: bool = True, token: str | None = None, swallow: bool = True, capture_stdout: bool = True, prefix: str = "/Debug", nt_instance=None)`
  - `DebugAgent.periodic(self) -> None` — services at most one pending request per call
  - `DebugAgent._handle_request(self, request: dict) -> dict` — pure dispatch, no NT; used directly by tests
  - `DebugAgent._run(self, code: str, mode: str = "auto") -> dict`
  - `DebugAgent._status(self) -> dict`
  - Responses always include `id`, `op`, `state`, and `duration_ms`; `state` is `"ok"` or `"error"`.

- [ ] **Step 1: Write the failing tests**

Create `tests/test_debug_agent.py` with its own module-level loopback fixture (copy the `nt_server` fixture shape from `tests/test_nt_manager.py`; no `conftest.py`), a `FakeRobot`, and:

```python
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
    assert nt_server.getEntry("/Debug/Beat").getDouble() >= 3.0
    assert nt_server.getEntry("/Debug/LoopMs").getDouble() >= 0.0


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


def test_request_while_busy_is_refused() -> None:
    agent = make_agent()
    agent._busy = True
    response = agent._handle_request({"id": "1-13", "op": "run", "args": {"code": "1"}})
    assert response["state"] == "error"
    assert response["error"] == "busy"


def test_periodic_executes_a_request_written_to_nt(nt_server) -> None:
    agent = make_agent(nt_instance=nt_server)
    entry = nt_server.getEntry("/Debug/Req")
    entry.setString(json.dumps({"id": "2-1", "op": "run", "args": {"code": "'pong'"}}))
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        agent.periodic()
        reply = nt_server.getEntry("/Debug/Resp").getString()
        if reply:
            break
        time.sleep(0.01)
    assert json.loads(reply)["result_repr"] == "'pong'"
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_agent.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'nt_mcp_server.debug_agent'`

- [ ] **Step 3: Implement `nt_mcp_server/debug_agent.py`**

Module docstring must contain the exact line `Generated by nt-debug-install. Re-run to update.` (the installer checks for it before overwriting).

Pinned behaviour:
- `__init__` stores the robot, builds the namespace (`robot`, `wpilib`/`commands2`/`ntcore` via guarded import, `math`, `time`, plus `sys.modules` entries that are direct children of the robot module's directory), and writes the test-only warning to stderr when `enabled`.
- `periodic()` reads `/Debug/Req` with `getValue()`; return early when invalid or when the id equals the last seen id; otherwise parse and dispatch, then publish the response as JSON on `/Debug/Resp` and increment `/Debug/Beat`.
- `_handle_request` validates `id`, dedupes against a 32-entry recent-id set (`collections.deque` + `set`), enforces the token for every op except `status`, returns `{"state": "error", "error": "busy"}` when `self._busy` is set, and otherwise sets `self._busy = True` around dispatch and clears it in a `finally`.
- `_run` compiles as `eval` when `mode == "auto"` and the source parses as an expression, else `exec`; captures stdout/stderr with `contextlib.redirect_stdout`/`redirect_stderr` into `io.StringIO`; clips each of result/stdout/stderr to 8 KB and sets `truncated`.
- `_status` reads mode from `robot.isEnabled()`/`isAutonomous()`/`isTeleop()` via `getattr` with `None` fallbacks, and never imports `wpilib` eagerly.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_debug_agent.py -v`
Expected: PASS (all of Task 2's tests)

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/debug_agent.py tests/test_debug_agent.py
git commit -m "feat(debug): add robot-side debug agent with correlated run/status ops"
```

---

### Task 3: In-memory patching and revert

The heart of the feature, and the task most likely to be wrong.

**Files:**
- Modify: `nt_mcp_server/debug_agent.py`
- Test: `tests/test_debug_agent.py` (append)

**Interfaces:**
- Consumes: `DebugAgent` from Task 2.
- Produces:
  - `DebugAgent._apply_patch(self, module_name: str, source: str, *, rebind: bool = True, dry_run: bool = False) -> dict`
  - `DebugAgent._revert(self, module_name: str | None = None) -> dict`
  - Op `patch` takes args `{"module", "source", "rebind", "dry_run"}` and calls `_apply_patch(args["module"], args["source"], rebind=..., dry_run=...)`. Op `revert` takes `{"module"}`.
  - `_apply_patch` returns `{"module", "compile_ok", "applied", "revision", "classes": {name: {"added": [...], "changed": [...], "removed": [...]}}, "module_names": {"added": [...], "changed": [...]}, "warnings": [...], "duration_ms", "undo_depth"}`
  - `_revert` returns `{"modules": [...], "undo_depth": {...}}`

- [ ] **Step 1: Write the failing tests**

```python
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
```

Where `SOURCE_ADDING_NAME` is `SOURCE_V2 + "\nADDED = 3\n"`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_agent.py -k "patch or revert" -v`
Expected: FAIL — `AttributeError: 'DebugAgent' object has no attribute '_apply_patch'`

- [ ] **Step 3: Implement `_apply_patch` and `_revert`**

Algorithm, exactly as the spec's five steps:
1. `live = sys.modules.get(module_name)`; if `None`, return `{"applied": False, "error": "module_not_loaded", "loaded_project_modules": [...]}`.
2. `filename = live.__file__ or f"<{module_name}>"`; `compile(source, filename, "exec")`; on `SyntaxError` return `compile_ok: False` with `message` and `lineno`. On success install `linecache.cache[filename] = (len(source), None, source.splitlines(True), filename)` so later tracebacks quote the patched text.
3. `ns = dict(live.__dict__)`; `ns["__name__"] = module_name`; `exec(...)` inside `try` — on exception return `applied: False` with the formatted traceback and a warning that module-level side effects were re-run.
4. Build the report by diffing each `(name, obj)` in `ns` that is a class also present in `live.__dict__`; collect `added`/`changed`/`removed` against `obj.__dict__` for names not starting with `__`, skipping `__dict__`/`__weakref__`.
5. Unless `dry_run`, for each changed/added name `setattr(live_class, name, value)` **after** wrapping functions in `_guard`; then copy non-class, non-dunder names into `live.__dict__`, deleting nothing; push an undo record `{"classes": {cls: {name: old_or_MISSING}}, "module_names": {name: old_or_MISSING}}` onto `self._undo[module_name]` (max 10 entries, oldest dropped) and increment `self._revisions[module_name]`.
6. Add `gc.get_referrers(old_function)` bound-method detection: for each replaced function, count referrers whose `__self__` is set and whose `__func__` is the old function; when any are found append the warning `f"{n} bound-method references still use the previous implementation of {cls}.{name}"`.

Read each old attribute **before** overwriting it, so the undo record holds the pre-patch value.

`_revert(module_name)` pops the most recent undo record (for the newest module when `module_name` is `None`) and restores every recorded attribute and module name, deleting names recorded as `MISSING`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_debug_agent.py -v`
Expected: PASS (all tests, including Task 2's)

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/debug_agent.py tests/test_debug_agent.py
git commit -m "feat(debug): apply module source to live classes in memory, with revert"
```

---

### Task 4: Runtime guard, log ring, `logs` and `inspect`

**Files:**
- Modify: `nt_mcp_server/debug_agent.py`
- Test: `tests/test_debug_agent.py` (append)

**Interfaces:**
- Consumes: `_apply_patch` from Task 3.
- Produces:
  - `DebugAgent._logs(self, limit: int = 50, since: int | None = None, clear: bool = False) -> dict` returning `{"records": [{"seq", "kind", "text", "count"}], "next_seq": int}`
  - `DebugAgent._inspect(self, target: str, members: bool = False) -> dict` returning `{"target", "repr", "type", "signature", "doc", "members"}`
  - Ops `logs` and `inspect` registered in the dispatcher.
  - Loop-method guard installed by `__init__` on `type(robot)` for `robotPeriodic` and `*Init`/`*Periodic`.

- [ ] **Step 1: Write the failing tests**

```python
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


def test_swallow_false_reraises() -> None:
    module = install_target()
    greeter = module.Greeter()
    agent = make_agent(swallow=False)
    agent._apply_patch(PATCH_MODULE, SOURCE_RAISING_METHOD)

    with pytest.raises(ValueError):
        greeter.greet()


def test_robot_periodic_exception_is_captured() -> None:
    class BoomRobot(FakeRobot):
        def robotPeriodic(self) -> None:
            raise RuntimeError("periodic boom")

    robot = BoomRobot()
    agent = DebugAgent(robot)

    assert "robotPeriodic" in agent._wrapped_loop_methods
    robot.robotPeriodic()  # must not raise

    assert any("periodic boom" in record["text"] for record in agent._logs()["records"])


def test_logs_since_cursor_and_clear() -> None:
    agent = make_agent()
    first = agent._logs()
    agent._handle_request({"id": "3-1", "op": "run", "args": {"code": "print('one')"}})
    incremental = agent._logs(since=first["next_seq"])
    assert any("one" in record["text"] for record in incremental["records"])
    drained = agent._logs(clear=True)
    assert drained["records"] != []
    assert agent._logs()["records"] == []


def test_inspect_returns_signature_and_doc() -> None:
    agent = make_agent()
    response = agent._inspect("robot", members=True)
    assert response["type"].endswith("FakeRobot")
    assert "driver" in response["members"]


def test_inspect_rejects_unknown_attribute() -> None:
    agent = make_agent()
    response = agent._inspect("robot.nope")
    assert response.get("error") == "unknown_target"


def test_disabled_agent_installs_nothing(nt_server) -> None:
    robot = FakeRobot()
    agent = DebugAgent(robot, enabled=False, nt_instance=nt_server)

    assert agent._wrapped_loop_methods == []
    agent.periodic()
    assert not nt_server.getEntry("/Debug/Beat").getValue().isValid()
    assert not nt_server.getEntry("/Debug/Resp").getValue().isValid()


def test_log_ring_is_bounded() -> None:
    agent = make_agent()
    for index in range(250):
        agent._record_error(RuntimeError(f"unique failure {index}"))
    assert len(agent._logs(limit=1000)["records"]) == 200
```

`SOURCE_RAISING_METHOD` defines `greet` as `raise ValueError("greet failed")`. Because patched functions are wrapped by the guard, calling it after the patch returns `None` and records the error instead of raising.

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_agent.py -k "guard or logs or inspect" -v`
Expected: FAIL — `AttributeError: 'DebugAgent' object has no attribute '_logs'`

- [ ] **Step 3: Implement the guard, ring, and ops**

- `_guard(fn)` returns a `functools.wraps` wrapper that calls `fn`, and on `BaseException` calls `_record_error(exc)` then returns `None`; when `self._swallow` is false it re-raises after recording.
- `_record_error` formats `traceback.format_exception`, clips to 2 KB, and coalesces by `(type(exc).__name__, last line of the traceback)`: an existing record with that key gets `count += 1` and the DB is not written again.
- The ring is a `collections.deque(maxlen=200)` of `{"seq", "kind", "text", "count"}`, monotonic `seq` starting at 1.
- `_logs` filters `seq > since`, honours `limit` (most recent N), and clears when asked.
- `_inspect` resolves a dotted path against the namespace, returning `unknown_target` on `AttributeError`; `signature`/`doc` come from `inspect.signature`/`inspect.getdoc` and only apply to callables; `members` is the sorted `dir()` filtered to non-dunder names.
- Loop guard: in `__init__`, for each of `robotPeriodic`, `disabledInit`, `disabledPeriodic`, `autonomousInit`, `autonomousPeriodic`, `teleopInit`, `teleopPeriodic`, `testInit`, `testPeriodic`, read `getattr(type(robot), name, None)` and, when present, `setattr(type(robot), name, self._guard(original))`. Track names in `self._wrapped_loop_methods` so tests can assert it.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_debug_agent.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/debug_agent.py tests/test_debug_agent.py
git commit -m "feat(debug): guard patched and loop functions, expose logs and inspect"
```

---

### Task 5: Protocol client `nt_debug.py`

**Files:**
- Create: `nt_mcp_server/nt_debug.py`
- Test: `tests/test_debug_tools.py`

**Interfaces:**
- Consumes: `NTManager.get_value_with_time` / `wait_for_value` (Task 1); `DebugAgent` (Tasks 2–4).
- Produces:
  - `ERROR_AGENT_NOT_INSTALLED = "agent_not_installed"`, plus `unauthorized`, `loop_stalled`, `still_running`, `duplicate_request_id`, `busy`, `invalid_request`, `unknown_op`, `timeout`, `not_connected`.
  - `class DebugClient(manager: NTManager, *, token: str | None = None, prefix: str = "/Debug")`
  - `DebugClient.next_request_id(self) -> str`
  - `async DebugClient.request(self, op: str, args: dict | None = None, *, timeout: float) -> dict`
  - `async DebugClient.status(self, *, timeout: float = 2.0) -> dict`
  - Every return value includes `connected`, `op`, `id`, `state`; failures add `error` and `message`.

- [ ] **Step 1: Write the failing tests**

`tests/test_debug_tools.py` gets its own loopback `nt_server` fixture (same shape as `tests/test_nt_manager.py`) and a `debug_session` fixture. The fixture installs a real `DebugAgent` on that instance and services it from a background task, so the agent drives the protocol exactly as it does on a robot:

```python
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


@pytest.fixture()
async def debug_session(nt_server) -> AsyncIterator[AgentDriver]:
    await nt_mcp_server.nt_connect(server_ip="127.0.0.1", server_port=PORT,
                                   identity="debug-test")
    driver = AgentDriver(DebugAgent(FakeRobot(), nt_instance=nt_server))
    driver.agent.periodic()   # publish Beat once so "stalled" has a baseline
    driver.start()
    yield driver
    await driver.stop()
    nt_mcp_server.nt_disconnect()


@pytest.fixture()
async def bare_session(nt_server) -> AsyncIterator[None]:
    """Connected, but no agent: the agent-absent diagnosis path."""
    await nt_mcp_server.nt_connect(server_ip="127.0.0.1", server_port=PORT,
                                   identity="debug-test")
    yield
    nt_mcp_server.nt_disconnect()
```

`AgentDriver.running = False` is how a test freezes the loop; `bare_session` is how it tests an absent agent.

```python
def test_status_reports_the_agent(debug_session: AgentDriver) -> None:
    response = await nt_mcp_server.nt_debug_status()
    assert response["connected"] is True
    assert response["agent_version"] == AGENT_VERSION
    assert response["agent_present"] is True


def test_missing_agent_is_diagnosed_not_timed_out(bare_session: None) -> None:
    response = await nt_mcp_server.nt_debug_run("1", timeout_seconds=0.5)
    assert response["state"] == "error"
    assert response["error"] == "agent_not_installed"


def test_identical_command_twice_runs_twice(debug_session: AgentDriver) -> None:
    first = await nt_mcp_server.nt_debug_run("count = globals().get('count', 0) + 1")
    second = await nt_mcp_server.nt_debug_run("count")
    assert first["state"] == "ok"
    assert second["result_repr"] == "2"


def test_stalled_loop_is_reported_as_loop_stalled(debug_session: AgentDriver) -> None:
    """Beat exists but never advances: the agent is alive-ish but not iterating."""
    debug_session.running = False
    response = await nt_mcp_server.nt_debug_run("1", timeout_seconds=1.5)
    assert response["state"] == "error"
    assert response["error"] == "loop_stalled"
    assert "restart" in response["hint"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_tools.py -v`
Expected: FAIL — `AttributeError: module 'nt_mcp_server' has no attribute 'nt_debug_status'`

- [ ] **Step 3: Implement `nt_debug.py`**

- Session prefix = `str(int(time.time() * 1000))` computed once per process; `next_request_id` returns `f"{prefix}-{counter}"`.
- `request` writes `json.dumps({"id", "op", "args", "token"})` to `/Debug/Req` via `manager.set`, then `await manager.wait_for_value("/Debug/Resp", timeout=..., until=matches_id)`.
- On timeout, classify: read `/Debug/Beat`; no beat value at all → `agent_not_installed`; the beat did not advance during the wait → `loop_stalled`; the beat advanced → `still_running`. Include `elapsed_seconds` and a `hint` naming the next action (`loop_stalled` must mention that the robot program has to be restarted).
- Token comes from `os.environ.get("NT_DEBUG_TOKEN")` when not passed explicitly.
- `status` uses a short timeout; on failure it reads `/Debug/Beat` to decide between `agent_not_installed` and plain `timeout`, and on success adds `agent_present: True`.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_debug_tools.py -k "status or identical or stalled or missing" -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/nt_debug.py tests/test_debug_tools.py
git commit -m "feat(debug): add protocol client with request ids and failure diagnosis"
```

---

### Task 6: Six MCP tools

**Files:**
- Modify: `nt_mcp_server/__init__.py` (append the tools after `nt_query_recording`; add `from .nt_debug import DebugClient`)
- Modify: `tests/test_mcp_server.py` (tool count and set)
- Test: `tests/test_debug_tools.py` (append)

**Interfaces:**
- Consumes: `DebugClient` (Task 5).
- Produces: `nt_debug_status`, `nt_debug_run`, `nt_debug_inspect`, `nt_debug_logs`, `nt_debug_patch`, `nt_debug_revert` — total tool count becomes 22.

- [ ] **Step 1: Write the failing tests**

In `tests/test_debug_tools.py` (which defines its own copies of `PATCH_MODULE`, `SOURCE_V1`, and `SOURCE_V2`, since this repo deliberately has no shared `conftest.py`):

```python
def install_live_module(tmp_path, module: str, source: str) -> types.ModuleType:
    """Register `source` as a real sys.modules entry with a real __file__."""
    path = tmp_path / f"{module}.py"
    path.write_text(source, encoding="utf-8")
    live = types.ModuleType(module)
    live.__file__ = str(path)
    sys.modules[module] = live
    exec(compile(source, str(path), "exec"), live.__dict__)
    return live


def live_greeter() -> object:
    return sys.modules[PATCH_MODULE].Greeter()


@pytest.fixture()
def laptop_project(tmp_path) -> Path:
    install_live_module(tmp_path, PATCH_MODULE, SOURCE_V1)
    return tmp_path


def test_patch_reads_the_laptop_file(debug_session, laptop_project) -> None:
    (laptop_project / f"{PATCH_MODULE}.py").write_text(SOURCE_V2, encoding="utf-8")

    response = await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py", project_root=str(laptop_project)
    )

    assert response["applied"] is True
    assert response["module"] == PATCH_MODULE
    assert live_greeter().greet() == "v2"


def test_patch_rejects_a_path_outside_the_project(debug_session, laptop_project) -> None:
    response = await nt_mcp_server.nt_debug_patch(
        path="../outside.py", project_root=str(laptop_project)
    )
    assert response["connected"] is True
    assert response["error"] == "path_outside_project"


def test_patch_without_path_or_source_is_refused(debug_session) -> None:
    response = await nt_mcp_server.nt_debug_patch()
    assert response["error"] == "missing_source"


def test_revert_tool_restores_the_previous_bindings(
    debug_session, laptop_project
) -> None:
    (laptop_project / f"{PATCH_MODULE}.py").write_text(SOURCE_V2, encoding="utf-8")
    await nt_mcp_server.nt_debug_patch(
        path=f"{PATCH_MODULE}.py", project_root=str(laptop_project)
    )

    second = await nt_mcp_server.nt_debug_revert(module=PATCH_MODULE)

    assert second["modules"] == [PATCH_MODULE]
    assert live_greeter().greet() == "v1"  # new instances use the restored class


def test_debug_tools_refuse_when_disconnected() -> None:
    nt_mcp_server.nt_disconnect()
    response = await nt_mcp_server.nt_debug_run("1")
    assert response == {"connected": False, "error": "NT server disconnected"}


def test_inspect_and_logs_tools_round_trip(debug_session) -> None:
    await nt_mcp_server.nt_debug_run("print('seen it')")
    logs = await nt_mcp_server.nt_debug_logs(limit=10)
    assert any("seen it" in record["text"] for record in logs["records"])

    inspected = await nt_mcp_server.nt_debug_inspect(target="robot", members=True)
    assert inspected["type"].endswith("FakeRobot")
    assert "driver" in inspected["members"]
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_tools.py tests/test_mcp_server.py -v`
Expected: FAIL — missing `nt_debug_*` attributes; `test_all_tools_publish_safety_annotations` reports 16 ≠ 22.

- [ ] **Step 3: Implement the tools**

Each tool: guard `if not manager.is_connected(): return {"connected": False, "error": "NT server disconnected"}` first, then `DebugClient(manager)`. Signatures exactly:

```python
async def nt_debug_status(timeout_seconds: float = 2.0) -> dict
async def nt_debug_run(code: str, mode: Literal["auto", "eval", "exec"] = "auto",
                       timeout_seconds: float = 10.0, clear_logs: bool = True) -> dict
async def nt_debug_inspect(target: str, members: bool = False,
                           timeout_seconds: float = 5.0) -> dict
async def nt_debug_logs(limit: int = 50, since: int | None = None, clear: bool = False,
                        timeout_seconds: float = 2.0) -> dict
async def nt_debug_patch(path: str | None = None, source: str | None = None,
                         module: str | None = None, dry_run: bool = False,
                         rebind: bool = True, project_root: str | None = None,
                         timeout_seconds: float = 10.0) -> dict
async def nt_debug_revert(module: str | None = None, timeout_seconds: float = 5.0) -> dict
```

`nt_debug_patch` resolves `project_root` (argument → `NT_PROJECT_ROOT` → `os.getcwd()`), reads `<root>/<path>` when `source` is absent, rejects any resolved path outside the root with `path_outside_project`, caps source at 512 KB with `source_too_large`, and derives `module` by stripping `.py` and replacing `/` and `\` with `.` when not given. Supply `annotations` for all six and `Field` descriptions for every parameter, matching the existing style.

Update `tests/test_mcp_server.py`: `len(tools) == 22` and add the six names to the expected set.

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_mcp_server.py tests/test_debug_tools.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/__init__.py tests/test_mcp_server.py tests/test_debug_tools.py
git commit -m "feat(debug): expose six debug tools over MCP"
```

---

### Task 7: `nt-debug-install` CLI

**Files:**
- Create: `nt_mcp_server/debug_install.py`
- Modify: `pyproject.toml` (`[project.scripts]` gains `nt-debug-install = "nt_mcp_server.debug_install:main"`)
- Test: `tests/test_debug_install.py`

**Interfaces:**
- Produces: `debug_install.main(argv: list[str] | None = None) -> int` with `--project PATH`, `--force`, `--check`.

- [ ] **Step 1: Write the failing tests**

```python
def test_install_copies_the_agent(tmp_path) -> None:
    assert main(["--project", str(tmp_path)]) == 0
    written = (tmp_path / "debug_agent.py").read_text(encoding="utf-8")
    assert "Generated by nt-debug-install" in written
    assert "class DebugAgent" in written


def test_install_refuses_a_foreign_file(tmp_path) -> None:
    (tmp_path / "debug_agent.py").write_text("hand written", encoding="utf-8")
    assert main(["--project", str(tmp_path)]) == 1
    assert (tmp_path / "debug_agent.py").read_text(encoding="utf-8") == "hand written"


def test_force_overwrites(tmp_path) -> None:
    (tmp_path / "debug_agent.py").write_text("hand written", encoding="utf-8")
    assert main(["--project", str(tmp_path), "--force"]) == 0


def test_check_reports_drift(tmp_path) -> None:
    main(["--project", str(tmp_path)])
    assert main(["--project", str(tmp_path), "--check"]) == 0
    (tmp_path / "debug_agent.py").write_text("stale", encoding="utf-8")
    assert main(["--project", str(tmp_path), "--check"]) == 1
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `uv run pytest tests/test_debug_install.py -v`
Expected: FAIL — no module `nt_mcp_server.debug_install`

- [ ] **Step 3: Implement the CLI**

Source path is `Path(nt_mcp_server.__file__).parent / "debug_agent.py"`. Print the `robot.py` wiring:

```
from debug_agent import DebugAgent
...
self.debug = DebugAgent(self)   # last line of robotInit
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `uv run pytest tests/test_debug_install.py -v`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add nt_mcp_server/debug_install.py tests/test_debug_install.py pyproject.toml
git commit -m "feat(debug): add nt-debug-install to vendor the agent into a robot project"
```

---

### Task 8: Documentation and full-suite verification

**Files:**
- Modify: `AGENTS.md` (tool count, new module in the layering list, debug channel gotchas)
- Modify: `README.md` (debug workflow section)
- Modify: `skills/nt-mcp-workflow/SKILL.md` and `skills/nt-mcp-workflow/references/automated-workflow.md` (when to use `nt_debug_*` instead of raw topic writes)

**Interfaces:**
- Consumes: everything above.

- [ ] **Step 1: Update `AGENTS.md`**

Add `nt_debug.py` to the module list with its one-line responsibility, change "16 tools = 13 live + 3 offline" to "22 tools = 19 live + 3 offline", and add a short "Debug channel gotchas" list: in-memory only, bound callbacks captured before a patch keep the old code, `__init__` changes are not retroactive, a blocked loop needs a process restart.

- [ ] **Step 2: Update `README.md` and the workflow skill**

Document the five-step workflow (deploy → observe → `nt_debug_patch` → verify with `nt_debug_run`/`nt_debug_logs` → stop, edit, redeploy) and state that `nt_debug_run` replaces `nt_write_topics({"/Debug/Cmd": ...})` for command execution.

- [ ] **Step 3: Run the full suite**

Run: `uv run pytest tests/ -v`
Expected: PASS, 0 failures. If a test fails only because port 5810 is occupied, stop the stray process and re-run.

- [ ] **Step 4: Commit**

```bash
git add AGENTS.md README.md skills/
git commit -m "docs: document the live debug channel and its limits"
```
