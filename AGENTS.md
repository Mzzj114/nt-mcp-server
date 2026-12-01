# AGENTS.md

MCP server exposing FRC NetworkTables (NT4) to AI agents. Reads/writes/monitors a robot's network tables; primary target is a local RobotPy sim (`python -m robotpy sim` on `127.0.0.1:5810`).

## Run

```powershell
uv run nt-mcp-server          # stdio MCP server (equiv: python -m nt_mcp_server)
uv run nt-recorder --prefixes /SmartDashboard/ --output-dir recordings   # standalone CLI, not an MCP tool
```

Server runs on **stdio** — MCP clients (opencode) launch it via `opencode.jsonc` (`uv run nt-mcp-server`). It connects to `127.0.0.1:5810` by default. Live NT is optional; offline tools work without any connection.

## Architecture

Package `nt_mcp_server/` (7 modules; the NT and recording layers stay strictly layered — each lower layer knows nothing about the one above):

- `__init__.py` — FastMCP `mcp` instance + all 22 tool definitions. **Imports no ntcore.** Tools delegate to the module-level `manager = NTManager()`; the debug tools also construct `DebugClient(manager)`. Sync tools (`nt_write_topics`, `nt_disconnect`, etc.) are plain functions; read tools are `async`.
- `nt_manager.py` — `NTManager`: pure NT4 client lifecycle + reads/writes/subscribe streams. No MCP/FastMCP imports. Lazy default instance via `ntcore.NetworkTableInstance.getDefault()`.
- `nt_recorder.py` — two unrelated pieces: the `nt-recorder` CLI (argparse `main`), and the **synchronous offline NDJSON reader API** (`list_recordings`, `get_history`, `subscribe_offline`, `get_windows`, `build_table`, `describe_window`, …; readers take `return_meta=True` to add `rows`/`total_rows`/`truncated`/`window`; `get_recording_info(include_activity=True)` adds per-topic timing) used by the offline MCP tools.
- `nt_types.py` — value normalization (`to_jsonable`), homogeneous-list classification, summaries. Pure, no connection state.
- `nt_debug.py` — `DebugClient`: the client half of the robot debug protocol — process-unique request ids, request/response correlation over `/Debug/Req`/`/Debug/Resp`, and the `Beat`/`ActiveRequest` timeout diagnosis. Imports `NTManager`; no FastMCP.
- `debug_agent.py` — the robot-side `DebugAgent`, vendored into a robot project by `nt-debug-install`. Services one request per `periodic()`, runs code, patches modules in memory, and keeps the runtime log ring. Imports only the standard library + `ntcore`; **never imports `nt_mcp_server`**.
- `debug_install.py` — the `nt-debug-install` CLI: copies `debug_agent.py` into a project root and reports drift with `--check`.

22 tools = 19 live + 3 offline (`nt_list_recordings`, `nt_get_recording_info`, `nt_query_recording`). The live tools include the six `nt_debug_*` tools (see Debug channel below) and a nonblocking `nt_start_recording` / `nt_stop_recording` pair for human-controlled test windows. **Every live tool response carries a top-level `connected` flag; disconnected reads return `{"connected": false, "error": ...}` instead.**

Bounded-output contract: `nt_sample` observes a fixed window (up to 60 seconds) and defaults to `output="summary"`; `output="samples"` returns per-topic rows. Both modes and `nt_query_recording` are bounded by per-topic `limit`, total `max_rows` (default/maximum 5000), and a 60,000-character ceiling. Their responses state `rows`/`total_rows`/`truncated`, including summary mode. Per-topic `limit` clipping is visible in `output="windows"` too (`total_rows` counts windows before the clip). Summary statistics describe retained rows and add `std`, `span_seconds`, `effective_hz`, `max_gap_seconds` and `first_time`/`max_time`. `nt_query_recording` also accepts `output="windows"` (contiguous activity intervals split by `window_gap_seconds`) and `output="table"` (one common grid via `table_interval_seconds`, reusing values only within `table_max_gap_seconds`); those modes use `rows`/`total_rows` for windows or grid rows. Table mode reads every source sample in the window (per-topic `limit` is not a source cap) and trims `columns` with `columns_truncated` when long names would breach the character ceiling. File capture uses `nt_start_recording`/`nt_stop_recording`; stop returns a compact value-free receipt. Finished/auto-stopped recorders are reaped by a task done-callback and their receipts (or capture error) kept in a small bounded cache so a late stop still reports the outcome. Offline queries resolve and return the actual recording id and refuse active files managed by this server.

`nt_read_topics(topics=[...])` replaces both single/batch reads. `nt_write_topics(updates={...})` replaces both single/batch writes and reports per-topic results/warnings; writes are not atomic. `nt_get_topic_info` returns topic type/properties. `nt_get_recording_info` also returns bounded, filtered topic discovery (`prefix`, `regex`, `wildcard`, `topic_limit`) with `matching_topic_count`/`topics_returned`/`topics_truncated`; `topic_count` still counts the whole file. `include_activity=True` adds per-topic `first_time`/`last_time`/`span_seconds`/`mean_interval_seconds`/`effective_hz`/`max_gap_seconds`/`last_change_age_seconds` for the same bounded topic set.

Live sampling, persistent subscriptions, nonblocking recordings, and `nt_query_recording` share topic selectors: `prefixes`, exact `topics`, `regex`, and `wildcard`. Entries within `prefixes`/`topics` are ORed; different selector kinds are ANDed. At least one selector is required for inline sampling, subscriptions and queries; `nt_start_recording` with no selectors records every topic. An unqualified bare `"/"` remains forbidden for inline and offline sample reads, but `"/"` combined with a narrowing selector is allowed. MCP schemas use described, constrained parameters and `Literal` output modes.

Each new recording has a sibling `.meta.json` sidecar. `capture_duration_seconds` is measured from the recorder's wall clock; `event_span_seconds` is the span of NT last-change timestamps and may be longer because immediate values can predate capture. Receipt `duration_seconds` is the actual capture duration. Legacy recordings without a sidecar retain their event-span duration and report `duration_source="event_span"` from `nt_get_recording_info`. New NDJSON events also carry a wall-clock `capture_time`, enabling `time_basis="capture"` queries with ISO-8601 or `+seconds` bounds; every query echoes the resolved `window`. Legacy files support only `time_basis="event"`. Optional recording `label`, `idle_stop_seconds`, `idle_stopped` and `last_activity_age_seconds` are persisted in the sidecar and returned by the receipt/listing/info tools.

Connect target rules: `nt_connect` takes exactly one target — `team_number`, or `server_ip`/`server_port` with the default `server_ip`. An ambiguous target (both `team_number` and a non-default `server_ip`) is refused before any state change; re-targeting a running client is refused (`nt_disconnect` first). The resolved target is reported as `target` in `nt_connect`/`nt_connection_info` responses; the `team_number` path's pyntcore address list is not yet verified against real hardware.

`nt_read_topics(include_metadata=True)` adds a per-topic `metadata` map
(`type`, `valid`, `local_time_us`, `server_time_us`) alongside `values`.
The manager uses one atomic NT `Value` snapshot per topic for both maps;
batch reads are sequential, not atomic across topics. Types are NT storage
types (`int`, `double`, `int[]`, etc.), not inferred from JSON. Invalid
values have null type/timestamps. Timestamps are integer microseconds in
the client/server NT clock domains; nonpositive timestamps and the pinned
library's local-value server-time placeholder `1` become null. Never assume
wall-clock/FPGA time or command acknowledgment. Default/disconnected read
responses are unchanged.

The debug tools share the server's response ceiling: every `nt_debug_*` reply
is held under 60,000 serialized characters, with `truncated` (and per-field
flags such as `logs_truncated`) reporting any reduction. `nt_debug_run` clips
each of `result_repr`/`stdout`/`stderr` to 8 KB, the log ring holds 200
records of 2 KB each, and `nt_debug_patch` accepts source up to 512 KB. The
JSON-encoded request must stay under 640 KB, and escape-heavy source (quotes,
backslashes, control characters, non-ASCII) can hit that transport ceiling
first: it is reported as `request_too_large`, not silently re-refused.

### Debug channel

Six tools drive a robot-side agent: `nt_debug_status` (token-exempt liveness
and config), `nt_debug_run` (execute Python in a persistent namespace),
`nt_debug_inspect`, `nt_debug_logs`, `nt_debug_patch` (load edited module
source into the live classes), and `nt_debug_revert` (undo one patch). The
agent is `debug_agent.py`, vendored into the robot project with
`uv run nt-debug-install --project <robot project>`, then constructed once in
`robot.py` (`DebugAgent(self)` as the last line of `robotInit()`) and serviced
by calling `self.debug.periodic()` at the end of `robotPeriodic()` — that call
is what consumes requests (the runtime guard also services one if
`robotPeriodic` raises before reaching it). It speaks JSON on
`/Debug/Req`/`/Debug/Resp`, keeps `/Debug/ActiveRequest` at the id it is
handling (empty between requests; newer agents only), and advances
`/Debug/Beat` and `/Debug/LoopMs` once per loop.

This is test-only tooling: it executes arbitrary Python on the robot and must
not be enabled on a competition robot. `DebugAgent(..., enabled=False)`
installs nothing and announces nothing — `periodic()` returns immediately, no
loop callback is guarded, and no `/Debug/*` topic is published.
`swallow=False` records a guarded exception and re-raises it instead of
swallowing. The token is the only access control: pass
`DebugAgent(token=...)` on the robot and set the same `NT_DEBUG_TOKEN` in the
MCP server's environment; only `status` is exempt.

Call `nt_debug_status` first: it separates an absent agent
(`agent_not_installed`) from a live agent that did not answer (`timeout` with
`Beat` present) and reports whether the other ops need a token.

The channel is **in-memory only**. No patch is written to the roboRIO and no
file on disk is changed; every patch dies with the robot process, and a
restart or redeploy returns to the deployed code. A patch rebinds attributes
on the live class objects, so existing instances change on their next call,
but:

- `__init__` changes are not retroactive; existing instances are not
  re-initialised.
- Module-level side effects re-run while the patched source loads. A side
  effect that cannot run twice (a second `rev.SparkMax(...)`) fails the
  patch and nothing is applied.
- Removed methods stay on the live class (deleting could break running code)
  and are only reported as `removed`.
- Bound callbacks captured before the patch (for example `addPeriodic(...)`
  or `Trigger(...)` registrations made in `robotInit`) keep the old function.
  The patch response warns, best-effort, when it finds such references.
- A frozen `Beat` is not by itself a diagnosis: the same thread advances it, so
  a long op freezes it too. A retained `/Debug/ActiveRequest` naming the
  request proves handling began, not that it will finish or that it is still
  executing; the failure reports this as the boolean `request_started` rather
  than echoing the marker. A different value or an absent topic (older agent)
  is only an observation. `loop_stalled` keeps its historical code name but is
  inconclusive. Before repeating a `run`, `patch` or `revert`, a retained
  `Resp` matching the id is completion; `request_started` only proves entry,
  `nt_debug_status` measures loop liveness (not a specific request) and logs
  are only supporting clues. Restart only after confirming the loop is stuck.

Documented limits:

- A patched method that uses zero-argument `super()` keeps the discarded
  class in its `__class__` cell, so `super()` resolves against a foreign
  class. Write `super(CurrentClass, self)` in patched code.
- The runtime guard is call-time only. An `async def` or generator patched at
  module level or as a class method raises on await/iteration, outside the
  swallow contract; that exception reaches the robot loop.
- `__slots__` layout is fixed at class creation; a patch can rebind methods but
  cannot add, remove or replace slots. The live slot descriptors are left
  untouched and a source whose `__slots__` differs is applied with a warning.
- A class the patch adds inherits the *live* classes its source redeclares
  (bases are re-based in place). If re-basing hits a layout conflict the whole
  patch is refused with `class_rebase_failed` and nothing is applied.
- `nt_debug_inspect` resolves and `repr`s live objects with no timeout, so a
  blocking `__repr__` or `__getattr__` stalls the robot loop thread. Inspect
  plain data first.

## NT4 gotchas (cost real debugging time)

- An NT4 client only receives a topic/value once it has a matching subscription. `NTManager` keeps a topics-only subscription on `"/"` so the topic store stays populated; first `list_topics`/`get` after connect polls briefly for the server to announce topics. Don't assume topics exist before syncing.
- `NTManager.set` dispatches on Python type (bool before int). Writes to an already-typed topic warn on mismatch; `strict_type_check=True` refuses the write (`ok=False`). NT itself also refuses cross-type writes.
- Offline tools read from `NT_RECORDINGS_DIR` env var (default `./recordings`). Recordings are plain NDJSON: `{"time": float, "topic": str, "value": jsonable}` with an optional wall-clock `capture_time` on newer events (legacy lines lack it); filenames are Windows-safe (`nt-record-<YYYY-MM-DDTHHMMSSZ>.ndjson`). Never call reader functions on a recording an active `Recorder` is still writing.

## Tests

```powershell
uv run --with pytest pytest tests/ -v
```

- Real **integration** tests, not mocks: each module starts an in-process `ntcore` NT4 server (`NetworkTableInstance.create()` + `startServer()`) publishing fixture topics on `127.0.0.1:5810`, then drives the tools as plain functions. They need a free port 5810 and take ~seconds (use module-scoped `mcp_synced` fixture so the client connects once). `pytest` is not a project dependency, hence `--with pytest`.
- Async tests use `@pytest.mark.anyio` (asyncio backend, auto-configured). Run the whole `tests/` dir; a single file is fine too.
- **Deliberately no `conftest.py`** — the loopback fixture is duplicated in `test_nt_manager.py`, `test_mcp_server.py`, `test_nt_recorder.py`, `test_debug_agent.py`, and `test_debug_tools.py` on purpose. Keep that duplication if adding a new test module; don't introduce a shared conftest expecting cross-module fixtures.

## Dependencies / env

- Pinned: `fastmcp==3.4.7`, `pyntcore==2026.2.2` (`pyproject.toml` + `requirements.txt`). `numpy` is optional (only normalized when present).
- `requires-python = ">=3.10"`; dev `.venv` is Python 3.14. Use `uv run` for everything.
