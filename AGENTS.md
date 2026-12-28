# AGENTS.md

This repo is an MCP server that gives AI agents access to FRC NetworkTables over NT4. It reads, writes, and monitors robot telemetry. The primary target is a local RobotPy sim running `python -m robotpy sim` on `127.0.0.1:5810`.

## Run

```powershell
uv run nt-mcp-server          # stdio MCP server (equiv: python -m nt_mcp_server)
```

The server speaks stdio. MCP clients such as opencode launch it through `opencode.jsonc` with `uv run nt-mcp-server`. It defaults to `127.0.0.1:5810`. Live NT is optional, and the offline tools work with no connection.

## Architecture

Package `nt_mcp_server/` (the NT and recording layers stay strictly layered — each lower layer knows nothing about the one above):

- `__init__.py` — FastMCP `mcp` instance + all 17 tool definitions. **Imports no ntcore.** Tools delegate to the module-level `manager = NTManager()`; the debug tools also construct `DebugClient(manager)`. Sync tools (`nt_write_topics`, `nt_disconnect`, etc.) are plain functions; read tools are `async`.
- `skills/nt-mcp-workflow/` — source for the MCP Skills extension. Setuptools packages the workflow under `nt_mcp_server/skills/`. When adding file types or directories, update the package data patterns and `tests/test_mcp_skills.py` together.
- `nt_manager.py` — `NTManager`: pure NT4 client lifecycle + reads, writes and recording events. No MCP/FastMCP imports. Lazy default instance via `ntcore.NetworkTableInstance.getDefault()`.
- `nt_recorder.py` — `Recorder` requires a recording ID and a positive byte cap. Capture runs until `stop_event` or a limit. The synchronous NDJSON readers are internal helpers. MCP resolves a closed recording ID, validates a `TopicSelector`, and calls `describe_window` once per query. `subscribe_offline` and `get_windows` use that selector and window and return `topics`, `rows`, `total_rows`, `truncated` and `window`. MCP computes summaries after applying row budgets. `get_recording_info(include_activity=True)` adds per-topic timing.
- `nt_types.py` — value normalization (`to_jsonable`), homogeneous-list classification, summaries. Pure, no connection state.
- `nt_structs.py` — decode packed WPILib structs and arrays using NTManager's schema lookup. Opaque bytes yield `{type_str, byte_length, reason}` markers.
- `nt_debug.py` — `DebugClient`: the client half of the robot debug protocol — process-unique request ids, request/response correlation over `/Debug/Req`/`/Debug/Resp`, and the `Beat`/`ActiveRequest` timeout diagnosis. Imports `NTManager`; no FastMCP.
- `debug_agent.py` — the robot-side `DebugAgent`, copied into a robot project root next to `robot.py`. Services one request per `periodic()`, runs code, and keeps the runtime log ring. Imports only the standard library + `ntcore`; **never imports `nt_mcp_server`**.

17 tools = 14 live + 3 offline (`nt_list_recordings`, `nt_get_recording_info`, `nt_query_recording`). The live tools include `nt_wait_for_value`, the four `nt_debug_*` tools (see Debug channel below) and a nonblocking `nt_start_recording` / `nt_stop_recording` pair for human-controlled test windows. **Every live tool response carries a top-level `connected` flag; disconnected reads return `{"connected": false, "error": ...}` instead.**

Bounded-output contract: `nt_query_recording` defaults to `output="samples"` and also supports `summary` and `windows`. Results are bounded by per-topic `limit`, total `max_rows` (default/maximum 5000), and a 60,000-character ceiling. Responses state `rows`/`total_rows`/`truncated`, including summary mode. Per-topic `limit` clipping is visible in `output="windows"` too (`total_rows` counts windows before the clip). Summary statistics describe retained rows and add `std`, `span_seconds`, `effective_hz`, `max_gap_seconds` and `first_time`/`max_time`. `nt_query_recording` also accepts `output="windows"` (contiguous activity intervals split by `window_gap_seconds`). File capture uses `nt_start_recording`/`nt_stop_recording`; stop returns a compact value-free receipt. Finished/auto-stopped recorders are reaped by a task done-callback and their receipts (or capture error) kept in a small bounded cache so a late stop still reports the outcome. Offline queries resolve and return the actual recording id and refuse active files managed by this server.

### Reads, writes, and connections

Nonblocking recordings and `nt_query_recording` share topic selectors: `prefixes`, exact `topics`, `regex`, and `wildcard`. Entries within `prefixes`/`topics` are ORed; different selector kinds are ANDed. At least one selector is required for queries; `nt_start_recording` with no selectors records every topic. An unqualified bare `"/"` remains forbidden for queries, but `"/"` combined with a narrowing selector is allowed. MCP schemas use described, constrained parameters and `Literal` output modes.

Each new recording has a sibling `.meta.json` sidecar. Receipt `duration_seconds` and `capture_duration_seconds` measure actual capture; `event_span_seconds` includes older NT timestamps. Query and activity tools default to `time_basis="capture"` when the sidecar advertises `capture_time`; queries support ISO-8601 or `+seconds` bounds and echo the resolved `window`. Legacy files support only `time_basis="event"` and report `duration_source="event_span"`. Capture activity skips `immediate: true` snapshots preserved in samples.

`nt_start_recording` defaults to 100 MiB (`max_bytes`) with optional `max_rows`. The receipt, listing and info include the label, limits, `bytes_written` and `stop_reason`. Early stops log a warning and queue a one-time MCP response warning. Idle stopping has been removed.

`nt_connect` takes exactly one target: `team_number`, or `server_ip`/`server_port` with the default `server_ip`. An ambiguous target (both `team_number` and a non-default `server_ip`) is refused before changing state, and re-targeting a running client is refused (`nt_disconnect` first). The resolved target is reported as `target` in `nt_connect`/`nt_connection_info`; the `team_number` pyntcore address list is not yet verified on real hardware.

`nt_read_topics(topics=[...])` handles single and batch reads. `include_metadata=True` adds a per-topic `metadata` map (`type`, `valid`, `local_time_us`, `server_time_us`) alongside `values`. One atomic NT `Value` snapshot per topic feeds both maps; batch reads are sequential, not atomic across topics. Types are NT storage types (`int`, `double`, `int[]`, etc.), not inferred from JSON. Invalid values have null type/timestamps. Timestamps are integer microseconds in the client/server NT clock domains; nonpositive timestamps and the pinned library's local-value server-time placeholder `1` become null. Never assume wall-clock/FPGA time or command acknowledgment. Default and disconnected response shapes are unchanged.

`nt_write_topics(updates={...})` handles single and batch writes, returning per-topic results and warnings. Writes are not atomic. `nt_get_topic_info` returns a topic's type and properties.

`nt_query_recording` supports `output="samples"` (default), `output="summary"`, and `output="windows"` (contiguous activity intervals split by `window_gap_seconds`; `total_rows` counts windows before per-topic `limit` clipping). `nt_get_recording_info` supports filtered topic discovery via `prefix`, `regex`, `wildcard`, and `topic_limit`, reporting `matching_topic_count`, `topics_returned`, and `topics_truncated`. `topic_count` still counts every topic in the file. Setting `include_activity=True` adds `first_time`, `last_time`, `span_seconds`, `mean_interval_seconds`, `effective_hz`, `max_gap_seconds`, and `last_change_age_seconds` for that same bounded topic list.

### Recordings and sidecars

File capture uses the nonblocking `nt_start_recording` and `nt_stop_recording` pair for human-controlled test windows. Stopping returns a compact receipt with no sample values. A task done-callback reaps finished or auto-stopped recorders and holds their receipts or capture errors in a small bounded cache so a late stop still reports the outcome. Offline queries resolve and return the actual recording id and refuse any active file managed by this server.

Every new recording writes a sibling `.meta.json` sidecar. The recorder measures `capture_duration_seconds` from its wall clock, and receipt `duration_seconds` uses that value. `event_span_seconds` spans NT last-change timestamps and can run longer because immediate values may predate capture. Legacy recordings without a sidecar fall back to event span and report `duration_source="event_span"` from `nt_get_recording_info`. New NDJSON events also carry wall-clock `capture_time`, which unlocks `time_basis="capture"` queries with ISO-8601 or `+seconds` bounds. Every query echoes its resolved `window`. Legacy files allow only `time_basis="event"`.

## Debug channel

Four live tools talk to the robot-side debug agent: `nt_debug_status` (token-exempt liveness and config), `nt_debug_run` (execute Python in a persistent namespace), `nt_debug_inspect`, and `nt_debug_logs`. Copy `debug_agent.py` into the robot project root next to `robot.py`, then construct `DebugAgent(self)` as the last line of `robotInit()` and call `self.debug.periodic()` at the end of `robotPeriodic()`. That call services requests, and the runtime guard also services one if `robotPeriodic` raises before reaching it. The agent exchanges JSON over `/Debug/Req` and `/Debug/Resp`, holds the active id in `/Debug/ActiveRequest` on newer agents while handling a request, and advances `/Debug/Beat` and `/Debug/LoopMs` once per loop.

Keep this off competition robots. `nt_debug_run` executes arbitrary Python in the running process and never touches the roboRIO filesystem, so restarting or redeploying wipes every change. `DebugAgent(..., enabled=False)` installs nothing, publishes no `/Debug/*` topics, guards no callbacks, and returns immediately from `periodic()`. Setting `swallow=False` records a guarded exception and re-raises it instead of swallowing. Token checking is the only access control. Pass `DebugAgent(token=...)` on the robot and set matching `NT_DEBUG_TOKEN` in the MCP server environment. Only `nt_debug_status` is token-exempt.

The debug tools share the server's 60,000-character response ceiling and report any cut via `truncated` and per-field flags like `logs_truncated`. `nt_debug_run` clips `result_repr`, `stdout`, and `stderr` to 8 KB each. The log ring holds 200 records of 2 KB each. Encoded JSON requests must stay under 640 KB, and escape-heavy payloads fail explicitly with `request_too_large`.

Call `nt_debug_status` first. It separates an absent agent (`agent_not_installed`) from a live agent that did not answer (`timeout` with `Beat` present) and tells you whether the other ops need a token.

Diagnosing timeouts takes care:

- A frozen `Beat` proves nothing on its own because the same thread runs requests and advances `Beat`. A long op freezes `Beat` too.
- A retained `/Debug/ActiveRequest` matching your request id sets `request_started` to true rather than echoing the raw marker. That proves handling started, not that it will finish or is still running. A different marker or an absent topic on an older agent is only an observation.
- `loop_stalled` keeps its historical code name, though the condition is inconclusive. Before re-running a side-effecting `nt_debug_run`, look for a retained `/Debug/Resp` with your request id to confirm completion. `request_started` proves only entry, `nt_debug_status` checks loop liveness rather than a specific request, and logs are only supporting clues. Restart the robot only after confirming the loop is actually stuck.
- `nt_debug_inspect` resolves and calls `repr` on live objects with no timeout. A blocking `__repr__` or `__getattr__` will stall the robot loop thread, so inspect plain data first.

## NT4 gotchas

- An NT4 client receives a topic or value only after subscribing to it. `NTManager` keeps a topics-only subscription on `"/"` to populate the topic store, and the first `list_topics` or `get` after connect polls briefly while the server announces topics. Do not assume topics exist before that sync finishes.
- `NTManager.set` dispatches on Python type and checks `bool` before `int`. Writing a mismatched type to an existing topic returns a warning, and `strict_type_check=True` refuses the write with `ok=False`. NT itself rejects cross-type writes as well.
- Offline tools read from `NT_RECORDINGS_DIR`, defaulting to `./recordings`. Recordings are plain NDJSON lines of `{"time": float, "topic": str, "value": jsonable}` plus an optional wall-clock `capture_time` on newer files. Filenames use Windows-safe timestamps like `nt-record-2026-10-13T163313Z.ndjson`. Never call offline readers on a file that an active `Recorder` is still writing.

## Tests

```powershell
uv run --with pytest pytest tests/ -v
```

These are real integration tests, not mocks. Each test module spins up an in-process `ntcore` NT4 server via `NetworkTableInstance.create()` and `startServer()` on `127.0.0.1:5810`, publishes fixture topics, and calls the tools as plain Python functions. Port 5810 must be free. Tests finish in a few seconds because the module-scoped `mcp_synced` fixture connects once. `pytest` is not a project dependency, so run it with `--with pytest`.

Async tests use `@pytest.mark.anyio` with the auto-configured asyncio backend. You can run the whole `tests/` directory or a single file.

Leave `conftest.py` out on purpose. `test_nt_manager.py`, `test_mcp_server.py`, `test_nt_recorder.py`, `test_debug_agent.py`, and `test_debug_tools.py` each duplicate the loopback server fixture. Keep that pattern if you add a new test module instead of introducing cross-module fixtures.

## Dependencies and env

- Keep dependency pins in `pyproject.toml` and `requirements.txt` in sync. `numpy` is optional and normalized only when installed.
- The server requires Python 3.11+, and the dev `.venv` runs Python 3.14. Run commands with `uv run`.
