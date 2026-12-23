# AGENTS.md

This repo is an MCP server that gives AI agents access to FRC NetworkTables over NT4. It reads, writes, and monitors robot telemetry. The primary target is a local RobotPy sim running `python -m robotpy sim` on `127.0.0.1:5810`.

## Run

```powershell
uv run nt-mcp-server          # stdio MCP server, equivalent to python -m nt_mcp_server
uv run nt-recorder --prefixes /SmartDashboard/ --output-dir recordings   # standalone CLI, not an MCP tool
```

The server speaks stdio. MCP clients such as opencode launch it through `opencode.jsonc` with `uv run nt-mcp-server`. It defaults to `127.0.0.1:5810`. Live NT is optional, and the offline tools work with no connection.

## Architecture

Keep the 7 modules under `nt_mcp_server/` strictly layered. Lower modules know nothing about the layers above them.

- `__init__.py` owns the FastMCP `mcp` instance and all 20 tools. Never import `ntcore` here. Tools call the module-level `manager = NTManager()`, and the debug tools wrap it in `DebugClient(manager)`. Sync tools like `nt_write_topics` and `nt_disconnect` are plain functions. Read tools are `async`.
- `nt_manager.py` defines `NTManager` for NT4 client lifecycle, reads, writes, and subscribe streams. It never imports FastMCP and creates the default instance lazily through `ntcore.NetworkTableInstance.getDefault()`.
- `nt_recorder.py` holds two separate pieces. One is the `nt-recorder` argparse CLI. The other is the synchronous offline NDJSON reader API (`list_recordings`, `get_history`, `subscribe_offline`, `get_windows`, `build_table`, `describe_window`, `get_recording_info`) that backs the offline MCP tools. Readers accept `return_meta=True` to add `rows`, `total_rows`, `truncated`, and `window`. Passing `include_activity=True` to `get_recording_info` adds per-topic timing.
- `nt_types.py` handles pure value normalization via `to_jsonable`, homogeneous-list classification, and summaries with no connection state.
- `nt_debug.py` implements `DebugClient`, the client half of the robot debug protocol. It mints process-unique request ids, correlates `/Debug/Req` and `/Debug/Resp`, and runs timeout diagnosis using `Beat` and `ActiveRequest`. It imports `NTManager` and never imports FastMCP.
- `debug_agent.py` is the robot-side `DebugAgent` that `nt-debug-install` copies into robot projects. It handles one request per `periodic()`, runs Python, and keeps the runtime log ring. It imports only the standard library and `ntcore`, never `nt_mcp_server`.
- `debug_install.py` is the `nt-debug-install` CLI. It copies `debug_agent.py` into a robot project root and checks for drift with `--check`.

## Tool contracts

The server exposes 20 tools, 17 live and 3 offline (`nt_list_recordings`, `nt_get_recording_info`, `nt_query_recording`). Every live tool response includes a top-level `connected` boolean. Disconnected reads return `{"connected": false, "error": ...}`.

### Reads, writes, and connections

`nt_connect` accepts one target, either `team_number` or `server_ip` and `server_port`. Passing `team_number` alongside a non-default `server_ip` fails before changing state. Calling `nt_connect` against a different target while already running also fails; call `nt_disconnect` first. `nt_connect` and `nt_connection_info` both report the resolved `target`. We have not yet verified the `team_number` pyntcore address list on real hardware.

`nt_read_topics(topics=[...])` handles single and batch reads. Passing `include_metadata=True` adds a per-topic `metadata` map (`type`, `valid`, `local_time_us`, `server_time_us`) alongside `values`. The manager pulls both maps from one atomic NT `Value` snapshot per topic, though a batch reads topics sequentially. `type` is the NT storage type like `int`, `double`, or `int[]`, never guessed from JSON. Invalid values set type and timestamps to null. Timestamps are integer microseconds in the client and server NT clock domains, not wall-clock or FPGA time, and they do not confirm command acknowledgment. Nonpositive timestamps and pyntcore's local-value placeholder `1` become null. Default and disconnected read shapes stay unchanged.

`nt_write_topics(updates={...})` handles single and batch writes, returning per-topic results and warnings. Writes are not atomic. `nt_get_topic_info` returns a topic's type and properties.

### Selectors and bounded output

Live sampling, persistent subscriptions, nonblocking recordings, and `nt_query_recording` share four topic selectors, `prefixes`, exact `topics`, `regex`, and `wildcard`. Entries inside `prefixes` or `topics` OR together, and different selector kinds AND together. Inline sampling, subscriptions, and offline queries require at least one selector. `nt_start_recording` records every topic when given no selectors. Bare `"/"` stays forbidden for inline and offline sample reads unless paired with a narrowing selector. MCP tool schemas constrain parameters with `Field` descriptions and `Literal` output modes.

`nt_sample` watches a fixed window up to 60 seconds and defaults to `output="summary"`. Passing `output="samples"` returns per-topic rows. Both `nt_sample` and `nt_query_recording` enforce per-topic `limit`, total `max_rows` capped at 5000 by default and maximum, and a 60,000-character serialized ceiling. Every response reports `rows`, `total_rows`, and `truncated`, including summary mode. Summary stats cover retained rows and include `std`, `span_seconds`, `effective_hz`, `max_gap_seconds`, `first_time`, and `max_time`.

`nt_query_recording` adds two extra modes:

- `output="windows"` groups contiguous activity intervals split by `window_gap_seconds`. `total_rows` counts windows before per-topic `limit` clipping, so clipping stays visible.
- `output="table"` resamples topics onto a common grid spaced by `table_interval_seconds`, reusing a value only within `table_max_gap_seconds`. Table mode reads every source sample in the window without applying per-topic `limit` to source data, counts grid rows in `rows` and `total_rows`, and trims `columns` with `columns_truncated` if long names would break the 60,000-character ceiling.

`nt_get_recording_info` supports filtered topic discovery via `prefix`, `regex`, `wildcard`, and `topic_limit`, reporting `matching_topic_count`, `topics_returned`, and `topics_truncated`. `topic_count` still counts every topic in the file. Setting `include_activity=True` adds `first_time`, `last_time`, `span_seconds`, `mean_interval_seconds`, `effective_hz`, `max_gap_seconds`, and `last_change_age_seconds` for that same bounded topic list.

### Recordings and sidecars

File capture uses the nonblocking `nt_start_recording` and `nt_stop_recording` pair for human-controlled test windows. Stopping returns a compact receipt with no sample values. A task done-callback reaps finished or auto-stopped recorders and holds their receipts or capture errors in a small bounded cache so a late stop still reports the outcome. Offline queries resolve and return the actual recording id and refuse any active file managed by this server.

Every new recording writes a sibling `.meta.json` sidecar. The recorder measures `capture_duration_seconds` from its wall clock, and receipt `duration_seconds` uses that value. `event_span_seconds` spans NT last-change timestamps and can run longer because immediate values may predate capture. Legacy recordings without a sidecar fall back to event span and report `duration_source="event_span"` from `nt_get_recording_info`. New NDJSON events also carry wall-clock `capture_time`, which unlocks `time_basis="capture"` queries with ISO-8601 or `+seconds` bounds. Every query echoes its resolved `window`. Legacy files allow only `time_basis="event"`. The sidecar also persists optional `label`, `idle_stop_seconds`, `idle_stopped`, and `last_activity_age_seconds`, and the receipt, listing, and info tools return them.

## Debug channel

Four live tools talk to the robot-side debug agent: `nt_debug_status`, `nt_debug_run`, `nt_debug_inspect`, and `nt_debug_logs`. Vendor `debug_agent.py` into a robot project with `uv run nt-debug-install --project <robot project>`. Construct `DebugAgent(self)` as the last line of `robotInit()` and call `self.debug.periodic()` at the end of `robotPeriodic()`. That call services requests, and the runtime guard also services one if `robotPeriodic` raises before reaching it. The agent exchanges JSON over `/Debug/Req` and `/Debug/Resp`, holds the active id in `/Debug/ActiveRequest` on newer agents while handling a request, and advances `/Debug/Beat` and `/Debug/LoopMs` once per loop.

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

- `pyproject.toml` and `requirements.txt` pin `fastmcp==3.4.7` and `pyntcore==2026.2.2`. `numpy` is optional and normalized only when installed.
- Python requirement is `>=3.10`, and the dev `.venv` runs Python 3.14. Run commands with `uv run`.
