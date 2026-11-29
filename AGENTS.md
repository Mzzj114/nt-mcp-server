# AGENTS.md

MCP server exposing FRC NetworkTables (NT4) to AI agents. Reads/writes/monitors a robot's network tables; primary target is a local RobotPy sim (`python -m robotpy sim` on `127.0.0.1:5810`).

## Run

```powershell
uv run nt-mcp-server          # stdio MCP server (equiv: python -m nt_mcp_server)
uv run nt-recorder --prefixes /SmartDashboard/ --output-dir recordings   # standalone CLI, not an MCP tool
```

Server runs on **stdio** — MCP clients (opencode) launch it via `opencode.jsonc` (`uv run nt-mcp-server`). It connects to `127.0.0.1:5810` by default. Live NT is optional; offline tools work without any connection.

## Architecture

Package `nt_mcp_server/` (4 modules, strict layering — each lower layer knows nothing about the one above):

- `__init__.py` — FastMCP `mcp` instance + all 16 tool definitions. **Imports no ntcore.** Tools delegate to the module-level `manager = NTManager()`. Sync tools (`nt_write_topics`, `nt_disconnect`, etc.) are plain functions; read tools are `async`.
- `nt_manager.py` — `NTManager`: pure NT4 client lifecycle + reads/writes/subscribe streams. No MCP/FastMCP imports. Lazy default instance via `ntcore.NetworkTableInstance.getDefault()`.
- `nt_recorder.py` — two unrelated pieces: the `nt-recorder` CLI (argparse `main`), and the **synchronous offline NDJSON reader API** (`list_recordings`, `get_history`, `subscribe_offline`, `get_windows`, `build_table`, `describe_window`, …; readers take `return_meta=True` to add `rows`/`total_rows`/`truncated`/`window`; `get_recording_info(include_activity=True)` adds per-topic timing) used by the offline MCP tools.
- `nt_types.py` — value normalization (`to_jsonable`), homogeneous-list classification, summaries. Pure, no connection state.

16 tools = 13 live + 3 offline (`nt_list_recordings`, `nt_get_recording_info`, `nt_query_recording`). The live tools include a nonblocking `nt_start_recording` / `nt_stop_recording` pair for human-controlled test windows. **Every live tool response carries a top-level `connected` flag; disconnected reads return `{"connected": false, "error": ...}` instead.**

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

## NT4 gotchas (cost real debugging time)

- An NT4 client only receives a topic/value once it has a matching subscription. `NTManager` keeps a topics-only subscription on `"/"` so the topic store stays populated; first `list_topics`/`get` after connect polls briefly for the server to announce topics. Don't assume topics exist before syncing.
- `NTManager.set` dispatches on Python type (bool before int). Writes to an already-typed topic warn on mismatch; `strict_type_check=True` refuses the write (`ok=False`). NT itself also refuses cross-type writes.
- Offline tools read from `NT_RECORDINGS_DIR` env var (default `./recordings`). Recordings are plain NDJSON: `{"time": float, "topic": str, "value": jsonable}` with an optional wall-clock `capture_time` on newer events (legacy lines lack it); filenames are Windows-safe (`nt-record-<YYYY-MM-DDTHHMMSSZ>.ndjson`). Never call reader functions on a recording an active `Recorder` is still writing.

## Tests

```powershell
uv run pytest tests/ -v
```

- Real **integration** tests, not mocks: each module starts an in-process `ntcore` NT4 server (`NetworkTableInstance.create()` + `startServer()`) publishing fixture topics on `127.0.0.1:5810`, then drives the tools as plain functions. They need a free port 5810 and take ~seconds (use module-scoped `mcp_synced` fixture so the client connects once).
- Async tests use `@pytest.mark.anyio` (asyncio backend, auto-configured). Run the whole `tests/` dir; a single file is fine too.
- **Deliberately no `conftest.py`** — the loopback fixture is duplicated in `test_nt_manager.py`, `test_mcp_server.py`, and `test_nt_recorder.py` on purpose. Keep that duplication if adding a new test module; don't introduce a shared conftest expecting cross-module fixtures.

## Dependencies / env

- Pinned: `fastmcp==3.4.7`, `pyntcore==2026.2.2` (`pyproject.toml` + `requirements.txt`). `numpy` is optional (only normalized when present).
- `requires-python = ">=3.10"`; dev `.venv` is Python 3.14. Use `uv run` for everything.
