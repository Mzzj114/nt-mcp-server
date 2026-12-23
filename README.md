# nt-mcp-server

[![Listed on mcpservers.org](https://mcpservers.org/badge.svg)](https://mcpservers.org/servers/mzzj114/nt-mcp-server)

> ### What is a MCP?
> 
> **The Model Context Protocol (MCP)** is a standard way for AI agents to use external tools and data. The concept is established by Anthropic researchers in the end of 2024.
> For more information, see [https://modelcontextprotocol.io/](https://modelcontextprotocol.io/).

This server exposes FIRST Robotics Competition (FRC) NetworkTables through MCP, so a coding agent can inspect telemetry, diagnose robot behavior, and test values without manually copying data between the robot, dashboards, and code.

It works with a local RobotPy simulation by default and can also connect to a real robot.

> ### How do I use AI while connecting to the Robot Wifi?
> 
> Obviously Robot Wifi doesn't provide Internet access, so you can't call LLM. The key is to use **TWO network adapters: one for the Robot Wifi, another for Internet access**. 
> The first network adapter is usually the one inside your device that you always use to go online. For the second one, your laptop may have a Ethernet port, you can therefore connect a Ethernet cable to the `DS` port of the robot radio. In other cases, you may want a USB-to-Ethernet adapter or a USB wireless network adapter.
> The connections should be ready to go now. Rarely you need to configure the routing table of your device to explicitly guide traffic targeting the robot IP to the correct network adapter.

## Register with an agent

The package can run directly from Git with `uvx`, so no checkout or pre-built virtual environment is required. Install [uv](https://docs.astral.sh/uv/) first, then use the setup for your agent.

### Codex

```powershell
codex mcp add nt -- uvx --from git+https://github.com/Mzzj114/nt-mcp-server.git nt-mcp-server
codex mcp list
```

### Claude Code

```powershell
claude mcp add --scope project nt -- uvx --from git+https://github.com/Mzzj114/nt-mcp-server.git nt-mcp-server
claude mcp list
```

### OpenCode

Add the server to the project's `opencode.jsonc`:

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "nt": {
      "type": "local",
      "command": [
        "uvx",
        "--from",
        "git+https://github.com/Mzzj114/nt-mcp-server.git",
        "nt-mcp-server"
      ],
      "enabled": true
    }
  }
}
```

Verify the connection with `opencode mcp list`.

## Tools

The server exposes 21 tools (18 live + 3 offline). Every live response includes a `connected` flag. Reads and writes have separate tools; four `nt_debug_*` tools talk to a robot-side agent instead of to topics (see [Live debug channel](#live-debug-channel)).

### Live tools

| Tool                    | Description                                                                                                                                                                                                                                                               |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `nt_connect`            | Connect to `127.0.0.1:5810`, `team_number` or `server_ip`/`server_port`. Disconnect before switching live targets. A timeout returns diagnostics and stops the failed attempt, so you can retry another target immediately. |
| `nt_disconnect`         | Stop the client, tear down persistent subscriptions and request active recordings to close.                                                                                                                                                                               |
| `nt_connection_info`    | Return connection state, remote peers, resolved target and package version.                                                                                                                                                                                               |
| `nt_read_topics`        | Read one or more exact `topics`. Returns `{connected, values: {topic: value}}`; unknown topics have null values.                                                                                                                                                          |
| `nt_wait_for_value`     | Wait for one exact `topic` for `timeout_seconds` (default 10, range `(0, 60]`). Set `match_value` for equality and/or `wait_for_change=True` to require a newer update. |
| `nt_get_topic_info`     | Return one topic's name, NT type and properties, or null if unknown. Like `nt_list_topics`, discovery needs a first published value; an uninitialized publisher can look absent. |
| `nt_write_topics`       | Publish an `updates` map, including a single-entry map. Returns per-topic `results` and `warnings`. `strict_type_check=True` refuses known type mismatches. Writes are not atomic.                                                                                        |
| `nt_list_topics`        | Discover live topic names with optional `prefix`, `regex` and `wildcard` filters.                                                                                                                                                                                         |
| `nt_sample`             | Observe selected updates for `duration` seconds (up to 60). Defaults to `output="summary"`; `output="samples"` returns timestamp/value rows. Returns `samples` keyed by topic, `rows`, `total_rows` and `truncated`.                                                      |
| `nt_start_subscription` | Start a persistent in-memory subscription and return its `subscription_id`. `buffer_size` bounds retained events; oldest events are discarded when full.                                                                                                                  |
| `nt_poll_subscription`  | Read buffered events; `clear=True` clears them after polling.                                                                                                                                                                                                             |
| `nt_stop_subscription`  | Stop the subscription and free its resources.                                                                                                                                                                                                                             |
| `nt_start_recording`    | Start an NDJSON recording and immediately return its `recording_id` and path for a human-controlled test window.                                                                                                                                                          |
| `nt_stop_recording`     | Close a recording and return a compact receipt with timing, row count, topic names and truncation flags, without sample values.                                                                                                                                           |
| `nt_debug_status`       | Probe the robot-side debug agent: version, robot class/module, driver-station mode, loop count, last loop time, token requirement. Token-exempt; call it first.                                                                                      |
| `nt_debug_run`          | Execute Python in the agent's persistent namespace. Returns `result_repr`, captured `stdout`/`stderr`, `exception` and optionally drained `logs`. Replaces hand-written command topics.                                                                                   |
| `nt_debug_inspect`      | Describe a live object in that namespace: `repr`, qualified type, and for callables signature and doc; `members=True` also lists public attribute names.                                                                                                                 |
| `nt_debug_logs`         | Read the agent's ring of captured output and swallowed exceptions. `since` is a sequence cursor; `clear=True` empties the whole ring, including records that `limit` did not return.                                                                                     |

Live sampling, subscriptions, recordings and recording queries share `prefixes`, exact `topics`, `regex` and `wildcard` selectors. Entries within a list are ORed; different selector kinds are ANDed. At least one selector is required for inline sampling, subscriptions and queries; `nt_start_recording` with no selectors captures every topic. A bare `prefixes=["/"]` is allowed for recordings, but refused for inline sampling and recording queries unless another selector narrows it.

`nt_sample` blocks for its fixed window and returns inline results. For an interactive test, call `nt_start_recording`, perform the test, then call `nt_stop_recording`. Use the returned ID for offline analysis after the file closes.

### Live debug channel

Four tools drive a small agent on the robot. The agent is one file, `debug_agent.py`, vendored into the robot project root and deployed like any other source file:

```powershell
uv run nt-debug-install --project <robot project>
```

Commit the generated file and wire it in `robot.py`. `periodic()` is what services requests — without it the agent never answers, `nt_debug_status` reports `agent_not_installed` and every tool times out. The installer prints these lines and where they go:

```python
from debug_agent import DebugAgent

# last line of robotInit():
self.debug = DebugAgent(self)

# last line of robotPeriodic():
self.debug.periodic()
```

**Test-only, off by default in competition builds.** This channel executes arbitrary Python on the robot. Do not enable it on a competition robot: construct `DebugAgent(self, enabled=False)` there, which installs no guards, publishes no `/Debug/*` topics and makes `periodic()` return immediately. `swallow=False` makes the runtime guard record and re-raise an exception instead of swallowing it. Configure a token for any non-competition use: pass it to `DebugAgent(self, token=...)` and set the same `NT_DEBUG_TOKEN` in the MCP server's environment before it starts. The token is the only access control, and only `nt_debug_status` is exempt.

Deploy normally (`python -m robotpy deploy`). `nt-debug-install --check` exits non-zero when the project copy drifts from the shipped agent.

The debug loop is four steps:

1. **Deploy.** Vendor the agent, wire it into `robot.py`, and deploy. The agent answers on `/Debug/*`, reports the request it is handling on `/Debug/ActiveRequest`, and advances `/Debug/Beat` every loop.
2. **Observe.** `nt_debug_status` confirms the agent is present, reports the robot class/module and loop count, and says whether the other debug tools need a token.
3. **Verify.** `nt_debug_run(code="robot.driver.value")` executes code and returns a structured result; `nt_debug_logs` shows exceptions the runtime guard swallowed in robot code. `nt_debug_inspect` confirms an object or method before you call it. `nt_debug_run` replaces writing a command to `/Debug/Cmd` by hand: you get the result, output and exception in one response instead of adding a one-shot command topic to the robot.
4. **Edit, redeploy.** The channel changes nothing on disk, so make the permanent edit on the laptop and deploy normally. Restarting the process resets every in-memory effect.

Limits to keep in mind:

- **`nt_debug_inspect` has no timeout.** It resolves and `repr`s live objects on the robot loop thread, so a blocking `__repr__` or `__getattr__` stalls the loop. Inspect plain data first.
- **A frozen `Beat` is inconclusive.** Executing a request blocks the same thread that advances `/Debug/Beat`, so `loop_stalled` (the historical code name) can also mean a long op. A retained `/Debug/ActiveRequest` that names your request proves handling began — not that it will finish or that it is still executing; the failure reports the boolean `request_started` and never echoes the marker's raw value. A different or absent marker (older agents) is only an observation. A retained `/Debug/Resp` matching the id is completion; `request_started` only proves entry, `nt_debug_status` measures loop liveness (not a specific request) and logs are only clues. Do not resend a `run` merely because a wait expired, and restart only after confirming the loop is stuck.

### Read value metadata

`nt_read_topics(topics=["/limelight/tv", "/missing"], include_metadata=True)` adds a
`metadata` map alongside the existing `values` map. Omitting the flag (or
passing `False`) preserves the compact `{connected, values}` response.

```json
{
  "connected": true,
  "values": {"/limelight/tv": 0.0, "/missing": null},
  "metadata": {
    "/limelight/tv": {
      "type": "double",
      "valid": true,
      "local_time_us": 123456789,
      "server_time_us": 987654321
    },
    "/missing": {
      "type": null,
      "valid": false,
      "local_time_us": null,
      "server_time_us": null
    }
  }
}
```

Every requested topic appears in both maps. `type` is the NT value's storage
type, preserving `int` versus `double`, `float`, and array types such as
`int[]` and `double[]`; it is not inferred from the JSON value. Custom topic
type labels (such as `json` or struct schemas) and properties are available
through `nt_get_topic_info`. `valid` describes the NT value before JSON
normalization: decoded structs retain `type: "raw"`.
Missing/unassigned values have `valid: false` and null
value, type and timestamps, including advertised topics with no value yet.
Disconnected reads retain `{connected: false, error: ...}` with either flag.

Reads, waits, sampling, subscriptions and recordings decode `struct:Name`
and `struct:Name[]` from `/.schema/struct:Name` into JSON objects and arrays,
including nested fields. For example, a `Translation2d` can produce
`{"x":1.5,"y":2.0}`. Opaque buffers and failed decodes produce markers such as
`{"type_str":"struct:Pose2d","byte_length":24,"reason":"missing_schema"}`.
Other reasons are `unsupported_type`, `invalid_schema` and `invalid_payload`.
Later values can decode once the schema arrives. Recordings store the JSON
value or marker only; old `null` samples remain unchanged. Struct writes
are unsupported.

Both timestamps are integer **microseconds** for the pinned pyntcore version.
`local_time_us` is the value creation/update timestamp in this client's NT
clock domain (`nt::Now()`); `server_time_us` is that timestamp in the NT
server's clock domain. Neither should be assumed to be Unix/wall-clock time
or robot FPGA time. Nonpositive NT timestamps (including unknown server
time), and the pinned library's server-time placeholder `1` for locally
created values, are returned as `null`, even when the value is valid. Comparing to a
robot-side clock may require robot-side instrumentation. See the
[NT Value implementation](https://github.com/wpilibsuite/allwpilib/blob/v2026.2.2/ntcore/src/main/native/include/networktables/NetworkTableValue.h)
and the installed `ntcore._now()` documentation for the NT clock time base.

Each topic's value, type, validity and timestamps come from one atomic NT
value snapshot. The batch reads topics sequentially; it is **not an atomic
snapshot across topics**. These are cached current values and do not wait
for a fresh publication. A timestamp provides evidence of a value update;
it does not acknowledge execution of a command sent through another topic.

### Offline recording tools

| Tool                    | Description                                                                                                                                                                                                                                                                                                                      |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `nt_list_recordings`    | List available files, newest first, with file metadata, capture timing and the recording `label` when present.                                                                                                                                                                                                                   |
| `nt_get_recording_info` | Return capture duration, NT event span, sample count, file metadata and a sorted topic list. `prefix`, `regex` and `wildcard` filter topic discovery; `topic_limit` defaults to 100 (maximum 1000). `topic_count` describes the whole file; `matching_topic_count`, `topics_returned` and `topics_truncated` describe discovery. `include_activity=True` adds per-topic `first_time`, `last_time`, `effective_hz`, `max_gap_seconds` and `last_change_age_seconds`. |
| `nt_query_recording`    | Query selected topics. Returns `{recording_id, window, topics, rows, total_rows, truncated}`. Outputs: `samples`, `summary`, `windows` (contiguous activity intervals) and `table` (one common time grid). Supports `start` (inclusive), `end` (exclusive), `last_seconds`, `sample_interval` and `time_basis="event"|"capture"`. |

The offline directory defaults to `NT_RECORDINGS_DIR` or `./recordings`; `output_dir` overrides it. Omitting `recording_id` selects the most recently modified recording. Queries return the resolved ID. The MCP tools refuse to inspect a recording still being written by this server; a separate CLI recorder must also be stopped before analysis.

For one topic's history:

```python
nt_query_recording(
    topics=["/SmartDashboard/Swerve/Pose X"],
    recording_id="nt-record-...ndjson",
    last_seconds=5,
    output="summary",
)
```

Topic budgets are shared round-robin, preserving order within each topic.
Summaries use the retained rows before applying the character ceiling. If
whole summaries must be omitted, `topics_truncated: true` and `topics_dropped`
report the reduction. `rows` counts only events represented in the response.

Inline sampling and offline queries are bounded by per-topic `limit`, total `max_rows` (default 5000, maximum 5000) and a 60,000-character ceiling. Summary statistics describe retained rows and include `std`, `span_seconds`, `effective_hz` and `max_gap_seconds`; `rows` / `total_rows` / `truncated` report reduction explicitly. For offline `samples`/`summary`, `total_rows` counts matching events before limits and decimation; `windows` counts pre-clip windows and `table` counts pre-clip grid rows. `table` mode reads every source sample in the window (per-topic `limit` does not cap its source data) and trims `columns` with `columns_truncated` if long topic names would exceed the character ceiling. Live `total_rows` counts events after sampling/change filters and before output clipping.

`nt_query_recording` and `nt_get_recording_info` default to `time_basis="capture"` when the sidecar declares per-event `capture_time`. This clock accepts ISO-8601 or `+12.5s` bounds relative to capture start. To use NT last-change timestamps, specify `time_basis="event"` (the legacy default). Every query echoes the resolved `window`, including the data bounds and capture timestamps. `output="windows"` splits a topic's activity when the quiet gap exceeds `window_gap_seconds`; `output="table"` resamples on `table_interval_seconds` and only reuses a topic value within `table_max_gap_seconds`.

Each new recording has a sibling `.meta.json` sidecar. `capture_duration_seconds` measures capture time; `event_span_seconds` measures the range of NT last-change timestamps, including older immediate values. New NDJSON events also carry a wall-clock `capture_time`. Legacy files without sidecars report `duration_source="event_span"` and support only `time_basis="event"`.

Initial snapshots carry `immediate: true` in NDJSON and sample queries. This covers NT immediate events and a topic's first update if its local NT timestamp predates the subscription. Capture-time `include_activity=True` skips these snapshots; a retained-only topic remains discoverable with `count: 0`. Event-time activity includes them. Older untagged files retain all samples in activity.

`nt_start_recording` defaults to `max_bytes=104857600` (100 MiB of UTF-8 NDJSON, excluding the sidecar) and no row cap. Optionally set `max_rows` from 1 to 1,000,000. Capture stops at a limit or before a line would exceed it. An oversized first event leaves an empty file. The server logs the stop and sends a one-time `recording_warning` on the next MCP tool response (extra text for list results). Check `truncated`, `stop_reason` (`max_bytes` or `max_rows`) and `bytes_written` on the receipt. The sidecar also stores both limits and the optional `label`.

The `nt-recorder` CLI remains available independently of MCP, including `--team N` for robot address lookup. Recordings are local to the server host; no robot-side changes are needed.

## Development

- Python 3.14.0 venv in `.venv`; deps installed from `requirements.txt` (`fastmcp==3.4.7`, `pyntcore==2026.2.2`).
- Tests: `uv run --with pytest pytest tests/ -v` (`pytest` is not a project dependency)

To run the mcp server by yourself from a local checkout, start the stdio MCP server with:

```powershell
uv run nt-mcp-server
```

Equivalent Python entry point:

```powershell
python -m nt_mcp_server
```

For RobotPy simulation, start the simulator from the robot project:

```powershell
python -m robotpy sim
```

Then use `nt_connect` with its defaults to connect to `127.0.0.1:5810`.

For example, `nt_wait_for_value(topic="/limelight/tv", match_value=1, wait_for_change=True)`
waits for a new matching update. Check `found`: a timeout still reports the last
observed `value`, `topic`, `time_us` and `elapsed_seconds`. With no observation,
`value` is null and `time_us` is zero. Timestamps use the client's local NT clock
in microseconds, independent of wall-clock and robot FPGA time.

NT4 deduplicates consecutive identical writes. For repeated triggers, vary the
value so subscribers see a change. An update or timestamp alone does not
acknowledge command execution.

For a real robot, connect the development machine to the robot network and call `nt_connect` with `team_number`. If the agent also needs Internet access, use separate network adapters—for example, Wi-Fi for Internet and Ethernet or a USB network adapter for the robot—and configure routing if needed.

## Release notes

### Unreleased — recording ergonomics

- `nt_start_recording` without selectors records every topic. The file size cap replaces the 5,000-row default. Remove `idle_stop_seconds` from calls and use `nt_stop_recording` to end a test.
- Reads and recordings decode WPILib structs. Recording queries and activity use capture time when available.
- `nt_get_recording_info(include_activity=True)` reports per-topic `first_time`, `last_time`, `span_seconds`, `mean_interval_seconds`, `effective_hz`, `max_gap_seconds` and `last_change_age_seconds`.
- `nt_query_recording` adds `output="windows"` and `output="table"`, `time_basis="event"|"capture"`, ISO-8601/`+seconds` bounds, and echoes the resolved `window`.
- New recordings write per-event `capture_time`; summaries add `std`, `span_seconds`, `effective_hz` and `max_gap_seconds`.

### 0.3.0 — consolidated tool surface

The exposed MCP surface changes from 20 to 16 tools. Restart the MCP server/client to refresh tool discovery. These are breaking name and argument changes:

| Previous call                                          | Replacement                                                                           |
| ------------------------------------------------------ | ------------------------------------------------------------------------------------- |
| `nt_get(topic)` / `nt_get_multiple(topics)`            | `nt_read_topics(topics=[...])`; values are always keyed by topic                      |
| `nt_set(topic, value)` / `nt_set_multiple(updates)`    | `nt_write_topics(updates={topic: value})`; results/warnings are always keyed by topic |
| `nt_get_info(topic)`                                   | `nt_get_topic_info(topic)`                                                            |
| `nt_subscribe(output="summary")` or `output="samples"` | `nt_sample(output=...)`; defaults to summary and has no file mode                     |
| `nt_subscribe(output="file")`                          | `nt_start_recording(...)`, then `nt_stop_recording(recording_id)`                     |
| `nt_get_history(topic, ...)`                           | `nt_query_recording(topics=[topic], ...)`; read `topics[topic]`                       |
| `nt_subscribe_offline(format=...)`                     | `nt_query_recording(output=...)`                                                      |
| `nt_list_topics_offline(...)`                          | `nt_get_recording_info(...)`; read `topics` and discovery counts                      |

Schemas describe every parameter and enforce output enums, absolute topic names, non-empty batches, positive sampling intervals, row budgets, port ranges and filename-only recording IDs. Offline reader functions in `nt_recorder` retain their Python API.

### 0.2.0 — breaking changes

- **`nt_subscribe` output rework:** the `format` parameter was removed and replaced by `output`, which defaults to `"file"`. Callers that passed `format=` must switch to `output=`. In `"file"` mode the response is a compact receipt (recording path, row count, topic list) with no sample values; inline modes (`"summary"`, `"samples"`) are bounded by `limit`, `max_rows`, and a 60,000-character ceiling.
- **Offline tools return receipts:** `nt_get_history` now includes `rows` / `total_rows` / `truncated`; `nt_subscribe_offline` returns `{recording_id, topics, rows, total_rows, truncated}`. Clipping is never silent.
- **`nt_connect` target guards:** an ambiguous target (both `team_number` and a non-default `server_ip`) is rejected before any state change, and re-targeting a running client is refused — call `nt_disconnect` first.
- **`nt_connection_info` gained `target` and `version`:** `target` is the resolved connect target (`null` before the first connect); `version` is the installed package version.

## License

This project is under MIT License.
