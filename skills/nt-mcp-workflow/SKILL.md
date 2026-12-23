---
name: nt-mcp-workflow
description: Use when investigating an FRC robot issue with the nt-mcp-server NetworkTables MCP server.
license: MIT
metadata:
  author: Randy Z
  version: "1.1.0"
---

# nt-mcp-workflow

Investigate an FRC robot issue using the `nt` (NetworkTables) MCP server. The server speaks NT4 and works both **live** (connected to a running RobotPy sim or real robot) and **offline** (replaying a saved `.ndjson` recording).

## When to use this skill

- You need to read, write, or monitor NetworkTables values to diagnose robot behavior.
- You have a saved NT recording and need to inspect what happened after the fact.
- The user asks you to tune, debug, or analyze a robot subsystem through telemetry.
- The user asks you to start listening and implies that later you will analyze results with the user.
- The behavior is behind code, not telemetry, and you need to inspect or change it on the running robot (live debug channel).

## Choose the investigation mode

| Mode                  | Best for                                                                                                          | See                                |
| --------------------- | ----------------------------------------------------------------------------------------------------------------- | ---------------------------------- |
| **Live online**       | A focused, interactive issue (wrong value, single subsystem, real-time inputs).                                   | `references/automated-workflow.md` |
| **Offline recording** | A broad or transient issue (whole-match forensics, post-event analysis, unreproducible glitch).                   | `references/replay-recording.md`   |
| **Capture telemetry** | You need a recording of what happened — to feed offline analysis or to keep a capture window out of your context. | `references/recording.md`          |
| **Live code run**     | The answer is not on a topic: call a method, inspect an object, or execute code without a redeploy.              | `references/automated-workflow.md` |

If neither mode is a perfect fit, use whichever tools best answer the user's question.

## Capture telemetry

Offline analysis needs a recording. Two ways to produce one, both writing the same NDJSON format:

- `nt-recorder` CLI — a standalone process that records until stopped; best for long captures, background recording, or capturing before the agent connects. See `references/recording.md` for flags, detached startup on Windows, and shutdown.
- `nt_start_recording` / `nt_stop_recording` — start immediately, perform the test, then stop to close the file and receive a compact receipt (`recording_id`, `path`, timing, `rows`, `topic_count`, ...) with no sample values. Discover topics with `nt_get_recording_info` and query values with `nt_query_recording` after stopping. Also covered in `references/recording.md`.

For a brief inline observation, `nt_sample` returns summary statistics by default, or bounded raw rows with `output="samples"`. Use `nt_wait_for_value` for a single topic condition with an optional `match_value` or `wait_for_change=True`. The server exposes 21 tools; single and batch access both use `nt_read_topics` / `nt_write_topics`.

Before drawing conclusions from any recording, read `references/analysis-gotchas.md` — the disabled-window, sampling-aliasing, and truncation traps are documented there and have caused real misdiagnoses.

## Live debug channel

Reach for `nt_debug_*` instead of topic tools only when topics cannot answer the question:

- The behavior is behind a method call, not a value the robot publishes or consumes.
- You need live object state (`robot.driver.value`) that no topic exposes.
- A small code change must be tested without losing the robot state a redeploy would reset.

For setting an existing `/SmartDashboard/MCP/*` input or reading published telemetry, stay with `nt_write_topics` / `nt_read_topics`. The debug tools require `debug_agent.py` deployed and enabled on the robot.

Order: `nt_debug_status` -> `nt_debug_inspect` -> `nt_debug_run` / `nt_debug_logs`. `nt_debug_run` replaces writing `/Debug/Cmd` by hand: it executes code and returns a structured result. The code runs in memory only and dies with the robot process.

Failure vocabulary to recognise in `error`:

| Error                 | Meaning                                                      | Action                                                                      |
| --------------------- | ------------------------------------------------------------ | --------------------------------------------------------------------------- |
| `agent_not_installed` | No `/Debug/Beat`; the agent is absent or disabled.           | Vendor `debug_agent.py`, wire it into `robot.py`, redeploy.                 |
| `unauthorized`        | Token missing or different.                                  | Make the robot token and the MCP server's `NT_DEBUG_TOKEN` match.           |
| `loop_stalled`        | `Beat` snapshots equal and no `ActiveRequest` named the request; inconclusive. | A retained `/Debug/Resp` matching the id is completion; `request_started` only proves entry; status/logs are clues. Restart only after confirming the loop is stuck. |
| `still_running`       | A matching `ActiveRequest` (entry) or changed `Beat`; completion unknown. | Do not resend a `run`; a retained `/Debug/Resp` matching the id is completion. |
| `request_too_large`   | The JSON request exceeded the 640 KB transport ceiling.      | Shorten the code: escaping quotes, backslashes, control characters or non-ASCII text inflates the payload. |
| `invalid_response`    | A retained `/Debug/Resp` value was not a JSON object.        | Protocol fault, not an absent agent; no `hint`/`beat_*` fields are present. |

`busy` means another request is executing. Every debug tool checks the connection first: when the NT client is not connected they return `{"connected": false, "error": "NT server disconnected"}`, so call `nt_connect` in that case. The `not_connected` code itself appears only in a connect/disconnect race. See `references/automated-workflow.md` for the full workflow and limits.

## Other

Connecting live to a **real robot** (rather than the sim) requires a two-adapter network setup with static routing. If you encountered relevant problems, see `references/network-setup.md`.

If the nt mcp server is not installed and the user want to install it, see `references/installation.md`
