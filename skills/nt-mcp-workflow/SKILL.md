---
name: nt-mcp-workflow
description: Use when investigating an FRC robot issue with the nt-mcp-server NetworkTables MCP server.
license: MIT
metadata:
  author: Randy Z
  version: "1.1.0"
---

# nt-mcp-workflow

Investigate FRC robot issues with the `nt` MCP server. The server speaks NT4 and works live against a running RobotPy sim or real robot, or offline against saved `.ndjson` recordings.

## When to use this skill

- Read, write, or watch NetworkTables values to diagnose robot behavior.
- Inspect a saved NT recording after a match or test run.
- Tune, debug, or analyze a subsystem from its telemetry.
- Start a recording now when the user plans to analyze the data with you later.
- Inspect live object state or run code on the robot through the debug channel when no topic exposes the answer.

## Choose the investigation mode

| Mode | Best for | See |
| --- | --- | --- |
| Live online | Focused, interactive issues like a wrong value, one subsystem, or real-time inputs. | `references/automated-workflow.md` |
| Offline recording | Broad or transient issues like whole-match forensics, post-event analysis, or a one-off glitch. | `references/replay-recording.md` |
| Capture telemetry | Saving a test window to disk for offline analysis without filling your context window. | `references/recording.md` |
| Live code run | Calling a method, inspecting a live object, or testing a small change without redeploying. | `references/automated-workflow.md` |

Mix modes freely when a problem sits between them.

## Capture telemetry

Offline analysis starts with a recording. Both capture paths write the same NDJSON format.

- **Standalone CLI.** `nt-recorder` runs outside the MCP server until you stop it or its timer expires. Use it for long runs, background captures, or recording before an agent connects. See `references/recording.md` for flags, detached Windows startup, and shutdown commands.
- **MCP recording tools.** `nt_start_recording` starts immediately and returns a handle. Run the test, then call `nt_stop_recording` to close the file and get a value-free receipt with `recording_id`, `path`, timing, `rows`, and `topic_count`. Discover topics with `nt_get_recording_info` and read values with `nt_query_recording` after stopping. Details are in `references/recording.md`.

For a short inline check, `nt_sample` returns summary stats by default, or bounded raw rows with `output="samples"`. The server exposes 20 tools. Both single and batch topic access go through `nt_read_topics` and `nt_write_topics`.

Read `references/analysis-gotchas.md` before drawing conclusions from a recording. Disabled windows, sampling aliasing, and silent assumptions about truncated data have caused real misdiagnoses.

## Live debug channel

Reach for `nt_debug_*` only when topics cannot answer the question.

- The behavior lives behind a method call rather than a published or subscribed topic.
- You need live object state such as `robot.driver.value` that no topic publishes.
- You want to test a small change without losing robot state to a redeploy.

Keep using `nt_write_topics` and `nt_read_topics` for existing `/SmartDashboard/MCP/*` inputs and normal telemetry. The debug tools require `debug_agent.py` deployed and enabled on the robot.

Run them in order: `nt_debug_status`, then `nt_debug_inspect`, then `nt_debug_run` or `nt_debug_logs`. `nt_debug_run` replaces hand-writing `/Debug/Cmd` by running Python and returning structured output. Everything runs in memory only and disappears when the robot process restarts.

Watch for these codes in `error`:

| Error | Meaning | Action |
| --- | --- | --- |
| `agent_not_installed` | No `/Debug/Beat` topic. The agent is missing or disabled. | Vendor `debug_agent.py`, wire it into `robot.py`, and redeploy. |
| `unauthorized` | Token is missing or does not match. | Match the robot token with `NT_DEBUG_TOKEN` in the MCP server environment. |
| `loop_stalled` | `Beat` snapshots matched and no `ActiveRequest` named this request. Cause is inconclusive. | Check for a retained `/Debug/Resp` matching the id to prove completion. `request_started` proves only entry, and status or logs are clues. Restart only after confirming the loop is stuck. |
| `still_running` | A matching `ActiveRequest` or a changed `Beat` appeared, with completion unknown. | Do not resend a `run`. Look for a retained `/Debug/Resp` matching the id. |
| `request_too_large` | The JSON request exceeded the 640 KB ceiling. | Shorten the code. Escaping quotes, backslashes, control characters, or non-ASCII text inflates the payload. |
| `invalid_response` | Retained `/Debug/Resp` was not a JSON object. | Treat this as a protocol fault, not a missing agent. No `hint` or `beat_*` fields appear. |

`busy` means another request is still running. Every debug tool checks the NT link first and returns `{"connected": false, "error": "NT server disconnected"}` when offline, so call `nt_connect` first. `not_connected` appears only during a connect or disconnect race. See `references/automated-workflow.md` for the full flow and limits.

## Other setup

Live connections to a real robot need a two-adapter network setup with static routing so your laptop keeps internet access. See `references/network-setup.md`.

If the user has not installed `nt-mcp-server` yet, see `references/installation.md`.
