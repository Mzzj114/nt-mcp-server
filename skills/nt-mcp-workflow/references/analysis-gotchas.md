# Analysis gotchas

We learned these lessons the hard way during the team-8326 MK4i swerve steering investigation. They come from real robot failures rather than generic NetworkTables docs, so check whether your robot behaves the same way.

## NDJSON recording shape

Each recording line is a JSON object:

```json
{"time": 1.234, "topic": "/SmartDashboard/Pose X", "value": 1.5}
```

- `time` is a float NT4 timestamp in seconds.
- `topic` is the full topic path including any prefix.
- `value` is any JSON-serializable bool, int, float, string, list, or dict.

Newer recordings also include a wall-clock `capture_time` field and a sibling `.meta.json` sidecar. The `.ndjson` file itself stays pure NDJSON with no headers or metadata rows.

## 1. Keys carry the `/SmartDashboard/` prefix

Calling `wpilib.SmartDashboard.putNumber("Pose X", 1.5)` publishes `/SmartDashboard/Pose X`, not `/Pose X`. The same applies to `putString`, `putBoolean`, and the rest of the SmartDashboard API.

Account for that prefix whenever you write prefix filters. `/SmartDashboard/` captures everything sent through SmartDashboard, while `/` matches every topic. During our investigation we first searched without the prefix and got empty results.

## 2. Disabled windows look like stalls

When a robot enters disabled mode, default commands stop running. Subsystem `stop()` methods zero motor outputs, and encoders freeze at their last reading while telemetry keeps streaming.

A segment with flat encoder readings and zero motor output is a disabled window, not a mechanical stall. Before concluding that wheels settled at some angle, verify that `Turn Output != 0`. If output is zero, the motor stopped trying to move and the encoder simply shows where `stop()` ran.

During the MK4i investigation, we misread a disabled window as steering stuck at a fixed angle. The encoder was frozen, not stalled.

## 3. Slow sampling aliases the control loop

The robot control loop runs at 50 Hz, a 20 ms period. Our recorder sampled at 20 Hz, a 50 ms period, catching roughly one of every 2.5 control cycles. Fast oscillations, quick corrections, and error sign flips get aliased into lower frequencies and distorted amplitudes.

Derivative checks break down under aliasing. A test like `sign(error) == sign(deltaEncoder)` can fail simply because the recorder missed the cycle where the sign flipped. Trust magnitude evidence, such as whether the encoder reaches the target at all, and travel evidence, such as whether the wheel sweeps a full revolution or bounces back.

During the MK4i investigation, sign-correlation checks contradicted each other until we switched to encoder range and direction of travel.

## 4. Both NT3 and NT4 ports may be open

FRC robots often run NT3 on port 1735 alongside NT4 on port 5810 for legacy dashboard support. Both `nt-mcp-server` and `nt-recorder` default to port 5810 and speak NT4. If you connect to a real robot and receive nothing, check that you targeted port 5810 instead of 1735.

## 5. Never read an active recording

The offline reader functions (`get_history`, `subscribe_offline`, `list_recordings`) have no writer detection. They open the file and read whatever is on disk. Reading while a `Recorder` still appends lines exposes half-written lines and a growing file, causing JSON parse errors or silently incomplete results.

The MCP tools `nt_get_recording_info` and `nt_query_recording` refuse recordings managed by the same MCP server, though they cannot detect an external CLI recorder. Always stop the recorder before reading its file. If you started a detached CLI recorder on Windows, run the stop command first.

We hit this directly during testing when an agent analyzed a live recording and got garbled data.

## 6. Truncation is explicit

Whenever a tool returns a subset of the matching data, the response says so:

- `truncated` is true when more data exists than the tool returned.
- `rows` is the number of rows returned.
- `total_rows` is the total number of matching rows in the recording when metadata is enabled.

Never treat a clipped series as the full story. If `truncated` is true, narrow your prefix, shorten the time window, or raise the row budget. During our investigation we treated a 500-row response as complete and missed the `truncated` flag right in front of us.
