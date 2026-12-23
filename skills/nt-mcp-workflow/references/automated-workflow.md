# Automated live workflow

Use this workflow for focused, interactive debugging where you control the robot or sim over NetworkTables in real time. Good fits include tuning a PID, checking a sensor reading, or driving one subsystem through a test routine.

## 1. Discover the telemetry

Search the robot codebase for `SmartDashboard`, `NetworkTables`, and `Field2d` to see what topics the code already publishes or reads. Typical targets include:

- `subsystems/swerve_drive.py` publishing `/SmartDashboard/Swerve/Pose X`, `/SmartDashboard/Swerve/Pose Y`, `/SmartDashboard/Swerve/Pose Theta`, and a `Field2d` at `/SmartDashboard/Field`.
- Subsystems publishing encoder counts, voltages, setpoints, and motor currents.

If existing telemetry does not expose or control what you need, cut a dedicated testing branch and add temporary topics:

- **Read-only diagnostics.** Add `putNumber`, `putBoolean`, or `putStringArray` calls to expose internal state.
- **Writable controls.** Add inputs under a `/MCP` prefix, such as `/SmartDashboard/MCP/testArm/targetAngle` or `/SmartDashboard/MCP/testMotor/run`, so test controls stay separate from production telemetry.

## 2. Bring up the NT source

- **RobotPy sim.** Launch it detached so it never blocks your tool calls. In PowerShell, use `Start-Process`:

  ```powershell
  .venv\Scripts\activate
  Start-Process -FilePath "python" -ArgumentList "-m", "robotpy", "sim" `
      -WorkingDirectory "D:\Program\Hardware\try-robotpy"
  ```

- **Real robot.** Have the user connect ethernet or Wi-Fi to the roboRIO while a second adapter keeps internet access. See `references/network-setup.md` for two-adapter routing. Confirm the team number or IP before connecting.

Give the sim or robot a few seconds to boot before connecting.

## 3. Connect and inspect

1. Call `nt_connect` to start the NT4 client. It defaults to `127.0.0.1:5810` for the local sim.
2. Call `nt_connection_info` to confirm the remote IP and active connection.
3. Call `nt_list_topics` to see published topics, optionally filtered by `prefix`.
4. Call `nt_get_topic_info` before writing so you know the exact NT type such as `double`, `string`, or `double[]`.
5. Call `nt_read_topics(topics=[...])` to read one or more current values, keyed by topic name.

## 4. Drive and observe

1. Call `nt_write_topics(updates={...})` to publish inputs like a `/SmartDashboard/MCP/*` setpoint.
2. Call `nt_sample` to watch telemetry for a fixed window up to 60 seconds. It defaults to `output="summary"`, returning stats over retained samples, while `output="samples"` returns raw timestamp and value rows under `samples`, keyed by topic.
   - `limit` caps retained samples per topic, defaulting to no per-topic cap. `max_rows` caps total rows at 5000 by default and maximum.
   - Both modes obey a 60,000-character ceiling and report any clipping via `rows`, `total_rows`, and `truncated`.
   - Select topics with `prefixes`, exact `topics`, `regex`, or `wildcard`. Entries inside one list OR together, and different selector kinds AND together. Bare `"/"` requires a narrowing selector.
   - `sample_interval` decimates events, and `change_only` skips small numeric changes or unchanged non-numeric values.
   - Example: `nt_sample(topics=["/SmartDashboard/Swerve/Pose X"], duration=3, sample_interval=0.5)`.

   For a human-controlled test, call `nt_start_recording` to return immediately, run the test, then call `nt_stop_recording(recording_id)` to close the file and get a receipt. Analyze the saved file with `nt_get_recording_info` and `nt_query_recording`. See `references/recording.md`.

   For repeated live checks, open a bounded buffer with `nt_start_subscription`, read it with `nt_poll_subscription`, and close it with `nt_stop_subscription`.

3. Call `nt_disconnect` when you finish.

## 5. Use the debug channel when topics are not enough

`nt_write_topics` can touch only topics the robot already reads, and `nt_read_topics` sees only topics it already publishes. Switch to `nt_debug_*` when:

- the behavior sits behind a method call instead of a topic,
- you need live object state that no topic publishes, or
- you want to test an experimental change without losing robot state to a redeploy.

Keep using topic tools for `/SmartDashboard/MCP/*` inputs and published telemetry. The debug channel requires `debug_agent.py` deployed and enabled on the robot. If it is missing, `nt_debug_status` returns `agent_not_installed`.

1. Call `nt_debug_status` to check whether the agent is running, `/Debug/Beat` is advancing, and a token is needed. This op is token-exempt, so it answers even when other debug ops fail auth.
2. Call `nt_debug_inspect(target="robot.driver", members=True)` to verify the API and signature before calling anything.
3. Call `nt_debug_run(code="...")` to run Python in the agent's persistent namespace and read `result_repr`, `stdout`, `stderr`, `exception`, and drained `logs`. This replaces writing `/Debug/Cmd` manually. Follow up with `nt_debug_logs` to inspect exceptions the runtime guard swallowed.
4. Make the real edit on the laptop and redeploy. The debug channel changes nothing on disk, so restarting the robot wipes every in-memory change.

### Failure vocabulary

| `error` | Meaning | What to do |
| --- | --- | --- |
| `agent_not_installed` | No `/Debug/Beat` topic. Agent is absent or disabled. | Vendor `debug_agent.py`, wire it into `robot.py`, and redeploy. |
| `unauthorized` | Token is missing or mismatched. | Match the robot token with `NT_DEBUG_TOKEN` in the MCP server environment. |
| `loop_stalled` | `Beat` snapshots matched and no `ActiveRequest` named this request. Inconclusive. | Look for a retained `/Debug/Resp` matching the id to prove completion. `request_started` proves only entry, and status or logs are clues. Restart only after confirming the loop is stuck. |
| `still_running` | Matching `ActiveRequest` or changed `Beat`. Completion is unknown. | Do not resend a `run`. Look for a retained `/Debug/Resp` matching the id. |
| `request_too_large` | Encoded JSON request exceeded the 640 KB transport ceiling. | Shorten the code. Escaping quotes, backslashes, control chars, or non-ASCII text inflates size. |
| `invalid_response` | Retained `/Debug/Resp` was not a JSON object. | Treat as a protocol fault, not a missing agent. No `hint` or `beat_*` fields are present. |

`busy` means another request is still executing. Every debug tool checks the NT link first and returns `{"connected": false, "error": "NT server disconnected"}` when offline, so call `nt_connect` first. `not_connected` appears only during a connect or disconnect race.

### Limits that change how you run code

`nt_debug_inspect` resolves and calls `repr` on live objects with no timeout. A blocking `__repr__` or `__getattr__` stalls the robot loop, so inspect plain data first.

## 6. Wrap up

1. Summarize your findings concisely.
2. Ask the user to confirm before making permanent changes.
3. If the user approves, you may keep helper files you added, such as `commands/tune_shooter_pid.py`, while restoring core files like `robot.py` to their original state.
4. Commit and merge the test branch if needed.

## Example: tuning a single-motor shooter PID

### Robot code changes

1. Create a `tune_shooter_pid` command.
2. In `robotPeriodic`, run or stop the command from `/SmartDashboard/MCP/tuneShooterPID/run` as a boolean.
3. Have the command spin the shooter motor using:
   - `/SmartDashboard/MCP/tuneShooterPID/target` for target velocity,
   - `/SmartDashboard/MCP/tuneShooterPID/P`, `/I`, and `/D` for PID gains.
4. Publish actual velocity to telemetry, plus `target - actual` error if helpful.

### MCP tuning loop

1. Connect to the robot.
2. Write candidate P, I, D gains and a target velocity.
3. Start a subscription on the actual velocity topic.
4. Set `/SmartDashboard/MCP/tuneShooterPID/run` to `true`.
5. Wait a few seconds, then set `run` to `false`.
6. Poll the subscription and inspect the response curve.
7. Repeat from step 2 until tuned, then stop and clean up.
