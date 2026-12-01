# Automated live workflow

Use this workflow for focused, interactive investigations where you can control the robot or sim through NetworkTables in real time. Examples: tuning a PID, verifying a sensor value, or driving a single subsystem through a test routine.

## 1. Discover the telemetry

Search the codebase for `SmartDashboard`, `NetworkTables`, and `Field2d` to find which topics the robot publishes or subscribes to. Common targets:

- `subsystems/swerve_drive.py` publishing `/SmartDashboard/Swerve/Pose X`, `/SmartDashboard/Swerve/Pose Y`, `/SmartDashboard/Swerve/Pose Theta`, and a `Field2d` at `/SmartDashboard/Field`.
- Subsystems publishing encoder counts, voltages, setpoints, motor currents, etc.

If the existing telemetry is not enough to observe or control the behavior you are debugging, create a dedicated testing branch and add fields:

- **Read-only diagnostics**: extra `putNumber` / `putBoolean` / `putStringArray` calls so the behavior is visible.
- **Writable controls**: fields the MCP can set to operate the robot. Place these under a `/MCP` prefix, for example `/SmartDashboard/MCP/testArm/targetAngle`, `/SmartDashboard/MCP/testMotor/run`, so they are easy to find and clearly separated from production telemetry.

## 2. Bring up the NT source

- **RobotPy sim**: Start it detached so it does not block your tool calls. In PowerShell, use `Start-Process` instead of a foreground launch:

  ```powershell
  .venv\Scripts\activate
  Start-Process -FilePath "python" -ArgumentList "-m", "robotpy", "sim" `
      -WorkingDirectory "D:\Program\Hardware\try-robotpy"
  ```

- **Real robot**: The user must connect the cable or Wi-Fi so you can reach the roboRIO, while a second adapter keeps the internet connection — see `references/network-setup.md` for the two-adapter setup and static routing. Confirm the team number or IP before connecting.

Wait a few seconds for the robot/sim to boot, then proceed with the chosen workflow reference.


## 3. Connect and inspect

1. `nt_connect` — start the NT4 client. Defaults to `127.0.0.1:5810` for the sim.
2. `nt_connection_info` — confirm the remote IP and that the link is up.
3. `nt_list_topics` — list available topics, optionally filtered by `prefix`.
4. `nt_get_topic_info` — inspect a topic's type and properties before writing, so you know whether it is a `double`, `string`, `double[]`, etc.
5. `nt_read_topics(topics=[...])` — read current values, including a single topic. Values are keyed by topic.

## 4. Drive and observe

1. `nt_write_topics(updates={...})` — publish inputs such as a `/SmartDashboard/MCP/*` setpoint the robot reads.
2. `nt_sample` — watch selected telemetry for a fixed duration (up to 60 seconds). Defaults to `output="summary"` (statistics over retained samples); `output="samples"` returns raw timestamp/value rows. Results are under `samples`, keyed by topic.
   - `limit` caps retained samples per topic (default None); `max_rows` caps the total (default/maximum 5000).
   - The 60,000-character ceiling applies to both modes. `rows`, `total_rows` and `truncated` report reduction.
   - Select with `prefixes`, exact `topics`, `regex` or `wildcard`. Entries within a list are ORed; selector kinds are ANDed. A bare `"/"` prefix requires another narrowing selector.
   - `sample_interval` decimates events; `change_only` skips small numeric changes or unchanged non-numeric values.
   - Example: `nt_sample(topics=["/SmartDashboard/Swerve/Pose X"], duration=3, sample_interval=0.5)`.

   For a human-controlled test, `nt_start_recording` returns immediately. Perform the test, then `nt_stop_recording(recording_id)` closes the file and returns a receipt. Analyze with `nt_get_recording_info` and `nt_query_recording`; see `references/recording.md`.

   For repeated live checks, `nt_start_subscription` opens a bounded buffer, `nt_poll_subscription` reads it, and `nt_stop_subscription` closes it.

3. `nt_disconnect` — tear down the connection when finished.

## 5. Use the debug channel when topics are not enough

`nt_write_topics` can only poke topics the robot program already reads, and `nt_read_topics` can only see what it already publishes. Reach for `nt_debug_*` when:

- the behavior you need to test is behind a method call, not a topic;
- you need live object state that no topic exposes;
- the fix is a few lines, and a redeploy/restart would lose the state you are debugging.

Stay with topic tools for setting an existing `/SmartDashboard/MCP/*` input or watching published telemetry. The debug channel needs `debug_agent.py` deployed and enabled on the robot; when it is missing, `nt_debug_status` reports `agent_not_installed`.

1. `nt_debug_status` — is the agent present, is `/Debug/Beat` advancing, is a token required? This op is token-exempt, so it answers even when the others cannot.
2. `nt_debug_inspect(target="robot.driver", members=True)` — confirm the API and signature before calling or patching it.
3. `nt_debug_patch(path="subsystems/swerve_drive.py", dry_run=True)` — review the added/changed/removed report; repeat without `dry_run` to apply. The source is read from the laptop project, compiled, and rebound onto the live classes in memory. Nothing is written to disk or deployed.
4. `nt_debug_run(code="...")` — execute in the agent's persistent namespace and read `result_repr`, `stdout`, `stderr`, `exception` and drained `logs`. This replaces writing a command to `/Debug/Cmd` by hand. Follow with `nt_debug_logs` to see exceptions the runtime guard swallowed in patched code.
5. `nt_debug_revert` — undo the last patch, then edit the real file and redeploy. Patches die with the robot process.

### Failure vocabulary

| `error`               | Meaning                                                     | What to do                                                                       |
| --------------------- | ----------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `agent_not_installed` | No `/Debug/Beat`; the agent is absent or disabled.          | Vendor `debug_agent.py`, wire it into `robot.py`, redeploy.                      |
| `unauthorized`        | Token missing or different.                                 | Make the robot token and the MCP server's `NT_DEBUG_TOKEN` match.                |
| `loop_stalled`        | `Beat` snapshots equal and no `ActiveRequest` named the request; inconclusive. | A retained `/Debug/Resp` matching the id is completion; `request_started` only proves entry; status/logs are clues. Restart only after confirming the loop is stuck. |
| `still_running`       | A matching `ActiveRequest` (entry) or changed `Beat`; completion unknown. | Do not resend a `run`/`patch`/`revert`; a retained `/Debug/Resp` matching the id is completion. |
| `request_too_large`   | The JSON request exceeded the 640 KB transport ceiling.     | Shorten the source: escaping quotes, backslashes, control chars or non-ASCII inflates it past the 512 KB source cap. |
| `invalid_response`    | A retained `/Debug/Resp` value was not a JSON object.       | Treat it as a protocol fault, not an absent agent; it carries no `hint`/`beat_*`. |

`busy` means another request is still executing. Every debug tool checks the connection first: when the NT client is not connected they return `{"connected": false, "error": "NT server disconnected"}`, so call `nt_connect` in that case. `not_connected` itself appears only in a connect/disconnect race.

### Limits that change how you patch

- A patched method that uses zero-argument `super()` keeps the discarded class in its `__class__` cell, so `super()` resolves against a foreign class. Write `super(CurrentClass, self)` in patched code.
- The runtime guard is call-time only: an `async def` or generator patched at module level or as a class method raises on await/iteration, outside the swallow contract.
- `nt_debug_inspect` resolves and `repr`s live objects with no timeout; a blocking `__repr__` or `__getattr__` stalls the robot loop.
- In-memory only: `__init__` changes do not apply to existing instances, module-level side effects re-run when a patch loads, removed methods stay on the class, and bound callbacks captured before the patch keep the old code.

## 6. Wrap up

1. Summarize the results briefly.
2. Ask the user to confirm.
3. If the user approves, you may leave extra files you created (for example, `commands/tune_shooter_pid.py`) for future reference, but restore core files such as `robot.py` to their original state.
4. Commit and merge the test branch if necessary.

## Example: tuning a single-motor shooter PID

### Robot code changes

1. Create a `tune_shooter_pid` command.
2. In robot periodic, add code to run or stop the command based on `/SmartDashboard/MCP/tuneShooterPID/run` (boolean).
3. In the command, add code to spin the shooter motor using:
   - `/SmartDashboard/MCP/tuneShooterPID/target` for the target velocity.
   - `/SmartDashboard/MCP/tuneShooterPID/P`, `/I`, `/D` for the PID gains.
4. Add the actual velocity measurement to telemetry, and optionally the error (`target - actual`).

### MCP tuning loop

1. Connect to the robot.
2. Set new P, I, D values and a target velocity.
3. Start subscribing to the actual velocity topic.
4. Start the command by setting `/SmartDashboard/MCP/tuneShooterPID/run` to `true`.
5. Let it run for a few seconds, then set `run` to `false`.
6. Poll the subscription and review the response.
7. If more tuning is needed, go back to step 2; otherwise stop and clean up.
