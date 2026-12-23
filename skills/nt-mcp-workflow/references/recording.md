# Recording NetworkTables

Use `nt-recorder` to save live NetworkTables events to NDJSON files for offline analysis. It is a standalone CLI with no dependency on the MCP server.

## CLI usage

```powershell
uv run nt-recorder --prefixes /SmartDashboard/ --output-dir recordings
```

### Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--prefixes` | `/` | Topic prefixes to subscribe to. Pass multiple like `--prefixes /SmartDashboard/ /FMSInfo/`. |
| `--output-dir` | `./recordings` | Output directory. Created automatically when missing. |
| `--duration` | None, runs until stopped | Record for N seconds, then exit cleanly. |
| `--team` | None | Connect via FRC team number instead of server IP. Cannot combine with a non-default `--server-ip`. |
| `--server-ip` | `127.0.0.1` | NT4 server address. |
| `--server-port` | `5810` | NT4 server port. |
| `--identity` | `nt-recorder` | Client identity string sent to the NT4 server. |
| `--quiet` | off | Suppress status lines on stderr. |

Passing both `--team` and a non-default `--server-ip` prints an error to stderr and exits with code 1.

### Output format

Each line in the `.ndjson` file is one JSON object:

```json
{"time": 1.234, "topic": "/SmartDashboard/Pose X", "value": 1.5}
```

Every line includes `time` as NT4 seconds, `topic` as the full topic string, and `value` as JSON-serializable data. New recordings also add wall-clock `capture_time` per line and a sibling `.meta.json` sidecar.

### Filename scheme

CLI filenames follow `nt-record-<YYYY-MM-DDTHHMMSSZ>.ndjson` in UTC with colons stripped for Windows compatibility.

### Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Clean exit after duration elapsed or Ctrl+C / SIGINT. |
| 1 | Connection failure because the NT4 server did not answer in time. |
| 2 | Disk or I/O error such as an unwritable directory or failed write. |

### Environment variable

`NT_RECORDINGS_DIR` sets the default folder for the MCP recording and offline tools, falling back to `./recordings`. The CLI uses `--output-dir`, which also defaults to `./recordings`.

## Running detached on Windows

Start the recorder hidden so it runs in the background without blocking your agent turn:

```powershell
Start-Process -FilePath ".venv\Scripts\python.exe" `
  -ArgumentList "-m", "nt_mcp_server.nt_recorder", "--prefixes", "/SmartDashboard/", "--output-dir", "recordings" `
  -PassThru -WindowStyle Hidden `
  -RedirectStandardOutput "recordings\nt_recorder.out" `
  -RedirectStandardError  "recordings\nt_recorder.err"
```

`-PassThru` returns the process object if you want to store its PID.

## Stopping a detached recorder

Match the process command line and stop it:

```powershell
Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
  Where-Object { $_.CommandLine -like '*nt-recorder*' } |
  ForEach-Object { Stop-Process -Id $_.ProcessId -Force }
```

The recorder flushes after every NDJSON line, so force-stopping leaves a valid file up through the last flushed event.

## Stop the recorder between test sessions

A stray recorder keeps appending to the file and blends enabled runs, disabled gaps, and different tuning setups into one dataset. Always stop the old recorder before starting a new session.

## MCP recording lifecycle

`nt_start_recording` starts an NDJSON capture and returns its id and path right away. Filter with `prefixes`, exact `topics`, `regex`, or `wildcard`. Entries in one list OR together, and different selector kinds AND together. A bare `"/"` prefix is allowed for file capture.

```python
nt_start_recording(prefixes=["/SmartDashboard/"], max_rows=100000)
# Perform the human-controlled test.
nt_stop_recording(recording_id="nt-record-...ndjson")
```

Start returns `connected`, `recording_id`, `path`, `started`, and capture start timestamps. Stop closes the file and returns a value-free receipt with `stopped`, `recording_id`, `path`, capture start and end times, `capture_duration_seconds`, `event_span_seconds`, `rows`, `topic_count`, bounded `topics`, `topics_truncated`, and `truncated`. `duration_seconds` matches actual capture duration. `max_rows` defaults to 5000 and allows up to 1,000,000; hitting the cap stops capture early and marks the receipt truncated, and a later `nt_stop_recording` call still retrieves that final receipt.

MCP filenames add a short unique suffix so two starts within the same second never collide. Every new recording writes a sibling `.meta.json` sidecar. The recorder measures capture duration from its wall clock, while `event_span_seconds` tracks NT event timestamps separately so stale immediate values do not inflate capture duration.

Wait until `nt_stop_recording` returns `stopped: true` before calling offline tools with that id. The MCP server refuses to inspect active recordings it owns, and you must also stop any standalone CLI recorder before reading its file.

For a short inline capture that returns values directly, use `nt_sample(duration=3, topics=[...])`. It defaults to summary stats and never writes files.

## Offline analysis

1. Call `nt_list_recordings` when you need to find a recording id.
2. Call `nt_get_recording_info(recording_id=...)` for timing, sample counts, and bounded topic discovery filtered by `prefix`, `regex`, or `wildcard`, with `topic_limit` defaulting to 100.
3. Call `nt_query_recording(topics=[...], recording_id=..., output="summary")` to inspect one or more topics by exact name, prefix, regex, or wildcard. `output="samples"` returns raw rows and is the default.

Both capture methods write the same NDJSON shape. See `references/replay-recording.md` for time windows and limits.
