# Recording NetworkTables

Connect with `nt_connect` first. Use a separate recording for each test so different runs stay easy to compare.

`nt_start_recording` starts an NDJSON capture and returns its id and path right away. Filter with `prefixes`, exact `topics`, `regex`, or `wildcard`. Entries in one list OR together, and different selector kinds AND together. A bare `"/"` prefix is allowed for file capture.

```python
nt_start_recording(prefixes=["/SmartDashboard/"], max_rows=100000)
# Perform the human-controlled test.
nt_stop_recording(recording_id="nt-record-...ndjson")
```

The server stores files under `NT_RECORDINGS_DIR` (default `./recordings`) unless you supply `output_dir`. Capture stops at 100 MiB by default (`max_bytes`); `max_rows` is optional. Call `nt_stop_recording` even after an early stop to retrieve the receipt. Check `stop_reason`, `rows`, `bytes_written` and `truncated` before analyzing the run.

MCP filenames add a short unique suffix so two starts within the same second never collide. Every new recording writes a sibling `.meta.json` sidecar. The recorder measures capture duration from its wall clock, while `event_span_seconds` tracks NT event timestamps separately so stale immediate values do not inflate capture duration.

After `nt_stop_recording` reports `stopped: true`, pass its ID and any custom `output_dir` to the offline tools. They refuse active recordings managed by this server.

## Offline analysis

1. Call `nt_list_recordings` when you need to find a recording id.
2. Call `nt_get_recording_info(recording_id=...)` for timing, sample counts, and bounded topic discovery filtered by `prefix`, `regex`, or `wildcard`, with `topic_limit` defaulting to 100.
3. Call `nt_query_recording(topics=[...], recording_id=..., output="summary")` to inspect one or more topics by exact name, prefix, regex, or wildcard. `output="samples"` returns raw rows and is the default.

See `references/replay-recording.md` for windowing and bounds.
