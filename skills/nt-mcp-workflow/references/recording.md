# Recording NetworkTables

Connect with `nt_connect` first. Use a separate recording for each test so different runs stay easy to compare.

`nt_start_recording` starts an NDJSON recording and immediately returns its ID and path. Select with `prefixes`, exact `topics`, `regex` or `wildcard`; list entries are ORed, selector kinds are ANDed. A bare `"/"` prefix is allowed for file capture.

```python
nt_start_recording(prefixes=["/SmartDashboard/"], max_rows=100000)
# Perform the human-controlled test.
nt_stop_recording(recording_id="nt-record-...ndjson")
```

The server stores files under `NT_RECORDINGS_DIR` (default `./recordings`) unless you supply `output_dir`. Capture stops at 100 MiB by default (`max_bytes`); `max_rows` is optional. Call `nt_stop_recording` even after an early stop to retrieve the receipt. Check `stop_reason`, `rows`, `bytes_written` and `truncated` before analyzing the run.

MCP recording filenames include a short unique suffix so starts within the same second do not overwrite each other. New recordings also have a sibling `.meta.json` sidecar. Capture duration is measured by the recorder clock; NT event timestamps may include older immediate values, so event span is reported separately.

After `nt_stop_recording` reports `stopped: true`, pass its ID and any custom `output_dir` to the offline tools. They refuse active recordings managed by this server.

## Offline analysis

1. `nt_list_recordings` finds available files when you do not already have an ID.
2. `nt_get_recording_info(recording_id=...)` returns timing, sample counts and bounded topic discovery. Filter names with `prefix`, `regex` or `wildcard`; `topic_limit` defaults to 100.
3. `nt_query_recording(topics=[...], recording_id=..., output="summary")` queries one or multiple exact topics. Prefix, regex and wildcard queries are supported too. `output="samples"` returns raw rows and is the default.

See `references/replay-recording.md` for windowing and bounds.
