# Offline recording workflow

Use this workflow to inspect a saved `.ndjson` recording for transient bugs or post-test analysis. No live NT connection is needed.

The MCP server host reads recordings from `NT_RECORDINGS_DIR`, defaulting to `./recordings`. Each line holds `{"time": float, "topic": str, "value": jsonable}`, and newer files add per-event `capture_time` plus a sibling `.meta.json` timing sidecar.

## 0. Produce a recording

- `nt_start_recording(prefixes=[...])` returns an ID immediately. Perform the test, then `nt_stop_recording(recording_id)` closes the file and returns its receipt without sample values.

Always stop the recording before querying it. Reuse the id from the receipt instead of listing files again. See `references/recording.md`.

## 1. Discover telemetry

Search robot code for `SmartDashboard`, `NetworkTables`, and `Field2d` to see what each topic means and what values to expect. Anything published through `SmartDashboard` starts with `/SmartDashboard/`.

## 2. Inspect the recording

1. Call `nt_list_recordings` to list files newest first when you do not have an id.
2. Call `nt_get_recording_info(recording_id=...)` to read duration, `total_samples`, `topic_count`, and sorted `topics`. Pass `prefix`, `regex`, or `wildcard` to narrow topic discovery; those filters AND together, and `topic_limit` defaults to 100 with a maximum of 1000. The top-level counts still cover the entire file, while `matching_topic_count`, `topics_returned`, and `topics_truncated` report filter matches and clipping.

`capture_duration_seconds` measures actual capture time. `event_span_seconds` spans NT timestamps and can include older immediate values. Legacy files without sidecars fall back to event span and report `duration_source="event_span"`.

## 3. Query samples, summaries or activity windows

`nt_query_recording` handles single-topic history and multi-topic reads:

```python
nt_query_recording(
    recording_id="nt-record-...ndjson",
    topics=["/SmartDashboard/Swerve/Pose X", "/SmartDashboard/Swerve/Pose Y"],
    last_seconds=5,
    output="summary",
)
```

Select topics with exact `topics`, `prefixes`, `regex`, or `wildcard`. Entries in one list OR together, and different selector kinds AND together. You must supply at least one selector, and bare `prefixes=["/"]` fails unless paired with a narrowing selector.

Every successful query returns the resolved `recording_id` and `window`, `topics` keyed by topic name, `rows`, `total_rows`, and `truncated`.

| `output` | What you get per topic | What `total_rows` counts across topics |
| --- | --- | --- |
| `"samples"` (default) | Timestamp and value rows; initial snapshots carry `immediate: true` | Matching events before decimation and limits |
| `"summary"` | Statistics over retained events, including count and last value | Matching events before decimation and limits |
| `"windows"` | Contiguous intervals with start, end, duration, sample count and mean interval | Matching windows before limits |

For `output="windows"`, a gap **greater than** `window_gap_seconds` (default 1.0) between consecutive events on the same topic starts a new window. For example, with `window_gap_seconds=2` and `limit=1`, three intervals on a single selected topic produce `rows=1`, `total_rows=3`, `truncated=true`.

Window and cap the query with these parameters:

- Check `window.basis`. The default is `time_basis="capture"` when the sidecar provides capture start and advertises per-event `capture_time`. Legacy files use `time_basis="event"` (NT last-change timestamps) and cannot use capture time.
- `start` is inclusive and `end` is exclusive. Capture time also accepts ISO-8601 timestamps or `"+seconds"` relative to capture start.
- `last_seconds` counts back from the latest event on the selected clock across the whole recording. A quiet tail after the last event does not extend that bound.
- `sample_interval` spaces retained events per topic for samples and summaries. Windows use all matching events with positive timestamps.
- `limit` keeps at most N events or windows per topic (default 1000, maximum 5000).
- `max_rows` caps the total across all topics (default and maximum 5000).

All three modes obey the 60,000-character ceiling. `rows` counts retained events for samples and summaries, or retained windows for windows. If `truncated` is true, narrow the selectors or time window before drawing conclusions. See `references/analysis-gotchas.md`.

Omitting `recording_id` picks the most recently modified file and returns its resolved id. Pin that id on follow-up queries so a new recording does not switch the file out from under you.

## 4. Wrap up

Summarize your findings with concrete time windows and topic values, then propose any follow-up test that the data supports.
