# Offline recording workflow

Use this workflow to inspect a saved `.ndjson` recording for transient bugs or post-test analysis. No live NT connection is needed.

The MCP server host reads recordings from `NT_RECORDINGS_DIR`, defaulting to `./recordings`. Each line holds `{"time": float, "topic": str, "value": jsonable}`, and newer files add per-event `capture_time` plus a sibling `.meta.json` timing sidecar.

## 0. Produce a recording

- Run the `nt-recorder` CLI until stopped or until `--duration` expires.
- Call `nt_start_recording(prefixes=[...])` to get an id immediately, run the test, then call `nt_stop_recording(recording_id)` to close the file and get a value-free receipt.

Always stop the recording before querying it. Reuse the id from the receipt instead of listing files again. See `references/recording.md`.

## 1. Discover telemetry

Search robot code for `SmartDashboard`, `NetworkTables`, and `Field2d` to see what each topic means and what values to expect. Anything published through `SmartDashboard` starts with `/SmartDashboard/`.

## 2. Inspect the recording

1. Call `nt_list_recordings` to list files newest first when you do not have an id.
2. Call `nt_get_recording_info(recording_id=...)` to read duration, `total_samples`, `topic_count`, and sorted `topics`. Pass `prefix`, `regex`, or `wildcard` to narrow topic discovery; those filters AND together, and `topic_limit` defaults to 100 with a maximum of 1000. The top-level counts still cover the entire file, while `matching_topic_count`, `topics_returned`, and `topics_truncated` report filter matches and clipping.

`capture_duration_seconds` measures actual capture time. `event_span_seconds` spans NT timestamps and can include older immediate values. Legacy files without sidecars fall back to event span and report `duration_source="event_span"`.

## 3. Query samples or summaries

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

Both modes return `recording_id`, `topics` keyed by topic name, `rows`, `total_rows`, and `truncated`:

- `output="samples"` is the default and returns timestamp and value rows.
- `output="summary"` returns statistics over retained rows, including count and last value.

Window and cap the query with these parameters:

- `start` is inclusive and `end` is exclusive on the selected time basis, defaulting to NT event timestamps.
- `last_seconds` counts back from the latest NT event timestamp rather than wall-clock capture end when using `time_basis="event"`.
- `sample_interval` keeps at most one sample per N seconds per topic.
- `limit` keeps at most N events per topic, defaulting to 1000 with a maximum of 5000.
- `max_rows` caps total retained events across all topics at 5000 by default and maximum.

Both sample and summary responses obey the 60,000-character ceiling. `total_rows` counts matching events before limits and decimation, while `rows` counts what survived. If `truncated` is true, you are seeing a subset; narrow the selectors or time window before drawing conclusions. See `references/analysis-gotchas.md`.

Omitting `recording_id` picks the most recently modified file and returns its resolved id. Pin that id on follow-up queries so a new recording does not switch the file out from under you.

## 4. Wrap up

Summarize your findings with concrete time windows and topic values, then propose any follow-up test that the data supports.
