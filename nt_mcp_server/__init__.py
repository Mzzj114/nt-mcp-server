"""FastMCP server exposing FRC NetworkTables to AI agents.

Thin MCP layer delegating all NT4 work to ``NTManager`` in ``nt_manager`` with
no ``ntcore`` imports here. Launch over stdio with ``uv run nt-mcp-server`` or
``python -m nt_mcp_server``.
"""

import asyncio
import contextlib
import datetime
import json
import logging
import os
import time
import uuid
from typing import Annotated, Any, Literal

from fastmcp import FastMCP
from pydantic import Field

from .nt_manager import NTConnectError, NTManager
from .nt_debug import DebugClient
from .nt_types import TopicSelector, enforce_max_chars, summarize
from . import nt_recorder

mcp = FastMCP("NetworkTables")
manager = NTManager()
logger = logging.getLogger(__name__)

_CONNECT_TIMEOUT_SECONDS = 5.0
_CONNECT_POLL_INTERVAL_SECONDS = 0.05

# Outer safety guard: no tool response may serialize past this ceiling,
# no matter what the row budgets allowed. See nt_types.enforce_max_chars.
_MAX_RESPONSE_CHARS = 60_000

# Bound both the number and serialized size of topic names in file receipts.
_MAX_RECEIPT_TOPICS = 5
_MAX_RECEIPT_TOPIC_CHARS = 500

# Shared parameter contracts are included in the MCP input schemas.
TopicName = Annotated[
    str,
    Field(
        min_length=1,
        max_length=2048,
        pattern=r"^/",
        description="Absolute NT topic name, such as /SmartDashboard/Speed.",
    ),
]
TopicNames = Annotated[
    list[TopicName],
    Field(
        min_length=1,
        max_length=100,
        description="Exact topic names to read; a one-element list reads one topic.",
    ),
]
SelectedTopics = Annotated[
    list[TopicName] | None,
    Field(
        min_length=1,
        max_length=100,
        description="Exact topic names, ORed within the list and ANDed with other selectors; omitted means no exact-name filter.",
    ),
]
SelectedPrefixes = Annotated[
    list[TopicName] | None,
    Field(
        min_length=1,
        max_length=100,
        description="Topic prefixes, ORed within the list and ANDed with other selectors; omitted means no prefix filter.",
    ),
]
PrefixFilter = Annotated[
    str | None,
    Field(
        max_length=2048, description="Topic name prefix; omitted includes all prefixes."
    ),
]
RegexFilter = Annotated[
    str | None,
    Field(
        max_length=2048,
        description="Python regex searched anywhere in the topic name; omitted disables this filter.",
    ),
]
WildcardFilter = Annotated[
    str | None,
    Field(
        max_length=2048,
        description="Shell-style topic glob, for example /SmartDashboard/*/Speed; omitted disables this filter.",
    ),
]
RecordingDirectory = Annotated[
    str | None,
    Field(
        min_length=1,
        description="Server-side recording directory; defaults to NT_RECORDINGS_DIR or ./recordings.",
    ),
]
RecordingId = Annotated[
    str,
    Field(
        pattern=r"^[^/\\]+\.ndjson$",
        description="Recording filename returned by nt_start_recording or nt_list_recordings, without directory components.",
    ),
]
SelectedRecording = Annotated[
    RecordingId | None,
    Field(
        description="Recording filename; omitted selects the most recently modified recording in the directory."
    ),
]
SubscriptionId = Annotated[
    str,
    Field(
        min_length=1,
        max_length=128,
        description="Handle returned by nt_start_subscription.",
    ),
]
NewSubscriptionId = Annotated[
    str | None,
    Field(
        min_length=1,
        max_length=128,
        description="Optional subscription handle; omitted generates a UUID.",
    ),
]
SampleInterval = Annotated[
    float | None,
    Field(
        gt=0,
        allow_inf_nan=False,
        description="Minimum NT timestamp spacing between retained events per topic; filters received events before row limits, without generating periodic readings. Omitted disables interval filtering.",
    ),
]
ChangeThreshold = Annotated[
    float | None,
    Field(
        ge=0,
        allow_inf_nan=False,
        description="Skip numeric changes at or below this threshold, or unchanged non-numeric values; omitted disables change filtering.",
    ),
]
OutputMode = Annotated[
    Literal["summary", "samples"],
    Field(
        description="summary returns statistics over rows retained after filters and output limits; last_value is the last retained event, not necessarily the value at the end of the window. samples returns timestamp/value rows."
    ),
]
RecordingOutputMode = Annotated[
    Literal["summary", "samples", "windows", "table"],
    Field(
        description="summary returns statistics over retained rows; samples returns timestamp/value rows; windows returns contiguous activity intervals per topic, split when the gap exceeds window_gap_seconds; table resamples selected topics onto one common time grid."
    ),
]
WindowGap = Annotated[
    float,
    Field(
        gt=0,
        allow_inf_nan=False,
        description="Maximum quiet gap in seconds between events of the same topic before a new activity window starts.",
    ),
]
TableInterval = Annotated[
    float,
    Field(
        gt=0,
        allow_inf_nan=False,
        description="Spacing in seconds of the common time grid used by output='table'.",
    ),
]
TableMaxGap = Annotated[
    float,
    Field(
        ge=0,
        allow_inf_nan=False,
        description="Maximum age in seconds of a topic's last sample for output='table'; older values become null.",
    ),
]
RowLimit = Annotated[
    int,
    Field(
        ge=1,
        le=5000,
        description="Maximum retained events per topic for samples/summary, or windows per topic for windows; table mode is bounded by max_rows and the character ceiling instead.",
    ),
]
OptionalRowLimit = Annotated[
    int | None,
    Field(
        ge=1,
        le=5000,
        description="Maximum retained events per topic; omitted uses only the total row budget.",
    ),
]
RowBudget = Annotated[
    int,
    Field(
        ge=1,
        le=5000,
        description="Maximum total retained events across topics, from 1 to 5000; clipped results report truncated.",
    ),
]
CaptureBudget = Annotated[
    int,
    Field(
        ge=1,
        le=1_000_000,
        description="Maximum events written to the recording; reaching the cap ends capture and the receipt reports truncated.",
    ),
]
StartTime = Annotated[
    Annotated[float, Field(ge=0, allow_inf_nan=False)] | str | None,
    Field(
        description=(
            "Inclusive lower time bound. Numbers are absolute in the selected "
            "time_basis. With time_basis='capture', ISO-8601 (for example "
            "2026-11-04T21:44:40Z) and '+12.5s' (relative to capture start) "
            "are also accepted; omitted is unbounded."
        )
    ),
]
EndTime = Annotated[
    Annotated[float, Field(ge=0, allow_inf_nan=False)] | str | None,
    Field(
        description=(
            "Exclusive upper time bound. Numbers are absolute in the selected "
            "time_basis. With time_basis='capture', ISO-8601 and '+12.5s' "
            "(relative to capture start) are also accepted; omitted is "
            "unbounded."
        )
    ),
]
LastSeconds = Annotated[
    float | None,
    Field(
        gt=0,
        allow_inf_nan=False,
        description="Most recent N seconds in the selected time_basis; omitted selects the full time range. The response echoes the resolved window.",
    ),
]
TimeBasis = Annotated[
    Literal["event", "capture"],
    Field(
        description=(
            "Clock used for start/end/last_seconds. 'event' (default) uses NT "
            "last-change timestamps, which are not wall-clock time. 'capture' "
            "uses the recorder's wall-clock per-event capture_time and accepts "
            "ISO-8601 or '+seconds' bounds; legacy recordings without capture "
            "metadata are refused."
        )
    ),
]

# Persistent subscription state. Each subscription is a background asyncio
# Task consuming ``manager.subscribe_stream`` and appending to a list buffer.
_subscription_tasks: dict[str, asyncio.Task] = {}
_subscription_buffers: dict[str, list[dict[str, Any]]] = {}

# Nonblocking file recordings. Recording id matches the NDJSON filename.
# A done-callback reaps finished recorders into a bounded receipt cache.
_recording_tasks: dict[str, asyncio.Task[str]] = {}
_recorders: dict[str, nt_recorder.Recorder] = {}
_completed_receipts: dict[str, dict] = {}
_MAX_COMPLETED_RECEIPTS = 20


async def _consume_subscription(
    subscription_id: str,
    prefixes: list[str] | None,
    topics: list[str] | None,
    regex: str | None,
    wildcard: str | None,
    buffer_size: int,
) -> None:
    """Consume the stream for ``subscription_id`` into its buffer."""
    buffer: list[dict[str, Any]] = []
    _subscription_buffers[subscription_id] = buffer
    try:
        async for topic, value, time_seconds in manager.subscribe_stream(
            prefixes, topics, regex, wildcard
        ):
            buffer.append({"topic": topic, "time": time_seconds, "value": value})
            if len(buffer) > buffer_size:
                buffer.pop(0)
    finally:
        _subscription_buffers.pop(subscription_id, None)


def _stop_all_subscriptions() -> None:
    """Cancel every persistent subscription."""
    for task in _subscription_tasks.values():
        if not task.done():
            task.cancel()
    _subscription_tasks.clear()
    _subscription_buffers.clear()


def _request_stop_all_recordings() -> None:
    """Ask active recorders to close without blocking this sync callback."""
    for recorder in _recorders.values():
        recorder.stop_event.set()


def _new_recording_id() -> str:
    """Return a Windows-safe id unique even for starts in the same second."""
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H%M%SZ"
    )
    return f"nt-record-{timestamp}-{uuid.uuid4().hex[:8]}.ndjson"


def _recording_receipt(
    recorder: nt_recorder.Recorder,
    path: str,
) -> dict:
    """Build the compact, value-free receipt shared by recording tools."""
    topics = recorder.topics
    topic_preview: list[str] = []
    for topic in topics[:_MAX_RECEIPT_TOPICS]:
        if len(json.dumps(topic_preview + [topic])) > _MAX_RECEIPT_TOPIC_CHARS:
            break
        topic_preview.append(topic)
    return {
        "output": "file",
        "recording_id": os.path.basename(path),
        "path": path,
        "duration_seconds": recorder.capture_duration_seconds,
        "capture_started_at": recorder.capture_started_at,
        "capture_started_iso": _iso_timestamp(recorder.capture_started_at),
        "capture_ended_at": recorder.capture_ended_at,
        "capture_ended_iso": _iso_timestamp(recorder.capture_ended_at),
        "capture_duration_seconds": recorder.capture_duration_seconds,
        "event_span_seconds": recorder.event_span_seconds,
        "rows": recorder.rows,
        "topic_count": len(topics),
        "topics": topic_preview,
        "topics_truncated": len(topics) > len(topic_preview),
        "truncated": recorder.truncated,
        "label": recorder.label,
        "idle_stop_seconds": recorder.idle_stop_seconds,
        "idle_stopped": recorder.idle_stopped,
        "last_activity_age_seconds": recorder.last_activity_age_seconds,
    }


def _cache_receipt(recording_id: str, receipt: dict) -> None:
    """Keep a bounded cache of completed recording receipts."""
    _completed_receipts[recording_id] = receipt
    while len(_completed_receipts) > _MAX_COMPLETED_RECEIPTS:
        _completed_receipts.pop(next(iter(_completed_receipts)))


def _reap_recording(recording_id: str, task: asyncio.Task[str]) -> None:
    """Drop a finished recorder and cache its outcome for a late stop call."""
    recorder = _recorders.pop(recording_id, None)
    _recording_tasks.pop(recording_id, None)
    if recorder is None or task.cancelled():
        return
    error = task.exception()
    if error is not None:
        # Reading the exception suppresses asyncio's unhandled-task
        # diagnostic, so log it and cache it for a possible late stop.
        logger.warning("recording %s failed: %s", recording_id, error)
        _cache_receipt(
            recording_id,
            {"recording_id": recording_id, "stopped": False, "error": str(error)},
        )
        return
    _cache_receipt(
        recording_id,
        {"stopped": True, **_recording_receipt(recorder, task.result())},
    )


def _iso_timestamp(unix_time: float | None) -> str | None:
    """Return a UTC ISO timestamp for a capture-clock value."""
    if unix_time is None:
        return None
    return datetime.datetime.fromtimestamp(
        unix_time, tz=datetime.timezone.utc
    ).isoformat()


def _topic_selector(
    prefixes: list[str] | None,
    topics: list[str] | None,
    regex: str | None,
    wildcard: str | None,
) -> tuple[TopicSelector | None, str | None]:
    """Validate a tool's topic selectors and return a structured error."""
    try:
        selector = TopicSelector(prefixes, topics, regex, wildcard)
    except ValueError as exc:
        return None, str(exc)
    if selector.empty:
        return None, (
            "at least one topic selector is required: prefixes, topics, "
            "regex, or wildcard"
        )
    return selector, None


def _closed_recording_id(
    recording_id: str | None, output_dir: str
) -> tuple[str | None, str | None]:
    """Resolve the latest file and reject reads of an active recording."""
    if recording_id is None:
        recordings = nt_recorder.list_recordings(output_dir)
        if not recordings:
            return None, "no recording found"
        recording_id = recordings[0]["id"]
    path = os.path.normcase(os.path.abspath(os.path.join(output_dir, recording_id)))
    for active_id, recorder in list(_recorders.items()):
        active_path = os.path.normcase(
            os.path.abspath(os.path.join(recorder.output_dir, active_id))
        )
        active_task = _recording_tasks.get(active_id)
        if (
            path == active_path
            and active_task is not None
            and not active_task.done()
        ):
            return (
                recording_id,
                "recording is active; nt_stop_recording closes it before offline queries",
            )
    if not os.path.isfile(path):
        return (
            recording_id,
            f"recording {recording_id!r} not found; nt_list_recordings lists available files",
        )
    return recording_id, None


def _clip_topic_rows(
    topics: dict[str, list[Any]], max_rows: int
) -> tuple[dict[str, list[Any]], int]:
    """Clip per-topic row lists until their total fits ``max_rows``.

    Returns the clipped container (topic keys preserved, even when their
    list empties) and the number of rows kept.
    """
    kept = 0
    clipped: dict[str, list[Any]] = {}
    for topic, rows in topics.items():
        if kept >= max_rows:
            clipped[topic] = rows[:0]
            continue
        room = max_rows - kept
        if len(rows) > room:
            clipped[topic] = rows[:room]
            kept += room
        else:
            clipped[topic] = rows
            kept += len(rows)
    return clipped, kept


def _bounded_events(response: dict, key: str, output: str, max_rows: int) -> dict:
    """Apply row and character budgets before reducing selected rows to summaries."""
    rows = sum(len(items) for items in response[key].values())
    if rows > max_rows:
        response[key], rows = _clip_topic_rows(response[key], max_rows)
    response["rows"] = rows
    response["truncated"] = rows < response["total_rows"]
    response = enforce_max_chars(response, key, _MAX_RESPONSE_CHARS)
    if output == "summary":
        response[key] = {
            topic: summarize(items) for topic, items in response[key].items()
        }
        # A last_value can itself be large; summaries also need the ceiling.
        while response[key] and len(json.dumps(response)) > _MAX_RESPONSE_CHARS:
            topic = next(reversed(response[key]))
            response["rows"] -= response[key].pop(topic)["count"]
            response["truncated"] = True
    return response


def _bound_table_response(response: dict, max_chars: int) -> dict:
    """Trim table columns and rows until the serialized envelope fits ``max_chars``.

    Drops alphabetically-last columns first so long topic names cannot overflow
    the ceiling with zero rows, then runs ``enforce_max_chars`` on ``table``.
    """
    columns = list(response.get("columns", []))
    table = response.get("table", [])
    probe = dict(response)
    probe["table"] = []
    probe["columns"] = columns
    # Reserve the fields this helper may add so the verified envelope still
    # fits after they are written.
    probe["columns_truncated"] = True
    probe["truncated"] = True
    size = len(json.dumps(probe))
    dropped_columns = 0
    while columns and size > max_chars:
        removed = columns.pop()
        dropped_columns += 1
        # Removing a list element saves its JSON text plus ", ". The estimate
        # over-subtracts for the final element, so verify below.
        size -= len(json.dumps(removed)) + 2
        for row in table:
            values = row.get("values")
            if isinstance(values, dict):
                values.pop(removed, None)
    probe["columns"] = columns
    while columns and len(json.dumps(probe)) > max_chars:
        removed = columns.pop()
        dropped_columns += 1
        for row in table:
            values = row.get("values")
            if isinstance(values, dict):
                values.pop(removed, None)
        probe["columns"] = columns
    response["columns"] = columns
    if dropped_columns:
        response["columns_truncated"] = True
        response["truncated"] = True
    return enforce_max_chars(response, "table", max_chars)


@mcp.tool(
    annotations={
        "title": "Connect to NetworkTables",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_connect(
    server_ip: Annotated[
        str,
        Field(
            min_length=1,
            description="NT4 server IP or hostname; defaults to the local sim. Use team_number for a team target.",
        ),
    ] = "127.0.0.1",
    server_port: Annotated[
        int, Field(ge=1, le=65535, description="NT4 TCP port; defaults to 5810.")
    ] = 5810,
    team_number: Annotated[
        int | None,
        Field(
            ge=1,
            le=99999,
            description="FRC team number for robot address lookup; omitted uses server_ip/server_port.",
        ),
    ] = None,
    identity: Annotated[
        str,
        Field(
            min_length=1,
            max_length=128,
            description="NT client name visible to the server.",
        ),
    ] = "nt-mcp",
    timeout_seconds: Annotated[
        float,
        Field(
            gt=0,
            le=60,
            allow_inf_nan=False,
            description="Maximum seconds to wait for a live connection, up to 60.",
        ),
    ] = _CONNECT_TIMEOUT_SECONDS,
) -> dict:
    """Start the NT4 client and wait for a live connection.

    Pass exactly one target: ``team_number``, or ``server_ip`` /
    ``server_port`` with the default ``server_ip``. Conflicting targets
    and re-targeting a running client are refused with a structured
    error (``connected: false`` plus ``error``); call ``nt_disconnect``
    before connecting elsewhere. On timeout the response carries
    ``connections`` diagnostics and a routing ``hint``.
    """
    try:
        manager.connect(
            server_ip=server_ip,
            server_port=server_port,
            team_number=team_number,
            identity=identity,
        )
    except NTConnectError as exc:
        return {"connected": False, "status": "not connected", "error": str(exc)}
    target = manager.target
    start = time.monotonic()
    deadline = start + timeout_seconds
    while time.monotonic() < deadline:
        if manager.is_connected():
            return {"connected": True, "status": "connected", "target": target}
        await asyncio.sleep(_CONNECT_POLL_INTERVAL_SECONDS)
    return {
        "connected": False,
        "status": "not connected",
        "target": target,
        "connections": manager.connection_info()["connections"],
        "elapsed_seconds": time.monotonic() - start,
        "hint": (
            "check the target address/port, that the robot's NT4 server "
            "(5810) is listening, and the host routing"
        ),
    }


@mcp.tool(
    annotations={
        "title": "Disconnect from NetworkTables",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
def nt_disconnect() -> dict:
    """Stop the NT4 client and tear down any persistent subscriptions."""
    _stop_all_subscriptions()
    _request_stop_all_recordings()
    manager.disconnect()
    return {"connected": False, "status": "disconnected"}


@mcp.tool(
    annotations={
        "title": "Inspect NetworkTables Connection",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
def nt_connection_info() -> dict:
    """Return connection state, remote peers, resolved target and package version."""
    return manager.connection_info()


@mcp.tool(
    annotations={
        "title": "Read NetworkTables Topics",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_read_topics(
    topics: TopicNames,
    include_metadata: Annotated[
        bool,
        Field(description=(
            "Add per-topic NT value type, validity, local_time_us and server_time_us "
            "from the same value snapshot. Timestamps are integer microseconds in "
            "the client's local NT clock and NT server clock, not assumed wall-clock "
            "or robot FPGA time; unavailable timestamps (including the local "
            "value's server-time placeholder 1) are null. Topics are read "
            "sequentially, not atomically as a batch. Defaults to values only."
        )),
    ] = False,
) -> dict:
    """Read current values for one or more exact topics.

    Returns ``{"connected": bool, "values": {topic: value | null}}`` with null
    for unknown topics. Pass ``include_metadata=True`` to add
    ``metadata: {topic: {type, valid, local_time_us, server_time_us}}`` from the
    same per-topic NT value snapshot. Batch reads run sequentially. ``type`` is
    the NT storage type, invalid values return null fields, and nonpositive
    timestamps or the local placeholder ``1`` become null. Timestamps are NT
    clock microseconds, not wall-clock or FPGA time.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    if include_metadata:
        return {"connected": True, **await manager.get_multiple_with_metadata(topics)}
    return {"connected": True, "values": await manager.get_multiple(topics)}


@mcp.tool(
    annotations={
        "title": "Inspect NetworkTables Topic",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_get_topic_info(topic: TopicName) -> dict:
    """Return a topic's name, NT type and properties, or null if unknown.

    Returns ``{"connected": bool, "info": {...} | null}``.
    ``nt_read_topics`` returns current values.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    return {"connected": True, "info": await manager.get_info(topic)}


@mcp.tool(
    annotations={
        "title": "Write NetworkTables Topics",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
def nt_write_topics(
    updates: Annotated[
        dict[TopicName, Any],
        Field(
            min_length=1,
            max_length=100,
            description="Map of absolute topic names to values; one entry writes one topic. Results are per topic, and writes are not atomic.",
        ),
    ],
    strict_type_check: Annotated[
        bool,
        Field(
            description="True refuses known topic type mismatches; False attempts the write and returns warnings."
        ),
    ] = False,
) -> dict:
    """Publish one or more topic/value pairs and return per-topic results.

    Response:
    ``{"connected": bool, "results": {topic: bool}, "warnings": {topic: str | null}}``.
    Writes are not atomic; partial success is reported per topic.
    ``nt_get_topic_info`` exposes the existing NT type for mismatch checks.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    res = manager.set_multiple(updates, strict_type_check=strict_type_check)
    return {
        "connected": True,
        "results": res["results"],
        "warnings": res["warnings"],
    }


@mcp.tool(
    annotations={
        "title": "List NetworkTables Topics",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_list_topics(
    prefix: PrefixFilter = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
) -> dict:
    """Return topic names, filtered by prefix, regex, and/or wildcard.

    Response: ``{"connected": bool, "topics": [...]}``.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    try:
        TopicSelector(regex=regex)
    except ValueError as exc:
        return {"connected": True, "error": str(exc)}
    topics = await manager.list_topics(prefix=prefix, regex=regex, wildcard=wildcard)
    return {"connected": True, "topics": topics}


@mcp.tool(
    annotations={
        "title": "Sample NetworkTables Updates",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_sample(
    prefixes: SelectedPrefixes = None,
    duration: Annotated[
        float,
        Field(
            gt=0,
            le=60,
            allow_inf_nan=False,
            description="Fixed sampling window in seconds, up to 60; blocks until it ends.",
        ),
    ] = 10.0,
    sample_interval: SampleInterval = None,
    change_only: ChangeThreshold = None,
    output: OutputMode = "summary",
    limit: OptionalRowLimit = None,
    max_rows: RowBudget = 5000,
    topics: SelectedTopics = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
) -> dict:
    """Sample live updates over a fixed window and return bounded results.

    Captures available initial values plus incoming changes; unchanged topics do
    not emit periodic samples, and initial NT timestamps can predate the window.
    ``sample_interval`` decimates incoming events before row limits.

    Returns ``samples`` keyed by topic, ``rows``, ``total_rows``, and
    ``truncated``. ``output="summary"`` computes stats over retained rows;
    ``output="samples"`` returns timestamp and value rows. Selectors OR within
    lists and AND across kinds, and bare "/" requires a narrowing selector. Use
    ``nt_start_recording`` for file capture or ``nt_start_subscription`` for
    later polling.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    selector, selector_error = _topic_selector(prefixes, topics, regex, wildcard)
    if selector_error is not None:
        return {
            "connected": True,
            "output": output,
            "error": selector_error,
        }
    assert selector is not None
    if output not in ("summary", "samples"):
        return {
            "connected": True,
            "output": output,
            "error": (
                f"unknown output mode {output!r}; valid modes: 'summary', 'samples'"
            ),
        }
    if selector.bare_root_only:
        return {
            "connected": True,
            "output": output,
            "error": (
                "prefix '/' matches every topic; narrow it "
                "(e.g. '/SmartDashboard/') or use nt_start_recording"
            ),
        }
    # Inline modes: collect raw samples, enforce the total row budget,
    # then reduce summaries from what survived the clip.
    samples = await manager.subscribe(
        prefixes,
        duration=duration,
        sample_interval=sample_interval,
        change_only=change_only,
        format="samples",
        limit=None,
        topics=topics,
        regex=regex,
        wildcard=wildcard,
    )
    total_rows = sum(len(rows) for rows in samples.values())
    if limit is not None:
        samples = {topic: rows[:limit] for topic, rows in samples.items()}
    return _bounded_events(
        {"connected": True, "samples": samples, "total_rows": total_rows},
        "samples",
        output,
        max_rows,
    )


@mcp.tool(
    annotations={
        "title": "Start Persistent NetworkTables Subscription",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_start_subscription(
    prefixes: SelectedPrefixes = None,
    subscription_id: NewSubscriptionId = None,
    buffer_size: Annotated[
        int,
        Field(
            ge=1,
            le=5000,
            description="Maximum buffered events; oldest events are discarded when full.",
        ),
    ] = 1000,
    topics: SelectedTopics = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
) -> dict:
    """Open a persistent subscription and start collecting samples.

    Response:
    ``{"connected": bool, "subscription_id": str, "started": bool}``.
    Use ``nt_poll_subscription`` to read the buffered samples in later
    turns, and ``nt_stop_subscription`` to tear it down.
    ``nt_start_recording`` captures to a file instead; ``nt_sample`` reads
    a fixed window in one call. Selector kinds are ANDed; list entries ORed.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    _, selector_error = _topic_selector(prefixes, topics, regex, wildcard)
    if selector_error is not None:
        return {
            "connected": True,
            "started": False,
            "error": selector_error,
        }
    if subscription_id is None:
        subscription_id = str(uuid.uuid4())
    if subscription_id in _subscription_tasks:
        return {
            "connected": True,
            "subscription_id": subscription_id,
            "started": False,
            "error": "subscription already exists",
        }
    task = asyncio.create_task(
        _consume_subscription(
            subscription_id,
            prefixes,
            topics,
            regex,
            wildcard,
            buffer_size,
        )
    )
    _subscription_tasks[subscription_id] = task
    return {
        "connected": True,
        "subscription_id": subscription_id,
        "started": True,
    }


@mcp.tool(
    annotations={
        "title": "Poll NetworkTables Subscription",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
def nt_poll_subscription(
    subscription_id: SubscriptionId,
    clear: Annotated[
        bool,
        Field(
            description="True clears buffered events after polling; False keeps them for another poll."
        ),
    ] = True,
) -> dict:
    """Return buffered samples for a persistent subscription.

    Response:
    ``{"connected": bool, "samples": {topic: [{"time", "value"}, ...]}}``.
    ``clear=True`` empties the buffer after reading.
    """
    connected = manager.is_connected()
    if subscription_id not in _subscription_buffers:
        return {
            "connected": connected,
            "error": f"no subscription with id {subscription_id}",
        }
    buffer = _subscription_buffers[subscription_id]
    samples: dict[str, list[dict]] = {}
    for item in buffer:
        samples.setdefault(item["topic"], []).append(
            {"time": item["time"], "value": item["value"]}
        )
    if clear:
        buffer.clear()
    return {"connected": connected, "samples": samples}


@mcp.tool(
    annotations={
        "title": "Stop NetworkTables Subscription",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_stop_subscription(subscription_id: SubscriptionId) -> dict:
    """Stop a persistent subscription and free its resources."""
    task = _subscription_tasks.pop(subscription_id, None)
    _subscription_buffers.pop(subscription_id, None)
    if task is not None and not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    return {"connected": manager.is_connected(), "stopped": True}


@mcp.tool(
    annotations={
        "title": "Start NetworkTables Recording",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_start_recording(
    prefixes: SelectedPrefixes = None,
    sample_interval: SampleInterval = None,
    change_only: ChangeThreshold = None,
    max_rows: CaptureBudget = 5000,
    output_dir: RecordingDirectory = None,
    topics: SelectedTopics = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
    label: Annotated[
        str | None,
        Field(
            max_length=200,
            description="Optional human-readable label stored in the receipt, metadata sidecar and recording listings.",
        ),
    ] = None,
    idle_stop_seconds: Annotated[
        float | None,
        Field(
            gt=0,
            le=3600,
            allow_inf_nan=False,
            description="Optional auto-stop after this many seconds with no recorded event; useful for unattended test windows.",
        ),
    ] = None,
) -> dict:
    """Start an NDJSON recording and return its id immediately.

    Call ``nt_stop_recording(recording_id)`` after the test window to close the
    file and receive a value-free receipt. Wait until stop reports
    ``stopped: true`` before querying the file offline. Captures initial values
    and incoming updates, with ``sample_interval`` decimating received events.
    Selectors OR within lists and AND across kinds; passing no selectors records
    every topic. ``label`` persists into receipts and listings, and
    ``idle_stop_seconds`` closes capture after a quiet window.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    if prefixes is None and topics is None and regex is None and wildcard is None:
        prefixes = ["/"]
    _, selector_error = _topic_selector(prefixes, topics, regex, wildcard)
    if selector_error is not None:
        return {
            "connected": True,
            "started": False,
            "error": selector_error,
        }
    dir_ = output_dir or os.environ.get("NT_RECORDINGS_DIR", "./recordings")
    recording_id = _new_recording_id()
    recorder = nt_recorder.Recorder(
        manager,
        output_dir=dir_,
        prefixes=prefixes,
        duration=None,
        sample_interval=sample_interval,
        change_only=change_only,
        max_capture_rows=max_rows,
        recording_id=recording_id,
        topics=topics,
        regex=regex,
        wildcard=wildcard,
        label=label,
        idle_stop_seconds=idle_stop_seconds,
    )
    task = asyncio.create_task(recorder.run())
    _recorders[recording_id] = recorder
    _recording_tasks[recording_id] = task
    task.add_done_callback(
        lambda finished, rid=recording_id: _reap_recording(rid, finished)
    )
    # Give run() a chance to create the file and surface immediate I/O errors.
    await asyncio.sleep(0)
    if task.done() and (error := task.exception()) is not None:
        _recorders.pop(recording_id, None)
        _recording_tasks.pop(recording_id, None)
        return {
            "connected": manager.is_connected(),
            "recording_id": recording_id,
            "started": False,
            "error": str(error),
        }
    response = {
        "connected": True,
        "recording_id": recording_id,
        "path": os.path.join(dir_, recording_id),
        "started": True,
        "label": label,
        "idle_stop_seconds": idle_stop_seconds,
    }
    if recorder.capture_started_at is not None:
        response["capture_started_at"] = recorder.capture_started_at
        response["capture_started_iso"] = _iso_timestamp(recorder.capture_started_at)
    return response


@mcp.tool(
    annotations={
        "title": "Stop NetworkTables Recording",
        "readOnlyHint": False,
        "destructiveHint": False,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_stop_recording(recording_id: RecordingId) -> dict:
    """Stop an active recording and return its compact receipt.

    Timing, counts, ``label``, ``idle_stopped``, ``idle_stop_seconds``, and
    ``last_activity_age_seconds`` cover the full capture. ``topics`` previews up
    to 5 names within 500 characters and sets ``topics_truncated`` when clipped.
    Pass ``recording_id`` to ``nt_get_recording_info`` for filtered topic
    discovery.
    """
    recorder = _recorders.get(recording_id)
    task = _recording_tasks.get(recording_id)
    if recorder is None or task is None:
        cached = _completed_receipts.get(recording_id)
        if cached is not None:
            return {
                "connected": manager.is_connected(),
                **cached,
            }
        return {
            "connected": manager.is_connected(),
            "recording_id": recording_id,
            "stopped": False,
            "error": f"no active recording with id {recording_id}",
        }
    recorder.stop_event.set()
    try:
        path = await task
    except (IOError, OSError) as exc:
        return {
            "connected": manager.is_connected(),
            "recording_id": recording_id,
            "stopped": False,
            "error": str(exc),
        }
    finally:
        _recorders.pop(recording_id, None)
        _recording_tasks.pop(recording_id, None)
        # An explicit stop must not look like a later auto-stop replay.
        _completed_receipts.pop(recording_id, None)
    return {
        "connected": manager.is_connected(),
        "stopped": True,
        **_recording_receipt(recorder, path),
    }


@mcp.tool(
    annotations={
        "title": "List NetworkTables Recordings",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }
)
def nt_list_recordings(output_dir: RecordingDirectory = None) -> list[dict]:
    """List available NDJSON recordings in the output directory.

    Each entry includes ``id``, ``path``, ``size_bytes``, ``modified``
    (Unix float) and ``modified_iso`` (UTC ISO-8601).
    """
    dir_ = output_dir or os.environ.get("NT_RECORDINGS_DIR", "./recordings")
    return nt_recorder.list_recordings(dir_)


@mcp.tool(
    annotations={
        "title": "Inspect NetworkTables Recording",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }
)
def nt_get_recording_info(
    recording_id: SelectedRecording = None,
    output_dir: RecordingDirectory = None,
    prefix: PrefixFilter = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
    topic_limit: Annotated[
        int,
        Field(
            ge=1,
            le=1000,
            description="Maximum topic names returned, from 1 to 1000; metadata counts describe the full recording.",
        ),
    ] = 100,
    include_activity: Annotated[
        bool,
        Field(
            description="Add per-topic timing for returned topics: first_time, last_time, span_seconds, mean_interval_seconds, effective_hz, max_gap_seconds and last_change_age_seconds (relative to the recording's latest event). Defaults to False."
        ),
    ] = False,
) -> dict:
    """Return recording metadata and a bounded, filterable topic list.

    Reports capture duration, NT event span, sample and topic counts, file size,
    and timestamps. Legacy files without a sidecar fall back to event span.
    ``topic_count`` covers the whole file; ``matching_topic_count``,
    ``topics_returned``, and ``topics_truncated`` track filtered results. Set
    ``include_activity=True`` to add per-topic timing stats for returned topics.
    """
    dir_ = output_dir or os.environ.get("NT_RECORDINGS_DIR", "./recordings")
    recording_id, error = _closed_recording_id(recording_id, dir_)
    if error:
        return {"recording_id": recording_id, "error": error}
    try:
        result = nt_recorder.get_recording_info(
            recording_id,
            dir_,
            prefix,
            regex,
            wildcard,
            topic_limit,
            include_activity,
        )
    except ValueError as exc:
        return {"error": str(exc)}
    while result["topics"] and len(json.dumps(result)) > _MAX_RESPONSE_CHARS:
        removed = result["topics"].pop()
        result["topics_returned"] = len(result["topics"])
        result["topics_truncated"] = True
        if "activity" in result:
            result["activity"].pop(removed, None)
            result["activity_returned"] = len(result["activity"])
            result["activity_truncated"] = True
    return result


@mcp.tool(
    annotations={
        "title": "Read NetworkTables Recording Events",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": False,
    }
)
def nt_query_recording(
    prefixes: SelectedPrefixes = None,
    recording_id: SelectedRecording = None,
    start: StartTime = None,
    end: EndTime = None,
    last_seconds: LastSeconds = None,
    limit: RowLimit = 1000,
    max_rows: RowBudget = 5000,
    sample_interval: SampleInterval = None,
    output: RecordingOutputMode = "samples",
    output_dir: RecordingDirectory = None,
    topics: SelectedTopics = None,
    regex: RegexFilter = None,
    wildcard: WildcardFilter = None,
    time_basis: TimeBasis = "event",
    window_gap_seconds: WindowGap = 1.0,
    table_interval_seconds: TableInterval = 0.1,
    table_max_gap_seconds: TableMaxGap = 1.0,
) -> dict:
    """Query selected events from a closed recording.

    Selectors OR within ``prefixes`` or ``topics`` and AND across kinds. Bare
    ``"/"`` requires a narrowing selector; use ``nt_get_recording_info`` to find
    topic names first.

    Time bounds use ``time_basis="event"`` for NT timestamps or
    ``time_basis="capture"`` for wall-clock ``capture_time`` with ISO-8601 or
    ``+seconds`` offsets on newer files. Every reply echoes the resolved
    ``window``. ``sample_interval`` decimates per-topic events before limits.

    Output modes:
    - ``samples``: timestamp and value rows per topic.
    - ``summary``: stats over retained rows, including ``std``, ``effective_hz``,
      ``max_gap_seconds``, and ``span_seconds``.
    - ``windows``: contiguous activity intervals split at ``window_gap_seconds``.
    - ``table``: common grid spaced by ``table_interval_seconds``, carrying
      values forward up to ``table_max_gap_seconds`` over all window samples.

    ``limit`` caps items per topic for samples, summary, and windows; ``max_rows``
    caps total rows. Responses stay under 60,000 serialized characters and always
    report ``rows``, ``total_rows``, and ``truncated``, plus ``columns_truncated``
    when table columns are dropped.
    """
    if output not in ("summary", "samples", "windows", "table"):
        return {
            "recording_id": recording_id,
            "output": output,
            "error": (
                f"unknown output mode {output!r}; valid modes: "
                "'summary', 'samples', 'windows', 'table'"
            ),
            "rows": 0,
            "total_rows": 0,
            "truncated": False,
        }
    selector, selector_error = _topic_selector(prefixes, topics, regex, wildcard)
    if selector_error is not None:
        return {
            "recording_id": recording_id,
            "error": selector_error,
            "rows": 0,
            "total_rows": 0,
            "truncated": False,
        }
    assert selector is not None
    if selector.bare_root_only:
        return {
            "recording_id": recording_id,
            "error": (
                "prefix '/' matches every topic in the recording; narrow it "
                "(e.g. '/SmartDashboard/'); nt_get_recording_info lists "
                "topic names for a narrower query"
            ),
            "rows": 0,
            "total_rows": 0,
            "truncated": False,
        }
    dir_ = output_dir or os.environ.get("NT_RECORDINGS_DIR", "./recordings")
    recording_id, error = _closed_recording_id(recording_id, dir_)
    if error:
        return {
            "recording_id": recording_id,
            "error": error,
            "topics": {},
            "rows": 0,
            "total_rows": 0,
            "truncated": False,
        }
    try:
        window = nt_recorder.describe_window(
            recording_id=recording_id,
            output_dir=dir_,
            start=start,
            end=end,
            last_seconds=last_seconds,
            time_basis=time_basis,
        )
    except ValueError as exc:
        return {
            "recording_id": recording_id,
            "error": str(exc),
            "topics": {},
            "rows": 0,
            "total_rows": 0,
            "truncated": False,
        }
    if output == "table":
        try:
            table = nt_recorder.build_table(
                prefixes=prefixes,
                recording_id=recording_id,
                output_dir=dir_,
                sample_interval=sample_interval,
                topics=topics,
                regex=regex,
                wildcard=wildcard,
                interval_seconds=table_interval_seconds,
                max_gap_seconds=table_max_gap_seconds,
                max_rows=max_rows,
                time_basis=time_basis,
                window=window,
            )
        except ValueError as exc:
            return {
                "recording_id": recording_id,
                "error": str(exc),
                "columns": [],
                "table": [],
                "rows": 0,
                "total_rows": 0,
                "truncated": False,
            }
        return _bound_table_response(
            {
                "recording_id": recording_id,
                "window": window,
                "columns": table["columns"],
                "table": table["table"],
                "rows": len(table["table"]),
                "total_rows": table["total_rows"],
                "truncated": table["truncated"],
                "interval_seconds": table["interval_seconds"],
                "max_gap_seconds": table["max_gap_seconds"],
            },
            _MAX_RESPONSE_CHARS,
        )
    if output == "windows":
        windows = nt_recorder.get_windows(
            prefixes=prefixes,
            topics=topics,
            regex=regex,
            wildcard=wildcard,
            recording_id=recording_id,
            output_dir=dir_,
            limit=limit,
            gap_seconds=window_gap_seconds,
            time_basis=time_basis,
            return_meta=True,
            window=window,
        )
        return _bounded_events(
            {
                "recording_id": recording_id,
                "window": windows["window"],
                "topics": windows["topics"],
                "total_rows": windows["total_rows"],
            },
            "topics",
            "windows",
            max_rows,
        )
    result = nt_recorder.subscribe_offline(
        prefixes=prefixes,
        recording_id=recording_id,
        output_dir=dir_,
        limit=limit,
        sample_interval=sample_interval,
        format="samples",
        return_meta=True,
        topics=topics,
        regex=regex,
        wildcard=wildcard,
        time_basis=time_basis,
        window=window,
    )
    return _bounded_events(
        {
            "recording_id": recording_id,
            "window": result["window"],
            "topics": result["topics"],
            "total_rows": result["total_rows"],
        },
        "topics",
        output,
        max_rows,
    )


# -- robot-side debug agent ------------------------------------------------

DebugTimeout = Annotated[
    float,
    Field(
        gt=0,
        le=60,
        allow_inf_nan=False,
        description=(
            "Maximum seconds to wait for the robot agent's reply, up to 60. "
            "A miss is diagnosed, not dropped: agent_not_installed (no agent), "
            "loop_stalled (inconclusive: equal Beat snapshots and no matching "
            "ActiveRequest) or still_running (a matching ActiveRequest proves "
            "entry, or Beat changed; neither proves completion). A retained "
            "Resp reply with this id is completion. Check before repeating a "
            "side-effecting request."
        ),
    ),
]
StatusTimeout = Annotated[
    float,
    Field(
        gt=0,
        le=60,
        allow_inf_nan=False,
        description=(
            "Maximum seconds for this liveness probe, up to 60. An absent "
            "agent is agent_not_installed; an agent that publishes Beat but "
            "does not answer is a plain timeout, not loop_stalled."
        ),
    ),
]


def _bounded_log_records(response: dict, key: str) -> tuple[dict, bool]:
    """Clip ``response[key]``'s records to the character ceiling, newest first.

    ``enforce_max_chars`` keeps rows in list order and drops the tail, so the
    list is handed over newest-first and reversed back afterwards: the records
    that survive are the most recent ones, and they stay in chronological
    order. Returns the bounded response and whether any record was dropped.
    """
    records = response.get(key)
    if not isinstance(records, list) or not records:
        return response, False
    response[key] = list(reversed(records))
    response = enforce_max_chars(response, key, _MAX_RESPONSE_CHARS)
    response[key] = list(reversed(response[key]))
    return response, len(response[key]) < len(records)


# Serialized characters kept free for drained log records in a run reply, so
# an 8 KB stdout cannot starve the log list of its whole budget.
_DEBUG_LOG_BUDGET = 20_000

# Fields halved in order when a debug reply exceeds the character ceiling.
_DEBUG_TEXT_FIELDS = (
    "result_repr",
    "stdout",
    "stderr",
    "repr",
    "doc",
    "signature",
)

# Trim ``error``, ``message``, and ``hint`` only above this length so short
# machine error codes never get cut in half.
_DEBUG_LONG_TEXT_FIELDS = ("error", "message", "hint")
_DEBUG_LONG_TEXT_THRESHOLD = 512
_DEBUG_NAME_LISTS = (
    "warnings",
    "members",
    "namespace_keys",
    "loaded_project_modules",
)


def _serialized_size(response: dict) -> int | None:
    """Serialized length of ``response``, or None when it cannot be measured."""
    try:
        return len(json.dumps(response))
    except (TypeError, ValueError, RecursionError):
        return None


def _halve_text(value: Any) -> tuple[Any, bool]:
    """Halve a string; returns ``(new_value, changed)``."""
    if isinstance(value, str) and value:
        return value[: len(value) // 2], True
    return value, False


def _shrink_string_list(items: Any) -> tuple[Any, bool]:
    """Halve a name list, or a lone long name; returns ``(new, changed)``."""
    if not isinstance(items, list) or not items:
        return items, False
    if len(items) > 1:
        return items[: len(items) // 2], True
    value, changed = _halve_text(items[0])
    if changed and len(value) > 64:
        return [value], True
    return [], True


def _trim_debug_fields(response: dict, touched: set[str]) -> bool:
    """One halving pass over the known text-bearing debug fields."""
    changed = False
    for key in _DEBUG_TEXT_FIELDS:
        value, hit = _halve_text(response.get(key))
        if hit:
            response[key] = value
            touched.add(key)
            changed = True
    exception = response.get("exception")
    if isinstance(exception, dict):
        value, hit = _halve_text(exception.get("traceback"))
        if hit:
            exception["traceback"] = value
            touched.add("exception")
            changed = True
    value, hit = _halve_text(response.get("traceback"))
    if hit:
        response["traceback"] = value
        touched.add("traceback")
        changed = True
    for key in ("records", "logs"):
        items = response.get(key)
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            value, hit = _halve_text(item.get("text"))
            if hit:
                item["text"] = value
                touched.add(key)
                changed = True
    for key in _DEBUG_NAME_LISTS:
        value, hit = _shrink_string_list(response.get(key))
        if hit:
            response[key] = value
            touched.add(key)
            changed = True
    for key in _DEBUG_LONG_TEXT_FIELDS:
        value = response.get(key)
        if isinstance(value, str) and len(value) > _DEBUG_LONG_TEXT_THRESHOLD:
            response[key] = value[: len(value) // 2]
            touched.add(key)
            changed = True
    return changed


def _trim_debug_response(
    response: dict, *, ceiling: int = _MAX_RESPONSE_CHARS
) -> dict:
    """Trim debug reply text and name lists until it fits ``ceiling``.

    Halves known text fields and name lists in order, setting ``truncated``
    (and ``logs_truncated`` if logs changed) whenever anything shrinks.
    """
    touched: set[str] = set()
    while True:
        if touched:
            response["truncated"] = True
            if "logs" in touched:
                response["logs_truncated"] = True
        size = _serialized_size(response)
        if size is None or size <= ceiling:
            return response
        if not _trim_debug_fields(response, touched):
            return response


def _bound_run_response(response: dict) -> dict:
    """Cap a run reply under the ceiling while reserving room for newest logs.

    Trims non-log fields first with ``_DEBUG_LOG_BUDGET`` held back, drops old
    log records newest-first, then applies a final generic pass.
    """
    if "logs" not in response:
        return _trim_debug_response(response)
    size = _serialized_size(response)
    if size is not None and size <= _MAX_RESPONSE_CHARS:
        return response
    logs = response.pop("logs")
    ceiling = _MAX_RESPONSE_CHARS
    if logs:
        ceiling -= _DEBUG_LOG_BUDGET
    response = _trim_debug_response(response, ceiling=ceiling)
    response["logs"] = logs
    response, dropped = _bounded_log_records(response, "logs")
    if dropped:
        response["logs_truncated"] = True
    return _trim_debug_response(response)


@mcp.tool(
    annotations={
        "title": "Robot Debug Agent Status",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_debug_status(timeout_seconds: StatusTimeout = 2.0) -> dict:
    """Check whether the robot debug agent is installed, reachable, and looping.

    Call this first when debug tools fail or before running code on an unfamiliar
    robot. It is the only token-exempt debug op, separating
    ``agent_not_installed`` (no ``/Debug/Beat``), ``token_required: true`` (set
    ``NT_DEBUG_TOKEN``), and plain ``timeout`` (agent present but silent).

    Returns agent and Python versions, robot class, driver station state, loop
    timing, and config. It checks loop liveness rather than a specific request,
    and clips ``namespace_keys`` with ``truncated=True`` under the 60,000-char
    ceiling.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    return _trim_debug_response(
        await DebugClient(manager).status(timeout=timeout_seconds)
    )


@mcp.tool(
    annotations={
        "title": "Run Python on the Robot",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_debug_run(
    code: Annotated[
        str,
        Field(
            min_length=1,
            description=(
                "Python source to execute in the agent's persistent namespace. "
                "An expression returns its repr; statements run for effect. "
                "The whole request must stay under the 640 KB request limit."
            ),
        ),
    ],
    mode: Annotated[
        Literal["auto", "eval", "exec"],
        Field(
            description=(
                "auto tries expression first and falls back to statements; "
                "eval requires an expression; exec requires statements."
            )
        ),
    ] = "auto",
    timeout_seconds: DebugTimeout = 10.0,
    clear_logs: Annotated[
        bool,
        Field(
            description=(
                "True drains log records collected since the last drain into "
                "this response's logs, leaving this run's own output readable "
                "via nt_debug_logs; False leaves the ring untouched."
            )
        ),
    ] = True,
) -> dict:
    """Run Python in the robot debug agent's persistent namespace.

    Namespace starts with ``robot``, ``wpilib``, ``commands2``, ``ntcore``,
    ``math``, ``time``, and loaded top-level project modules. Import anything
    else in ``code``.

    Returns ``result_repr``, ``stdout``, ``stderr``, ``exception``,
    ``truncated``, and drained ``logs``. Code exceptions never crash the robot
    loop. Result, stdout, and stderr clip at 8 KB each, and the whole reply
    stays under 60,000 characters. ``clear_logs=True`` drains earlier records
    before executing so this run's output stays readable via ``nt_debug_logs``;
    log clipping sets both ``truncated`` and ``logs_truncated``.

    Transport failures report ``error`` as ``agent_not_installed``,
    ``unauthorized``, ``busy``, ``not_connected`` (connect/disconnect race),
    ``invalid_response`` (non-object ``/Debug/Resp``, no ``hint`` or ``beat_*``),
    ``still_running``, or ``loop_stalled`` (inconclusive). Check retained
    ``/Debug/Resp`` for your request id before repeating a side-effecting call;
    ``request_started`` proves only entry, not completion.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    response = await DebugClient(manager).request(
        "run",
        {"code": code, "mode": mode, "clear_logs": clear_logs},
        timeout=timeout_seconds,
    )
    return _bound_run_response(response)


@mcp.tool(
    annotations={
        "title": "Inspect a Live Robot Object",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    }
)
async def nt_debug_inspect(
    target: Annotated[
        str,
        Field(
            min_length=1,
            description=(
                "Dotted path resolved in the nt_debug_run namespace, such as "
                "robot, robot.driver, math.sqrt, or a loaded project module."
            ),
        ),
    ],
    members: Annotated[
        bool,
        Field(
            description=(
                "True lists the object's public attribute names; False returns "
                "only its repr/type and, for callables, signature and doc."
            )
        ),
    ] = False,
    timeout_seconds: DebugTimeout = 5.0,
) -> dict:
    """Inspect a live object in the ``nt_debug_run`` namespace.

    Returns ``repr``, qualified ``type``, callable ``signature`` and ``doc``,
    plus sorted public attribute names when ``members=True``. Missing paths
    return ``unknown_target``; timeouts report transport errors. Long replies
    clip under 60,000 characters with ``truncated=True``.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    response = await DebugClient(manager).request(
        "inspect",
        {"target": target, "members": members},
        timeout=timeout_seconds,
    )
    return _trim_debug_response(response)


@mcp.tool(
    annotations={
        "title": "Read Robot Debug Logs",
        "readOnlyHint": False,
        "destructiveHint": True,
        "idempotentHint": False,
        "openWorldHint": True,
    }
)
async def nt_debug_logs(
    limit: Annotated[
        int,
        Field(
            ge=1,
            le=200,
            description=(
                "Newest records to return, from 1 to 200 (the ring's size); "
                "older matching records are dropped, not summarized."
            ),
        ),
    ] = 50,
    since: Annotated[
        int | None,
        Field(
            ge=0,
            description=(
                "Exclusive sequence cursor: only records with a newer seq are "
                "returned. Omit to read the newest records regardless of seq."
            ),
        ),
    ] = None,
    clear: Annotated[
        bool,
        Field(
            description=(
                "True empties the whole ring after the snapshot, including "
                "records that limit did not return; False keeps them for a "
                "later read."
            )
        ),
    ] = False,
    timeout_seconds: DebugTimeout = 2.0,
) -> dict:
    """Read recent records from the robot debug log ring.

    Collects captured ``nt_debug_run`` output and exceptions swallowed by the
    runtime guard. Identical tracebacks coalesce into one record with an
    incrementing ``count``. The ring holds up to 200 records of 2 KB each.

    Pass the returned ``next_seq`` as ``since`` to read only newer entries.
    ``clear=True`` empties the ring after snapshotting without resetting the
    sequence counter. Replies stay under 60,000 characters by dropping the
    oldest records first and setting ``truncated=True``. An empty ``records``
    list means no new logs; transport failures return ``error``.
    """
    if not manager.is_connected():
        return {"connected": False, "error": "NT server disconnected"}
    response = await DebugClient(manager).request(
        "logs",
        {"limit": limit, "since": since, "clear": clear},
        timeout=timeout_seconds,
    )
    response, _ = _bounded_log_records(response, "records")
    return _trim_debug_response(response)


def main() -> None:
    mcp.run()
