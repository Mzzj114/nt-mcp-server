# Leftover references and dead-code audit

Date: 2026-12-28

Scope: trace everything reachable from the 17 MCP tools (`nt_mcp_server.__init__`),
the recording lifecycle, and the robot-side debug protocol. Callers in tests,
tools, docs, and skills were treated as non-production unless the path is
indirectly used by an MCP tool.

## Summary

The MCP surface is clean at the tool-list level, but several older direct-call
APIs remain alive only through tests. The most significant leftovers are:

- The retired standalone recorder's `duration`, filename fallback, and
  unlimited-byte options in `Recorder`.
- Reader-only branches in `get_windows` / `subscribe_offline` that
  `nt_query_recording` never reaches.
- Debug patch/revert-era fields and unused protocol constants.
- A broken `tools/mcp_client_check.py` that still calls removed `nt_get`.
- Stale test names/docstrings, docs, skills, and ignored build/output artifacts.

## 1. Production code unreachable from MCP tools

### `nt_recorder.Recorder` — leftover standalone-recorder API

The standalone recorder CLI was removed in `0506116`, but these constructor
features remain and are only used by tests:

- **`duration` parameter + `asyncio.timeout` branch** —
  `nt_recorder.py:46,66,102-112`
  - MCP always passes `duration=None` at `__init__.py:826-840`.
  - Tests use `duration=...` in roughly two dozen places in
    `test_nt_recorder.py` and `test_mcp_server.py`.
- **`recording_id=None` filename fallback** — `nt_recorder.py:93-95`
  - MCP always supplies a recording ID (`__init__.py:825,834`).
- **`max_bytes=None` unlimited path** — `nt_recorder.py:55,201,215`
  - MCP schema requires `max_bytes >= 1` (`__init__.py:792-798`) and always
    passes an integer.
  - Exercised only by `test_recorder_can_run_without_byte_cap` and the
    byte-limit tests (`test_nt_recorder.py:348-366`).

### `nt_recorder` reader API — direct-only modes and parameters

MCP calls the readers only in one shape:

- `get_windows(..., return_meta=True, window=window)` —
  `__init__.py:1143-1156`
- `subscribe_offline(..., format="samples", return_meta=True, window=window)` —
  `__init__.py:1168-1181`

Because `nt_query_recording` always resolves bounds through `describe_window`
first, these reader paths are unreachable from MCP:

- `subscribe_offline(format="summary")` and its `summarize` import —
  `nt_recorder.py:16,886,903,967-970`
  - MCP summary generation happens in `_bounded_events`
    (`__init__.py:415-443`), not in `subscribe_offline`.
- `return_meta=False` legacy return shapes:
  - `subscribe_offline`: `nt_recorder.py:930-931,974` (tested at
    `test_nt_recorder.py:840-853`)
  - `get_windows`: `nt_recorder.py:808-809,862`
- `start` / `end` / `last_seconds` reader arguments and window-resolution
  branches:
  - `get_windows`: `nt_recorder.py:781-783,813-822`
  - `subscribe_offline`: `nt_recorder.py:881-883,935-944`
- **`_apply_time_filter`** — `nt_recorder.py:496-518`
  - Only called from the unreachable `return_meta=False` branches above.
- `_reader_basis` default/conflict branches — `nt_recorder.py:400-409`
  - MCP passes both a resolved `window` and matching `time_basis`, so the
    default and conflict paths are only hit by direct tests.
- `describe_window(recording_id=None)` latest-file fallback —
  `nt_recorder.py:595-614`
  - MCP always resolves the recording ID before calling it.

### Debug leftovers from removed or non-MCP operations

- **`nt_debug.py` unused error constants** — `ERROR_UNAUTHORIZED`,
  `ERROR_DUPLICATE_REQUEST_ID`, `ERROR_UNKNOWN_OP` at
  `nt_debug.py:51,54,59` (also listed in `__all__` lines 37,40,45). They are
  never referenced anywhere; tests use the string literals.
- **`DebugClient.__init__` unused configuration parameters** — `token=` and
  `prefix=` at `nt_debug.py:128-138`. Every caller uses
  `DebugClient(manager)` only (`__init__.py:1416,1484,1532,1597`); token comes
  from `NT_DEBUG_TOKEN`, prefix is fixed to `/Debug`.
- **Debug response trimmer leftovers from the removed patch/revert op** —
  `__init__.py:1264-1269,1315-1319`:
  - `_DEBUG_NAME_LISTS` still includes `"warnings"` and
    `"loaded_project_modules"`.
  - `_trim_debug_fields` handles a top-level `"traceback"` that current
    `debug_agent` never emits (it emits `exception.traceback`).
  - `test_debug_tools.py:868-882` tests these removed-patch fields
    (`module_not_loaded`, `warnings`).
- **`debug_agent.py` stale remnants**:
  - `_MISSING` comment says “Sentinel recorded in the undo history for a name
    the patch created” (`debug_agent.py:113`) — the patch engine was removed;
    it is only used by `_loop_method` now.
  - `_wrapped_loop_methods` (`debug_agent.py:216,237`) is never read by
    production code — only by tests (`test_debug_agent.py:378,405-406,636`).
  - `capture_stdout` (`debug_agent.py:169,177,634`) is never set to `False` by
    any test/doc and is not exposed through MCP; only reported in status.
- **Minor unused knob**: `NTManager.wait_for_value` accepts `poll_interval`
  (`nt_manager.py:428`) but no caller ever overrides it.

### Low-confidence / possibly intentional

Sidecar metadata fields written in `Recorder._write_metadata`
(`nt_recorder.py:132-156`) but never read by any reader: `schema_version`,
`recording_id`, `prefixes`, `topics`, `regex`, `wildcard`, `sample_interval`,
`change_only`, `rows`, `topic_count`, `truncated`. Some may be intended for
human or external inspection.

## 2. Broken or stale scripts and tests

### `tools/mcp_client_check.py` is broken against the current 17-tool server

- Docstring and code still call the removed tool `nt_get`:
  - `tools/mcp_client_check.py:4,158,164,166`
- Expects the old wrapped `{value: ...}` response instead of
  `nt_read_topics` returning `{values: {...}}`.
- This is the clearest stale executable reference.

### Tests still named/commented after removed tools

`tests/test_mcp_server.py`:

- `test_nt_query_single_topic_*` at lines `898, 926, 1262, 1296, 1556, 1778`
  — bodies call `nt_query_recording`.
- `test_budget_subscribe_offline_max_rows_truncates` at line `1735`.
- `test_nt_query_recording_summary` docstring says “subscribe_offline with
  format=summary” at line `1211`.
- `test_query_unknown_output` uses removed output mode `"table"` at line
  `1107`.
- `test_nt_set_type_warning` / `test_nt_set_strict_type_check` at lines
  `486,503` still use the old `nt_set` name.
- `test_recording_warning_once` asserts removed parameter `idle_stop_seconds`
  is absent at line `855` (regression guard, but stale reference).

`tests/test_nt_recorder.py`:

- Module docstring only mentions `list_recordings` and `subscribe_offline`
  (`lines 1-8`).
- Tests exercise dead direct-only paths:
  - `test_reader_subscribe_offline` `114`, `..._summary` `140`,
    `..._requires_valid_selector` `185`
  - `test_reader_windows_split_on_quiet_gap` `294`,
    `..._respects_time_filter_and_limit` `313`
  - `test_reader_summary_reports_rate_gaps_and_std` `438`
  - `test_reader_default_path_has_no_meta_keys` `840`
  - `test_reader_subscribe_offline_return_meta_counts_past_limit` `814`
  - `test_recorder_can_run_without_byte_cap` `348`
- `Recorder(..., duration=...)` is used throughout `test_nt_recorder.py` and 13
  times in `test_mcp_server.py` solely to terminate test captures.

Other stale test details:

- `tests/test_response_budgets.py:1` docstring says “shared with live
  sampling” — live sampling was removed.
- Unused imports left behind:
  - `tests/test_debug_agent.py:13` `traceback`
  - `tests/test_debug_tools.py:16,19` `sys`, `types`
  - `tests/test_nt_manager.py:19` `DEFAULT_SERVER_PORT`

## 3. Stale docs and skills

- `skills/nt-mcp-workflow/references/analysis-gotchas.md:47` mentions internal
  `subscribe_offline`, `list_recordings`, and `Recorder` in user-facing skill
  docs (functions still exist, but it is internal-API leakage).
- `skills/nt-mcp-workflow/references/replay-recording.md` is outdated:
  - line 39 says “Both modes” (now three: samples/summary/windows)
  - line 46 says time bounds default to NT event timestamps (current default
    is capture when available)
  - line 52 omits windows and `window_gap_seconds`
- `docs/agent-integration-tests.md:8` says the dedicated fixture “has yet to
  be implemented”, although `integration/fixtures/` exists.
- `docs/agent-integration-tests.md:69`, `integration/fixtures/wire_robot.py:6`,
  and `integration/fixtures/README.md:10` say “the installed `DebugAgent`” —
  the installer CLI (`nt-debug-install`) was removed in `603975c`.
- Historical design/plan docs still describe removed `nt_debug_patch` /
  `nt_debug_revert` / `debug_install.py`:
  - `docs/superpowers/plans/2026-11-29-live-robot-debug.md`
  - `docs/superpowers/specs/2026-11-29-live-robot-debug-design.md`
  - Fine if intentionally archival; otherwise stale.
- `nt-mcp-notes.md` is an outdated September 2026 incident note referencing old
  tool names and workaround scripts.

## 4. Ignored/generated stale artifacts on disk

Not tracked, but still present in the workspace:

- `tools/.f3-output.txt` / `tools/.offline-qa-output.txt` reference removed
  `nt_get_history`, `nt_subscribe_offline`, `nt_list_topics_offline`
- `tests/.pytest-report.txt` is from an old 39-test run with `nt_get*` /
  `nt_subscribe*` tests
- `tests/.server-smoke.txt`, `tools/.e2e-output.txt`,
  `tools/.mcp-registration.txt`
- `build/lib/nt_mcp_server/debug_install.py`
- `__pycache__/debug_install.cpython-314.pyc`
- `tests/__pycache__/test_debug_install.cpython-314-pytest-9.1.1.pyc`
- `nt_mcp_server.egg-info/`

## Suggested cleanup order

1. Remove `Recorder` standalone leftovers: `duration`, timeout branch, filename
   fallback, `max_bytes=None`; update test helpers to use `stop_event` or
   `nt_start_recording`.
2. Narrow `get_windows` / `subscribe_offline` to the shape
   `nt_query_recording` actually uses (or explicitly document them as supported
   direct API and keep tests). Remove `format="summary"`, `return_meta=False`,
   and `_apply_time_filter` if not needed.
3. Remove debug trimmer/constant/patch-era leftovers (`warnings`,
   `loaded_project_modules`, top-level `traceback`, unused `nt_debug`
   constants, `DebugClient` unused params).
4. Fix `tools/mcp_client_check.py` to call `nt_read_topics`, rename stale
   tests/docstrings, remove unused test imports.
5. Clean stale docs/skills and ignored build/output artifacts.
