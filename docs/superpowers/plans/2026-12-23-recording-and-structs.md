# Recording and NT4 structures Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make human-paced captures reliable and preserve structured telemetry.

**Architecture:** NTManager decodes values and identifies snapshots. Recorder owns disk limits and offline clocks; the MCP layer owns notifications.

**Tech Stack:** Python, pyntcore, FastMCP, pytest.

**Spec:** [Approved design](../specs/2026-12-23-recording-and-structs-design.md)

## Global Constraints

Python 3.10+, pinned dependencies, existing response limits. No struct writes.

## Review Focus

- Missing nested schema: marker until available.
- Bad array length: reject partial records.
- Retained-only topics: discoverable without live activity.
- Oversized first line: valid empty file.
- Repeated calls: warning delivered once.

### Task 1: Decode at the NT boundary

- [ ] Add `tests/test_nt_structs.py` and update `tests/test_nt_manager.py`: assert nested arrays decode, malformed data and missing schemas yield markers, later schemas work and loopback streams match reads.
- [ ] Run `uv run --with pytest pytest tests/test_nt_structs.py tests/test_nt_manager.py -q` and confirm raw-value failures.
- [ ] Add `nt_mcp_server/nt_structs.py` with `decode(type_str: str, data: bytes, schema) -> dict | list`; integrate in `nt_manager.py` and replace raw null fallback in `nt_types.py`.
- [ ] Repeat until green and commit the decoder and tests.

### Task 2: Preserve snapshots and select clocks

- [ ] In `tests/test_nt_recorder.py` and `tests/test_mcp_server.py`, assert retained-only topics survive replay, capture activity skips snapshots, explicit event and legacy null reads work.
- [ ] Run `uv run --with pytest pytest tests/test_nt_recorder.py tests/test_mcp_server.py -q` and confirm clock failures.
- [ ] Pass `immediate: bool` from `nt_manager.py` to `nt_recorder.py`; resolve omitted `time_basis` once per file and expose through `__init__.py` for info and all query modes.
- [ ] Repeat until green and commit clock changes and tests.

### Task 3: Stop and report at disk limits

- [ ] Extend the same suites with oversized first line, exact byte boundary, row cap and one-shot MCP warning assertions. Remove idle-stop cases.
- [ ] Repeat task 2 command and confirm ceiling failures.
- [ ] In `nt_recorder.py` and `__init__.py`, enforce `max_bytes=104857600`, `max_rows=None`, persist byte counts and stop reasons, log and queue bounded warnings, remove idle watchdog and update README and AGENTS.
- [ ] Run `uv run --with pytest pytest tests/ -q` to green, check `git diff --check`, commit, review and publish against main.
