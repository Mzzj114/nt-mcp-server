# Audit Cleanup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Remove retired internal paths and make tests, scripts and guidance exercise the current tools.

**Architecture:** The MCP layer selects closed files and bounds responses. The recorder owns capture, time resolution and filtered NDJSON reads. Robot-side guards stay self-contained.

**Tech Stack:** Python >=3.10, FastMCP, pyntcore, uv, pytest.

**Spec:** [Cleanup design](../specs/2026-12-28-audit-cleanup-design.md)

## Global Constraints

Keep 17 tools, 60,000-character response ceilings, NDJSON and sidecars.
Run loopback tests serially on port 5810. Keep fixtures module-local.

## Review Focus

- A quiet capture must stop and close its file.
- A byte limit must never split a line.
- Both clocks must apply inclusive start and exclusive end.
- Window clipping must preserve the pre-limit count.
- Large exceptions must retain short error codes.

---

### Task 1: Capture and queries

Files: `nt_mcp_server/{nt_recorder,__init__}.py`, `tests/{test_nt_recorder,test_mcp_server,test_response_budgets}.py`, `AGENTS.md`.

- [ ] Replace duration-driven fixtures with explicit IDs and scheduled stops. Test quiet capture (`assert recorder.rows == 0`), undersized caps (`assert recorder.bytes_written == 0`) and invalid caps (`with pytest.raises(ValueError)`).
- [ ] Migrate bounds tests to `describe_window(recording_id: str, ...) -> dict` and both readers to required `window: dict` and `recording_id: str`. Check `assert result["window"] == window`, `assert result["rows"] < result["total_rows"]` for clipped windows, and time boundaries on both clocks. Exercise summaries through `nt_query_recording`.
- [ ] Run `uv run --with pytest pytest tests/test_nt_recorder.py tests/test_mcp_server.py -q` and confirm failures for the new contracts.
- [ ] Require `Recorder(..., recording_id: str, max_bytes: int = DEFAULT_MAX_BYTES)`; retain `_run_until_stop`. Remove redundant time, format and return-shape branches. Update tool calls, test names, docstrings and architecture guidance.
- [ ] Repeat the targeted tests and check all pass. Commit capture and query changes.

### Task 2: Debug and polling

Files: `nt_mcp_server/{__init__,nt_debug,debug_agent,nt_manager}.py`, `tests/{test_debug_agent,test_debug_tools,test_nt_manager}.py`.

- [ ] Check guard behavior directly, exercise disabled capture (`assert result["stdout"] == ""`) and nested traceback trimming (`assert result["truncated"]`); check the short error survives.
- [ ] Run `uv run --with pytest pytest tests/test_debug_agent.py tests/test_debug_tools.py tests/test_nt_manager.py -q` to establish coverage.
- [ ] Simplify `DebugClient(manager: NTManager)`, `_install_loop_guards(self) -> None`, active response fields and fixed polling. Remove unused imports and constants.
- [ ] Repeat the targeted tests and check all pass. Commit debug changes.

### Task 3: Client, guidance and local outputs

Files: `tools/mcp_client_check.py`, `skills/nt-mcp-workflow/references/{analysis-gotchas,replay-recording}.md`, `docs/agent-integration-tests.md`, `integration/fixtures/{README.md,wire_robot.py}`, `nt-mcp-notes.md`, November 29 debug plan and spec.

- [ ] Run the old client against a loopback pose publisher; confirm the retired read fails.
- [ ] Use `nt_read_topics(topics=[POSE_TOPIC])`, checking `connected` and `isinstance(result["values"][POSE_TOPIC], float)`. Repeat the roundtrip and require exit 0.
- [ ] Document all three modes, clock defaults, active file restrictions and fixture wiring. Label historical notes. Remove only verified ignored outputs listed by the audit.
- [ ] Run `uv run --with pytest pytest tests/ -q`, `uv run python tools/e2e_check.py`, and `git diff --check`; require success. Review scope and commit client and guidance changes.
