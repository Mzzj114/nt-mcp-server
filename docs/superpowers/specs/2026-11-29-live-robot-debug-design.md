# Live robot debug agent over NetworkTables — design

> **Archive:** This design predates removal of the installer and patch/revert
> operations. See the [current debug guide](../../../README.md#live-debug-channel).

> **Split (2026-11-30):** the in-memory patch engine (`nt_debug_patch` /
> `nt_debug_revert`) is reviewed separately in a stacked PR. This document is
> the combined design; the patch sections describe that companion change. The
> channel core — `status`, `run`, `inspect`, `logs`, correlation, guards and
> logs — lands first.

Date: 2026-11-29 (revision 5: SSH fast-deploy split out as separate tooling)
Status: approved — approach A; runtime errors from patched code are swallowed and
reported by default, with `swallow=False` available
Repos touched: `nt-mcp-server` (client tools), robot project (one drop-in module)

Related but out of scope: `docs/ideas/2026-11-29-fast-robot-deploy-ssh.md` —
push changed files over SSH and restart the robot program without a full deploy.
That is a faster `robotpy deploy` and serves humans as much as agents, so it is
being considered as its own tooling. This document covers only the debug channel:
running code on a running robot and changing it in memory.

## Intent

An agent debugging a running robot currently hand-writes `/Debug/Cmd` and polls
`/Debug/Out` through the generic `nt_write_topics` / `nt_read_topics` tools. That
works, but it is not a usable REPL client:

- `/Debug/Out` carries no command id, and `nt_read_topics` waits for a *valid*
  value rather than a *new* one, so a read after a write usually returns the
  **previous** command's result. The failure is silent, not an error.
- NT suppresses a write whose value is unchanged (measured: `Value.time()` does
  not move on an identical rewrite), so re-running the same code is a no-op.
- A single `eval`/`exec` blob mixes `print()` output, the `repr`, and the
  traceback, truncated at 4096 chars, with no duration and no "did it run".
- A blocking command stalls the loop and is indistinguishable from a crash.
- The eval namespace is only `robot`, `wpilib`, `commands2`, `ntcore`.
- There is no way to see the robot's own tracebacks on hardware, and an exception
  in `robotPeriodic` kills the robot program outright
  (`wpilib/_impl/start.py` re-raises out of `startCompetition`).

The goal is a **dedicated debug channel** with correlated request/response,
structured results, visible robot logs, and **live in-memory code patching** that
changes the running robot immediately.

## The workflow this serves

1. Deploy new code with normal tooling.
2. Observe a problem.
3. Patch the running robot in memory: push new source for one already-imported
   module, state preserved.
4. See whether it worked, in the same tool call.
5. When it works, stop the robot, edit the laptop, redeploy.

## Goals

- An agent can run code on the robot and get back a trustworthy, structured
  result that is provably the answer to *its* request.
- An agent can push a new version of any already-imported project module and have
  the running robot behave differently on the next call, with the tool reporting
  exactly what was rebound and what was not.
- The robot's own `print()` output and captured tracebacks are readable over NT.
- A bad patch cannot kill the robot program; its error comes back as data.
- Failure diagnosis is explicit: "agent not installed", "unauthorized", "loop
  stalled", "still running", and "raised" are distinct, never one silent timeout.

## Non-goals

- No persistence on the roboRIO. Nothing is written to the robot filesystem.
  Live patches live in memory only and die with the process. The laptop project
  stays the single source of truth; redeploy overwrites everything.
- No file transfer, no restart, no shell. Those belong to the fast-deploy tooling
  described in the related document.
- Not a competition tool. Off by default, gated by an explicit enable plus an
  optional shared token.
- No new network port. Everything is NT4 on the existing server.
- No preemption. A patched function that blocks forever cannot be interrupted;
  recovery is restarting the robot process by whatever means the operator already
  has (`robotpy deploy`, or the DS), and the client says so.

## Anti-goals

- A tool that reports success without evidence that the robot changed.
- A patch that silently applies to nothing (target not imported, or the changed
  function was captured as a bound callback before the patch).
- Leaving files, backups, or `sys.path` edits behind on the robot.
- Pretending an authorization failure or a duplicate request is a timeout.

## Constraints established by measurement and source reading

| Fact | Value |
| --- | --- |
| 64 KB string over NT4 | intact, ~210 ms round-trip on loopback |
| 1 MB string | intact |
| 4 MB string | dropped by NT with `dropping value set due to memory limits` |
| Identical string rewrite | `Value.time()` unchanged → receiver cannot detect it |
| Exception in `robotPeriodic` | propagates out of `startCompetition`; the program exits |
| `TimedCommandRobot.__init__` | registers `CommandScheduler.getInstance().run` via `addPeriodic` |

The last two rows are the important ones. `addPeriodic` callbacks run on a HAL
Notifier thread, not the main thread, and they were registered in `__init__`
before any debug agent exists. `CommandScheduler.run` is where every command's
`execute()` and every subsystem's `periodic()` runs. So a guard installed on the
`Robot` class's own periodic methods does **not** cover the most likely patch
targets — and this robot also registers
`addPeriodic(self.swerve.publishTelemetry, 0.1)`, another bound method captured
before the agent exists.

Two consequences drive the design:

1. Guards must be attached to *the patched functions themselves*, not only to the
   robot's loop methods. That is the only placement that works regardless of
   which thread calls the code.
2. Code captured as a bound method before the patch keeps running the **old**
   function object forever. This is not fixable in general and must be surfaced,
   not hidden.

`importlib.reload` is rejected as the mechanism: an instance's `__class__` keeps
pointing at the old class object, so reload alone never changes live behavior.
In-place `setattr` on the existing class object does.

## Approaches considered

**A. Fat agent on the robot speaking a JSON request/response protocol over NT4**
— chosen. Stays on port 5810, so it works on the roboRIO and over the wireless
bridge with no extra firewall work, and reuses the transport that is already
proven. Preserves robot state across a change.

**B. Edit locally and redeploy each iteration** — the correct fallback, and the
only complete one, but the restart cost and state loss are exactly what live
patching is for.

**C. Separate TCP debug server on another port** — real request/response and no
size ceiling, but a second port a field network may block. Rejected.

**D. SSH file push + robot restart** — complete and fast, but it is a faster
deploy rather than a debug channel: it cannot preserve state, and it serves humans
as directly as agents. Split into its own document and out of scope here.

### Patch semantics

1. compile the source (no side effects) — refuse on `SyntaxError`;
2. `exec` it into a **fresh namespace seeded from the live module's `__dict__`**
   with `__name__` set to the target module's name — refuse on any exception;
3. for every class in the new namespace that also exists in the live module,
   `setattr` the new class's attributes onto the **existing class object**, so
   existing instances change behavior on the next call; each rebound function is
   wrapped in the runtime guard (below);
4. update the live module's `__dict__` with the new module-level names, **except
   class objects**, which keep pointing at the live patched class so
   `type(obj) is module.ClassName` and `isinstance` stay coherent;
5. push the classes' previous attribute values and the module names it replaced
   onto a bounded per-module undo stack for `revert`.

Steps 1–2 make the operation all-or-nothing: a broken module body changes
nothing.

Documented limits, reported in the response rather than hidden:

- **Globals are a snapshot.** Functions from the patch see the namespace as it
  was at patch time. A later patch of the same file supersedes them; do not mix.
- **`__init__` changes are not retroactive.** Existing instances keep their state
  and are not re-initialised.
- **Module-level side effects re-run** while loading the new source (a
  module-level `rev.SparkMax(...)` raises `SparkMax instance already created`).
  That is a patch failure and nothing is applied.
- **Removed methods stay on the live class** (deleting could break running code)
  and are reported as `removed`.
- **Bound callbacks captured before the patch keep the old function.** Detected
  best-effort with `gc.get_referrers` on the replaced function; when bound-method
  referrers are found the response carries
  `warnings: ["N bound-method references still use the previous implementation"]`
  and names them when they can be identified. This always applies to
  `addPeriodic(...)` and `Trigger(...)` registrations made in `robotInit`.

## Robot-side module

One self-contained file, `debug_agent.py`, vendored into the robot project and
tracked in the laptop repo (same shape as today's `debug_console.py`). Stdlib
only, plus the `ntcore` / `wpilib` a robot already has. No dependency on
`nt-mcp-server`.

```python
# robot.py
from debug_agent import DebugAgent

def robotInit(self):
    ...
    self.debug = DebugAgent(self)   # last line; installs runtime guards
```

### Topics

| Topic | Type | Direction | Purpose |
| --- | --- | --- | --- |
| `/Debug/Req` | string | client → robot | JSON request, unique `id` |
| `/Debug/Resp` | string | robot → client | JSON response echoing `id` |
| `/Debug/Beat` | double | robot → client | loop counter (monotonic) |
| `/Debug/LoopMs` | double | robot → client | duration of the last loop |

### Request / response

```json
{"id": "1733...-41", "op": "run", "token": "...", "args": {"code": "1+1", "mode": "auto"}}
{"id": "1733...-41", "state": "ok", "op": "run", "ok": true,
 "result_repr": "2", "stdout": "", "stderr": "",
 "exception": null, "duration_ms": 0.4, "truncated": false}
```

**Identity, not ordering.** The robot executes a request when its `id` differs
from the last executed id and is not in its recent-ids set (32 entries). It does
not require increasing ids. This survives an MCP server restart, two clients, and
duplicate delivery, and it is already sufficient to defeat NT's same-value
suppression because every request carries a fresh id. The client generates
`"<startup_millis>-<counter>"` so prefixes from different sessions cannot
collide. A duplicate is answered with
`{"state": "error", "error": "duplicate_request_id"}` — never silence.

`state` is `ok` or `error`; `error` carries a machine-readable `error` code and a
human `message`. Unknown ops and malformed JSON return `state: "error"` with an
`available_ops` list.

### Ops

| Op | Args | Returns |
| --- | --- | --- |
| `status` | — | agent version, python version, robot class, DS mode/enabled, loop count, uptime, last loop ms, `token_required`, config (`capture`, `swallow`), undo depth. **Token-exempt.** |
| `run` | `code`, `mode` (`auto`/`eval`/`exec`), `clear_logs` | `result_repr`, `stdout`, `stderr`, `exception{type,message,traceback}`, `duration_ms`, `truncated`, plus any log records produced since the previous call |
| `inspect` | `target` (dotted path from the eval namespace), `members` (bool) | `repr`, `type`, `signature`/`doc` for callables, `members` list for objects |
| `logs` | `limit`, `since` (record seq), `clear` | `records: [{seq, kind, text, count}]` |
| `patch` | `module`, `source`, `rebind` (default true), `dry_run` | `compile_ok`, `rebind` report per class (`added`/`changed`/`removed`), `warnings`, `duration_ms`, `undo_depth` |
| `revert` | `module` (optional) | restored module, `undo_depth` remaining |

### Namespace

`run` executes in a persistent namespace seeded with `robot`, `wpilib`,
`commands2`, `ntcore`, `math`, `time`, and the robot project's top-level modules
already in `sys.modules`. Anything else must be imported by the caller, so the
namespace never lies about what is loaded.

### Runtime guard

Two placements, both needed:

- **Rebound functions.** Every function `patch` binds onto a live class is wrapped
  so that an exception is recorded in the log ring, published, and swallowed.
  This is the primary protection, because it travels with the code and works on
  the HAL Notifier thread where a `Robot`-method guard cannot see it.
- **Robot loop methods.** `DebugAgent.__init__` wraps the Robot class's
  `robotPeriodic` and each mode's `*Init`/`*Periodic` to catch `BaseException`,
  record it, and return instead of propagating. This covers `run` and any
  non-patched code raising on the main thread.

Repeated identical tracebacks are coalesced: one record, an incrementing `count`.
`DebugAgent(robot, swallow=False)` disables swallowing so stock crash behavior is
available. Swallowing cannot help a function that blocks; that case is reported
by the client as `loop_stalled`, which cannot be recovered in-process — the robot
program has to be restarted.

### Bounded output

- `run` result, stdout, stderr: 8 KB each, `truncated` set when clipped.
- Log ring: 200 records × 2 KB, oldest dropped.
- `patch` source: 512 KB request cap; reports are name lists, never source text.

### Tracebacks after a patch

`patch` compiles with the module's real `__file__` and installs a `linecache`
entry containing the new source, so tracebacks from patched functions show the
**new** lines at the new line numbers — matching the laptop file the agent just
edited. Without this, tracebacks would show old lines under new numbers, which is
worse than no lines. Responses note the patch revision (`module@3`) so a traceback
can be attributed to a specific patch.

### Safety

- `DebugAgent(robot, enabled=True, token=None)`. With `enabled=False` the agent
  installs nothing and announces nothing.
- When `token` is set, every op except `status` requires a matching token;
  mismatches return `state: "error", error: "unauthorized"` with no execution.
- Requests are refused while a previous request is still executing
  (`error: "busy"`).
- A test-only access warning is printed at init.

## MCP server side

New module `nt_mcp_server/nt_debug.py`: the protocol client. Owns request ids,
writes `/Debug/Req`, polls `/Debug/Resp` for the matching id, watches `Beat` and
`LoopMs`, and classifies the outcome. No FastMCP imports. Tools in `__init__.py`
delegate, consistent with the existing layering.

### Tools

| Tool | Blocking | Purpose |
| --- | --- | --- |
| `nt_debug_status()` | ≤2 s | Is the agent present and alive, token required, DS mode, loop rate |
| `nt_debug_run(code, mode, timeout_seconds, clear_logs)` | ≤60 s | Execute code; structured result plus loop errors since the last call |
| `nt_debug_inspect(target, members)` | ≤5 s | Signature/doc/members of a live object |
| `nt_debug_logs(limit, since, clear)` | ≤2 s | Robot print output and captured tracebacks |
| `nt_debug_patch(path, source, module, dry_run, rebind, project_root)` | ≤10 s | Push and apply new module source |
| `nt_debug_revert(module)` | ≤5 s | Restore the previous in-memory bindings |

`nt_debug_patch` reads source from `<project_root>/<path>` by default
(`project_root` argument, else `NT_PROJECT_ROOT`, else the server's cwd) and
derives `module` from the relative path (`subsystems/swerve_drive.py` →
`subsystems.swerve_drive`). Explicit `source` overrides the file read. This keeps
the laptop file and the running robot in agreement, which is the point.

The token comes from the `NT_DEBUG_TOKEN` environment variable, not a tool
parameter, so it never appears in prompts or tool arguments. `nt_debug_status` is
token-exempt and reports `token_required`, so "agent absent" and "token wrong" are
different answers.

### Diagnosis matrix

The client never reports a bare timeout. `status` first classifies the agent, and
long waits compare `Beat` progress:

| Observation | Reported |
| --- | --- |
| no `/Debug/Resp`, no `/Debug/Beat` | `agent_not_installed` — robot running, agent absent or disabled |
| `Beat` present, op returns `unauthorized` | `unauthorized` — token missing or wrong |
| `Beat` stale > 1 s | `loop_stalled` — not recoverable in-process; restart the robot program |
| `Beat` advancing, no matching response | `still_running` with elapsed ms |
| matching response | the op result |

Every response carries `connected`, `op`, `id`, `duration_ms`, and `agent_version`
when known.

## Distribution

The canonical `debug_agent.py` ships inside `nt-mcp-server` so tests exercise
exactly what is deployed. A CLI, `uv run nt-debug-install --project <path>`,
copies it to the project root (refusing to overwrite a file it did not generate),
prints the two-line `robot.py` wiring and a generated `NT_DEBUG_TOKEN` hint. The
file is committed in the robot repo and deployed by normal `robotpy deploy`; the
MCP server never installs anything on the roboRIO.

## Testing

Existing style: a real in-process NT4 server on `127.0.0.1:5810`, no mocks.

- `tests/test_debug_agent.py` (no NT): a class method rebound this way changes an
  existing instance's behavior; `SyntaxError` and a module-level exception leave
  the live class untouched; `revert` restores class attributes *and* module names
  and deletes names the patch added; undo depth is bounded; `__init__` changes do
  not apply retroactively; a rebound function that raises is recorded and
  swallowed; `swallow=False` re-raises; linecache makes a patched traceback show
  new source.
- `tests/test_debug_tools.py` (NT + fake robot + real agent): `status`, `run`
  (expression, statement, exception, `print` capture, truncation), `inspect`,
  `logs` including a captured callback exception, `patch` from the laptop file,
  `revert`, token refusal vs `agent_not_installed` distinction, `busy`,
  `duplicate_request_id`, and `loop_stalled` by freezing the beat.
- One test runs the same command twice back-to-back and asserts both produce
  distinct correct results — the regression this design exists to prevent.

The notifier-thread guard cannot be exercised by the sim harness directly; the
design assumes the worst case and wraps rebound functions, which is correct either
way, and a real-robot check is listed as follow-up before claiming it verified.

## Left to the builder

- Exact JSON field names where the doc fixes only meaning.
- Log `kind` vocabulary (`print`, `error`, `warn`, `info`).
- Whether `inspect` returns bounded source text or only signatures.
- Tool parameter defaults and descriptions matching the existing schema style.
- Sim harness details for the fake robot class.
