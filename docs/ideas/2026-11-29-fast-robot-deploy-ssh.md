# Idea: a fast deploy path (SSH push + robot restart)

Date: 2026-11-29
Status: **parked / not in scope** — recorded from the live-debug design discussion.
Audience: whoever builds robot tooling next. Written so the facts below do not
have to be rediscovered.

## Why this exists

`robotpy deploy` does far more than the edit needs: it reruns the test suite,
verifies and often re-installs the dependency set on the roboRIO, re-uploads the
*entire* project, then compiles it and restarts. When one Python file changed,
almost all of that is wasted work.

The observation that started this: the expensive parts and the restart are
separable. `robotpy_installer/cli_deploy.py` ends with a single SSH command —
`/usr/local/frc/bin/frcKillRobot.sh -t -r` — which is what actually restarts the
robot program. Everything before it is upload and dependency management.

So a "fast deploy" is possible: ship the few changed files, restart, read the
console. That is roughly what a dev-server hot reload does, and it serves humans
at least as much as agents. It is tooling, not a debug protocol, which is why it
was split out of the in-memory patch agent design
(`docs/superpowers/specs/2026-11-29-live-robot-debug-design.md`).

## Facts verified from the installed toolchain (2026-11-29)

Read from `robotpy_installer` 2026.0.2 and the RobotPy project environment. These
were confirmed in source, not on hardware — see "Unverified" below.

| Fact | Detail |
| --- | --- |
| Restart command | `/usr/local/frc/bin/frcKillRobot.sh -t -r` |
| Kill-only form | `frcKillRobot.sh -t` (deploy uses this before uploading) |
| SSH access | user `lvuser`, empty password, port 22, paramiko (`sshcontroller.py`) |
| Deployed project root | `/home/lvuser/py/` |
| Entry point | `/home/lvuser/py/robot.py` |
| Robot command line | written to `/home/lvuser/robotCommand`, e.g. `env LD_LIBRARY_PATH=/usr/local/frc/lib/ /usr/local/bin/python3 -u -O -m robotpy --main /home/lvuser/py/robot.py run` |
| Post-copy compile step | `python3 -O -m compileall -q -r 5 /home/lvuser/py` |
| Project upload scope | whole project dir, excluding dotfiles, `__pycache__`, `ctre_sim`, `venv`, and `.pyc/.whl/.zip/.gz/.wpilog` files |
| Robot stdout | `FRC_ConsoleTee` → netconsole, UDP 6666; `pynetconsole` (`from netconsole import run`) is the listener `robotpy deploy --nc` uses |
| Deploy dir semantics | `wpilib.getDeployDirectory()` resolves to the deployed project root, so `deploy/pathplanner/*.json` lands at `/home/lvuser/py/deploy/pathplanner/*.json` |

Two non-obvious consequences:

- **Path mapping is 1:1.** A project-relative path maps directly under
  `/home/lvuser/py/`, including non-Python assets. No special-casing needed for
  PathPlanner or other `deploy/` files.
- **Stale-bytecode trap.** Deploy runs `compileall -O` *after* copying, so a
  `.pyc` can be newer than a subsequently pushed `.py`. Python's
  mtime+size check can then silently keep the old bytecode. Deleting the matching
  `__pycache__/*.pyc` after a push is deterministic and cheap; do that rather than
  trusting timestamps.

## Sketch of a design

Three primitives plus one optional convenience layer.

### 1. Push changed files

```
push(paths: list[str], project_root: str, dry_run: bool = False)
```

- Validate every path resolves inside the project root (reject absolute paths and
  `..`).
- Map to `/home/lvuser/py/<path>`, SFTP, create parent directories.
- Delete the matching `__pycache__` `.pyc` for pushed `.py` files.
- `dry_run=True` SHA-256s both sides for the named paths **and** walks the remote
  tree (excluding `__pycache__`, `*.pyc`, `deploy.json`) to report `in_sync`,
  `out_of_sync`, `missing_remote`, `missing_local`.

That last point is the most useful part for a human too: it answers "is the robot
running what I have in the repo?" without a deploy.

### 2. Restart and capture the boot log

```
restart(console_seconds: float = 5.0)
```

- Start the netconsole listener **first**, then issue the kill+restart, then
  collect output. Otherwise the boot traceback — the whole reason to do this — is
  already gone.
- Verify rather than assume: wait for the NT4 connection to drop and re-establish,
  and report `seconds_to_reconnect`.
- Refuse while the robot is enabled unless explicitly forced. Killing the program
  leaves the motor controllers holding their last command until the new process
  starts.

### 3. Read the console

```
console(duration: float, regex: str | None)
```

Bounded netconsole capture on UDP 6666. Needs no robot-side code, which makes it
the only way to see a traceback from a robot with nothing installed. It cannot see
the past, so it only pairs well with an action that generates output now.

### 4. Optional: the dev-server loop

A standalone CLI (`nt-live` or similar, *not* inside an MCP server) that watches
the project, pushes changed files, and restarts. Useful for a human driving a test
session. Two cautions if this is built:

- Do not restart while enabled without an explicit opt-in; a save during a driving
  test would otherwise reboot the robot.
- Do not put this inside an agent surface. An agent wants deterministic,
  receipt-returning calls, not a background watcher that reacts to half-saved
  files.

## Why it is not in the debug-agent design

They overlap but are not substitutes:

| Situation | In-memory patch (NT) | Push + restart (SSH) |
| --- | --- | --- |
| Change a method body in an imported module | instant, state kept | seconds, state lost |
| Change `__init__` or class-level state | no effect on existing instances | correct |
| Change a callback bound in `robotInit` (`addPeriodic`, `Trigger`) | old function still captured | correct |
| Add a module, or new import-time work | side effects re-run; new modules not importable | correct |
| Change a `deploy/` asset | no | correct |
| Keep odometry / scheduler / tuning state | yes | no |
| Recover a hung loop | no | yes |
| Robot has no drop-in module | no | yes |

The push+restart path is the complete one and the recovery path for a hung patch.
The in-memory path is the fast, state-preserving one. Neither wins outright.

The scope decision (2026-11-29) was: build the debug channel first; treat fast
deploy as separate tooling that humans and agents both consume, evaluated on its
own merits.

## Unverified — confirm on hardware before relying on any of this

- Actual restart latency, and whether the Driver Station recovers cleanly and
  unattended.
- Whether netconsole capture reliably receives the boot log, and whether
  `FRC_ConsoleTee` also leaves a log file on disk that would be simpler to read
  than to listen for. Candidates to check: `/home/lvuser/FRC_UserProgram.log`,
  `journalctl`, `dmesg`.
- Whether the stale-`.pyc` trap is real in practice despite the deletion step.
- What the Spark MAX controllers do between kill and relaunch while the robot is
  enabled.
- Whether `frcKillRobot.sh -t -r` behaves differently when the DS is attached but
  the robot is disabled, versus no DS at all.
- Whether pushing `robot.py` itself (the entry point) is safe to combine with a
  restart, or whether the command line must be rewritten.
- Whether `-r` resets `RTTarget.LaunchAppAtBoot`, which the script toggles in both
  branches; a later `robotpy deploy` should still work, but that is worth one test.

## Open questions for whoever picks this up

- Is this a `robotpy` ecosystem contribution rather than a separate tool? It is
  almost entirely a thinner `robotpy deploy --files ... --skip-tests --restart`.
  Checking whether upstream takes that as a flag set would beat maintaining a
  parallel implementation.
- Should push be explicit-path or manifest-driven (compare whole trees, push the
  difference)? Explicit paths are deterministic for an agent; a manifest is what a
  file watcher needs.
- Should the console listener be always-on once configured, with a ring buffer, so
  a later question can be answered from output that already happened? UDP means
  unread output is lost forever, which is the main argument for always-on.
