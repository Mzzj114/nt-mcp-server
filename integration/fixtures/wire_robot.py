"""Copy the integration fixture into a disposable robot checkout and wire it.

This is operator tooling for ``docs/agent-integration-tests.md``. It only
modifies the project passed with ``--project``; never run it against the
production robot checkout. First copy ``nt_mcp_server/debug_agent.py`` beside
``robot.py``. This helper replaces the legacy ``DebugConsole`` wiring with
``DebugAgent`` and attaches the simulation fixture at the end of ``robotInit``.
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

LEGACY_IMPORT = "from debug_console import DebugConsole"
NEW_IMPORT = "from debug_agent import DebugAgent\nfrom integration_fixture import install_integration_fixture"
LEGACY_CONSOLE_BLOCK = (
    "        # Test-only NetworkTables Python REPL (/Debug/Cmd -> /Debug/Out).\n"
    "        self.debug = DebugConsole(self)"
)
NEW_CONSOLE_BLOCK = (
    "        print(\"[robotInit] Swerve drive and teleop command ready\")\n"
    "\n"
    "        # Test-only NetworkTables debug agent with the temporary integration token.\n"
    '        self.debug = DebugAgent(self, token=os.environ.get("NT_DEBUG_TOKEN"))\n'
    "\n"
    "        # Simulation-only deterministic fixture; no-op on real hardware.\n"
    "        self.integration_fixture = install_integration_fixture(self)"
)
LEGACY_PERIODIC_BLOCK = (
    "        # Execute any pending debug console command.\n"
    "        self.debug.periodic()\n"
    "\n"
)
NEW_PERIODIC_BLOCK = (
    "        # Execute any pending debug agent request at the end of the loop.\n"
    "        self.debug.periodic()\n"
)


def _replace_once(text: str, old: str, new: str, label: str) -> str:
    count = text.count(old)
    if count != 1:
        raise SystemExit(f"ERROR: expected exactly one {label}, found {count}")
    return text.replace(old, new, 1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, help="disposable robot checkout")
    args = parser.parse_args(argv)

    project = Path(args.project).resolve()
    robot_path = project / "robot.py"
    if not robot_path.is_file():
        print(f"ERROR: {robot_path} not found", file=sys.stderr)
        return 1
    if (project / "debug_agent.py").is_file() is False:
        print(
            "ERROR: debug_agent.py not found in project root; copy nt_mcp_server/debug_agent.py first",
            file=sys.stderr,
        )
        return 1

    source = Path(__file__).with_name("integration_fixture.py")
    shutil.copyfile(source, project / "integration_fixture.py")

    text = robot_path.read_text(encoding="utf-8")
    if "DebugConsole" in text and LEGACY_IMPORT not in text:
        print("ERROR: unexpected legacy DebugConsole wiring in robot.py", file=sys.stderr)
        return 1
    if "from integration_fixture import" in text or "DebugAgent(" in text:
        print("ERROR: robot.py already appears wired; use a clean worktree", file=sys.stderr)
        return 1

    if "\nimport os\n" not in text:
        text = _replace_once(text, "import commands2\n", "import os\n\nimport commands2\n", "commands2 import")
    text = _replace_once(text, LEGACY_IMPORT, NEW_IMPORT, "legacy DebugConsole import")
    text = _replace_once(
        text,
        LEGACY_CONSOLE_BLOCK + '\n\n        print("[robotInit] Swerve drive and teleop command ready")',
        NEW_CONSOLE_BLOCK,
        "legacy DebugConsole construction",
    )
    text = _replace_once(
        text,
        LEGACY_PERIODIC_BLOCK,
        "",
        "legacy debug periodic block",
    )
    text = _replace_once(
        text,
        "\n\n    def disabledInit(self) -> None:",
        "\n" + NEW_PERIODIC_BLOCK + "\n    def disabledInit(self) -> None:",
        "end of robotPeriodic",
    )

    if text.count("self.debug.periodic()") != 1:
        print("ERROR: expected exactly one self.debug.periodic() call", file=sys.stderr)
        return 1
    if "DebugConsole" in text:
        print("ERROR: legacy DebugConsole reference remains", file=sys.stderr)
        return 1
    if text.count("DebugAgent(") != 1 or text.count("install_integration_fixture(") != 1:
        print("ERROR: wiring did not produce one agent and one fixture", file=sys.stderr)
        return 1

    robot_path.write_text(text, encoding="utf-8")
    print(f"wired {robot_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
