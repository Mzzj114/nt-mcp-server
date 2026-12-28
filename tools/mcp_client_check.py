"""Headless stdio MCP client smoke check for nt_mcp_server.

Spawns ``python -m nt_mcp_server``, runs ``initialize``, ``nt_connect``,
``nt_list_topics``, and ``nt_read_topics`` over JSON-RPC stdio against a live sim or
loopback NT4 server on port 5810, and exits 0 when the Swerve pose is a float.

Usage: ``uv run python tools\\mcp_client_check.py``
"""

from __future__ import annotations

import json
import queue
import subprocess
import sys
import threading
import time
from typing import Any

POSE_TOPIC = "/SmartDashboard/Swerve/Pose X"

REQUEST_TIMEOUT_SECONDS = 30.0


class MCPServerDied(RuntimeError):
    """The server process exited before answering a request."""


class MCPClient:
    """Minimal newline-delimited JSON-RPC 2.0 client over stdio."""

    def __init__(self, proc: subprocess.Popen[str]) -> None:
        self.proc = proc
        self._next_id = 1
        self._queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._stderr_lines: list[str] = []
        self._stdout_thread = threading.Thread(
            target=self._read_stdout, name="mcp-stdout-reader", daemon=True
        )
        self._stderr_thread = threading.Thread(
            target=self._read_stderr, name="mcp-stderr-reader", daemon=True
        )
        self._stdout_thread.start()
        self._stderr_thread.start()

    def _read_stdout(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            line = line.strip()
            if line:
                try:
                    self._queue.put(json.loads(line))
                except json.JSONDecodeError as exc:
                    print(f"WARN: non-JSON line on server stdout: {line!r} ({exc})")
        self._queue.put(None)  # EOF sentinel

    def _read_stderr(self) -> None:
        assert self.proc.stderr is not None
        for line in self.proc.stderr:
            self._stderr_lines.append(line.rstrip("\n"))

    def notify(self, method: str) -> None:
        self._send({"jsonrpc": "2.0", "method": method})

    def _send(self, message: dict[str, Any]) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(message) + "\n")
        self.proc.stdin.flush()

    def call(self, method: str, params: dict[str, Any] | None = None) -> Any:
        """Send a request and return its result, matched by id."""
        request_id = self._next_id
        self._next_id += 1
        message: dict[str, Any] = {"jsonrpc": "2.0", "id": request_id, "method": method}
        if params is not None:
            message["params"] = params
        self._send(message)
        deadline = time.monotonic() + REQUEST_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            try:
                response = self._queue.get(timeout=0.1)
            except queue.Empty:
                if self.proc.poll() is not None:
                    raise MCPServerDied(
                        f"server exited with code {self.proc.returncode} while "
                        f"awaiting {method}"
                    ) from None
                continue
            if response is None:
                raise MCPServerDied(f"server stdout closed while awaiting {method}")
            if response.get("id") == request_id:
                if "error" in response:
                    raise RuntimeError(
                        f"JSON-RPC error for {method}: {response['error']}"
                    )
                return response["result"]
        raise TimeoutError(f"no response for {method} within {REQUEST_TIMEOUT_SECONDS}s")

    def call_live(self, name: str, **arguments: Any) -> dict[str, Any]:
        """Read a live tool's JSON payload, preserving any MCP error text."""
        result = self.call("tools/call", {"name": name, "arguments": arguments})
        content = result.get("content", [])
        text = content[0].get("text", "") if content else ""
        if result.get("isError"):
            raise RuntimeError(f"{name}: {text}")
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"{name} returned invalid JSON: {text!r}") from exc
        if not isinstance(payload, dict) or payload.get("connected") is not True:
            raise RuntimeError(f"{name} did not report a connection: {payload!r}")
        return payload

    def stderr_tail(self, n: int = 20) -> str:
        return "\n".join(self._stderr_lines[-n:])


def main() -> int:
    proc = subprocess.Popen(
        [sys.executable, "-m", "nt_mcp_server"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    client = MCPClient(proc)
    failures: list[str] = []
    try:
        init_result = client.call(
            "initialize",
            {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "mcp-client-check", "version": "0.1.0"},
            },
        )
        print(f"PASS: initialize negotiated protocolVersion={init_result.get('protocolVersion')!r}")
        client.notify("notifications/initialized")

        connection = client.call_live("nt_connect")
        print(f"PASS: nt_connect -> {connection!r}")

        topics = client.call_live("nt_list_topics").get("topics")
        if isinstance(topics, list) and POSE_TOPIC in topics:
            print(f"PASS: nt_list_topics returned {len(topics)} topics including {POSE_TOPIC}")
        else:
            failures.append(f"nt_list_topics did not contain {POSE_TOPIC!r}")

        result = client.call_live("nt_read_topics", topics=[POSE_TOPIC])
        values = result.get("values")
        value = values.get(POSE_TOPIC) if isinstance(values, dict) else None
        if isinstance(value, float):
            print(f"PASS: nt_read_topics returned {value!r} for {POSE_TOPIC}")
        else:
            failures.append(f"nt_read_topics expected a float for {POSE_TOPIC!r}, got {result!r}")
    except (RuntimeError, TimeoutError) as exc:
        failures.append(str(exc))
    finally:
        assert proc.stdin is not None
        proc.stdin.close()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.terminate()
            proc.wait(timeout=5)

    print()
    if failures:
        print("FAILED:")
        for failure in failures:
            print(f"  - {failure}")
        print("--- server stderr tail ---")
        print(client.stderr_tail())
        print("MCP CLIENT E2E FAILURE: see failures above.")
        return 1
    print("MCP CLIENT SUCCESS: stdio JSON-RPC roundtrip against nt_mcp_server works.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
