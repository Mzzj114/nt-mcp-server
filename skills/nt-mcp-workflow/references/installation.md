# Install the NetworkTables MCP server

The MCP client launches this server over stdio.

## Prerequisites

Install [uv](https://docs.astral.sh/uv/).

## OpenCode from Git

Add this entry to your project's `opencode.jsonc`:

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "nt": {
      "type": "local",
      "command": [
        "uvx",
        "--from",
        "git+https://github.com/Mzzj114/nt-mcp-server.git",
        "nt-mcp-server"
      ],
      "enabled": true
    }
  }
}
```

Verify the registration:

```powershell
opencode mcp list
```

OpenCode prefixes model-facing tool names with the server key, so `nt_connect` appears as `nt_nt_connect`. That prefix exists only on the client side; the server still receives `nt_connect`.

## Local checkout

To run from a local clone instead of fetching from Git, point `opencode.jsonc` at the repo command:

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "mcp": {
    "nt": {
      "type": "local",
      "command": ["uv", "run", "nt-mcp-server"],
      "enabled": true
    }
  }
}
```

Manual equivalent:

```powershell
uv run nt-mcp-server
```

Leave the process attached to the MCP client because it speaks JSON-RPC on stdin and stdout. Never print diagnostic text to stdout.

## Other clients

Any MCP client that launches stdio servers works the same way:

```powershell
codex mcp add nt -- uvx --from git+https://github.com/Mzzj114/nt-mcp-server.git nt-mcp-server
claude mcp add --scope project nt -- uvx --from git+https://github.com/Mzzj114/nt-mcp-server.git nt-mcp-server
```

Each client formats tool names and config syntax differently, so use whatever name the client reports after discovery.

## First live connection

Once registered, call `nt_connect` to reach the simulator or robot. The simulator defaults are:

```text
server_ip=127.0.0.1
server_port=5810
```

For a real robot, pass either `team_number` or `server_ip` and `server_port`, never both. Keeping internet access while connected to a robot network usually requires a second network adapter; see `network-setup.md`.
