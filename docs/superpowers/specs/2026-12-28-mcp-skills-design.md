# Serve the NetworkTables workflow over MCP

Clients that support `io.modelcontextprotocol/skills` should discover
`nt-mcp-workflow` when they connect, then read its instructions and six
references on demand. This must work offline and from an installed wheel.

## Approaches

Use FastMCP 4.2.11's built-in skills provider and require Python 3.11+ on
the server. Keeping Python 3.10 would require a separate compatibility
implementation. The robot-side agent and the 17 NT tools keep their current
interfaces.

## Implementation and verification

Package the existing `skills/nt-mcp-workflow` Markdown files as server data.
Register only this workflow, independently of the client's working directory.
Check discovery, lookup, and resource integrity over stdio, verify the built
wheel outside the checkout, and exercise the existing tools and legacy handshake.
