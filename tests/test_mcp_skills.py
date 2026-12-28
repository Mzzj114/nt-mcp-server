"""Exercise the server's stdio entry point without a NetworkTables connection."""

import sys
from pathlib import Path

import pytest
from fastmcp import Client
from fastmcp.client.transports import StdioTransport
from fastmcp.skills import SkillsClientExtension


@pytest.mark.anyio
async def test_workflow_skill_over_stdio(tmp_path: Path) -> None:
    source = Path(__file__).resolve().parents[1] / "skills" / "nt-mcp-workflow"
    transport = StdioTransport(
        command=sys.executable, args=["-m", "nt_mcp_server"], cwd=str(tmp_path)
    )
    async with Client(transport, extensions=[SkillsClientExtension()]) as client:
        capabilities = client.server_capabilities
        assert capabilities is not None and capabilities.resources is not None
        assert "io.modelcontextprotocol/skills" in capabilities.extensions

        [entry] = await client.list_skills()
        assert entry.uri == "skill://nt-mcp-workflow/SKILL.md"
        assert entry.frontmatter.name == source.name
        assert await client.get_skill(entry.uri) == entry

        # read_skill verifies the manifest against each resources/read response.
        workflow = await client.read_skill(entry.uri)
        assert workflow.files == {
            path.relative_to(source).as_posix(): path.read_bytes()
            for path in source.rglob("*.md")
        }
