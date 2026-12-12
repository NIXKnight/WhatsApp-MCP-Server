"""Assert the exact production FastMCP tool inventories across all profiles."""

from __future__ import annotations

import pytest

from whatsapp_mcp.server import create_server


EXPECTED_LEGACY_TOOLS = {
    # messages (11)
    "send_message",
    "check_new_messages",
    "get_message",
    "get_messages",
    "get_unread_chats",
    "get_unread_messages",
    "get_group_context",
    "send_reaction",
    "edit_message",
    "revoke_message",
    "check_triggers",
    # groups (4)
    "list_groups",
    "get_group",
    "send_group_message",
    "send_auto_message",
    # media (3)
    "send_media",
    "download_media",
    "analyze_media",
    # contacts (2)
    "list_contacts",
    "get_contact",
    # search (1)
    "semantic_search",
    # events / identity / send status (3)
    "get_self_identity",
    "poll_events",
    "get_send_status",
}

EXPECTED_SCOPED_READONLY_TOOLS = {
    "get_self_identity",
    "poll_events",
    "get_message",
    "get_messages",
    "semantic_search",
}

EXPECTED_SCOPED_AGENT_TOOLS = {
    "get_self_identity",
    "poll_events",
    "get_message",
    "get_messages",
    "semantic_search",
    "send_message",
    "send_group_message",
    "get_send_status",
}


async def test_full_tool_set_registered():
    """Production legacy profile registers exactly the approved 24-tool inventory."""
    from whatsapp_mcp.server import mcp

    tools = await mcp.list_tools()
    names = {tool.name for tool in tools}

    assert len(tools) == 24, f"expected 24 tools, got {len(tools)}: {sorted(names)}"
    assert names == EXPECTED_LEGACY_TOOLS


async def test_slice_two_inventory_additions_present():
    """The exact read, media analyzer, and v2 polling tools remain explicit."""
    from whatsapp_mcp.server import mcp

    names = {tool.name for tool in await mcp.list_tools()}

    assert "get_message" in names
    assert "analyze_media" in names
    assert {"get_self_identity", "poll_events", "get_send_status"} <= names


async def test_scoped_readonly_profile_registers_only_five_read_tools():
    """scoped-readonly exposes only 5 read-only tools and zero send/trigger tools."""
    server = create_server(profile="scoped-readonly")
    tools = await server.list_tools()
    names = {tool.name for tool in tools}

    assert len(tools) == 5, f"expected 5 tools, got {len(tools)}: {sorted(names)}"
    assert names == EXPECTED_SCOPED_READONLY_TOOLS


async def test_scoped_agent_profile_registers_only_eight_scoped_tools():
    """scoped-agent exposes only the 8 scoped conversational agent tools."""
    server = create_server(profile="scoped-agent")
    tools = await server.list_tools()
    names = {tool.name for tool in tools}

    assert len(tools) == 8, f"expected 8 tools, got {len(tools)}: {sorted(names)}"
    assert names == EXPECTED_SCOPED_AGENT_TOOLS


@pytest.mark.parametrize("bad_profile", ["", "admin", "readonly", "SCOPED-AGENT"])
def test_unknown_profile_fails_closed(bad_profile):
    """Unknown MCP_PROFILE values fail closed with ValueError."""
    with pytest.raises(ValueError, match="Unsupported MCP_PROFILE"):
        create_server(profile=bad_profile)


def test_unknown_profile_from_env_fails_closed(monkeypatch):
    """Unknown MCP_PROFILE environment variable fails closed with ValueError."""
    monkeypatch.setenv("MCP_PROFILE", "not-a-valid-profile")
    with pytest.raises(ValueError, match="Unsupported MCP_PROFILE"):
        create_server()
