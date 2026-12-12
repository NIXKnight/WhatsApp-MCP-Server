"""FastMCP server definition and profile factory for the WhatsApp MCP server.

Wires together the lifespan (bridge client startup/shutdown), optional
cross-cutting telemetry middleware, and profile-appropriate tool modules.

Supported ``MCP_PROFILE`` values:

* ``legacy`` (default): all 21 legacy tools plus ``get_self_identity``,
  ``poll_events``, and ``get_send_status`` (24 tools total) with
  :class:`~whatsapp_mcp.middleware.TelemetryMiddleware` enabled.
* ``scoped-readonly``: unattended preview profile exposing only 5 read-only
  tools (``get_self_identity``, ``poll_events``, ``get_message``,
  ``get_messages``, ``semantic_search``), requiring ``BRIDGE_AUTH_TOKEN`` at
  startup and omitting telemetry POSTs.
* ``scoped-agent``: the 5 read-only tools plus ``send_message``, ``send_group_message``, and ``get_send_status``. Requires ``BRIDGE_AUTH_TOKEN`` at startup, enforces ``quoted_message_id``, ``idempotency_key``, and ``strict_quote=True`` on sends, and omits telemetry POSTs.

Unknown profile values fail closed with :class:`ValueError`.
"""

from __future__ import annotations

import logging
import os
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastmcp import FastMCP

from whatsapp_mcp.bridge_client import BridgeClient
from whatsapp_mcp.middleware import TelemetryMiddleware
from whatsapp_mcp.tools.contacts import register_contact_tools
from whatsapp_mcp.tools.events import register_event_tools
from whatsapp_mcp.tools.groups import (
    register_group_tools,
    register_send_group_message_tool,
)
from whatsapp_mcp.tools.media import register_media_tools
from whatsapp_mcp.tools.messages import (
    register_message_tools,
    register_scoped_read_message_tools,
    register_send_message_tool,
)
from whatsapp_mcp.tools.search import register_search_tools

logger = logging.getLogger(__name__)

VALID_PROFILES: frozenset[str] = frozenset(
    {"legacy", "scoped-readonly", "scoped-agent"}
)
SCOPED_PROFILES: frozenset[str] = frozenset(
    {"scoped-readonly", "scoped-agent"}
)


def resolve_profile(profile: str | None = None) -> str:
    """Resolve and validate the MCP server profile (fail-closed)."""
    raw = os.getenv("MCP_PROFILE", "legacy") if profile is None else profile
    normalized = raw.strip()
    if normalized not in VALID_PROFILES:
        raise ValueError(
            f"Unsupported MCP_PROFILE {normalized!r}. "
            "Expected one of: legacy, scoped-readonly, scoped-agent."
        )
    return normalized


def create_server(
    profile: str | None = None,
    bridge_factory: Callable[[], Any] | None = None,
    *,
    name: str = "WhatsApp",
) -> FastMCP:
    """Build a configured :class:`~fastmcp.FastMCP` server for *profile*.

    Args:
        profile: Explicit profile override; when ``None``, reads
            ``MCP_PROFILE`` (default ``"legacy"``).  Unknown values raise
            :class:`ValueError`.
        bridge_factory: Optional callable returning a bridge client instance
            (primarily for in-process testing).  When omitted, the lifespan
            constructs :class:`BridgeClient`, enforces ``BRIDGE_AUTH_TOKEN``
            for scoped profiles, verifies bridge health, and closes the client
            on shutdown.
        name: FastMCP server name.

    Returns:
        A fully registered :class:`~fastmcp.FastMCP` instance.
    """
    resolved_profile = resolve_profile(profile)

    @asynccontextmanager
    async def _lifespan(server: FastMCP) -> AsyncIterator[dict[str, Any]]:  # noqa: ARG001
        if bridge_factory is not None:
            client = bridge_factory()
            yield {"bridge": client, "profile": resolved_profile}
            return

        if resolved_profile in SCOPED_PROFILES:
            # Preserve the raw token so BridgeClient can reject control characters.
            auth_token = os.getenv("BRIDGE_AUTH_TOKEN", "")
            if not auth_token.strip():
                raise RuntimeError(
                    "BRIDGE_AUTH_TOKEN must be set when "
                    f"MCP_PROFILE={resolved_profile!r}."
                )
            logger.info(
                "WhatsApp MCP server starting (%s) — verifying Go bridge connectivity.",
                resolved_profile,
            )
            client = BridgeClient(auth_token=auth_token)
        else:
            logger.info(
                "WhatsApp MCP server starting (%s) — verifying Go bridge connectivity.",
                resolved_profile,
            )
            client = BridgeClient()

        try:
            await client.verify_health()
        except Exception:
            await client.close()
            raise

        logger.info("Bridge connected. Server ready.")
        try:
            yield {"bridge": client, "profile": resolved_profile}
        finally:
            logger.info(
                "WhatsApp MCP server shutting down — closing bridge client."
            )
            await client.close()

    server = FastMCP(name, lifespan=_lifespan)

    if resolved_profile == "legacy":
        server.add_middleware(TelemetryMiddleware())
        register_message_tools(server)
        register_contact_tools(server)
        register_group_tools(server)
        register_media_tools(server)
        register_search_tools(server)
        register_event_tools(server, include_send_status=True)
    elif resolved_profile == "scoped-readonly":
        register_scoped_read_message_tools(server)
        register_search_tools(server)
        register_event_tools(server, include_send_status=False)
    elif resolved_profile == "scoped-agent":
        register_scoped_read_message_tools(server)
        register_send_message_tool(
            server,
            require_idempotency_and_strict_quote=True,
        )
        register_send_group_message_tool(
            server,
            require_idempotency_and_strict_quote=True,
        )
        register_search_tools(server)
        register_event_tools(server, include_send_status=True)

    return server


# ---------------------------------------------------------------------------
# Module-level authoritative server instance
# ---------------------------------------------------------------------------

mcp: FastMCP = create_server()
