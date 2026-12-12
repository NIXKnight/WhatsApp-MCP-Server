"""Search-related MCP tools (L4 tool/contract).

Provides one tool:

* :func:`semantic_search` — Hybrid (full-text + vector RRF) message search.

The search is routed through the Go bridge's ``POST /api/search`` endpoint
(which already exposes hybrid Reciprocal-Rank-Fusion search), **not** through a
direct database connection.  This keeps the MCP server free of database drivers
and credentials and lets the bridge own all storage concerns.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

from fastmcp import Context, FastMCP
from pydantic import StrictBool

from whatsapp_mcp.models import SearchResponseV2, validate_bridge_response

if TYPE_CHECKING:
    from whatsapp_mcp.bridge_client import BridgeClient

logger = logging.getLogger(__name__)


def register_search_tools(mcp: FastMCP) -> None:
    """Register all search tools onto *mcp*.

    Args:
        mcp: The :class:`~fastmcp.FastMCP` server instance.
    """

    # ------------------------------------------------------------------
    # semantic_search
    # ------------------------------------------------------------------

    @mcp.tool(annotations={"readOnlyHint": True})
    async def semantic_search(
        ctx: Context,
        query: str,
        chat_jid: str | None = None,
        sender: str | None = None,
        limit: int = 10,
        include_metadata: StrictBool = False,
    ) -> str:
        """Search stored WhatsApp messages by relevance to a query.

        The bridge embeds ``query`` itself when vector search is available and combines vector and full-text results using reciprocal rank fusion. Results are ranked by score.

        Args:
            ctx: FastMCP context — provides ``ctx.lifespan_context["bridge"]``.
            query: Natural-language or keyword search string.  Must be non-empty.
            chat_jid: Optional JID to restrict the search to a single chat,
                e.g. ``120363039783372408@g.us`` or
                ``923001234567@s.whatsapp.net``.
            sender: Optional sender JID filter, not an authorization control.
            limit: Maximum results (default 10). The bridge uses 20 for
                nonpositive values and caps results at 100.
            include_metadata: When ``True``, request ``schema=v2`` and always
                return a validated JSON ``SearchResponseV2`` envelope.

        Returns:
            When ``include_metadata=False``, JSON string
            ``{"results": [...], "total": N}`` or
            ``"No matching messages found."`` when empty.  When
            ``include_metadata=True``, validated ``SearchResponseV2`` JSON.
        """
        if not query or not query.strip():
            raise RuntimeError("query must be a non-empty search string.")

        bridge: BridgeClient = ctx.lifespan_context["bridge"]
        if include_metadata:
            result = await bridge.search(
                query=query,
                chat_jid=chat_jid,
                sender=sender,
                limit=limit,
                schema="v2",
            )
            response = validate_bridge_response(SearchResponseV2, result)
            return json.dumps(
                response.model_dump(mode="json", exclude_unset=True)
            )

        result = await bridge.search(
            query=query,
            chat_jid=chat_jid,
            sender=sender,
            limit=limit,
        )

        results = result.get("results") if isinstance(result, dict) else None
        if not results:
            return "No matching messages found."

        return json.dumps(result)
