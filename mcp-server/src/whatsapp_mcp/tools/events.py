"""Event feed, self-identity, and send-status MCP tools.

Provides three read-only polling and reconciliation tools:

* :func:`get_self_identity` — Return the connected WhatsApp account identity and aliases.
* :func:`poll_events` — Bootstrap at head or poll committed bridge events after an explicit cursor.
* :func:`get_send_status` — Query the durable send intent state for an idempotency key.
"""

from __future__ import annotations

import json
import logging
from typing import TYPE_CHECKING

from fastmcp import Context, FastMCP
from pydantic import StrictBool, StrictInt

from whatsapp_mcp.models import (
    PollEventsResponse,
    SelfIdentityResponse,
    SendStatusResponse,
    validate_bridge_response,
)

if TYPE_CHECKING:
    from whatsapp_mcp.bridge_client import BridgeClient

logger = logging.getLogger(__name__)


def register_event_tools(
    mcp: FastMCP,
    *,
    include_send_status: bool = True,
) -> None:
    """Register identity, event polling, and optional send-status tools onto *mcp*.

    Args:
        mcp: The :class:`~fastmcp.FastMCP` server instance.
        include_send_status: When ``True``, also register :func:`get_send_status`.
            Set to ``False`` in read-only profiles that expose no send capability.
    """

    # ------------------------------------------------------------------
    # get_self_identity
    # ------------------------------------------------------------------

    @mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
    async def get_self_identity(ctx: Context) -> str:
        """Return the connected WhatsApp account identity and JID aliases.

        Use this to discover the bridge's own phone JID, LID JID, and full
        alias set so a polling client can reliably distinguish self-mentions
        and self-authored messages from external participants.

        Args:
            ctx: FastMCP context.

        Returns:
            Validated JSON ``SelfIdentityResponse`` with ``account_jid``,
            ``phone_jid``, ``lid_jid``, ``aliases``, ``is_connected``, and
            ``state``.
        """
        bridge: BridgeClient = ctx.lifespan_context["bridge"]
        result = await bridge.get_identity()
        response = validate_bridge_response(SelfIdentityResponse, result)
        return json.dumps(response.model_dump(mode="json", exclude_unset=True))

    # ------------------------------------------------------------------
    # poll_events
    # ------------------------------------------------------------------

    @mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
    async def poll_events(
        ctx: Context,
        cursor: str | None = None,
        bootstrap: StrictBool = False,
        limit: StrictInt = 50,
        chat_jids: list[str] | None = None,
        include_history: StrictBool = False,
    ) -> str:
        """Bootstrap at feed head or poll committed bridge events after *cursor*.

        Callers own cursor persistence.  Pass ``bootstrap=True`` (without
        ``cursor``) once on cold start to acquire an explicit head cursor.
        Subsequent calls MUST pass the opaque ``cursor`` returned by the
        previous poll; missing cursors are rejected rather than silently
        bootstrapped.

        Args:
            ctx: FastMCP context.
            cursor: Opaque continuation cursor returned by a previous
                :func:`poll_events` call.  Required unless ``bootstrap=True``.
            bootstrap: When ``True``, initialize a cursor at the current feed
                head via ``GET /api/events/head``.  Cannot be combined with
                ``cursor``.
            limit: Maximum number of events per page (1-500, default 50).
            chat_jids: Optional list of chat JIDs to restrict the event stream.
            include_history: When ``True``, include ``message.history_sync``
                events in the cursor scope (default ``False``).

        Returns:
            Validated JSON ``PollEventsResponse`` containing ``cursor``,
            ``head_seq``, ``min_available_seq``, ``events``, ``has_more``,
            and scope metadata.
        """
        if bootstrap and cursor is not None:
            raise RuntimeError(
                "Provide either cursor or bootstrap=True, not both."
            )
        if not bootstrap and (cursor is None or not cursor.strip()):
            raise RuntimeError(
                "A valid cursor is required unless bootstrap=True is explicitly requested."
            )
        if isinstance(limit, bool) or limit < 1 or limit > 500:
            raise RuntimeError("limit must be between 1 and 500.")

        cleaned_chat_jids: list[str] | None = None
        if chat_jids is not None:
            cleaned_chat_jids = []
            for jid in chat_jids:
                stripped = jid.strip()
                if not stripped:
                    raise RuntimeError("chat_jids must not contain empty values.")
                cleaned_chat_jids.append(stripped)

        bridge: BridgeClient = ctx.lifespan_context["bridge"]
        if bootstrap:
            result = await bridge.get_events_head(
                chat_jids=cleaned_chat_jids,
                include_history=include_history,
            )
        else:
            assert cursor is not None
            result = await bridge.poll_events(
                cursor=cursor,
                limit=limit,
                chat_jids=cleaned_chat_jids,
                include_history=include_history,
            )

        response = validate_bridge_response(PollEventsResponse, result)
        return json.dumps(response.model_dump(mode="json", exclude_unset=True))

    # ------------------------------------------------------------------
    # get_send_status
    # ------------------------------------------------------------------

    if include_send_status:

        @mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": False})
        async def get_send_status(
            ctx: Context,
            idempotency_key: str,
        ) -> str:
            """Check the durable send status for a previously supplied idempotency key.

            After ``SEND_TIMEOUT``, ``SEND_OUTCOME_UNKNOWN``, ``SEND_IN_PROGRESS``, or a transport timeout, check whether the message was confirmed, failed, or remains quarantined before retrying.

            Args:
                ctx: FastMCP context.
                idempotency_key: Exact idempotency key originally passed to
                    :func:`send_message` or :func:`send_group_message`.

            Returns:
                Validated JSON ``SendStatusResponse`` with ``status``
                (``pending``, ``confirmed``, ``failed``, or ``unknown``),
                ``retry_safe``, and ``message_id`` (only when ``confirmed``).
            """
            if not idempotency_key or not idempotency_key.strip():
                raise RuntimeError("idempotency_key must be a non-empty string.")

            bridge: BridgeClient = ctx.lifespan_context["bridge"]
            result = await bridge.get_send_status(
                idempotency_key=idempotency_key,
            )
            response = validate_bridge_response(SendStatusResponse, result)
            return json.dumps(
                response.model_dump(mode="json", exclude_unset=True)
            )
