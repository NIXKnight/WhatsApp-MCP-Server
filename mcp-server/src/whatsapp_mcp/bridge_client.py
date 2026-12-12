"""HTTP client for communicating with the Go WhatsApp bridge.

Wraps a single :class:`httpx.AsyncClient` instance shared across all MCP tool
calls for the lifetime of the server process.  GET requests are retried up to
three times on transient network errors; POST requests are never retried to
prevent duplicate sends.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from typing import Any, NoReturn
from urllib.parse import quote

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

logger = logging.getLogger(__name__)

_DEFAULT_BRIDGE_URL = "http://localhost:8080"
_HEALTH_ATTEMPTS = 5
_HEALTH_RETRY_DELAY_S = 2.0

_CONNECT_TIMEOUT = 5.0
_READ_TIMEOUT = 30.0
_WRITE_TIMEOUT = 30.0
_POOL_TIMEOUT = 5.0
_TELEMETRY_TIMEOUT = 2.0

# Media analysis (frame sampling + audio transcription) on the bridge can run
# for up to ~3 minutes; the default 30s read timeout would abort it.  Applied
# per-call by :meth:`BridgeClient.analyze_media`.
_ANALYZE_READ_TIMEOUT = 200.0

_BRIDGE_UNAVAILABLE_MESSAGE = "Bridge unavailable."
_BRIDGE_TIMEOUT_MESSAGE = "Bridge request timed out."
_BRIDGE_INVALID_RESPONSE_MESSAGE = "Bridge returned an invalid JSON response."


def _status_variants(
    code: str, statuses: tuple[int, ...], message: str
) -> dict[tuple[int, str], str]:
    """Allow only the documented initial and replay statuses for a send error."""
    return {(status, code): message for status in statuses}


_KNOWN_BRIDGE_ERRORS: dict[tuple[int, str], str] = {
    (503, "DOWNLOAD_RETRY_PENDING"): (
        "Media download is pending: the bridge could not fetch it this "
        "moment and is retrying in the background. Try again shortly."
    ),
    (410, "MEDIA_PERMANENTLY_UNAVAILABLE"): (
        "Media is permanently unavailable and cannot be re-downloaded."
    ),
    (503, "NOT_CONNECTED"): "WhatsApp not connected.",
    (400, "INVALID_CURSOR"): "Invalid event cursor (INVALID_CURSOR).",
    (409, "CURSOR_SCOPE_MISMATCH"): (
        "Event cursor does not match the current account, filter, or "
        "authorization scope (CURSOR_SCOPE_MISMATCH)."
    ),
    (410, "CURSOR_EXPIRED"): (
        "Event cursor expired or fell outside retained feed bounds "
        "(CURSOR_EXPIRED). Re-bootstrap at head or replay explicitly."
    ),
    (409, "IDEMPOTENCY_CONFLICT"): (
        "Idempotency key already exists with a different request payload "
        "(IDEMPOTENCY_CONFLICT)."
    ),
    (400, "IDEMPOTENCY_KEY_REQUIRED"): (
        "An idempotency_key is required for this caller profile "
        "(IDEMPOTENCY_KEY_REQUIRED)."
    ),
    (400, "INVALID_IDEMPOTENCY_KEY"): (
        "Invalid idempotency_key format (INVALID_IDEMPOTENCY_KEY)."
    ),
    (409, "SEND_IN_PROGRESS"): (
        "A send with this idempotency key is currently in progress "
        "(SEND_IN_PROGRESS). Check get_send_status."
    ),
    **_status_variants(
        "SEND_OUTCOME_UNKNOWN",
        (409, 503, 504),
        "Send outcome is uncertain and quarantined (SEND_OUTCOME_UNKNOWN). "
        "Do not blindly resend; check get_send_status.",
    ),
    **_status_variants(
        "SEND_TIMEOUT",
        (409, 502, 503, 504),
        "Send timed out with uncertain outcome and is quarantined (SEND_TIMEOUT). "
        "Do not blindly resend; check get_send_status.",
    ),
    **_status_variants(
        "RECIPIENT_NOT_ON_WHATSAPP",
        (400, 404, 502),
        "Recipient is not registered on WhatsApp (RECIPIENT_NOT_ON_WHATSAPP).",
    ),
    **_status_variants(
        "SEND_REJECTED",
        (400, 502),
        "WhatsApp rejected the send request (SEND_REJECTED).",
    ),
    **_status_variants(
        "SEND_FAILED", (500, 502), "Bridge send attempt failed (SEND_FAILED)."
    ),
    **_status_variants(
        "INVALID_JID", (400, 502), "Invalid WhatsApp JID format (INVALID_JID)."
    ),
    **_status_variants(
        "INVALID_REQUEST",
        (400, 502),
        "Invalid bridge request parameters (INVALID_REQUEST).",
    ),
    (404, "SEND_INTENT_NOT_FOUND"): (
        "No send intent found for the supplied idempotency key "
        "(SEND_INTENT_NOT_FOUND)."
    ),
    (404, "QUOTE_NOT_FOUND"): (
        "Quoted message anchor was not found in the target chat "
        "(QUOTE_NOT_FOUND)."
    ),
    (409, "QUOTE_REVOKED"): (
        "Quoted message anchor has been revoked and cannot be replied to "
        "(QUOTE_REVOKED)."
    ),
    (409, "QUOTE_REVISION_MISMATCH"): (
        "Quoted message revision does not match expected_quoted_revision "
        "(QUOTE_REVISION_MISMATCH)."
    ),
    (409, "QUOTE_PARTICIPANT_MISMATCH"): (
        "Quoted participant does not match the stored anchor message "
        "(QUOTE_PARTICIPANT_MISMATCH)."
    ),
    (401, "UNAUTHORIZED"): "Bridge authentication failed (UNAUTHORIZED).",
    (403, "OPERATION_FORBIDDEN"): (
        "Operation is not permitted for this caller profile "
        "(OPERATION_FORBIDDEN)."
    ),
    (403, "CHAT_FORBIDDEN"): (
        "Requested chat is outside this caller profile's authorized scope "
        "(CHAT_FORBIDDEN)."
    ),
    (403, "ACCOUNT_SCOPE_MISMATCH"): (
        "Connected WhatsApp account does not match this caller profile's "
        "authorized account (ACCOUNT_SCOPE_MISMATCH)."
    ),
    (429, "RATE_LIMITED"): "Bridge send rate limit exceeded (RATE_LIMITED).",
}


class BridgeUnavailableError(RuntimeError):
    """Raised when the Go WhatsApp bridge cannot be reached."""


def _encode_path_segment(value: str) -> str:
    """Encode a single segment, including dot segments that HTTPX normalizes."""
    if value in (".", ".."):
        return "%2E" * len(value)
    return quote(value, safe="")


def _http_status_message(status: int) -> str:
    """Return a fixed message for an HTTP status class, never response data."""
    if 300 <= status < 400:
        return "Bridge request failed with an HTTP redirect."
    if 400 <= status < 500:
        return "Bridge request failed with an HTTP client error."
    if 500 <= status < 600:
        return "Bridge request failed with an HTTP server error."
    return "Bridge request failed with an unexpected HTTP status."


def _bridge_error_code(response: httpx.Response) -> str | None:
    """Extract the bridge's machine-readable error ``code`` from a response.

    The bridge returns a structured JSON envelope for every error response::

        {"error": "<human message>", "code": "<MACHINE_CODE>"}

    Parsing is defensive: a non-JSON body, a JSON body that is not an object,
    or a missing/non-string ``code`` all yield ``None`` rather than
    raising, so callers can fall back to status-only handling.

    Args:
        response: The error response carried by an ``httpx.HTTPStatusError``.

    Returns:
        The ``code`` string if present and well-formed, otherwise ``None``.
    """
    try:
        body = response.json()
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(body, dict):
        return None
    code = body.get("code")
    return code if isinstance(code, str) else None


class BridgeClient:
    """Async HTTP client wrapping the Go WhatsApp bridge REST API.

    Create a single instance in the FastMCP lifespan and inject it via
    ``ctx.lifespan_context["bridge"]``.  Call :meth:`close` in the finally
    block to cleanly shut down the underlying connection pool.

    Example::

        client = BridgeClient()
        await client.verify_health()
        result = await client.get("/api/status")
        await client.post("/api/send", json={"to": "...", "text": "..."})
        await client.close()
    """

    def __init__(
        self,
        base_url: str | None = None,
        auth_token: str | None = None,
    ) -> None:
        resolved_url = (
            base_url
            if base_url is not None
            else os.getenv("BRIDGE_URL", _DEFAULT_BRIDGE_URL)
        )
        resolved_token = (
            auth_token
            if auth_token is not None
            else os.getenv("BRIDGE_AUTH_TOKEN", "")
        )
        if any(ord(c) < 32 or ord(c) == 127 for c in resolved_token):
            raise ValueError("Invalid BRIDGE_AUTH_TOKEN format.")
        resolved_token = resolved_token.strip()
        headers: dict[str, str] = {}
        if resolved_token:
            headers["Authorization"] = f"Bearer {resolved_token}"

        self._base_url = resolved_url
        self._has_auth_token = bool(resolved_token)
        self._client = httpx.AsyncClient(
            base_url=resolved_url,
            headers=headers,
            timeout=httpx.Timeout(
                connect=_CONNECT_TIMEOUT,
                read=_READ_TIMEOUT,
                write=_WRITE_TIMEOUT,
                pool=_POOL_TIMEOUT,
            ),
        )
        self._send_lock = asyncio.Lock()
        self._last_send_time: float = 0.0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def verify_health(self) -> None:
        """Check that the bridge is reachable before accepting tool calls.

        Polls ``GET /api/status`` up to :data:`_HEALTH_ATTEMPTS` times with
        a :data:`_HEALTH_RETRY_DELAY_S` second gap between attempts.

        Raises:
            BridgeUnavailableError: If the bridge is not reachable after all
                attempts are exhausted.
        """
        for attempt in range(1, _HEALTH_ATTEMPTS + 1):
            try:
                resp = await self._client.get("/api/status")
                resp.raise_for_status()
                logger.info("Bridge health check passed on attempt %d.", attempt)
                return
            except (httpx.RequestError, httpx.HTTPStatusError):
                logger.warning(
                    "Bridge health check attempt %d/%d failed.",
                    attempt,
                    _HEALTH_ATTEMPTS,
                )
                if attempt < _HEALTH_ATTEMPTS:
                    await asyncio.sleep(_HEALTH_RETRY_DELAY_S)

        raise BridgeUnavailableError(
            f"Go WhatsApp bridge is unavailable after {_HEALTH_ATTEMPTS} attempts."
        ) from None

    async def close(self) -> None:
        """Close the underlying httpx connection pool."""
        await self._client.aclose()

    async def _throttle_send(self) -> None:
        """Enforce a randomized 2-7 second gap between send operations.

        Serialises concurrent sends through a lock so that even parallel
        tool calls respect the minimum inter-send delay.
        """
        async with self._send_lock:
            elapsed = time.monotonic() - self._last_send_time
            min_gap = random.uniform(2.0, 7.0)
            if elapsed < min_gap:
                await asyncio.sleep(min_gap - elapsed)
            self._last_send_time = time.monotonic()

    # ------------------------------------------------------------------
    # HTTP helpers
    # ------------------------------------------------------------------

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=0.5, max=5),
        retry=retry_if_exception_type((httpx.ConnectError, httpx.TimeoutException)),
        reraise=True,
    )
    async def _get_raw(self, path: str, params: dict) -> Any:
        """Execute a GET request against the bridge, retried by tenacity.

        This method must not catch :class:`httpx.ConnectError` or
        :class:`httpx.TimeoutException` — tenacity intercepts those for
        retry logic.  :class:`httpx.HTTPStatusError` is raised immediately
        so the public :meth:`get` wrapper can translate it to a
        :class:`RuntimeError`.

        Args:
            path: URL path relative to the bridge base URL.
            params: Pre-cleaned query parameters (no ``None`` values).

        Returns:
            Parsed JSON response body.
        """
        resp = await self._client.get(path, params=params)
        resp.raise_for_status()
        return resp.json()

    async def get(self, path: str, **params: Any) -> Any:
        """Perform a GET request against the bridge, with tenacity retries.

        Only GET requests are retried — POSTs are never retried to avoid
        duplicate messages or downloads.

        Args:
            path: URL path relative to the bridge base URL (e.g. ``/api/status``).
            **params: Query string parameters forwarded to httpx as ``params=``.
                ``None`` values are stripped before sending.

        Returns:
            Parsed JSON response body (dict, list, or scalar).

        Raises:
            RuntimeError: On connection failure after all retries, on a
                non-2xx HTTP status code, or on a request timeout.
        """
        clean_params = {k: v for k, v in params.items() if v is not None}
        try:
            return await self._get_raw(path, clean_params)
        except httpx.HTTPStatusError as exc:
            self._raise_http_error(exc, path)
        except httpx.TimeoutException:
            raise RuntimeError(_BRIDGE_TIMEOUT_MESSAGE) from None
        except httpx.RequestError:
            raise RuntimeError(_BRIDGE_UNAVAILABLE_MESSAGE) from None
        except (ValueError, TypeError, RecursionError):
            raise RuntimeError(_BRIDGE_INVALID_RESPONSE_MESSAGE) from None

    def _raise_http_error(self, exc: httpx.HTTPStatusError, path: str) -> NoReturn:
        """Suppress the URL-bearing status error even if translation itself fails."""
        try:
            error = self._translate_http_error(exc, path)
        except Exception:
            error = RuntimeError(_BRIDGE_INVALID_RESPONSE_MESSAGE)
        raise error from None

    def _translate_http_error(
        self, exc: httpx.HTTPStatusError, path: str
    ) -> RuntimeError:
        """Map a bridge HTTP error to a precise, caller-facing RuntimeError.

        Match both status and structured ``code`` because different failures share a status and a replay can return a different status for the same send error. Examples:

        * ``NOT_CONNECTED`` (503) — the WhatsApp session is genuinely down.
        * ``DOWNLOAD_RETRY_PENDING`` (503) — a *transient* media-download miss;
          the bridge is retrying in the background and the call self-heals.
        * ``MEDIA_PERMANENTLY_UNAVAILABLE`` (410) — the media can never be
          re-downloaded.

        An unrecognized code falls back to a fixed HTTP status-class message
        rather than echoing the response or asserting a session disconnect.

        Args:
            exc: The raised status error whose ``response`` carries the body.
            path: Request path, accepted for call-site compatibility but never
                included in the returned message.

        Returns:
            A :class:`RuntimeError` (not raised) for the caller to ``raise``.
        """
        status = exc.response.status_code
        code = _bridge_error_code(exc.response)

        if code is not None:
            known = _KNOWN_BRIDGE_ERRORS.get((status, code))
            if known is not None:
                return RuntimeError(known)
        return RuntimeError(_http_status_message(status))

    async def _post_raw(
        self,
        path: str,
        json: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> Any:
        """Execute a POST without the inter-send throttle.  Never retried.

        Shared request + error-translation core for both :meth:`post` (which
        wraps this with :meth:`_throttle_send` for outbound sends) and the
        read/telemetry POST endpoints (search, trigger checks, telemetry) that
        must not incur the 2-7 second anti-ban delay.

        Args:
            path: URL path relative to the bridge base URL.
            json: Request body serialised as JSON.
            params: Optional query string parameters (``None`` values stripped).
            timeout: Optional per-request timeout override.  When ``None`` the
                client's default timeout applies.  Used by long-running
                endpoints (e.g. media analysis) that exceed the default read
                timeout.

        Returns:
            Parsed JSON response body (dict, list, or scalar).

        Raises:
            RuntimeError: On connection failure, non-2xx HTTP status, or
                request timeout.  Known structured bridge error codes are
                mapped to fixed caller-facing messages without leaking response
                bodies, hostnames, paths, or credentials.
        """
        clean_params = (
            {k: v for k, v in params.items() if v is not None}
            if params is not None
            else None
        )
        try:
            kwargs: dict[str, Any] = {"json": json}
            if clean_params:
                kwargs["params"] = clean_params
            if timeout is not None:
                kwargs["timeout"] = timeout
            resp = await self._client.post(path, **kwargs)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPStatusError as exc:
            self._raise_http_error(exc, path)
        except httpx.TimeoutException:
            raise RuntimeError(_BRIDGE_TIMEOUT_MESSAGE) from None
        except httpx.RequestError:
            raise RuntimeError(_BRIDGE_UNAVAILABLE_MESSAGE) from None
        except (ValueError, TypeError, RecursionError):
            raise RuntimeError(_BRIDGE_INVALID_RESPONSE_MESSAGE) from None

    async def post(
        self,
        path: str,
        json: dict[str, Any] | None = None,
        *,
        params: dict[str, Any] | None = None,
    ) -> Any:
        """Perform a throttled POST against the bridge.  Never retried.

        Enforces the randomized 2-7 second inter-send delay before issuing the
        request — used for outbound message/media sends and message mutations
        (reaction, edit, revoke) where WhatsApp penalises bursts.  Read-only and
        telemetry POSTs bypass the throttle via :meth:`_post_raw`.

        Args:
            path: URL path relative to the bridge base URL (e.g. ``/api/send``).
            json: Request body serialised as JSON.
            params: Optional query string parameters (e.g. ``{"schema": "v2"}``).

        Returns:
            Parsed JSON response body (dict, list, or scalar).

        Raises:
            RuntimeError: On connection failure or on a non-2xx HTTP status code.
        """
        await self._throttle_send()
        return await self._post_raw(path, json=json, params=params)

    async def post_multipart(self, path: str, data: dict[str, Any], files: dict[str, Any]) -> Any:
        """Perform a multipart/form-data POST request.  Never retried.

        Used by :func:`~whatsapp_mcp.tools.media.send_media` to upload media
        files alongside metadata fields.

        Args:
            path: URL path relative to the bridge base URL.
            data: Form fields (non-file).
            files: Files dict in the format expected by httpx.

        Returns:
            Parsed JSON response body.

        Raises:
            RuntimeError: On connection failure, non-2xx HTTP status, or
                request timeout.
        """
        await self._throttle_send()
        try:
            resp = await self._client.post(path, data=data, files=files)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPStatusError as exc:
            self._raise_http_error(exc, path)
        except httpx.TimeoutException:
            raise RuntimeError(_BRIDGE_TIMEOUT_MESSAGE) from None
        except httpx.RequestError:
            raise RuntimeError(_BRIDGE_UNAVAILABLE_MESSAGE) from None
        except (ValueError, TypeError, RecursionError):
            raise RuntimeError(_BRIDGE_INVALID_RESPONSE_MESSAGE) from None

    # ------------------------------------------------------------------
    # Typed endpoint wrappers
    # ------------------------------------------------------------------

    async def get_identity(self) -> Any:
        """Fetch connected WhatsApp account identity via ``GET /api/identity``."""
        return await self.get("/api/identity")

    async def get_events_head(
        self,
        chat_jids: list[str] | None = None,
        include_history: bool = False,
    ) -> Any:
        """Bootstrap an event cursor at head via ``GET /api/events/head``."""
        params: dict[str, Any] = {
            "include_history": "true" if include_history else "false",
        }
        if chat_jids:
            params["chat_jids"] = ",".join(chat_jids)
        return await self.get("/api/events/head", **params)

    async def poll_events(
        self,
        cursor: str,
        limit: int = 50,
        chat_jids: list[str] | None = None,
        include_history: bool = False,
    ) -> Any:
        """Poll committed bridge events after *cursor* via ``GET /api/events``."""
        params: dict[str, Any] = {
            "cursor": cursor,
            "limit": limit,
            "include_history": "true" if include_history else "false",
        }
        if chat_jids:
            params["chat_jids"] = ",".join(chat_jids)
        return await self.get("/api/events", **params)

    async def get_send_status(self, idempotency_key: str) -> Any:
        """Fetch send intent status via ``GET /api/send/status/{key}``."""
        encoded_key = _encode_path_segment(idempotency_key)
        return await self.get(f"/api/send/status/{encoded_key}")

    async def get_message(
        self,
        message_id: str,
        chat_jid: str,
        *,
        schema: str | None = None,
    ) -> Any:
        """Fetch one exact-message envelope from the bridge.

        The message ID is encoded as one path segment so reserved characters
        cannot alter the endpoint path. The actual chat JID is always sent
        because bridge storage keys messages by ``(id, chat_jid)``.

        Args:
            message_id: Exact stored WhatsApp message ID.
            chat_jid: Exact chat JID containing the message.
            schema: Optional schema version (e.g. ``"v2"``).

        Returns:
            Parsed JSON for the bridge's message envelope contract.
        """
        encoded_id = _encode_path_segment(message_id)
        params: dict[str, Any] = {"chat_jid": chat_jid}
        if schema is not None:
            params["schema"] = schema
        return await self.get(
            f"/api/messages/{encoded_id}",
            **params,
        )

    async def get_messages(
        self,
        chat_jid: str,
        limit: int = 20,
        *,
        schema: str | None = None,
    ) -> Any:
        """Fetch recent messages for one chat via ``GET /api/messages``."""
        params: dict[str, Any] = {"chat_jid": chat_jid, "limit": limit}
        if schema is not None:
            params["schema"] = schema
        return await self.get("/api/messages", **params)

    async def search(
        self,
        query: str,
        chat_jid: str | None = None,
        sender: str | None = None,
        limit: int = 20,
        *,
        schema: str | None = None,
    ) -> Any:
        """Hybrid (RRF) message search via ``POST /api/search``.

        The bridge embeds ``query`` itself when vector search is available and combines vector and full-text results using reciprocal rank fusion.

        Args:
            query: Natural-language / keyword search string.  Required.
            chat_jid: Optional JID to restrict the search to a single chat.
            sender: Optional sender JID filter, not an authorization control.
            limit: Maximum results (default 20). The bridge uses 20 for
                nonpositive values and caps results at 100.
            schema: Optional schema version (e.g. ``"v2"``).

        Returns:
            Parsed JSON matching the requested schema version.
        """
        body: dict[str, Any] = {"query": query, "limit": limit}
        if chat_jid:
            body["chat_jid"] = chat_jid
        if sender:
            body["sender"] = sender
        params = {"schema": schema} if schema is not None else None
        return await self._post_raw("/api/search", json=body, params=params)

    async def send_reaction(
        self,
        chat_jid: str,
        message_id: str,
        emoji: str,
        sender: str | None = None,
    ) -> Any:
        """React to a message via ``POST /api/send/reaction`` (throttled send).

        Args:
            chat_jid: Chat containing the target message.
            message_id: ID of the message being reacted to.
            emoji: Reaction emoji.  An empty string removes a prior reaction.
            sender: Author JID of the target message.  Omit for one's own
                message.

        Returns:
            Parsed JSON: ``{"success": true, "message_id": "..."}``.
        """
        body: dict[str, Any] = {
            "chat_jid": chat_jid,
            "message_id": message_id,
            "emoji": emoji,
        }
        if sender:
            body["sender"] = sender
        return await self.post("/api/send/reaction", json=body)

    async def edit_message(
        self,
        chat_jid: str,
        message_id: str,
        new_text: str,
    ) -> Any:
        """Edit a previously sent message via ``POST /api/send/edit`` (throttled).

        Only messages sent by this account can be edited.

        Args:
            chat_jid: Chat containing the message to edit.
            message_id: ID of the message to edit.
            new_text: Replacement message body.

        Returns:
            Parsed JSON: ``{"success": true, "message_id": "..."}``.
        """
        body: dict[str, Any] = {
            "chat_jid": chat_jid,
            "message_id": message_id,
            "new_text": new_text,
        }
        return await self.post("/api/send/edit", json=body)

    async def revoke_message(
        self,
        chat_jid: str,
        message_id: str,
        sender: str | None = None,
    ) -> Any:
        """Revoke (delete for everyone) a message via ``POST /api/send/revoke``.

        Throttled send route.

        Args:
            chat_jid: Chat containing the message to revoke.
            message_id: ID of the message to revoke.
            sender: Author JID of the target message.  Omit to revoke one's own
                message; supply it when a group admin revokes another member's
                message.

        Returns:
            Parsed JSON: ``{"success": true, "message_id": "..."}``.
        """
        body: dict[str, Any] = {
            "chat_jid": chat_jid,
            "message_id": message_id,
        }
        if sender:
            body["sender"] = sender
        return await self.post("/api/send/revoke", json=body)

    async def check_triggers(
        self,
        jids: list[str],
        mention_jid: str | None = None,
        sender_jids: list[str] | None = None,
        limit: int = 100,
        dry_run: bool = False,
    ) -> Any:
        """Batch trigger check via ``POST /api/check/triggers``.

        Not a send route — bypasses the inter-send throttle.  Returns, per JID,
        the inbound messages since that chat's server-side watermark and (unless
        ``dry_run``) advances the watermark.

        Args:
            jids: Chats to check (required, non-empty).
            mention_jid: When set, keep only messages mentioning this JID.
            sender_jids: When non-empty, keep only messages from these senders.
            limit: Maximum messages per chat (default 100).
            dry_run: When ``True``, report unseen messages without advancing
                watermarks.

        Returns:
            Parsed JSON: ``{"total": N, "groups": {jid: {"count": N,
            "messages": [...]}}}``.
        """
        filters: dict[str, Any] = {}
        if mention_jid:
            filters["mention_jid"] = mention_jid
        if sender_jids:
            filters["sender_jids"] = sender_jids

        body: dict[str, Any] = {"jids": jids, "limit": limit, "filters": filters}
        if dry_run:
            body["dry_run"] = True
        return await self._post_raw("/api/check/triggers", json=body)

    async def analyze_media(self, chat_jid: str, message_id: str) -> Any:
        """Analyze a message's media via ``POST /api/media/analyze``.

        Triggers bridge-side media analysis: the bridge samples video frames
        and transcribes the audio track, returning the on-disk frame image
        paths and the transcript.  Not a send route — bypasses the inter-send
        throttle via :meth:`_post_raw` and is never retried.

        Analysis can run for up to ~3 minutes, so a longer per-call read
        timeout (:data:`_ANALYZE_READ_TIMEOUT`) is applied; the connect, write,
        and pool timeouts keep their defaults.

        Args:
            chat_jid: JID of the chat the message belongs to.
            message_id: ID of the message whose media is analyzed.

        Returns:
            Parsed JSON: ``{"frame_paths": [...], "transcription": "...",
            "duration": N, "frame_count": N}``.
        """
        return await self._post_raw(
            "/api/media/analyze",
            json={"chat_jid": chat_jid, "message_id": message_id},
            timeout=httpx.Timeout(
                connect=_CONNECT_TIMEOUT,
                read=_ANALYZE_READ_TIMEOUT,
                write=_WRITE_TIMEOUT,
                pool=_POOL_TIMEOUT,
            ),
        )

    async def record_tool_call(
        self,
        tool_name: str,
        duration_ms: int,
        success: bool,
        error_msg: str = "",
    ) -> None:
        """Record one tool invocation via ``POST /api/telemetry/tool``.

        Fire-and-forget: this method **never** raises.  Any transport, HTTP, or
        serialisation error is swallowed so that telemetry can never affect a
        tool's result or surface an error to the caller.  Bypasses the
        inter-send throttle.

        Args:
            tool_name: Name of the invoked MCP tool.
            duration_ms: Wall-clock duration of the tool call in milliseconds.
            success: Whether the tool call completed without raising.
            error_msg: Error text when ``success`` is ``False``; empty otherwise.
        """
        try:
            await self._post_raw(
                "/api/telemetry/tool",
                json={
                    "tool_name": tool_name,
                    "duration_ms": duration_ms,
                    "success": success,
                    "error_msg": error_msg,
                },
                timeout=httpx.Timeout(
                    connect=_TELEMETRY_TIMEOUT,
                    read=_TELEMETRY_TIMEOUT,
                    write=_TELEMETRY_TIMEOUT,
                    pool=_TELEMETRY_TIMEOUT,
                ),
            )
        except Exception:  # noqa: BLE001 — telemetry must never propagate.
            logger.debug("Telemetry record_tool_call failed (ignored).")
