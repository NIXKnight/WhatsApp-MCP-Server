"""Focused regression tests for v2 polling contracts, scoped profiles, and client crash recovery."""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import sqlite3
import traceback
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from pydantic import ValidationError

import whatsapp_mcp.bridge_client as bridge_client_module
import whatsapp_mcp.middleware as middleware_module
from conftest import (
    FakeBridge,
    TEST_ACCOUNT_JID,
    TEST_ACCOUNT_LID,
    TEST_CHAT_JID,
    TEST_TIMESTAMP,
    build_test_server,
    message_response_v2,
)
from whatsapp_mcp.bridge_client import BridgeClient, BridgeUnavailableError
from whatsapp_mcp.models import (
    FeedEvent,
    MessageResponseV2,
    MessageResponseV2Envelope,
    MessagesResponseV2,
    PollEventsResponse,
    SearchResponseV2,
    SelfIdentityResponse,
    SendResponseV2,
    SendStatusResponse,
)
from whatsapp_mcp.server import create_server


def _make_http_bridge(
    handler,
    *,
    auth_token: str | None = None,
    base_url: str = "http://bridge.test",
) -> BridgeClient:
    """Create a BridgeClient backed by httpx.MockTransport with zero send delay."""
    bridge = BridgeClient(base_url=base_url, auth_token=auth_token)
    headers = dict(bridge._client.headers)
    bridge._client = httpx.AsyncClient(
        base_url=base_url,
        headers=headers,
        transport=httpx.MockTransport(handler),
    )

    async def _no_throttle() -> None:
        return None

    bridge._throttle_send = _no_throttle  # type: ignore[method-assign]
    return bridge


# ---------------------------------------------------------------------------
# 1. Strict v1 vs v2 Pydantic contract tests
# ---------------------------------------------------------------------------


def test_message_v2_preserves_mentions_known_empty_vs_unknown_null():
    known_empty = MessageResponseV2.model_validate(
        message_response_v2(mentions_known=True, mentioned_jids=[])
    )
    known_empty_json = json.loads(
        json.dumps(known_empty.model_dump(mode="json", exclude_unset=True))
    )
    assert known_empty_json["mentions_known"] is True
    assert known_empty_json["mentioned_jids"] == []

    unknown = MessageResponseV2.model_validate(
        message_response_v2(mentions_known=False, mentioned_jids=None)
    )
    unknown_json = json.loads(
        json.dumps(unknown.model_dump(mode="json", exclude_unset=True))
    )
    assert unknown_json["mentions_known"] is False
    assert "mentioned_jids" in unknown_json
    assert unknown_json["mentioned_jids"] is None


@pytest.mark.parametrize(
    ("mentions_known", "mentioned_jids"),
    [
        (True, None),
        (False, []),
        (False, ["15550002222@s.whatsapp.net"]),
    ],
)
def test_message_v2_rejects_inconsistent_mentions_state(
    mentions_known,
    mentioned_jids,
):
    payload = message_response_v2()
    payload["mentions_known"] = mentions_known
    payload["mentioned_jids"] = mentioned_jids

    with pytest.raises(ValidationError):
        MessageResponseV2.model_validate(payload)


def test_message_v2_accepts_full_enriched_fields_and_rejects_zero_omitempty():
    full = message_response_v2(
        mentions_known=True,
        mentioned_jids=[TEST_ACCOUNT_LID],
        origin_kind="bridge_api",
        capture_source="outbound_api",
        revision=2,
        is_revoked=True,
        is_forwarded=True,
        extra={
            "chat_alt_jid": "999@lid",
            "sender_alt_jid": TEST_ACCOUNT_LID,
            "mention_aliases": {TEST_ACCOUNT_LID: TEST_ACCOUNT_JID},
            "origin_caller": "agent-alpha",
            "outbound_intent_key": "idem-99",
            "edited_at": "2026-01-01T00:00:05Z",
            "revoked_at": "2026-01-01T00:00:10Z",
            "revoked_by": "sender",
            "revoked_actor_jid": TEST_ACCOUNT_JID,
        },
    )
    validated = MessageResponseV2.model_validate(full)
    assert validated.schema_version == 2
    assert validated.revision == 2
    assert validated.revoked_by == "sender"

    with pytest.raises(ValidationError, match="mention_aliases"):
        MessageResponseV2.model_validate({**full, "mentioned_jids": [TEST_ACCOUNT_JID]})

    for bad_field, bad_value in [
        ("chat_alt_jid", ""),
        ("sender_alt_jid", ""),
        ("origin_caller", ""),
        ("outbound_intent_key", ""),
        ("revoked_actor_jid", ""),
        ("edited_at", None),
        ("revoked_at", None),
        ("mention_aliases", None),
        ("mention_aliases", {}),
        ("chat_alt_jid", None),
    ]:
        bad = copy.deepcopy(message_response_v2())
        bad[bad_field] = bad_value
        with pytest.raises(ValidationError):
            MessageResponseV2.model_validate(bad)


def test_message_v2_envelopes_and_search_v2_score_types():
    envelope = MessageResponseV2Envelope.model_validate(
        {"schema_version": 2, "message": message_response_v2()}
    )
    assert envelope.schema_version == 2

    page = MessagesResponseV2.model_validate(
        {
            "schema_version": 2,
            "messages": [message_response_v2()],
            "total": 1,
            "limit": 20,
            "offset": 0,
        }
    )
    assert page.total == 1

    # Strict mode must accept both JSON int (0, 1) and float (0.85) for score,
    # while still rejecting bool.
    for score in (0, 1, 0.85):
        search_v2 = SearchResponseV2.model_validate(
            {
                "schema_version": 2,
                "query": "hello",
                "total": 1,
                "results": [
                    {
                        "id": "M1",
                        "account_jid": TEST_ACCOUNT_JID,
                        "chat_jid": TEST_CHAT_JID,
                        "sender": "1555@s.whatsapp.net",
                        "sender_name": "Alice",
                        "content": "hello",
                        "timestamp": TEST_TIMESTAMP,
                        "is_from_me": False,
                        "revision": 1,
                        "is_revoked": False,
                        "origin_kind": "external",
                        "score": score,
                        "match_type": "hybrid",
                    }
                ],
            }
        )
        assert search_v2.results[0].score == score

    with pytest.raises(ValidationError):
        SearchResponseV2.model_validate(
            {
                "schema_version": 2,
                "query": "hello",
                "total": 1,
                "results": [
                    {
                        "id": "M1",
                        "account_jid": TEST_ACCOUNT_JID,
                        "chat_jid": TEST_CHAT_JID,
                        "sender": "1555@s.whatsapp.net",
                        "sender_name": "Alice",
                        "content": "hello",
                        "timestamp": TEST_TIMESTAMP,
                        "is_from_me": False,
                        "revision": 1,
                        "is_revoked": False,
                        "origin_kind": "external",
                        "score": True,
                        "match_type": "hybrid",
                    }
                ],
            }
        )


@pytest.mark.parametrize(
    ("status", "message_id", "should_pass"),
    [
        ("confirmed", "MSG_OK", True),
        ("confirmed", None, False),
        ("confirmed", "", False),
        ("pending", None, True),
        ("pending", "FABRICATED", False),
        ("failed", None, True),
        ("failed", "FABRICATED", False),
        ("unknown", None, True),
        ("unknown", "FABRICATED", False),
    ],
)
def test_send_status_response_validates_message_id_by_status(
    status,
    message_id,
    should_pass,
):
    payload: dict[str, Any] = {
        "schema_version": 2,
        "idempotency_key": "k-1",
        "status": status,
        "account_jid": TEST_ACCOUNT_JID,
        "chat_jid": TEST_CHAT_JID,
        "origin_kind": "bridge_api",
        "retry_safe": status == "failed",
        "created_at": TEST_TIMESTAMP,
        "updated_at": TEST_TIMESTAMP,
    }
    if message_id is not None:
        payload["message_id"] = message_id

    if should_pass:
        parsed = SendStatusResponse.model_validate(payload)
        assert parsed.status == status
        assert parsed.message_id == (message_id if status == "confirmed" else None)
    else:
        with pytest.raises(ValidationError):
            SendStatusResponse.model_validate(payload)


@pytest.mark.parametrize(
    "field",
    [
        "origin_caller",
        "message_id",
        "quoted_message_id",
        "quoted_participant",
        "reconciled_via",
        "error_code",
        "sent_at",
    ],
)
def test_send_status_rejects_explicit_null_omitempty(fake_bridge, field):
    pending = {**fake_bridge.send_status_response, "status": "pending"}
    for key in ("message_id", "reconciled_via", "sent_at"):
        del pending[key]
    SendStatusResponse.model_validate(pending)
    with pytest.raises(ValidationError, match="explicit null omitempty field"):
        SendStatusResponse.model_validate({**pending, field: None})


def test_identity_events_and_send_v2_strict_models():
    identity = SelfIdentityResponse.model_validate(
        {
            "account_jid": TEST_ACCOUNT_JID,
            "phone_jid": TEST_ACCOUNT_JID,
            "lid_jid": TEST_ACCOUNT_LID,
            "aliases": [TEST_ACCOUNT_JID, TEST_ACCOUNT_LID],
            "is_connected": True,
            "state": "CONNECTED",
        }
    )
    assert identity.aliases == [TEST_ACCOUNT_JID, TEST_ACCOUNT_LID]
    for field in ("phone_jid", "lid_jid"):
        with pytest.raises(ValidationError, match=field):
            SelfIdentityResponse.model_validate(identity.model_dump(exclude={field}))

    with pytest.raises(ValidationError, match="is_connected"):
        SelfIdentityResponse.model_validate(
            {**identity.model_dump(), "is_connected": "true"}
        )

    for kind in (
        "message.live",
        "message.outbound",
        "message.history_sync",
        "message.edited",
        "message.revoked",
        "enrichment.transcription",
    ):
        evt = FeedEvent.model_validate(
            {
                "event_seq": 1,
                "event_id": f"e-{kind}",
                "event_kind": kind,
                "account_jid": TEST_ACCOUNT_JID,
                "chat_jid": TEST_CHAT_JID,
                "message_id": "M1",
                "message_revision": 1,
                "captured_at": TEST_TIMESTAMP,
                "is_from_me": False,
                "origin_kind": "external",
            }
        )
        assert evt.event_kind == kind

    with pytest.raises(ValidationError, match="explicit empty omitempty field"):
        FeedEvent.model_validate({**evt.model_dump(exclude_unset=True), "metadata": {}})

    poll = PollEventsResponse.model_validate(
        {
            "schema_version": 2,
            "cursor": "cur_1",
            "head_seq": 0,
            "min_available_seq": 1,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jids": [],
            "include_history": False,
            "events": [],
            "has_more": False,
            "retention_days": 14,
        }
    )
    assert poll.head_seq == 0

    send_v2 = SendResponseV2.model_validate(
        {
            "schema_version": 2,
            "success": True,
            "status": "confirmed",
            "message_id": "S1",
            "replayed": False,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jid": TEST_CHAT_JID,
            "origin_kind": "bridge_api",
            "timestamp": TEST_TIMESTAMP,
        }
    )
    assert send_v2.status == "confirmed"
    with pytest.raises(ValidationError, match="explicit null omitempty field"):
        SendResponseV2.model_validate(
            {**send_v2.model_dump(exclude_unset=True), "reconciled_via": None}
        )


# ---------------------------------------------------------------------------
# 2. Tool behavior: get_self_identity, poll_events, v2 opt-in reads/search/sends
# ---------------------------------------------------------------------------


async def test_get_self_identity_tool(client, fake_bridge):
    result = await client.call_tool("get_self_identity", {})
    payload = json.loads(result.data)

    assert payload["account_jid"] == TEST_ACCOUNT_JID
    assert payload["lid_jid"] == TEST_ACCOUNT_LID
    assert payload["aliases"] == [TEST_ACCOUNT_JID, TEST_ACCOUNT_LID]
    assert fake_bridge.calls[-1] == ("get_identity", {})


async def test_poll_events_validation_guards_never_silently_bootstrap(
    client,
    fake_bridge,
):
    with pytest.raises(ToolError, match="A valid cursor is required"):
        await client.call_tool("poll_events", {})

    with pytest.raises(ToolError, match="A valid cursor is required"):
        await client.call_tool("poll_events", {"cursor": "   "})

    with pytest.raises(ToolError, match="not both"):
        await client.call_tool(
            "poll_events",
            {"cursor": "cur_1", "bootstrap": True},
        )

    with pytest.raises(ToolError, match="limit must be between 1 and 500"):
        await client.call_tool(
            "poll_events",
            {"cursor": "cur_1", "limit": 501},
        )

    with pytest.raises(ToolError, match="chat_jids must not contain empty"):
        await client.call_tool(
            "poll_events",
            {"bootstrap": True, "chat_jids": [TEST_CHAT_JID, "  "]},
        )

    assert fake_bridge.calls == []


@pytest.mark.parametrize(
    ("tool", "arguments", "field"),
    [
        ("poll_events", {"cursor": "cur_1"}, "limit"),
        (
            "send_message",
            {"to": TEST_ACCOUNT_JID, "text": "reply", "quoted_message_id": "Q1"},
            "expected_quoted_revision",
        ),
    ],
)
async def test_safety_integers_reject_booleans(
    client, fake_bridge, tool, arguments, field
):
    with pytest.raises(ToolError, match=field):
        await client.call_tool(tool, {**arguments, field: True})
    assert fake_bridge.calls == []


async def test_poll_events_bootstrap_and_poll_forward_filters(
    client,
    fake_bridge,
):
    boot = await client.call_tool(
        "poll_events",
        {
            "bootstrap": True,
            "chat_jids": [TEST_CHAT_JID],
            "include_history": True,
        },
    )
    assert json.loads(boot.data)["cursor"] == "cur_head_0"
    assert fake_bridge.calls[-1] == (
        "get_events_head",
        {"chat_jids": [TEST_CHAT_JID], "include_history": True},
    )

    polled = await client.call_tool(
        "poll_events",
        {
            "cursor": "cur_head_0",
            "limit": 25,
            "chat_jids": [TEST_CHAT_JID],
            "include_history": False,
        },
    )
    data = json.loads(polled.data)
    assert data["cursor"] == "cur_1"
    assert len(data["events"]) == 1
    assert fake_bridge.calls[-1] == (
        "poll_events",
        {
            "cursor": "cur_head_0",
            "limit": 25,
            "chat_jids": [TEST_CHAT_JID],
            "include_history": False,
        },
    )


async def test_get_message_and_get_messages_v2_preserve_mentioned_jids_null_and_empty(
    client,
    fake_bridge,
):
    fake_bridge.message_response_v2 = {
        "schema_version": 2,
        "message": message_response_v2(
            message_id="M_UNKNOWN",
            mentions_known=False,
            mentioned_jids=None,
            capture_source="history_sync",
        ),
    }

    res = await client.call_tool(
        "get_message",
        {
            "message_id": "M_UNKNOWN",
            "chat_jid": TEST_CHAT_JID,
            "include_metadata": True,
        },
    )
    payload = json.loads(res.data)
    assert payload["schema_version"] == 2
    assert payload["mentions_known"] is False
    assert "mentioned_jids" in payload
    assert payload["mentioned_jids"] is None
    assert fake_bridge.calls[-1] == (
        "get_message",
        {
            "message_id": "M_UNKNOWN",
            "chat_jid": TEST_CHAT_JID,
            "schema": "v2",
        },
    )

    fake_bridge.messages_response_v2 = {
        "schema_version": 2,
        "messages": [
            message_response_v2(
                message_id="M_EMPTY",
                mentions_known=True,
                mentioned_jids=[],
            ),
            message_response_v2(
                message_id="M_NULL",
                mentions_known=False,
                mentioned_jids=None,
            ),
        ],
        "total": 2,
        "limit": 20,
        "offset": 0,
    }
    page_res = await client.call_tool(
        "get_messages",
        {"jid": TEST_CHAT_JID, "limit": 20, "include_metadata": True},
    )
    page_payload = json.loads(page_res.data)
    assert page_payload["messages"][0]["mentioned_jids"] == []
    assert "mentioned_jids" in page_payload["messages"][1]
    assert page_payload["messages"][1]["mentioned_jids"] is None
    assert fake_bridge.calls[-1] == (
        "get",
        {
            "path": "/api/messages",
            "params": {
                "chat_jid": TEST_CHAT_JID,
                "limit": 20,
                "schema": "v2",
            },
        },
    )


async def test_semantic_search_v2_returns_structured_json_even_when_empty(
    client,
    fake_bridge,
):
    fake_bridge.search_response_v2 = {
        "schema_version": 2,
        "query": "nothing here",
        "total": 0,
        "results": [],
    }
    result = await client.call_tool(
        "semantic_search",
        {"query": "nothing here", "include_metadata": True},
    )
    payload = json.loads(result.data)
    assert payload == fake_bridge.search_response_v2
    assert fake_bridge.calls[-1][1]["schema"] == "v2"


async def test_send_tools_legacy_unkeyed_and_v2_keyed_strict_quote(
    client,
    fake_bridge,
):
    # Legacy unkeyed send stays untouched
    legacy_res = await client.call_tool(
        "send_message",
        {"to": "15550002222@s.whatsapp.net", "text": "plain legacy"},
    )
    assert json.loads(legacy_res.data) == {"success": True, "message_id": "S1"}
    assert fake_bridge.calls[-1] == (
        "post",
        {
            "path": "/api/send",
            "json": {"to": "15550002222@s.whatsapp.net", "text": "plain legacy"},
        },
    )

    # Enriched v2 keyed + strict_quote + expected_quoted_revision send
    v2_res = await client.call_tool(
        "send_group_message",
        {
            "jid": TEST_CHAT_JID,
            "text": "strict reply",
            "quoted_message_id": "Q1",
            "quoted_participant": "15550002222@s.whatsapp.net",
            "idempotency_key": "idem-1",
            "strict_quote": True,
            "expected_quoted_revision": 2,
            "include_metadata": True,
        },
    )
    v2_payload = json.loads(v2_res.data)
    assert v2_payload["schema_version"] == 2
    assert v2_payload["status"] == "confirmed"
    assert fake_bridge.calls[-1] == (
        "post",
        {
            "path": "/api/send",
            "json": {
                "to": TEST_CHAT_JID,
                "text": "strict reply",
                "quotedMessageId": "Q1",
                "quotedParticipant": "15550002222@s.whatsapp.net",
                "idempotency_key": "idem-1",
                "strict_quote": True,
                "expected_quoted_revision": 2,
            },
            "params": {"schema": "v2"},
        },
    )


@pytest.mark.parametrize(
    ("tool", "recipient"),
    [
        ("send_message", {"to": TEST_ACCOUNT_JID}),
        ("send_group_message", {"jid": TEST_CHAT_JID}),
    ],
)
async def test_legacy_strict_quote_requires_anchor(client, fake_bridge, tool, recipient):
    args = {**recipient, "text": "reply", "strict_quote": True}
    for quote in ({}, {"quoted_message_id": "   "}):
        with pytest.raises(
            ToolError, match=r"quoted_message_id is required when strict_quote=True\."
        ):
            await client.call_tool(tool, {**args, **quote})
    assert fake_bridge.calls == []


async def test_get_send_status_validates_all_four_states_and_rejects_blank_key(
    client,
    fake_bridge,
):
    with pytest.raises(ToolError, match="idempotency_key must be a non-empty"):
        await client.call_tool("get_send_status", {"idempotency_key": "   "})

    for status, msg_id in [
        ("pending", None),
        ("confirmed", "S99"),
        ("failed", None),
        ("unknown", None),
    ]:
        fixture: dict[str, Any] = {
            "schema_version": 2,
            "idempotency_key": "idem-state",
            "status": status,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jid": TEST_CHAT_JID,
            "origin_kind": "bridge_api",
            "retry_safe": status == "failed",
            "created_at": TEST_TIMESTAMP,
            "updated_at": TEST_TIMESTAMP,
        }
        if msg_id is not None:
            fixture["message_id"] = msg_id
        fake_bridge.send_status_response = fixture

        result = await client.call_tool(
            "get_send_status",
            {"idempotency_key": "idem-state"},
        )
        payload = json.loads(result.data)
        assert payload["status"] == status
        if status == "confirmed":
            assert payload["message_id"] == "S99"
        else:
            assert "message_id" not in payload


# ---------------------------------------------------------------------------
# 3. BridgeClient auth header, secret redaction, URL encoding, error codes
# ---------------------------------------------------------------------------


async def test_bridge_client_resolves_env_dynamically_and_sends_bearer_token(
    monkeypatch,
):
    monkeypatch.setenv("BRIDGE_URL", "http://dynamic-bridge.test")
    monkeypatch.setenv("BRIDGE_AUTH_TOKEN", "  test-bearer-secret-value  ")
    client = BridgeClient()
    try:
        assert client._base_url == "http://dynamic-bridge.test"
        assert (
            client._client.headers.get("authorization")
            == "Bearer test-bearer-secret-value"
        )
    finally:
        await client.close()

    monkeypatch.delenv("BRIDGE_AUTH_TOKEN", raising=False)
    no_auth = BridgeClient()
    try:
        assert "authorization" not in no_auth._client.headers
    finally:
        await no_auth.close()


@pytest.mark.parametrize("control", ["\x00", "\t", "\r", "\n", "\x1f", "\x7f"])
def test_bridge_client_rejects_control_characters_before_stripping(control):
    for token in (control + "fixture", "fix" + control + "ture", "fixture" + control):
        with pytest.raises(ValueError) as exc_info:
            BridgeClient(base_url="http://bridge.test", auth_token=token)
        assert str(exc_info.value) == "Invalid BRIDGE_AUTH_TOKEN format."


async def test_scoped_startup_does_not_strip_control_characters(monkeypatch):
    monkeypatch.setenv("BRIDGE_AUTH_TOKEN", "fixture\n")

    async def unexpected_health_check(self):
        pytest.fail("Invalid tokens must be rejected before health checks")

    monkeypatch.setattr(BridgeClient, "verify_health", unexpected_health_check)
    # FastMCP wraps lifespan failures in a client connection RuntimeError.
    with pytest.raises(RuntimeError, match=r"Invalid BRIDGE_AUTH_TOKEN format\.$"):
        async with Client(create_server(profile="scoped-agent")):
            pass


async def test_bridge_client_never_leaks_bearer_token_in_errors_or_logs(
    monkeypatch,
    caplog,
):
    secret_token = "SUPER_SECRET_BEARER_TOKEN_12345"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("authorization") == f"Bearer {secret_token}"
        if request.url.path == "/api/status":
            raise httpx.ConnectError(
                f"connect failed with {secret_token}",
                request=request,
            )
        return httpx.Response(
            401,
            json={
                "error": f"bad token {secret_token}",
                "code": "UNAUTHORIZED",
            },
        )

    monkeypatch.setattr(bridge_client_module, "_HEALTH_RETRY_DELAY_S", 0)
    bridge = _make_http_bridge(handler, auth_token=secret_token)
    try:
        with caplog.at_level("DEBUG"):
            with pytest.raises(RuntimeError) as auth_exc:
                await bridge.get_identity()
            with pytest.raises(BridgeUnavailableError) as health_exc:
                await bridge.verify_health()
    finally:
        await bridge.close()

    assert str(auth_exc.value) == "Bridge authentication failed (UNAUTHORIZED)."
    assert secret_token not in str(auth_exc.value)
    assert secret_token not in str(health_exc.value)
    assert health_exc.value.__cause__ is None
    assert health_exc.value.__suppress_context__ is True
    assert secret_token not in caplog.text


@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        ("status", "Invalid event cursor (INVALID_CURSOR)."),
        ("nested_status", "Bridge request failed with an HTTP server error."),
        ("transport", "Bridge unavailable."),
        ("json", "Bridge returned an invalid JSON response."),
    ],
)
async def test_bridge_tracebacks_and_fastmcp_logs_are_sanitized(
    monkeypatch, caplog, failure, expected
):
    cursor = "cursor-marker"
    params = {"cursor": cursor, "query": "query-marker"}
    token = "header-marker"
    body = "body-marker"

    def handler(request: httpx.Request) -> httpx.Response:
        if failure == "transport":
            details = f"{request.url} {request.headers['authorization']} {body}"
            raise httpx.ReadError(details, request=request)
        if failure == "json":
            return httpx.Response(200, text=body)
        if failure == "nested_status":
            return httpx.Response(500, text="[" * 1500 + "]" * 1500)
        return httpx.Response(400, json={"code": "INVALID_CURSOR", "error": body})

    bridge = _make_http_bridge(
        handler, auth_token=token, base_url="http://bridge.test/path-marker/"
    )
    server = build_test_server(bridge, profile="scoped-readonly")
    # FastMCP configures its own non-propagating logger by default.
    monkeypatch.setattr(logging.getLogger("fastmcp"), "propagate", True)
    traces = []
    try:
        for method, kwargs in [
            (bridge.get, params),
            (bridge.post, {"params": params}),
            (bridge.post_multipart, {"data": {}, "files": {}}),
        ]:
            try:
                await method("/test", **kwargs)
            except RuntimeError as exc:
                assert str(exc) == expected
                assert exc.__cause__ is None
                assert exc.__suppress_context__ is True
                traces.append(traceback.format_exc())
            else:
                pytest.fail("Expected a sanitized bridge failure")

        with caplog.at_level(logging.ERROR):
            async with Client(server) as client:
                with pytest.raises(ToolError) as tool_exc:
                    await client.call_tool("poll_events", {"cursor": cursor})
    finally:
        await bridge.close()

    assert expected in str(tool_exc.value)
    assert f"RuntimeError: {expected}" in caplog.text
    logged_errors = [
        record.exc_info[1]
        for record in caplog.records
        if record.name.startswith("fastmcp.") and record.exc_info
    ]
    assert logged_errors
    for error in logged_errors:
        assert error.__cause__ is None
        assert error.__suppress_context__ is True
    markers = (
        "http://", "https://", "bridge.test", "path-marker", "?cursor=",
        cursor, "&query=", params["query"], body, "Bearer ", token,
    )
    for text in [*traces, caplog.text, str(tool_exc.value)]:
        for marker in markers:
            assert marker not in text


@pytest.mark.parametrize(
    ("status", "code", "expected"),
    [
        (400, "INVALID_CURSOR", "Invalid event cursor (INVALID_CURSOR)."),
        (
            409,
            "CURSOR_SCOPE_MISMATCH",
            "Event cursor does not match the current account, filter, or "
            "authorization scope (CURSOR_SCOPE_MISMATCH).",
        ),
        (
            410,
            "CURSOR_EXPIRED",
            "Event cursor expired or fell outside retained feed bounds "
            "(CURSOR_EXPIRED). Re-bootstrap at head or replay explicitly.",
        ),
        (
            409,
            "IDEMPOTENCY_CONFLICT",
            "Idempotency key already exists with a different request payload "
            "(IDEMPOTENCY_CONFLICT).",
        ),
        (
            400,
            "IDEMPOTENCY_KEY_REQUIRED",
            "An idempotency_key is required for this caller profile "
            "(IDEMPOTENCY_KEY_REQUIRED).",
        ),
        (
            400,
            "INVALID_IDEMPOTENCY_KEY",
            "Invalid idempotency_key format (INVALID_IDEMPOTENCY_KEY).",
        ),
        (
            409,
            "SEND_IN_PROGRESS",
            "A send with this idempotency key is currently in progress "
            "(SEND_IN_PROGRESS). Check get_send_status.",
        ),
        (
            409,
            "SEND_OUTCOME_UNKNOWN",
            "Send outcome is uncertain and quarantined (SEND_OUTCOME_UNKNOWN). "
            "Do not blindly resend; check get_send_status.",
        ),
        (
            503,
            "SEND_OUTCOME_UNKNOWN",
            "Send outcome is uncertain and quarantined (SEND_OUTCOME_UNKNOWN). "
            "Do not blindly resend; check get_send_status.",
        ),
        (
            504,
            "SEND_OUTCOME_UNKNOWN",
            "Send outcome is uncertain and quarantined (SEND_OUTCOME_UNKNOWN). "
            "Do not blindly resend; check get_send_status.",
        ),
        (
            404,
            "SEND_INTENT_NOT_FOUND",
            "No send intent found for the supplied idempotency key "
            "(SEND_INTENT_NOT_FOUND).",
        ),
        (
            404,
            "QUOTE_NOT_FOUND",
            "Quoted message anchor was not found in the target chat "
            "(QUOTE_NOT_FOUND).",
        ),
        (
            409,
            "QUOTE_REVOKED",
            "Quoted message anchor has been revoked and cannot be replied to "
            "(QUOTE_REVOKED).",
        ),
        (
            409,
            "QUOTE_REVISION_MISMATCH",
            "Quoted message revision does not match expected_quoted_revision "
            "(QUOTE_REVISION_MISMATCH).",
        ),
        (
            409,
            "QUOTE_PARTICIPANT_MISMATCH",
            "Quoted participant does not match the stored anchor message "
            "(QUOTE_PARTICIPANT_MISMATCH).",
        ),
        (401, "UNAUTHORIZED", "Bridge authentication failed (UNAUTHORIZED)."),
        (
            403,
            "OPERATION_FORBIDDEN",
            "Operation is not permitted for this caller profile "
            "(OPERATION_FORBIDDEN).",
        ),
        (
            403,
            "CHAT_FORBIDDEN",
            "Requested chat is outside this caller profile's authorized scope "
            "(CHAT_FORBIDDEN).",
        ),
        (
            403,
            "ACCOUNT_SCOPE_MISMATCH",
            "Connected WhatsApp account does not match this caller profile's "
            "authorized account (ACCOUNT_SCOPE_MISMATCH).",
        ),
        (429, "RATE_LIMITED", "Bridge send rate limit exceeded (RATE_LIMITED)."),
    ],
)
async def test_bridge_client_translates_all_v2_error_codes_without_leaking_body(
    status,
    code,
    expected,
):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status,
            json={"error": "SENSITIVE_INTERNAL_DETAIL_MARKER", "code": code},
        )

    bridge = _make_http_bridge(handler)
    try:
        with pytest.raises(RuntimeError) as exc_info:
            await bridge.poll_events(cursor="cur_x")
    finally:
        await bridge.close()

    error = str(exc_info.value)
    assert error == expected
    assert "SENSITIVE_INTERNAL_DETAIL_MARKER" not in error
    assert "bridge.test" not in error


@pytest.mark.parametrize(
    ("code", "statuses", "expected"),
    [
        (
            "SEND_TIMEOUT",
            (504, 409, 502, 503),
            "Send timed out with uncertain outcome and is quarantined (SEND_TIMEOUT). "
            "Do not blindly resend; check get_send_status.",
        ),
        (
            "RECIPIENT_NOT_ON_WHATSAPP",
            (400, 404, 502),
            "Recipient is not registered on WhatsApp (RECIPIENT_NOT_ON_WHATSAPP).",
        ),
        (
            "SEND_REJECTED",
            (400, 502),
            "WhatsApp rejected the send request (SEND_REJECTED).",
        ),
        ("SEND_FAILED", (502, 500), "Bridge send attempt failed (SEND_FAILED)."),
        ("INVALID_JID", (400, 502), "Invalid WhatsApp JID format (INVALID_JID)."),
        (
            "INVALID_REQUEST",
            (400, 502),
            "Invalid bridge request parameters (INVALID_REQUEST).",
        ),
    ],
)
async def test_bridge_client_translates_send_errors_and_replays(
    code, statuses, expected
):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": "body-marker", "code": code})

    bridge = _make_http_bridge(handler)
    try:
        for status in statuses:
            with pytest.raises(RuntimeError) as exc_info:
                await bridge.post("/api/send", json={})
            assert str(exc_info.value) == expected
    finally:
        await bridge.close()


async def test_bridge_client_and_tools_url_encode_send_status_contact_and_group():
    captured_paths: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_paths.append(request.url.raw_path.split(b"?", 1)[0])
        if request.url.path.startswith("/api/send/status/"):
            return httpx.Response(
                200,
                json={
                    "schema_version": 2,
                    "idempotency_key": "k/1 ?#%",
                    "status": "pending",
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jid": TEST_CHAT_JID,
                    "origin_kind": "bridge_api",
                    "retry_safe": False,
                    "created_at": TEST_TIMESTAMP,
                    "updated_at": TEST_TIMESTAMP,
                },
            )
        return httpx.Response(200, json={"jid": "ok"})

    bridge = _make_http_bridge(handler)
    server = build_test_server(bridge, profile="legacy")
    try:
        async with Client(server) as client:
            await client.call_tool(
                "get_send_status",
                {"idempotency_key": "k/1 ?#%"},
            )
            await client.call_tool(
                "get_contact",
                {"jid": "1555/000?a=1@s.whatsapp.net"},
            )
            await client.call_tool(
                "get_group",
                {"jid": "120363/abc#1@g.us"},
            )
            for segment, encoded in [(".", b"%2E"), ("..", b"%2E%2E")]:
                await bridge.get_message(segment, TEST_CHAT_JID)
                await bridge.get_send_status(segment)
                await client.call_tool("get_contact", {"jid": segment})
                assert b"/api/messages/" + encoded in captured_paths
                assert b"/api/send/status/" + encoded in captured_paths
                assert b"/api/contacts/" + encoded in captured_paths
    finally:
        await bridge.close()

    assert b"/api/send/status/k%2F1%20%3F%23%25" in captured_paths
    assert (
        b"/api/contacts/1555%2F000%3Fa%3D1%40s.whatsapp.net" in captured_paths
    )
    assert b"/api/groups/120363%2Fabc%231%40g.us" in captured_paths


async def test_telemetry_middleware_is_bounded_by_timeout(monkeypatch):
    monkeypatch.setattr(middleware_module, "_TELEMETRY_TIMEOUT_S", 0.05)

    class SlowTelemetryBridge(FakeBridge):
        async def record_tool_call(
            self,
            tool_name: str,
            duration_ms: int,
            success: bool,
            error_msg: str = "",
        ) -> None:
            await asyncio.sleep(5.0)

    bridge = SlowTelemetryBridge()
    server = build_test_server(bridge, profile="legacy")

    async with Client(server) as client:
        result = await asyncio.wait_for(
            client.call_tool("get_self_identity", {}),
            timeout=1.0,
        )
    assert json.loads(result.data)["account_jid"] == TEST_ACCOUNT_JID


# ---------------------------------------------------------------------------
# 4. Scoped profiles fail-closed startup & runtime guardrails
# ---------------------------------------------------------------------------


async def test_bridge_client_v2_wire_routes_and_query_params():
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(
            {
                "method": request.method,
                "path": request.url.path,
                "params": dict(request.url.params),
                "body": json.loads(request.content) if request.content else None,
            }
        )
        return httpx.Response(200, json={"ok": True})

    bridge = _make_http_bridge(handler)
    try:
        await bridge.get_identity()
        await bridge.get_events_head(
            chat_jids=["a@g.us", "b@s.whatsapp.net"],
            include_history=True,
        )
        await bridge.poll_events(
            cursor="cur_42",
            limit=100,
            chat_jids=["a@g.us", "b@s.whatsapp.net"],
            include_history=False,
        )
        await bridge.get_message("M1", TEST_CHAT_JID, schema="v2")
        await bridge.get_messages(TEST_CHAT_JID, limit=15, schema="v2")
        await bridge.search(query="plan", chat_jid=TEST_CHAT_JID, limit=5, schema="v2")
        await bridge.post(
            "/api/send",
            json={"to": TEST_CHAT_JID, "text": "hi", "idempotency_key": "k1"},
            params={"schema": "v2"},
        )
    finally:
        await bridge.close()

    assert captured == [
        {"method": "GET", "path": "/api/identity", "params": {}, "body": None},
        {
            "method": "GET",
            "path": "/api/events/head",
            "params": {
                "include_history": "true",
                "chat_jids": "a@g.us,b@s.whatsapp.net",
            },
            "body": None,
        },
        {
            "method": "GET",
            "path": "/api/events",
            "params": {
                "cursor": "cur_42",
                "limit": "100",
                "include_history": "false",
                "chat_jids": "a@g.us,b@s.whatsapp.net",
            },
            "body": None,
        },
        {
            "method": "GET",
            "path": "/api/messages/M1",
            "params": {"chat_jid": TEST_CHAT_JID, "schema": "v2"},
            "body": None,
        },
        {
            "method": "GET",
            "path": "/api/messages",
            "params": {"chat_jid": TEST_CHAT_JID, "limit": "15", "schema": "v2"},
            "body": None,
        },
        {
            "method": "POST",
            "path": "/api/search",
            "params": {"schema": "v2"},
            "body": {"query": "plan", "limit": 5, "chat_jid": TEST_CHAT_JID},
        },
        {
            "method": "POST",
            "path": "/api/send",
            "params": {"schema": "v2"},
            "body": {"to": TEST_CHAT_JID, "text": "hi", "idempotency_key": "k1"},
        },
    ]


@pytest.mark.parametrize("profile", ["scoped-readonly", "scoped-agent"])
@pytest.mark.parametrize("token_value", [None, "   "])
async def test_scoped_profiles_fail_closed_without_bridge_auth_token(
    monkeypatch,
    profile,
    token_value,
):
    if token_value is None:
        monkeypatch.delenv("BRIDGE_AUTH_TOKEN", raising=False)
    else:
        monkeypatch.setenv("BRIDGE_AUTH_TOKEN", token_value)
    server = create_server(profile=profile)

    with pytest.raises(RuntimeError, match="BRIDGE_AUTH_TOKEN must be set"):
        async with Client(server):
            pass


async def test_scoped_readonly_profile_has_no_telemetry_and_no_send_tools():
    bridge = FakeBridge()
    server = build_test_server(bridge, profile="scoped-readonly")

    async with Client(server) as client:
        tools = {tool.name for tool in await client.list_tools()}
        assert tools == {
            "get_self_identity",
            "poll_events",
            "get_message",
            "get_messages",
            "semantic_search",
        }
        res = await client.call_tool("get_self_identity", {})
        assert json.loads(res.data)["is_connected"] is True

    # TelemetryMiddleware must not run in scoped-readonly
    assert bridge.telemetry == []


@pytest.mark.parametrize(
    ("tool", "recipient_field", "recipient"),
    [
        ("send_message", "to", TEST_ACCOUNT_JID),
        ("send_group_message", "jid", TEST_CHAT_JID),
    ],
)
async def test_scoped_agent_profile_enforces_idempotency_and_strict_quote_without_telemetry(
    tool, recipient_field, recipient
):
    bridge = FakeBridge()
    server = build_test_server(bridge, profile="scoped-agent")
    args = {
        recipient_field: recipient,
        "text": "safe agent reply",
        "quoted_message_id": "Q1",
        "idempotency_key": "k-3",
        "include_metadata": True,
    }
    async with Client(server) as client:
        schema = next(t.inputSchema for t in await client.list_tools() if t.name == tool)
        required = {"quoted_message_id", "idempotency_key"}
        assert required <= set(schema["required"])
        assert schema["properties"]["strict_quote"]["default"] is True
        for field in required:
            assert schema["properties"][field]["type"] == "string"
            missing = args.copy()
            del missing[field]
            with pytest.raises(ToolError, match=field):
                await client.call_tool(tool, missing)

        with pytest.raises(ToolError, match="IDEMPOTENCY_KEY_REQUIRED"):
            await client.call_tool(tool, {**args, "idempotency_key": "   "})
        with pytest.raises(
            ToolError, match=r"quoted_message_id is required when strict_quote=True\."
        ):
            await client.call_tool(tool, {**args, "quoted_message_id": "   "})
        with pytest.raises(ToolError, match="strict_quote cannot be disabled"):
            await client.call_tool(tool, {**args, "strict_quote": False})
        assert bridge.calls == []

        # Omitting strict_quote defaults to True and forwards the required anchor.
        res = await client.call_tool(tool, args)
        assert json.loads(res.data)["status"] == "confirmed"
        assert bridge.calls[-1] == (
            "post",
            {
                "path": "/api/send",
                "json": {
                    "to": recipient,
                    "text": "safe agent reply",
                    "quotedMessageId": "Q1",
                    "idempotency_key": "k-3",
                    "strict_quote": True,
                },
                "params": {"schema": "v2"},
            },
        )

    assert bridge.telemetry == []


# ---------------------------------------------------------------------------
# 5. Simulated single polling client with real sqlite3 crash-recovery
# ---------------------------------------------------------------------------


class _SimulatedPollingAgent:
    """Reference single-client poller using atomic SQLite checkpoints."""

    def __init__(self, db_path: Path, chat_jids: list[str]) -> None:
        self.db_path = db_path
        self.chat_jids = chat_jids
        self.conn = sqlite3.connect(db_path)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS poll_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                cursor TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending_events (
                event_seq INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                event_kind TEXT NOT NULL,
                chat_jid TEXT NOT NULL,
                message_id TEXT NOT NULL,
                message_revision INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending'
            );
            """
        )
        self.conn.commit()
        self.processed_records: list[dict[str, Any]] = []

    def close(self) -> None:
        self.conn.close()

    def get_cursor(self) -> str | None:
        row = self.conn.execute(
            "SELECT cursor FROM poll_state WHERE id = 1"
        ).fetchone()
        return row[0] if row else None

    async def bootstrap_if_needed(self, client: Client) -> str:
        existing = self.get_cursor()
        if existing is not None:
            return existing
        res = await client.call_tool(
            "poll_events",
            {"bootstrap": True, "chat_jids": self.chat_jids},
        )
        payload = json.loads(res.data)
        with self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO poll_state (id, cursor) VALUES (1, ?)",
                (payload["cursor"],),
            )
        return payload["cursor"]

    async def fetch_and_checkpoint_all(
        self,
        client: Client,
        *,
        page_limit: int = 2,
    ) -> int:
        """Drain pages and atomically commit (events + cursor) per page."""
        total_fetched = 0
        while True:
            cursor = self.get_cursor()
            assert cursor is not None
            res = await client.call_tool(
                "poll_events",
                {
                    "cursor": cursor,
                    "limit": page_limit,
                    "chat_jids": self.chat_jids,
                },
            )
            page = json.loads(res.data)
            events = page["events"]
            with self.conn:
                for evt in events:
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO pending_events (
                            event_seq, event_id, event_kind, chat_jid,
                            message_id, message_revision, payload_json, status
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
                        """,
                        (
                            evt["event_seq"],
                            evt["event_id"],
                            evt["event_kind"],
                            evt["chat_jid"],
                            evt["message_id"],
                            evt["message_revision"],
                            json.dumps(evt),
                        ),
                    )
                self.conn.execute(
                    "UPDATE poll_state SET cursor = ? WHERE id = 1",
                    (page["cursor"],),
                )
            total_fetched += len(events)
            if not page["has_more"]:
                break
        return total_fetched

    async def process_pending(
        self,
        client: Client,
        *,
        crash_on_event_seq: int | None = None,
    ) -> None:
        rows = self.conn.execute(
            """
            SELECT event_seq, event_kind, chat_jid, message_id, message_revision
            FROM pending_events
            WHERE status = 'pending'
            ORDER BY event_seq ASC
            """
        ).fetchall()

        for event_seq, event_kind, chat_jid, message_id, revision in rows:
            if crash_on_event_seq is not None and event_seq == crash_on_event_seq:
                raise RuntimeError("Simulated mid-processing crash")

            msg_res = await client.call_tool(
                "get_message",
                {
                    "message_id": message_id,
                    "chat_jid": chat_jid,
                    "include_metadata": True,
                },
            )
            msg = json.loads(msg_res.data)
            record: dict[str, Any] = {
                "event_seq": event_seq,
                "event_kind": event_kind,
                "message_id": message_id,
                "transcription": msg.get("transcription"),
                "mentions_known": msg["mentions_known"],
                "mentioned_jids": msg["mentioned_jids"],
            }

            if event_kind == "enrichment.transcription" and msg.get("transcription"):
                send_res = await client.call_tool(
                    "send_group_message",
                    {
                        "jid": chat_jid,
                        "text": f"Confirmed transcript: {msg['transcription']}",
                        "quoted_message_id": message_id,
                        "quoted_participant": msg["sender"],
                        "idempotency_key": f"reply-{message_id}-r{revision}",
                        "strict_quote": True,
                        "expected_quoted_revision": revision,
                        "include_metadata": True,
                    },
                )
                record["reply"] = json.loads(send_res.data)

            self.processed_records.append(record)
            with self.conn:
                self.conn.execute(
                    "UPDATE pending_events SET status = 'done' WHERE event_seq = ?",
                    (event_seq,),
                )


async def test_sqlite_polling_client_crash_recovery_and_deferred_transcription(
    tmp_path,
):
    """End-to-end offline simulation with real SQLite + FastMCP Client + MockTransport."""
    expected_token = "agent-token-xyz"
    events_log: list[dict[str, Any]] = []
    messages_store: dict[tuple[str, str], dict[str, Any]] = {}
    poll_requests: list[str] = []
    send_requests: list[dict[str, Any]] = []

    def append_event(
        *,
        event_kind: str,
        message_id: str,
        revision: int = 1,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        seq = len(events_log) + 1
        evt: dict[str, Any] = {
            "event_seq": seq,
            "event_id": f"evt-{seq}",
            "event_kind": event_kind,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jid": TEST_CHAT_JID,
            "message_id": message_id,
            "message_revision": revision,
            "message_timestamp": TEST_TIMESTAMP,
            "captured_at": f"2026-01-01T00:00:0{seq}Z",
            "is_from_me": False,
            "origin_kind": "external",
        }
        if metadata is not None:
            evt["metadata"] = metadata
        events_log.append(evt)

    def bridge_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("authorization") == f"Bearer {expected_token}"
        path = request.url.path
        params = dict(request.url.params)

        if path == "/api/events/head":
            head = len(events_log)
            return httpx.Response(
                200,
                json={
                    "schema_version": 2,
                    "cursor": f"seq:{head}",
                    "head_seq": head,
                    "min_available_seq": 1,
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jids": [TEST_CHAT_JID],
                    "include_history": False,
                    "events": [],
                    "has_more": False,
                    "retention_days": 14,
                },
            )

        if path == "/api/events":
            cursor = params["cursor"]
            poll_requests.append(cursor)
            after_seq = int(cursor.split(":", 1)[1])
            limit = int(params.get("limit", "50"))
            remaining = [e for e in events_log if e["event_seq"] > after_seq]
            page = remaining[:limit]
            has_more = len(remaining) > limit
            next_seq = page[-1]["event_seq"] if page else after_seq
            return httpx.Response(
                200,
                json={
                    "schema_version": 2,
                    "cursor": f"seq:{next_seq}",
                    "head_seq": len(events_log),
                    "min_available_seq": 1,
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jids": [TEST_CHAT_JID],
                    "include_history": False,
                    "events": page,
                    "has_more": has_more,
                    "retention_days": 14,
                },
            )

        if path.startswith("/api/messages/"):
            assert params.get("schema") == "v2"
            msg_id = path.rsplit("/", 1)[-1]
            chat_jid = params["chat_jid"]
            return httpx.Response(
                200,
                json={
                    "schema_version": 2,
                    "message": messages_store[(msg_id, chat_jid)],
                },
            )

        if path == "/api/send":
            assert params.get("schema") == "v2"
            body = json.loads(request.content)
            send_requests.append(body)
            return httpx.Response(
                200,
                json={
                    "schema_version": 2,
                    "success": True,
                    "status": "confirmed",
                    "message_id": "REPLY_1",
                    "idempotency_key": body["idempotency_key"],
                    "replayed": False,
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jid": body["to"],
                    "origin_kind": "bridge_api",
                    "quoted_message_id": body["quotedMessageId"],
                    "quoted_participant": body["quotedParticipant"],
                    "reconciled_via": "send_ack",
                    "timestamp": "2026-01-01T00:00:10Z",
                },
            )

        return httpx.Response(404, json={"error": "not found", "code": "NOT_FOUND"})

    http_bridge = _make_http_bridge(bridge_handler, auth_token=expected_token)
    server = create_server(
        profile="scoped-agent",
        bridge_factory=lambda: http_bridge,
        name="WhatsApp-Agent-Test",
    )
    db_path = tmp_path / "agent_state.db"

    try:
        async with Client(server) as client:
            # --- Instance 1: bootstrap at head, drain saturated + empty pages ---
            agent1 = _SimulatedPollingAgent(db_path, [TEST_CHAT_JID])
            assert await agent1.bootstrap_if_needed(client) == "seq:0"

            # Populate 3 incoming events (2 text + 1 voice note without transcript yet)
            messages_store[("M1", TEST_CHAT_JID)] = message_response_v2(
                message_id="M1",
                content="first message",
                mentions_known=True,
                mentioned_jids=[],
            )
            messages_store[("M2", TEST_CHAT_JID)] = message_response_v2(
                message_id="M2",
                content="history-ish unknown mentions",
                mentions_known=False,
                mentioned_jids=None,
            )
            messages_store[("VOICE1", TEST_CHAT_JID)] = message_response_v2(
                message_id="VOICE1",
                content="",
                mentions_known=True,
                mentioned_jids=[TEST_ACCOUNT_JID],
                extra={"media_type": "audio", "filename": "note.ogg"},
            )
            append_event(event_kind="message.live", message_id="M1")
            append_event(event_kind="message.live", message_id="M2")
            append_event(event_kind="message.live", message_id="VOICE1")

            # Drain with limit=2 -> page 1 (2 events, has_more=True), page 2 (1 event, has_more=False)
            assert await agent1.fetch_and_checkpoint_all(client, page_limit=2) == 3
            assert agent1.get_cursor() == "seq:3"

            # Empty poll confirms stability
            assert await agent1.fetch_and_checkpoint_all(client, page_limit=2) == 0
            assert agent1.get_cursor() == "seq:3"

            # Crash mid-processing on event_seq=2 (after event_seq=1 succeeded)
            with pytest.raises(RuntimeError, match="Simulated mid-processing crash"):
                await agent1.process_pending(client, crash_on_event_seq=2)
            assert [r["event_seq"] for r in agent1.processed_records] == [1]
            agent1.close()

            # --- Instance 2: restart against same SQLite DB, recover pending events ---
            agent2 = _SimulatedPollingAgent(db_path, [TEST_CHAT_JID])
            assert agent2.get_cursor() == "seq:3"
            # Process recovered pending events (seq 2 and 3) without re-polling seq 1..3
            await agent2.process_pending(client)
            assert [r["event_seq"] for r in agent2.processed_records] == [2, 3]
            assert agent2.processed_records[0]["mentions_known"] is False
            assert agent2.processed_records[0]["mentioned_jids"] is None
            assert agent2.processed_records[1]["transcription"] is None

            # --- Deferred transcription arrives later via enrichment.transcription ---
            messages_store[("VOICE1", TEST_CHAT_JID)] = message_response_v2(
                message_id="VOICE1",
                content="",
                mentions_known=True,
                mentioned_jids=[TEST_ACCOUNT_JID],
                extra={
                    "media_type": "audio",
                    "filename": "note.ogg",
                    "transcription": "please confirm tomorrow at 3pm",
                    "transcribed_at": "2026-01-01T00:00:04Z",
                },
            )
            append_event(
                event_kind="enrichment.transcription",
                message_id="VOICE1",
                revision=1,
                metadata={"transcription_ready": True},
            )

            assert await agent2.fetch_and_checkpoint_all(client, page_limit=2) == 1
            assert agent2.get_cursor() == "seq:4"
            await agent2.process_pending(client)

            final_rec = agent2.processed_records[-1]
            assert final_rec["event_seq"] == 4
            assert final_rec["event_kind"] == "enrichment.transcription"
            assert final_rec["transcription"] == "please confirm tomorrow at 3pm"
            assert final_rec["reply"]["message_id"] == "REPLY_1"
            assert final_rec["reply"]["status"] == "confirmed"
            assert send_requests == [
                {
                    "to": TEST_CHAT_JID,
                    "text": "Confirmed transcript: please confirm tomorrow at 3pm",
                    "quotedMessageId": "VOICE1",
                    "quotedParticipant": "923001234567@s.whatsapp.net",
                    "idempotency_key": "reply-VOICE1-r1",
                    "strict_quote": True,
                    "expected_quoted_revision": 1,
                }
            ]
            # Verify cursor never went backwards (seq:0 -> seq:2 -> seq:3 -> seq:3)
            assert poll_requests == ["seq:0", "seq:2", "seq:3", "seq:3"]
            agent2.close()
    finally:
        await http_bridge.close()
