"""Production-equivalent FastMCP test wiring with a recording fake bridge."""

from __future__ import annotations

from typing import Any

import pytest
import pytest_asyncio
from fastmcp import Client, FastMCP

from whatsapp_mcp.server import create_server


TEST_CHAT_JID = "120363000000000000@g.us"
TEST_ACCOUNT_JID = "15550001111@s.whatsapp.net"
TEST_ACCOUNT_LID = "100000000000001@lid"
TEST_TIMESTAMP = "2026-01-01T00:00:00Z"


def message_response(
    *,
    message_id: str = "M1",
    content: str = "hello world",
    is_from_me: bool = False,
    sender: str = "923001234567@s.whatsapp.net",
    sender_name: str = "Alice",
    push_name: str = "Alice Push",
    timestamp: str = TEST_TIMESTAMP,
) -> dict[str, Any]:
    """Return a complete non-sensitive ``MessageResponse`` fixture."""
    return {
        "id": message_id,
        "chat_jid": TEST_CHAT_JID,
        "sender": sender,
        "sender_name": sender_name,
        "content": content,
        "timestamp": timestamp,
        "is_from_me": is_from_me,
        "media_type": "audio",
        "filename": "fixture.ogg",
        "url": "https://example.test/fixture.ogg",
        "file_length": 42,
        "push_name": push_name,
        "quoted_message_id": "Q1",
        "quoted_participant": "923009999999@s.whatsapp.net",
        "snippet": "hello",
        "transcription": "fixture transcript",
        "transcribed_at": "2026-01-01T00:00:01Z",
    }


def message_response_v2(
    *,
    message_id: str = "M1",
    chat_jid: str = TEST_CHAT_JID,
    content: str = "hello world",
    is_from_me: bool = False,
    sender: str = "923001234567@s.whatsapp.net",
    sender_name: str = "Alice",
    timestamp: str = TEST_TIMESTAMP,
    mentions_known: bool = True,
    mentioned_jids: list[str] | None = None,
    origin_kind: str = "external",
    capture_source: str = "live",
    captured_at: str = "2026-01-01T00:00:01Z",
    revision: int = 1,
    is_revoked: bool = False,
    is_forwarded: bool = False,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return a valid ``MessageResponseV2`` fixture."""
    resolved_mentions: list[str] | None
    if mentions_known:
        resolved_mentions = [] if mentioned_jids is None else mentioned_jids
    else:
        resolved_mentions = None

    payload: dict[str, Any] = {
        "schema_version": 2,
        "id": message_id,
        "chat_jid": chat_jid,
        "account_jid": TEST_ACCOUNT_JID,
        "sender": sender,
        "sender_name": sender_name,
        "content": content,
        "timestamp": timestamp,
        "is_from_me": is_from_me,
        "mentions_known": mentions_known,
        "mentioned_jids": resolved_mentions,
        "is_forwarded": is_forwarded,
        "origin_kind": origin_kind,
        "capture_source": capture_source,
        "captured_at": captured_at,
        "revision": revision,
        "is_revoked": is_revoked,
    }
    if extra:
        payload.update(extra)
    return payload


class FakeBridge:
    """Record bridge calls and expose mutable canned contract responses."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.telemetry: list[dict[str, Any]] = []
        self.message_response: Any = {"message": message_response()}
        self.message_response_v2: Any = {
            "schema_version": 2,
            "message": message_response_v2(),
        }
        self.messages_response: Any = {
            "messages": [message_response()],
            "total": 1,
            "limit": 20,
            "offset": 0,
        }
        self.messages_response_v2: Any = {
            "schema_version": 2,
            "messages": [message_response_v2()],
            "total": 1,
            "limit": 20,
            "offset": 0,
        }
        self.check_response: Any = {
            "messages": [message_response()],
            "count": 1,
            "since": "2026-01-01T00:00:00Z",
            "timestamp": "2026-01-01T00:00:02Z",
        }
        self.send_response: Any = {"success": True, "message_id": "S1"}
        self.send_response_v2: Any = {
            "schema_version": 2,
            "success": True,
            "status": "confirmed",
            "message_id": "S1",
            "idempotency_key": "idem-1",
            "replayed": False,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jid": TEST_CHAT_JID,
            "origin_kind": "bridge_api",
            "reconciled_via": "send_ack",
            "timestamp": TEST_TIMESTAMP,
        }
        self.identity_response: Any = {
            "account_jid": TEST_ACCOUNT_JID,
            "phone_jid": TEST_ACCOUNT_JID,
            "lid_jid": TEST_ACCOUNT_LID,
            "aliases": [TEST_ACCOUNT_JID, TEST_ACCOUNT_LID],
            "is_connected": True,
            "state": "CONNECTED",
        }
        self.events_head_response: Any = {
            "schema_version": 2,
            "cursor": "cur_head_0",
            "head_seq": 0,
            "min_available_seq": 1,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jids": [],
            "include_history": False,
            "events": [],
            "has_more": False,
            "retention_days": 14,
        }
        self.poll_events_response: Any = {
            "schema_version": 2,
            "cursor": "cur_1",
            "head_seq": 1,
            "min_available_seq": 1,
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jids": [],
            "include_history": False,
            "events": [
                {
                    "event_seq": 1,
                    "event_id": "evt-1",
                    "event_kind": "message.live",
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jid": TEST_CHAT_JID,
                    "message_id": "M1",
                    "message_revision": 1,
                    "message_timestamp": TEST_TIMESTAMP,
                    "captured_at": "2026-01-01T00:00:01Z",
                    "is_from_me": False,
                    "origin_kind": "external",
                }
            ],
            "has_more": False,
            "retention_days": 14,
        }
        self.send_status_response: Any = {
            "schema_version": 2,
            "idempotency_key": "idem-1",
            "status": "confirmed",
            "account_jid": TEST_ACCOUNT_JID,
            "chat_jid": TEST_CHAT_JID,
            "origin_kind": "bridge_api",
            "message_id": "S1",
            "retry_safe": False,
            "reconciled_via": "send_ack",
            "sent_at": TEST_TIMESTAMP,
            "created_at": TEST_TIMESTAMP,
            "updated_at": TEST_TIMESTAMP,
        }
        self.search_response_v2: Any = {
            "schema_version": 2,
            "query": "dinner plans",
            "total": 1,
            "results": [
                {
                    "id": "M1",
                    "account_jid": TEST_ACCOUNT_JID,
                    "chat_jid": TEST_CHAT_JID,
                    "sender": "923001234567@s.whatsapp.net",
                    "sender_name": "Alice",
                    "content": "hello world",
                    "timestamp": TEST_TIMESTAMP,
                    "is_from_me": False,
                    "revision": 1,
                    "is_revoked": False,
                    "origin_kind": "external",
                    "score": 0.9,
                    "match_type": "fts",
                }
            ],
        }

    async def get_identity(self) -> Any:
        self.calls.append(("get_identity", {}))
        return self.identity_response

    async def get_events_head(
        self,
        chat_jids: list[str] | None = None,
        include_history: bool = False,
    ) -> Any:
        self.calls.append(
            (
                "get_events_head",
                {"chat_jids": chat_jids, "include_history": include_history},
            )
        )
        return self.events_head_response

    async def poll_events(
        self,
        cursor: str,
        limit: int = 50,
        chat_jids: list[str] | None = None,
        include_history: bool = False,
    ) -> Any:
        self.calls.append(
            (
                "poll_events",
                {
                    "cursor": cursor,
                    "limit": limit,
                    "chat_jids": chat_jids,
                    "include_history": include_history,
                },
            )
        )
        return self.poll_events_response

    async def get_send_status(self, idempotency_key: str) -> Any:
        self.calls.append(
            ("get_send_status", {"idempotency_key": idempotency_key})
        )
        return self.send_status_response

    async def get_message(
        self,
        message_id: str,
        chat_jid: str,
        *,
        schema: str | None = None,
    ) -> Any:
        record: dict[str, Any] = {
            "message_id": message_id,
            "chat_jid": chat_jid,
        }
        if schema is not None:
            record["schema"] = schema
        self.calls.append(("get_message", record))
        if schema == "v2":
            return self.message_response_v2
        return self.message_response

    async def search(
        self,
        query: str,
        chat_jid: str | None = None,
        sender: str | None = None,
        limit: int = 20,
        *,
        schema: str | None = None,
    ) -> dict[str, Any]:
        record: dict[str, Any] = {
            "query": query,
            "chat_jid": chat_jid,
            "sender": sender,
            "limit": limit,
        }
        if schema is not None:
            record["schema"] = schema
        self.calls.append(("search", record))
        if schema == "v2":
            return self.search_response_v2
        return {
            "results": [
                {
                    "id": "M1",
                    "chat_jid": chat_jid or TEST_CHAT_JID,
                    "content": "hello world",
                    "timestamp": TEST_TIMESTAMP,
                    "sender_name": "Alice",
                    "score": 0.9,
                    "snippet": "hello",
                    "match_type": "fts",
                }
            ],
            "total": 1,
        }

    async def send_reaction(
        self,
        chat_jid: str,
        message_id: str,
        emoji: str,
        sender: str | None = None,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "send_reaction",
                {
                    "chat_jid": chat_jid,
                    "message_id": message_id,
                    "emoji": emoji,
                    "sender": sender,
                },
            )
        )
        return {"success": True, "message_id": "R1"}

    async def edit_message(
        self,
        chat_jid: str,
        message_id: str,
        new_text: str,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "edit_message",
                {
                    "chat_jid": chat_jid,
                    "message_id": message_id,
                    "new_text": new_text,
                },
            )
        )
        return {"success": True, "message_id": message_id}

    async def revoke_message(
        self,
        chat_jid: str,
        message_id: str,
        sender: str | None = None,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "revoke_message",
                {
                    "chat_jid": chat_jid,
                    "message_id": message_id,
                    "sender": sender,
                },
            )
        )
        return {"success": True, "message_id": message_id}

    async def check_triggers(
        self,
        jids: list[str],
        mention_jid: str | None = None,
        sender_jids: list[str] | None = None,
        limit: int = 100,
        dry_run: bool = False,
    ) -> dict[str, Any]:
        self.calls.append(
            (
                "check_triggers",
                {
                    "jids": jids,
                    "mention_jid": mention_jid,
                    "sender_jids": sender_jids,
                    "limit": limit,
                    "dry_run": dry_run,
                },
            )
        )
        return {
            "total": 1,
            "groups": {
                jids[0]: {
                    "count": 1,
                    "messages": [
                        {
                            "id": "T1",
                            "chat_jid": jids[0],
                            "content": "ping",
                        }
                    ],
                }
            },
        }

    async def record_tool_call(
        self,
        tool_name: str,
        duration_ms: int,
        success: bool,
        error_msg: str = "",
    ) -> None:
        self.telemetry.append(
            {
                "tool_name": tool_name,
                "duration_ms": duration_ms,
                "success": success,
                "error_msg": error_msg,
            }
        )

    async def get(self, path: str, **params: Any) -> Any:
        self.calls.append(("get", {"path": path, "params": params}))
        if path == "/api/check":
            return self.check_response
        if path == "/api/messages":
            if params.get("schema") == "v2":
                return self.messages_response_v2
            return self.messages_response
        return {}

    async def post(
        self,
        path: str,
        json: dict[str, Any] | None = None,
        *,
        params: dict[str, Any] | None = None,
    ) -> Any:
        record: dict[str, Any] = {"path": path, "json": json}
        if params is not None:
            record["params"] = params
        self.calls.append(("post", record))
        if path == "/api/send":
            if params and params.get("schema") == "v2":
                return self.send_response_v2
            return self.send_response
        return {}


def build_test_server(
    bridge: Any,
    *,
    profile: str = "legacy",
) -> FastMCP:
    """Build production registration and middleware with an injected bridge."""
    return create_server(
        profile=profile,
        bridge_factory=lambda: bridge,
        name="WhatsApp-Test",
    )


@pytest.fixture
def fake_bridge() -> FakeBridge:
    return FakeBridge()


@pytest_asyncio.fixture
async def client(fake_bridge: FakeBridge):
    """Return an in-process client connected to the fake bridge server."""
    mcp = build_test_server(fake_bridge)
    async with Client(mcp) as connected:
        yield connected
