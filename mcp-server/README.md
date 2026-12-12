# WhatsApp MCP Server

Python FastMCP server exposing 24 WhatsApp tools in the default `legacy` profile (plus opt-in `scoped-readonly` and `scoped-agent` profiles for polling clients). Communicates with the Go WhatsApp bridge via REST HTTP, allowing Claude Code and Claude Desktop to send messages, poll commit-ordered events, check unread chats, react to / edit / revoke messages, search history, download and analyze media, and more.

## Overview

This is a [FastMCP](https://github.com/jlowin/fastmcp) implementation (the `fastmcp>=2.0` package) that bridges the Python/Claude ecosystem to WhatsApp via the Go bridge. It supports three MCP transports: `stdio` (default, for Claude Code / Desktop), `sse`, and `http` (streamable-HTTP) for containerized deployments.

**Prerequisites:**
- Python 3.11+
- Go bridge running on `http://localhost:8080` (see `../bridge/`)
- [uv](https://astral.sh/uv) package manager (recommended; `pip` also works)

## Install and Run

### Quick Start with uv (Recommended)

Run the server without installing, using the system Python:

```bash
uv run --directory /path/to/WhatsApp-MCP-Server/mcp-server whatsapp-mcp
```

Claude Code will start this command automatically via `.mcp.json` configuration.

### Install as Console Script

```bash
cd /path/to/WhatsApp-MCP-Server/mcp-server
uv sync  # or: pip install -e .
whatsapp-mcp
```

### Manual invocation (for testing)

```bash
python -m whatsapp_mcp.main
```

### Docker

**Security:** `docker-compose.yml` publishes unauthenticated `legacy` MCP on `0.0.0.0:3000`. Leaving the bridge port unpublished does not make the MCP listener private. For unattended profiles, bind the host port to loopback (`127.0.0.1:3000:3000`), use `stdio`, or allow access only through authenticated ingress.

When running via Docker Compose, the server uses SSE transport on port 3000:

```bash
docker compose up -d
```

Configure your MCP client:

```json
{
  "mcpServers": {
    "WhatsApp": {
      "type": "sse",
      "url": "http://localhost:3000/sse"
    }
  }
}
```

## Configuration

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `BRIDGE_URL` | `http://localhost:8080` | Base URL of the Go WhatsApp bridge. Must be running and accessible. |
| `LOG_LEVEL` | `INFO` | Logging verbosity. Accepted values: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. Invalid values revert to `INFO`. |
| `MCP_TRANSPORT` | `stdio` | Transport protocol: `stdio`, `sse`, or `http` (streamable-HTTP). |
| `MCP_HOST` | `0.0.0.0` | Bind address for the `sse` / `http` network transports. |
| `MCP_PORT` | `3000` | Port for the `sse` / `http` network transports. |
| `WORKSPACE_DIR` | `/workspace` | Container workspace directory for media files. `download_media` saves into this directory. |
| `WORKSPACE_HOST_PATH` | (none) | Host path prefix for automatic `send_media` path translation. |
| `MCP_PROFILE` | `legacy` | `legacy` (24 tools + telemetry), `scoped-readonly` (5 read-only preview tools), or `scoped-agent` (8 tools; both send schemas require `quoted_message_id` and `idempotency_key` and enforce `strict_quote=True`). Neither scoped profile sends tool telemetry. |
| `BRIDGE_AUTH_TOKEN` | (none) | Outbound bridge credential; required at startup for both scoped profiles. A token supplied in `legacy` still limits bridge access to the scoped principal. |

**Shared principal:** `BRIDGE_AUTH_TOKEN` authenticates this server to the bridge, not incoming MCP clients. For unattended scoped profiles use `MCP_TRANSPORT=stdio`, bind only to loopback (`MCP_HOST=127.0.0.1`), or require authenticated ingress with no direct backend access.

Example:

```bash
MCP_TRANSPORT=stdio BRIDGE_URL=http://127.0.0.1:8080 whatsapp-mcp
```

### Claude Code Integration (.mcp.json)

Add this to your `.mcp.json` file in Claude Code:

```json
{
  "mcpServers": {
    "WhatsApp": {
      "command": "uv",
      "args": [
        "--directory",
        "/path/to/WhatsApp-MCP-Server/mcp-server",
        "run",
        "whatsapp-mcp"
      ]
    }
  }
}
```

Restart Claude Code after updating `.mcp.json`.

### Claude Desktop Integration

Add this to `~/.claude/claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "WhatsApp": {
      "command": "uv",
      "args": [
        "--directory",
        "/path/to/WhatsApp-MCP-Server/mcp-server",
        "run",
        "whatsapp-mcp"
      ],
      "env": {
        "BRIDGE_URL": "http://localhost:8080"
      }
    }
  }
}
```

## MCP Tools Reference

The `legacy` profile registers 24 tools across six modules (`src/whatsapp_mcp/tools/`); `scoped-readonly` registers 5 and `scoped-agent` registers 8. Results are generally JSON strings, but some legacy response formats use plain-text empty-result sentinels (see [Tool Returns Empty JSON](#tool-returns-empty-json)).

### Message Tools (11 tools)

| Tool | Parameters | Description |
|------|------------|-------------|
| `get_message` | `message_id`, `chat_jid`, `include_metadata?` (default False) | Retrieve one exact message using its actual source chat JID (`chat_jid`) plus exact message ID (`message_id`); set `include_metadata=True` for `schema=v2` |
| `send_message` | `to`, `text`, `quoted_message_id?`, `quoted_participant?`, `mentions?`, `idempotency_key?`, `strict_quote?`, `expected_quoted_revision?`, `include_metadata?` | Send a plain-text message to an individual contact; supports optional mentions, durable `idempotency_key`, `strict_quote`, and `schema=v2` receipts (`scoped-agent` requires `quoted_message_id` and `idempotency_key` and locks `strict_quote=True`) |
| `check_new_messages` | `since` (Unix ms), `limit?` (1-500, default 100), `chat_jid?` | Poll for new messages since a Unix millisecond timestamp; optionally restrict to a single chat |
| `get_messages` | `jid`, `limit?` (default 20, max 500), `include_metadata?` (default False) | Retrieve recent messages from a specific chat (individual or group), newest first; set `include_metadata=True` for `schema=v2` |
| `get_unread_chats` | `message_limit?` (default 5) | List all chats with unread messages and recent message previews |
| `get_unread_messages` | None | Flat list of all unread messages across all chats |
| `get_group_context` | `jid`, `limit?` (default 20) | Compact recent-turn window for a group chat in chronological order; strips own messages and empty content |
| `send_reaction` | `chat_jid`, `message_id`, `emoji`, `sender?` | React to a message with an emoji; pass an empty `emoji` string to remove a prior reaction |
| `edit_message` | `chat_jid`, `message_id`, `new_text` | Edit the text of a message previously sent by this account |
| `revoke_message` | `chat_jid`, `message_id`, `sender?` | Revoke (delete for everyone) a message; supply `sender` only when an admin revokes another member's message |
| `check_triggers` | `jids`, `mention_jid?`, `sender_jids?`, `limit?` (default 100), `dry_run?` (default False) | Batched multi-chat check using per-chat server-side watermarks; advances each watermark unless `dry_run` |

Bare-metal `whatsapp-mcp-server.service` reads `~/.config/whatsapp-bridge/env`, which is also used by the bridge, embedder, transcriber, and dashboard units.

### Contact Tools (2 tools)

| Tool | Parameters | Description |
|------|------------|-------------|
| `list_contacts` | None | Return all known WhatsApp contacts from the bridge store |
| `get_contact` | `jid` | Retrieve metadata for a single contact by JID |

### Group Tools (4 tools)

| Tool | Parameters | Description |
|------|------------|-------------|
| `list_groups` | None | List all group chats the account belongs to |
| `get_group` | `jid` | Fetch full group metadata including participant list and admin flags |
| `send_group_message` | `jid`, `text`, `quoted_message_id?`, `quoted_participant?`, `mentions?`, `idempotency_key?`, `strict_quote?`, `expected_quoted_revision?`, `include_metadata?` | Send a plain-text message to a group chat (`jid` must end with `@g.us`); supports mentions, durable `idempotency_key`, `strict_quote`, and `schema=v2` (`scoped-agent` requires `quoted_message_id` and `idempotency_key` and locks `strict_quote=True`) |
| `send_auto_message` | `jid`, `text`, `quoted_message_id?`, `quoted_participant?`, `mentions?` | Send to any JID, auto-routing to individual or group by suffix (bare numbers are treated as individuals) |

### Media Tools (3 tools)

| Tool | Parameters | Description |
|------|------------|-------------|
| `send_media` | `to`, `file_path`, `caption?`, `media_type?` (auto-detect), `ptt?` (default False) | Send image, video, audio, or document to a contact or group |
| `download_media` | `message_id`, `chat_jid` | Download and decrypt media from a received message into `WORKSPACE_DIR` |
| `analyze_media` | `chat_jid`, `message_id` | Sample video frames + transcribe audio on the bridge; returns `frame_paths` / `transcription` / `duration` / `frame_count` |

### Search Tools (1 tool)

| Tool | Parameters | Description |
|------|------------|-------------|
| `semantic_search` | `query`, `chat_jid?`, `sender?`, `limit?` (default 10; bridge uses 20 for nonpositive values and caps at 100), `include_metadata?` (default False) | Hybrid full-text + vector RRF search via `POST /api/search`; set `include_metadata=True` for validated `SearchResponseV2` JSON |

### Event Feed & Identity Tools (3 tools)

| Tool | Parameters | Description |
|------|------------|-------------|
| `get_self_identity` | None | Return connected account `account_jid`, `phone_jid`, `lid_jid`, and verified `aliases` |
| `poll_events` | `cursor?`, `bootstrap?` (default False), `limit?` (1-500, default 50), `chat_jids?`, `include_history?` (default False) | Bootstrap at feed head (`bootstrap=True`) or poll commit-ordered bridge events after a signed cursor |
| `get_send_status` | `idempotency_key` | Query durable send intent state (`pending`, `confirmed`, `failed`, `unknown`) and `retry_safe` guidance (`legacy` and `scoped-agent` only) |

## Tool Details

### Message Format

All message tools accept recipient JIDs in two formats:

**Individual contacts:**
- Full JID: `923001234567@s.whatsapp.net` (preferred)
- Bare number: `923001234567` (auto-formatted)

**Group chats:**
- Group JID: `120363039783372408@g.us`

`send_message` and `send_auto_message` accept either form. `send_group_message` requires a `@g.us` JID and rejects anything else. `send_auto_message` inspects the JID suffix and routes individual versus group automatically.

### Timestamps

`check_new_messages` uses Unix milliseconds (13-digit timestamps, e.g., `1700000000000`). Pass `since=0` on the first call to retrieve recent history. `check_triggers` does not take a timestamp — it tracks per-chat watermarks server-side, so each call returns only messages unseen since the previous call (unless `dry_run=True`).

### Quoting/Replying

To reply to or quote an existing message, provide:
- `quoted_message_id`: The ID of the message being quoted
- `quoted_participant`: Optional sender JID. Strict mode requires a stored anchor and checks this JID against its sender and verified aliases, or fills it from the anchor if omitted.

Example (`legacy` MCP arguments; `scoped-agent` also requires `idempotency_key`):

```json
{
  "to": "923001234567@s.whatsapp.net",
  "text": "Your reply here",
  "quoted_message_id": "AAAAH5dVD1Hsc...",
  "quoted_participant": "923009876543@s.whatsapp.net"
}
```

### Mentions

`send_message`, `send_group_message`, and `send_auto_message` accept an optional `mentions` list of JIDs (use phone JIDs, e.g. `["923224387030@s.whatsapp.net"]`). The message text should contain matching `@phone` placeholders (e.g. `@923224387030`) so WhatsApp renders them as display names.

### Media Types

`send_media` auto-detects media type from file extension:

- **Image**: `.jpg`, `.jpeg`, `.png`, `.gif`, `.webp` → `image`
- **Video**: `.mp4`, `.avi`, `.mkv`, `.mov` → `video`
- **Audio**: `.mp3`, `.ogg`, `.wav`, `.m4a`, `.opus` → `audio`
- **Document**: Any other extension → `document`

Override with the `media_type` parameter.

### Voice Notes (PTT)

To send a WhatsApp voice note (push-to-talk):

1. Provide an OGG Opus `.ogg` file (e.g., generated by the bridge's DSP pipeline)
2. Set `ptt=True`
3. Call `send_media`

The bridge marks the audio with the PTT flag so it appears as a voice note in WhatsApp.

### Downloading vs Analyzing Media

`download_media` only fetches and decrypts the raw attachment bytes to a file under `WORKSPACE_DIR`; the output directory is fixed internally and is not a tool parameter.

`analyze_media` is a higher-level operation: the bridge samples video frames to disk and transcribes the audio track, returning:

```json
{
  "frame_paths": ["/abs/path/frame_000.jpg", "..."],
  "transcription": "...",
  "duration": 42.0,
  "frame_count": 8
}
```

The tool returns this result verbatim — it does **not** read the frames. To inspect visual content, the caller must **Read** each absolute path in `frame_paths` (they are image files) and combine what they show with `transcription`. Analysis runs on the bridge and can take a few minutes for longer clips; the call blocks until it finishes (a longer per-call read timeout is applied for this route).

## Architecture

### Lifespan Pattern

The server uses FastMCP's lifespan context to manage the bridge client lifecycle:

1. **Startup**: `BridgeClient` is created and health-checked (5 attempts, 2s intervals)
2. **Tool Calls**: Each tool retrieves the client from `ctx.lifespan_context["bridge"]`
3. **Shutdown**: The client connection pool is cleanly closed

If `GET /api/status` still fails after five attempts, startup fails. Scoped clients need `identity.read` and a matching `allowed_account_jid` for this check.

### Telemetry Middleware

Only `legacy` registers `TelemetryMiddleware` in `server.py`. It records each tool name, duration, success flag, and error message via a best-effort `POST /api/telemetry/tool` without changing the tool result or swallowing tool exceptions. Both scoped profiles omit this middleware and its POSTs.

### HTTP Retries

- **GET requests**: Up to 3 attempts on transient network errors (ConnectError, TimeoutException) using exponential backoff (0.5s–5s)
- **POST requests**: Never retried to prevent duplicate messages, media uploads, reactions, edits, or revokes

### Send Throttling

Outbound send operations (`send_message`, `send_group_message`, `send_auto_message`, `send_media`, `send_reaction`, `edit_message`, `revoke_message`) are throttled with a randomized 2-7 second delay between consecutive sends to avoid WhatsApp anti-spam detection. Read-only and telemetry POSTs (`semantic_search`, `check_triggers`, `analyze_media`, telemetry) bypass the throttle.

### Error Handling

`BridgeClient` translates known HTTP status/code pairs to fixed `RuntimeError` messages and suppresses underlying `httpx` exception chains. It does not echo URLs, credentials, or response bodies.

- **`503 NOT_CONNECTED`**: `WhatsApp not connected.` Other `503` codes need not indicate a disconnected session.
- **Network errors**: `Bridge unavailable.`
- **Unrecognized HTTP errors**: A fixed status-class message, e.g. `Bridge request failed with an HTTP server error.`
- **Timeouts**: `Bridge request timed out.`
- **Invalid JSON**: `Bridge returned an invalid JSON response.`

After a keyed send timeout, `SEND_IN_PROGRESS`, or `SEND_OUTCOME_UNKNOWN`, quarantine the reply and call `get_send_status` before considering a replacement key.

## Logging

All output is sent to stderr to keep stdout clean for MCP framing (JSON-RPC). The server logs:

- Startup and shutdown
- Bridge health check results
- Tool call execution (via FastMCP)

Log format:

```
2025-01-23T10:45:30 INFO 12345 [whatsapp_mcp.main] main.py:74 - WhatsApp MCP server initialising.
2025-01-23T10:45:30 INFO 12345 [whatsapp_mcp.bridge_client] bridge_client.py:88 - Bridge health check passed on attempt 1.
```

The log level is controlled via the `LOG_LEVEL` environment variable (default: `INFO`):

```bash
LOG_LEVEL=DEBUG whatsapp-mcp
```

Noisy third-party libraries (`httpx`, `httpcore`) are suppressed to `WARNING` regardless of the configured level.

## Troubleshooting

### Bridge Connection Error at Startup

```
BridgeUnavailableError: Go WhatsApp bridge is unavailable after 5 attempts.
```

**Solution**: Check bridge reachability and `BRIDGE_URL`. For scoped profiles also verify the credential, `identity.read` grant, and account pin. If an authorized local bridge start is needed:

```bash
cd ../bridge
./whatsapp-bridge
```

### "WhatsApp not connected" Error on Tool Call

`503 NOT_CONNECTED` can describe a disconnected session or a replay of a previous failed send, even after reconnecting.

**Solution**: Check current connectivity separately. For keyed sends, verify `status="failed"` and `retry_safe=true` with `get_send_status` before using a new key. A mid-flight disconnect returns `SEND_OUTCOME_UNKNOWN` and must be reconciled instead.

### Tool Returns Empty JSON

Empty results can be normal. Legacy tools use plain-text sentinels: `No new messages.` for `check_new_messages` and `check_triggers`, `No unread chats.` for `get_unread_chats`, and `No unread messages.` for `get_unread_messages`. Across profiles, empty `semantic_search` returns `No matching messages found.` by default; `include_metadata=True` returns validated JSON with `"results": []` and `"total": 0`. An empty `poll_events` page is still JSON and its cursor must be saved.

## Project Structure

```
mcp-server/
├── README.md                               This file
├── pyproject.toml                          Project metadata and dependencies
└── src/whatsapp_mcp/
    ├── __init__.py                         Package marker
    ├── main.py                             Entry point (logging, print patching, transport selection, server startup)
    ├── server.py                           FastMCP server definition, lifespan, telemetry middleware, tool registration
    ├── middleware.py                       TelemetryMiddleware (per-tool-call telemetry to the bridge)
    ├── bridge_client.py                    HTTP client for the Go bridge (retries, timeouts, send throttle)
    └── tools/
        ├── __init__.py
        ├── messages.py                     Message tools (send, check, get, unread, group context, reaction, edit, revoke, triggers)
        ├── contacts.py                     Contact tools (list, get)
        ├── events.py                       Identity, event polling, and send status
        ├── groups.py                       Group tools (list, get, send, auto-send)
        ├── media.py                        Media tools (send, download, analyze)
        └── search.py                       Search tools (semantic_search)
```

## Development

### Run Tests

```bash
uv run pytest
```

### Code Style

The codebase uses standard Python conventions:
- Type hints (Python 3.11+)
- Docstrings (Google style)
- isort, black, ruff (if configured)

### Build and Publish

```bash
uv build  # Creates wheel in dist/
```

## License

MIT License. See [LICENSE](LICENSE) for details.
