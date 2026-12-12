# WhatsApp MCP Server

A self-hosted WhatsApp **data platform** with a Model Context Protocol (MCP) interface. A Go bridge captures every WhatsApp event into PostgreSQL, Python enrichment workers add embeddings and transcriptions, and a Python FastMCP server exposes the data and send actions to any MCP/LLM host.

---

## Architecture

### 6-Layer Model

```
L1  External Edge
    go.mau.fi/whatsmeow  (WhatsApp protocol; external dependency)

L2  Capture & Gateway
    bridge/client/        event handler, QR auth, send
    bridge/connection/    state machine, keepalive, backoff
    bridge/api/           30-route HTTP API (chi router + optional scoped listener)
    bridge/media/         upload, download, OGG/Opus analysis
    bridge/indexer/       URL/link extraction
    bridge/config/        env-based configuration
    bridge/embed/         outbound client -> L3 embedder
    bridge/analyzer/      outbound client -> L3 transcriber

L3  Persistence & Enrichment
    bridge/store/         PostgreSQL read/write via pgx pool
    bridge/migrations/    13 golang-migrate pairs through 000014 (000001, 000003-000014; no 000002)
    bridge/mediaretry/    media re-download (retry) worker
    embedder/             poll worker + on-demand /embed server
    transcriber/          poll worker + on-demand /analyze server

L4  Tool / Contract
    mcp-server/           Python FastMCP: 24 tools (legacy) / scoped profiles, stdio/SSE/HTTP

L5  Intelligence & Control
    Claude Code / Desktop / any MCP client  (external)

L6  Operations & Observability
    docker-compose.yml    6-service stack
    dashboard/            FastAPI + HTMX read-only view
    Makefile / scripts/   build, systemd, deploy
```

### Data-Flow Diagrams

**Inbound capture path (L1 -> L3)**

```
WhatsApp network
      |
      | (encrypted protocol)
      v
  whatsmeow (L1)
      |  events.Message / events.HistorySync / ...
      v
  bridge/client/events.go  (L2: event handler)
      |
      |-- INSERT messages, chats, contacts
      |-- INSERT messages_media  (media rows, local_path NULL)
      v
  PostgreSQL (L3)
      |
      |-- embedder polls (embedded_at IS NULL, content <> '')
      |       model: paraphrase-multilingual-MiniLM-L12-v2
      |       writes message_embeddings.embedding vector(384)
      |
      |-- transcriber polls (messages_media, audio, transcribed_at IS NULL)
      |       calls whisper.cpp /inference
      |       writes messages_media.transcription
      v
  Enriched persistent store
```

**Outbound tool path (L5 -> L1)**

```
Claude / MCP client  (L5)
      |
      | MCP (stdio / SSE / streamable-HTTP)
      v
  FastMCP server: mcp-server/  (L4)
      |
      |  httpx -> bridge REST
      v
  bridge/api/  (L2, :8080)
      |
      |-- send / reaction / edit / revoke -> whatsmeow -> WhatsApp (L1)
      |
      |-- semantic_search flow:
      |     POST /api/search {query: "..."}
      |       bridge calls POST http://embedder:8000/embed  (L3 embedder)
      |           <- {embedding: [384 floats]}
      |       bridge runs hybrid RRF SQL (FTS + pgvector) in PostgreSQL
      |       <- ranked SearchResult list
      |
      |-- analyze_media flow:
      |     MCP: analyze_media(chat_jid, message_id)
      |       POST /api/media/analyze  (L2, thin proxy, 190s timeout)
      |         POST http://transcriber:8500/analyze  (L3 transcriber)
      |           bridge /api/download -> WhatsApp CDN -> disk
      |           ffmpeg: keyframes (1 fps, max 8) + 16kHz mono WAV
      |           whisper.cpp /inference -> transcript
      |         <- {frame_paths, transcription, duration, frame_count}
      v
  Response returned to MCP client
```

---

## Components

| Component | Layer | Role |
|---|---|---|
| `bridge/` | L2 / L3 | Go bridge: QR auth, event capture, 30-route HTTP API (plus optional scoped listener), 13 migration pairs (`001`, `003`–`014`; no `002`), single-writer PostgreSQL store, commit-ordered event feed, hybrid FTS + pgvector RRF search |
| `mcp-server/` | L4 | Python FastMCP server: 24 tools in `legacy` profile (5 in `scoped-readonly`, 8 in `scoped-agent`), stdio / SSE / streamable-HTTP, per-tool telemetry in `legacy` only |
| `embedder/` | L3 | Poll worker + on-demand HTTP server: embeds messages into `vector(384)` using `paraphrase-multilingual-MiniLM-L12-v2` |
| `transcriber/` | L3 | Poll worker + on-demand HTTP server: transcribes voice notes via whisper.cpp, on-demand video frame extraction via ffmpeg |
| `dashboard/` | L6 | Read-only FastAPI + HTMX ops view, Tailwind v3.4 / Tremor design language, dark/light toggle, self-hosted FontAwesome |

---

## Prerequisites

- Go 1.26+
- Python 3.11+
- [uv](https://astral.sh/uv) (Python package manager)
- PostgreSQL 17 with the `pgvector` extension (the bridge runs migrations at startup)
- Docker + Docker Compose (recommended — provisions the full stack)
- A WhatsApp account with multi-device support
- A running whisper.cpp `whisper-server` (optional; required only for voice-note transcription and `analyze_media`)

---

## Setup

### Option A: Docker Compose (recommended)

The six-service stack contains PostgreSQL, the bridge, MCP server, embedder, transcriber, and dashboard. Optional operator-owned `.env` settings include `WORKSPACE_PATH`, raw `POSTGRES_PASSWORD`, and percent-encoded `POSTGRES_PASSWORD_URI`. Do not commit private configuration. When overridden, both password variables must represent the same password; these intentionally value-free entries are placeholders:

```dotenv
POSTGRES_PASSWORD=
POSTGRES_PASSWORD_URI=
```

The raw variable is used only for PostgreSQL initialization. Every client DSN uses the URI variable, whose reserved characters must be percent-encoded. Both compatibility defaults remain `whatsapp`. Build and statically validate without activation; the validation command deliberately ignores `.env` and does not display resolved configuration:

```bash
docker compose build
docker compose --env-file /dev/null config --no-interpolate --no-env-resolution --quiet
```

The following startup commands require separate operator approval. Bridge startup applies pending database migrations, so pairing and startup are not read-only checks. First start PostgreSQL:

```bash
docker compose up -d postgres
```

For initial or repaired pairing only, run the bridge attached in a private operator terminal:

```bash
docker compose run --rm --no-deps -e BRIDGE_MANAGED=false -e BRIDGE_LOG_LEVEL=info bridge
```

Exact `BRIDGE_MANAGED=false` preserves child `BridgeHoldExit=78`, so `docker compose run` reports a pairing timeout or hold instead of converting it to success. Scan the QR privately, wait for successful pairing, then stop the foreground run normally. Never use debug logging, detach the pairing run, redirect or capture its output, paste the QR, or expose it in a shared terminal, CI log, screen recording, or support transcript. Treat the QR as temporary authentication material and clear private terminal scrollback according to operator policy. Skip this foreground step if retained bridge state is already paired.

**Security:** `docker-compose.yml` publishes unauthenticated `legacy` MCP on `0.0.0.0:3000`. Leaving the bridge port unpublished does not make the MCP listener private. For unattended profiles, bind the host port to loopback (`127.0.0.1:3000:3000`), use `stdio`, or allow access only through authenticated ingress.

Then start the managed bridge and remaining services:

```bash
docker compose up -d bridge
docker compose up -d embedder transcriber mcp-server dashboard
docker compose ps
```

Each service joins the default Compose network; MCP, transcriber, and dashboard reach the bridge as `http://bridge:8080`. The bridge API is unauthenticated by default and has no published host port. Managed bridge execution never requests or prints a QR. Its signal-forwarding entrypoint maps child hold status 78 to container status 0 only for exact `BRIDGE_MANAGED=true`, preventing `restart: on-failure` loops; other child statuses retain their existing behavior.

For a separately approved shutdown, stop consumers before the bridge and PostgreSQL:

```bash
docker compose stop dashboard transcriber embedder mcp-server bridge postgres
```

Retain PostgreSQL/device authentication, media, workspaces, and every existing data volume. Do not run `down -v` or delete volumes as part of a source/configuration update. Updating this checkout does not stop or uninstall previously installed services, remove external runtime state, or authorize database cleanup.

### Option B: Bare-metal with systemd

```bash
make install
make setup
make whisper-unit                    # optional
```

`make install` installs retained application artifacts; `make setup` generates and statically verifies retained user units. Neither command enables, starts, restarts, stops, or reloads services. The bridge installer preserves the private shared compatibility environment at `~/.config/whatsapp-bridge/env`, rejects unsafe managed configuration paths, and enforces private directory/file modes without printing values. The bridge, MCP server, embedder, transcriber, and dashboard continue to share that environment file.

After reviewing generated units and obtaining explicit activation approval:

```bash
make reload-units
make start
make status
make logs
```

The default `start`, `stop`, `restart`, `status`, and `logs` targets deliberately exclude optional `whatsapp-whisper.service`, so the normal stack does not fail when that unit is absent. If Whisper is installed and separately authorized, manage it explicitly with `make start-whisper`, `make stop-whisper`, `make status-whisper`, and `make logs-whisper`; `make whisper-unit` remains optional and performs setup/static verification only. `make stop` stops bridge consumers before the bridge.

The managed bridge unit retains `BRIDGE_MANAGED=true`, `RestartPreventExitStatus=78`, `StandardOutput=null`, and `StandardError=journal`. Its exact `ExecStart=/usr/bin/env BRIDGE_ADDR=127.0.0.1:8080 BRIDGE_LOG_LEVEL=info %h/.local/bin/whatsapp-bridge` keeps loopback/info authoritative even when the shared environment file conflicts: systemd `EnvironmentFile=` values otherwise override `Environment=` assignments regardless of directive order. Managed dependency loggers discard variable SQL-store/migration and WhatsMeow details, while the application logger retains fixed operational/error classes. Managed unpaired startup, cooldown, QR timeout, and permanent disconnect use hold status 78 without exposing a QR or restarting indefinitely; panic-like status 2 remains restartable. Ordinary failures use status 1 and signal-owned shutdown uses status 0.

Initial or repaired bare-metal pairing requires a separately approved private foreground bridge run with exact `BRIDGE_MANAGED=false BRIDGE_LOG_LEVEL=info`, never `debug`, followed by separately approved managed-service activation. Foreground retains its existing detailed logging and QR behavior; never redirect, record, or share pairing output. Existing installed units, private configuration, authentication, and runtime state are not removed by repository updates.

### Option C: stdio transport (Claude Code / Desktop)

Add to your `.mcp.json` (Claude Code) or `claude_desktop_config.json` (Claude Desktop):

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

The bridge must be running separately before the MCP server starts.

---


## Bridge Configuration

All bridge settings are read from environment variables at startup.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | (required) | PostgreSQL DSN. Example: `postgres://user:pass@localhost:5432/whatsapp?sslmode=disable` |
| `BRIDGE_ADDR` | `127.0.0.1:8080` | Primary HTTP listener. Warns on non-loopback binds. Requests without `Authorization` have trusted legacy access unless `BRIDGE_REQUIRE_AUTH=true`; bearer requests always require a valid scoped token. |
| `BRIDGE_DATA_DIR` | `./data` | Directory for downloaded media files. |
| `BRIDGE_LOG_LEVEL` | `info` | Log verbosity: `debug`, `info`, `warn`, `error`. |
| `BRIDGE_LOG_STATUS_REQUESTS` | `true` | Exact lowercase `true`/`false`. When `false`, suppress successful `GET /api/status` access records only; errors, non-GET requests, and all other paths remain logged. |
| `EMBEDDER_URL` | `http://embedder:8000` | Base URL of the L3 embedder (query-time embedding). |
| `ANALYZER_URL` | `http://transcriber:8500` | Base URL of the L3 transcriber (on-demand media analysis). |
| `MEDIA_RETRY_ENABLED` | `true` | Enable the background media-retry worker. |
| `MEDIA_RETRY_INTERVAL` | `3m` | Poll cadence / per-row backoff. |
| `MEDIA_MAX_DOWNLOAD_ATTEMPTS` | `3` | Attempts before a row is marked permanently failed. |
| `MEDIA_RETRY_BATCH_SIZE` | `10` | Rows retried per cycle. |
| `BRIDGE_MANAGED` | `false` | Exact lowercase `true`/`false`; managed mode never emits pairing QR output. |
| `BRIDGE_SCOPED_ADDR` | (disabled) | Optional dedicated TCP bind address for the bearer-authenticated scoped listener (10 scoped routes only). |
| `BRIDGE_SCOPED_CLIENTS_FILE` | (disabled) | Optional scoped client JSON file. Each client needs a unique `token_sha256` digest, a required `allowed_account_jid` pin, and explicit chat and operation grants. |
| `BRIDGE_REQUIRE_AUTH` | `false` | Exact lowercase `true`/`false`; when `true`, requires bearer authentication on `BRIDGE_ADDR` too. |
| `BRIDGE_CURSOR_SECRET` | (DB-persisted random) | Optional explicit HMAC secret input for signing `/api/events` cursors. |
| `BRIDGE_EVENT_RETENTION_DAYS` | `0` | Non-negative integer; `0` retains `bridge_events` indefinitely, `>0` enables hourly prefix pruning. |

---

## MCP Server Configuration

| Variable | Default | Description |
|---|---|---|
| `BRIDGE_URL` | `http://localhost:8080` | Bridge REST base URL. |
| `MCP_TRANSPORT` | `stdio` | Transport: `stdio`, `sse`, or `http` (streamable-HTTP). |
| `MCP_HOST` | `0.0.0.0` | Bind host (SSE / HTTP transports only). |
| `MCP_PORT` | `3000` | Bind port (SSE / HTTP transports only). |
| `WORKSPACE_DIR` | `/workspace` | Container path of the shared workspace mount. |
| `WORKSPACE_HOST_PATH` | (unset) | Host path corresponding to `WORKSPACE_DIR`; used to translate file paths for `send_media`. |
| `LOG_LEVEL` | `INFO` | Python log verbosity: `DEBUG`, `INFO`, `WARNING`, `ERROR`. |
| `MCP_PROFILE` | `legacy` | Tool profile: `legacy` (24 tools), `scoped-readonly` (5 read-only preview tools), or `scoped-agent` (8 scoped tools). |
| `BRIDGE_AUTH_TOKEN` | (unset) | Authenticates the MCP server to the bridge, not incoming MCP clients. Required for `scoped-readonly` and `scoped-agent`; use trusted stdio, loopback-only binding, or authenticated ingress. |

---

## MCP Tools

24 tools across six modules (`mcp-server/src/whatsapp_mcp/tools/`) in the default `legacy` profile: messages.py:11, groups.py:4, events.py:3, media.py:3, contacts.py:2, search.py:1. Opt-in profiles expose 5 read-only tools (`scoped-readonly`) or 8 scoped tools (`scoped-agent`).

| Tool | Module | Description |
|---|---|---|
| `get_message` | messages | Retrieve one exact message by actual source chat JID and message ID |
| `send_message` | messages | Send plain-text to an individual; supports quote, mentions |
| `check_new_messages` | messages | Poll for messages since a Unix ms timestamp |
| `get_messages` | messages | Retrieve recent messages from a chat |
| `get_unread_chats` | messages | List all chats with unread messages and previews |
| `get_unread_messages` | messages | Flat list of all unread messages across all chats |
| `get_group_context` | messages | Compact recent-turn window for a group (strips own messages) |
| `send_reaction` | messages | React to a message with an emoji; empty string removes it |
| `edit_message` | messages | Edit the text of a previously sent message |
| `revoke_message` | messages | Revoke (delete for everyone) a message |
| `check_triggers` | messages | Batch trigger check across multiple chats using server-side watermarks |
| `list_groups` | groups | List all group chats the account belongs to |
| `get_group` | groups | Full group metadata including participant list |
| `send_group_message` | groups | Send plain-text to a group; supports quote, mentions |
| `send_auto_message` | groups | Send to any JID — auto-routes to individual or group by suffix |
| `send_media` | media | Send image, video, audio, or document; auto-detects type from extension |
| `download_media` | media | Download media from a received message to the workspace directory |
| `analyze_media` | media | Sample video frames (ffmpeg) + transcribe audio (Whisper); returns frame paths + transcript |
| `list_contacts` | contacts | Return all contacts from the bridge store |
| `get_contact` | contacts | Metadata for a single contact by JID |
| `semantic_search` | search | Hybrid (full-text + vector RRF) message search; supports optional `include_metadata=True` (`schema=v2`) |
| `get_self_identity` | events | Connected account phone/LID JIDs and verified self aliases |
| `poll_events` | events | Bootstrap at feed head or poll commit-ordered bridge events after a signed cursor |
| `get_send_status` | events | Query durable send intent status (`pending`, `confirmed`, `failed`, `unknown`) by idempotency key |

---

## Bridge HTTP API

30 routes registered in `bridge/api/server.go`, including identity, commit-ordered event polling, send status, and exact-message lookup. The primary `BRIDGE_ADDR` listener binds to `127.0.0.1:8080` by default, with opt-in scoped bearer authentication, a dedicated 10-route `BRIDGE_SCOPED_ADDR` listener, and `?schema=v2` opt-in contracts.

```
GET    /api/status
GET    /api/identity
GET    /api/events/head
GET    /api/events
GET    /api/messages
GET    /api/messages/{id}
GET    /api/messages/{id}/context
GET    /api/messages/{id}/similar
PUT    /api/messages/{id}/embedding
POST   /api/search
GET    /api/chats
POST   /api/chats/search
GET    /api/chats/{jid}
GET    /api/contacts
GET    /api/contacts/similar
GET    /api/contacts/{jid}
GET    /api/groups
GET    /api/groups/{jid}
GET    /api/unread
GET    /api/check
POST   /api/check/triggers
POST   /api/download         (200 on hit; 410 MEDIA_PERMANENTLY_UNAVAILABLE terminal / 503 DOWNLOAD_RETRY_PENDING transient; records a download attempt)
POST   /api/telemetry/tool
POST   /api/media/analyze    (190s route timeout; proxies L3 transcriber)
POST   /api/send             (rate-limited: ~2/s sustained, burst 5; supports idempotency_key, strict_quote, ?schema=v2)
GET    /api/send/status/{key}
POST   /api/send/media       (rate-limited)
POST   /api/send/reaction    (rate-limited)
POST   /api/send/edit        (rate-limited)
POST   /api/send/revoke      (rate-limited)
```

---

## Enrichment & Storage

### PostgreSQL + pgvector

PostgreSQL 17 with the `pgvector` extension is the single source of truth. The bridge runs [golang-migrate](https://github.com/golang-migrate/migrate) migrations at startup automatically.

Migrations: 13 pairs — `bridge/migrations/000001`, `000003`–`000014` (`001`, `003`–`014`; no `002`). Migrations `000011`–`000013` remain unchanged for compatibility (`000014` reuses `bridge_outbound_origins` from `000013` for unkeyed outbound attribution while adding commit-ordered event polling, v2 identity/mention/edit/revoke metadata, and durable `outbound_send_intents`).

Key tables:

| Table | Purpose |
|---|---|
| `chats` | Chat metadata: JID, name, group flag, unread count |
| `contacts` | Contact name, notify, phone |
| `messages` | All messages with FTS column (`content_fts tsvector`) and `embedded_at` watermark |
| `messages_media` | Media metadata: URL, local path, transcription, download tracking |
| `message_embeddings` | `embedding vector(384)` per message |
| `links` | URL/link index extracted from messages |
| `telemetry_daily` | Daily counters: sent, received, media, links |
| `telemetry_tool_calls` | Legacy tool calls: `tool_name`, `duration_ms`, `success`, `error_msg` |
| `watermarks` | Per-chat `last_seen` for `check_triggers` |
| `event_feed_head` | Singleton commit-ordered sequence head, retention floor, and cursor secret |
| `bridge_events` | Append-only commit-ordered feed (`message.*`, `enrichment.transcription`) |
| `outbound_send_intents` | Durable keyed send intents for idempotency and echo/receipt reconciliation |

### Embedder (L3)

Located in `embedder/`. Runs two concurrent functions:

1. **Poll loop** — reads `messages` where `embedded_at IS NULL AND content <> ''`, encodes in batches, writes `message_embeddings.embedding vector(384)`, stamps `messages.embedded_at`.
2. **On-demand HTTP server** — listens on `EMBED_HTTP_ADDR` (default `127.0.0.1:8000`):
   - `POST /embed`   `{"text":"..."}` -> `{"embedding":[384 floats]}`
   - `GET  /health`  -> `{"status":"ok","model":"...","dim":384}`

Model: `paraphrase-multilingual-MiniLM-L12-v2` (sentence-transformers). Dimension: 384 — matches the `vector(384)` schema column.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | (required) | PostgreSQL DSN |
| `EMBEDDING_MODEL` | `paraphrase-multilingual-MiniLM-L12-v2` | sentence-transformers model name |
| `EMBED_BATCH_SIZE` | `100` | Messages per embedding batch |
| `EMBED_POLL_INTERVAL` | `30` | Seconds between idle polls |
| `EMBED_HTTP_ADDR` | `127.0.0.1:8000` | Bind address for on-demand /embed + /health |

### Transcriber (L3)

Located in `transcriber/`. Runs two concurrent functions:

1. **Poll loop** — reads `messages_media` where `media_type = 'audio' AND transcribed_at IS NULL AND NOT download_permanently_failed`, re-downloads missing files via the bridge if needed, posts raw audio to whisper.cpp `/inference`, writes `messages_media.transcription`.
2. **On-demand HTTP server** — listens on `ANALYZER_HTTP_ADDR` (default `127.0.0.1:8500`):
   - `POST /analyze` `{"chat_jid":"...","message_id":"..."}` -> `{"frame_paths":[...],"transcription":"...","duration":<float>,"frame_count":<int>}`
   - `GET  /health`  -> `{"status":"ok"}`

The `/analyze` handler downloads the video via the bridge, extracts up to 8 keyframes at 1 fps with ffmpeg, demuxes audio to 16 kHz mono WAV, and transcribes with Whisper. Videos longer than 600 seconds are rejected.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | (required) | PostgreSQL DSN |
| `BRIDGE_URL` | `http://bridge:8080` | Bridge base URL (for media re-download) |
| `WHISPER_URL` | `http://127.0.0.1:8443` | whisper.cpp server base URL; audio posted to `{WHISPER_URL}/inference` |
| `WHISPER_MODEL` | `large-v3` | Informational only; the model is loaded by whisper-server |
| `WHISPER_LANGUAGE` | `ur` | Informational; the whisper-server auto-detects; set in compose only |
| `TRANSCRIBE_BATCH_SIZE` | `20` | Rows per cycle |
| `TRANSCRIBE_POLL_INTERVAL` | `30` | Seconds between idle polls |
| `ANALYZER_HTTP_ADDR` | `127.0.0.1:8500` | Bind address for on-demand /analyze + /health |

### Media-retry worker (L3)

A bridge-co-resident Go worker (`bridge/mediaretry/`, co-resident because re-download needs the live whatsmeow session). It polls `messages_media` for previously-requested media that failed to download (`download_attempts > 0`, requested-only — captured-but-never-requested media is left untouched), retries at the `MEDIA_RETRY_INTERVAL` cadence up to `MEDIA_MAX_DOWNLOAD_ATTEMPTS`, then sets `download_permanently_failed`. Scope is non-audio media (image, video, sticker, document); audio stays with the transcriber.

### Hybrid Search

`POST /api/search` accepts `{"query":"...","chat_jid":"...","limit":20}`.

When the caller supplies only `query` text, the bridge calls `POST http://embedder:8000/embed` to obtain a query vector at query time, then runs hybrid Reciprocal Rank Fusion over:
- PostgreSQL full-text search (`plainto_tsquery('simple', ...)` on `content_fts`)
- pgvector cosine distance (`<=>`) on `message_embeddings`

If the embedder is unreachable (2-second timeout), search degrades to FTS-only without erroring the request. Results carry a `match_type` field: `"fts"`, `"semantic"`, or `"both"`.

---

## Media Analysis (`analyze_media`)

Full flow for the `analyze_media` MCP tool:

```
MCP client calls analyze_media(chat_jid, message_id)
  |
  v
mcp-server POST /api/media/analyze  (L4 -> L2)
  |
  v
bridge/api/handlers_analyze.go  (thin proxy, 190s chi timeout)
  |
  v
bridge/analyzer/client.go  POST http://transcriber:8500/analyze
  |
  v
transcriber/worker.py  analyze_video()
  |-- bridge POST /api/download -> WhatsApp CDN -> disk
  |-- ffprobe duration gate (max 600s)
  |-- ffmpeg: up to 8 keyframe JPEGs at 1 fps
  |-- ffmpeg: 16kHz mono WAV
  |-- POST {WHISPER_URL}/inference -> transcript
  |
  v
{"frame_paths":["/abs/path/frame_001.jpg",...],
 "transcription":"...",
 "duration":42.0,
 "frame_count":8}
```

The MCP tool returns the result verbatim. The LLM host must **Read** each path in `frame_paths` (they are absolute image files) to inspect visual content.

### Voice Note Duration Fix

`bridge/media/ogg.go` parses the OGG Opus container in-process (no external commands) to derive the real audio duration and a 64-sample waveform from the granule position. Previously sent voice notes reported a hardcoded 30-second duration; they now report the real duration.

---

## Observability

### Dashboard

`dashboard/` is a FastAPI + HTMX application running on port 9090 (default). It is read-only: all SQL is SELECT-only via psycopg2.

**Recent restyle:** Tailwind v3.4 built with the standalone Tailwind CLI (no Node required), Tremor design language color tokens, dark/light mode toggle with no-flash script (respects OS preference and `localStorage.theme`), self-hosted FontAwesome icons served from `/static/fontawesome/`.

Views and HTMX partials (auto-refresh every 30 seconds):

| Path | Content |
|---|---|
| `GET /` | Full page: bridge status, groups, recent messages, telemetry, links, tool call history |
| `GET /partials/status` | Bridge connection state |
| `GET /partials/messages` | Recent messages table |
| `GET /partials/telemetry` | Daily counters |

Dashboard env vars:

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | (required) | PostgreSQL DSN |
| `BRIDGE_URL` | `http://127.0.0.1:8080` | Bridge base URL for status polling |
| `DASHBOARD_HOST` | `127.0.0.1` | Bind host |
| `DASHBOARD_PORT` | `9090` | Bind port |

### Telemetry Tables

Only `MCP_PROFILE=legacy` registers `TelemetryMiddleware` and attempts a best-effort `POST /api/telemetry/tool` per tool call. Both scoped profiles omit these POSTs. Bridge-side daily counters are separate from MCP tool telemetry:

- `telemetry_daily` — daily rolling counters: `messages_sent`, `messages_received`, `media_downloaded`, `media_sent`, `links_indexed`.
- `telemetry_tool_calls` — per-call rows: `tool_name`, `duration_ms`, `success`, `error_msg`, `called_at`.

---

## Connection Handling

The Go bridge implements a supervised connection state machine in `bridge/connection/`:

- Exponential backoff reconnection: 1s, 2s, 4s, 8s, 16s, 32s, 60s (repeating).
- Handles `TemporaryBan`, `ClientOutdated`, `ConnectFailure`, and `StreamReplaced` events from whatsmeow.
- The 10-minute cooldown marker returns exported `BridgeHoldExit=78`, the only supervisor hold status; panic-like or ordinary status 2 remains a restartable failure.
- Keepalive monitor (`bridge/connection/keepalive.go`) forces reconnect after 3 consecutive timeouts.
- Outbound send routes are rate-limited (token-bucket: ~2 sends/s sustained, burst 5, up to 300 ms human-timing jitter) and are never retried.

---

## Build Verification

```bash
# Go (L2/L3)
cd bridge && go build ./... && go vet ./...

# Python syntax check (L3/L4/L6)
python -m py_compile <path/to/changed/file.py>
```

---

## Contributor Guide

See [`CLAUDE.md`](CLAUDE.md) for the 6-layer model, the directory-to-layer map, where to place new code, and the hard rules (PostgreSQL-only, schema bridge-owned, no DB driver in L4, send routes never retried).

---

## Acknowledgements

The work done in [PR #1](https://github.com/NIXKnight/WhatsApp-MCP-Server/pull/1) is inspired by the open-source [`asimzeeshan/WhatsApp-bridge`](https://github.com/asimzeeshan/WhatsApp-bridge), reimplemented and extended for this stack.

## License

MIT License. See [LICENSE](LICENSE) for details.
