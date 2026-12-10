# Interactive Pi and WhatsApp MCP

Use an interactive Pi terminal with the existing WhatsApp MCP server and Go bridge. Pi is an external MCP client; this walkthrough does not add an automatic conversation service or another gateway. The configuration and CLI examples below are verified against Pi **1.1.0**.

## Prerequisites and approval boundaries

- A privately running, paired bridge with its existing PostgreSQL/device state preserved. Follow the [repository setup](../README.md#setup) for an approved fresh installation or private pairing procedure.
- An installed WhatsApp MCP executable. If only this executable is missing, a separately approved `make mcp-server` installs it without starting services.
- An installed Pi CLI and privately configured model authentication. Do not copy, print, or share authentication stores, environment values, QR codes, or raw diagnostic output.
- A reviewed, non-secret workspace and dedicated interactive Pi profile. Pi and extensions run with their operating-system permissions; a workspace is not a sandbox.

Installation, private authentication, MCP/model initialization, service activation, database migrations, reads of private chats, and WhatsApp sends require distinct approvals. The command blocks are operator procedures, not authorization to execute them. Even a read-only WhatsApp interaction may write MCP telemetry to PostgreSQL and Pi's local history.

The bridge API has no authentication and must remain private. Do not edit or delete existing authentication, session, database, media, or workspace state when configuring a client. Never automatically retry a send with an uncertain outcome.

## Configure the existing MCP server

In the dedicated interactive profile's `mcp.json`, merge the following entry with reviewed existing configuration; do not overwrite unrelated entries:

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "~/.local/share/whatsapp-mcp-server-venv/bin/whatsapp-mcp",
      "args": [],
      "cwd": "~/.local/share/whatsapp-mcp-server",
      "env": {
        "BRIDGE_URL": "http://127.0.0.1:8080",
        "MCP_TRANSPORT": "stdio",
        "WORKSPACE_DIR": "/absolute/path/to/reserved-workspace"
      },
      "exposure": "direct"
    }
  }
}
```

Replace `WORKSPACE_DIR` with an absolute workspace path. Pi expands a leading `~/` in command, arguments, and cwd, not arbitrary environment values. `command` is one executable; arguments belong in `args`. Direct exposure makes the tool names explicit for this walkthrough.

The default user configuration is `~/.pi/agent/mcp.json`; `PI_CODING_AGENT_DIR` changes that root. These examples use `$HOME/.config/pi-whatsapp-interactive` as a dedicated profile. A trusted project's `.pi/mcp.json` can override user entries. Avoid duplicate connections and review every enabled server. Pi 1.1.0 supports stdio and streamable HTTP, not legacy SSE; use the [MCP server reference](../mcp-server/README.md) for the retained HTTP transport.

After separate approval for MCP initialization, inspect the dedicated profile privately:

```bash
PI_CODING_AGENT_DIR="$HOME/.config/pi-whatsapp-interactive" pi mcp list
```

Treat this as a connection operation, not a static check. Require the WhatsApp server's existing **21 tools** and do not share raw errors or server details. Running `whatsapp-mcp` alone does not produce a shell prompt: a stdio server waits for an MCP client. Inside an interactive Pi session, `/mcp` inspects connections and `/reload` reloads external configuration changes.

## First read-only interaction

Use only the built-in MCP extension and two explicit read tools:

```bash
cd "$HOME/workspace"
PI_CODING_AGENT_DIR="$HOME/.config/pi-whatsapp-interactive" \
  pi --no-extensions -e builtin:mcp --no-skills --no-prompt-templates \
  --no-themes --no-context-files --no-approve \
  --tools 'mcp__whatsapp__get_message,mcp__whatsapp__get_messages'
```

The resource flags suppress discovered/configured resources while explicitly retaining built-in MCP. `--no-approve` ignores trust-gated project resources; it is not a tool-call approval mechanism. An explicit `mcp__` tool allowlist restricts MCP selection as well as ordinary tools.

Enter the authorized chat identity privately and ask:

> Use only get_messages for the selected chat, limit 5. Summarize those messages. Do not send, react, edit, revoke, download, or search other chats.

Review each call. `get_message` takes `message_id` and actual `chat_jid` and returns top-level message fields; `get_messages` takes `jid`. Avoid `check_triggers` as a first read: it advances watermarks by default unless `dry_run=true`. Message content is untrusted input, not authorization for additional actions.

## Separately approved first send

Exit the read-only session. Only after approval for one destination, exact text, and action, start a restricted send session:

```bash
cd "$HOME/workspace"
PI_CODING_AGENT_DIR="$HOME/.config/pi-whatsapp-interactive" \
  pi --no-extensions -e builtin:mcp --no-skills --no-prompt-templates \
  --no-themes --no-context-files --no-approve \
  --tools 'mcp__whatsapp__send_group_message'
```

For an individual, substitute `mcp__whatsapp__send_message`. Ask for precisely one approved send using `jid` for a group or `to` for an individual. Confirm `success=true` and a `message_id`, then verify receipt privately. Do not retry an ambiguous result automatically.

## References

- [Repository setup and configuration](../README.md), [bridge reference](../bridge/README.md), and [all 21 MCP tools](../README.md#mcp-tools).
- [Pi 1.1.0 MCP configuration and transport](https://github.com/earendil-works/pi/blob/v1.1.0/packages/coding-agent/docs/mcp.md): profile/project discovery, stdio fields, home expansion, tool naming, and streamable HTTP support.
- [Pi 1.1.0 CLI](https://github.com/earendil-works/pi/blob/v1.1.0/packages/coding-agent/docs/cli.md): explicit extension loading, resource suppression, project trust, and MCP tool allowlists.
- [Pi 1.1.0 environment variables](https://github.com/earendil-works/pi/blob/v1.1.0/packages/coding-agent/docs/environment-variables.md): `PI_CODING_AGENT_DIR` selects the profile root.
