# codex-telegram-bridge

A self-hosted Telegram bridge for stable, persistent Codex conversations.

The default backend is `codex app-server` over WebSocket. Telegram ingress uses Bot API long polling, with no webhook and no OpenClaw dependency.

## Features

- Single-user private allowlist: only responds to one configured Telegram `chat_id`
- Multi-session workflow: create, switch, rename, reset, and close sessions
- Streaming replies: continuously edits Codex output back into Telegram
- Serial queue: plain text prompts run in order so concurrent turns do not corrupt a session
- `/cancel`: stops the current task
- `/steer <text>`: interrupts the current task and inserts a new instruction at the front of the queue
- Swappable backends: `codex-app-server`, `codex-exec`, `acpx`
- Local state persistence: stores Telegram offsets, session names, and backend thread or session ids

## Design Goals

This project optimizes for stable day-to-day use rather than exposing every protocol feature.

- Telegram ingress uses long polling because the Bot API does not provide a general bidirectional long-lived channel for normal bots.
- Codex defaults to `app-server` because it supports persistent threads, WebSocket notifications, and protocol-level interrupts.
- `/steer` intentionally does not expose raw `turn/steer` by default. Instead it:
  1. Interrupts the current task
  2. Pushes the new steering instruction to the front of the local queue
  3. Runs that instruction next in the same session

This is more predictable. In practice, raw `turn/steer` can behave more like "continue the current turn with more output" than a hard redirect, which is not ideal for the default Telegram-side semantics.

## Repository Layout

```text
.
├── bot.py
├── linu_codex_bot/
│   ├── app.py
│   ├── app_server.py
│   ├── backends.py
│   ├── common.py
│   ├── config.py
│   ├── state.py
│   └── telegram_api.py
├── tests/
├── pyproject.toml
└── uv.lock
```

## Requirements

- Python `>= 3.13`
- `uv`
- A working `codex` CLI
- A Telegram bot token
- Network access to the Telegram Bot API

If your machine needs a proxy, set `TELEGRAM_PROXY_URL=http://127.0.0.1:7890` for this process.

## Quick Start

### 1. Install dependencies

```bash
uv sync
```

### 2. Prepare environment variables

Use a local `.env` file or a systemd `EnvironmentFile`. Do not commit real secrets to the repository.

Minimal example:

```bash
TELEGRAM_BOT_TOKEN=123456:replace-me
BOT_ALLOWED_CHAT_ID=123456789
BOT_BACKEND=codex-app-server
CODEX_COMMAND=/usr/local/bin/codex
TELEGRAM_PROXY_URL=http://127.0.0.1:7890
BOT_STATE_DB=/path/to/codex-telegram-bridge/state/bot.sqlite
CODEX_DEFAULT_CWD=/root
```

### 3. Bootstrap bot commands and descriptions

```bash
uv run python bot.py bootstrap
```

This registers `/start`, `/help`, `/status`, `/cancel`, `/steer`, and the rest of the command set with Telegram.

### 4. Start the bot

```bash
uv run python bot.py run
```

## Common Commands

- `/start`: show the welcome text
- `/help`: show command help
- `/new <name>`: create and switch to a new session
- `/switch <name>`: switch to an existing session
- `/list`: list all sessions
- `/current`: show the current session
- `/status`: inspect the active task and queue state
- `/cancel`: cancel the current task
- `/steer <text>`: interrupt the current task and insert a new instruction at the front of the queue
- `/rename <old> <new>`: rename a session
- `/reset <name>`: reset a session context while keeping its name
- `/close <name>`: close a session

Plain text messages are sent to the current session. If a task is already running, the message is added to the local queue.

## `/steer` Semantics

`/steer` is meant to force a redirect inside the current session, not start a brand-new one.

Behavior:

- If no task is running, the text is sent directly to the current session as a normal prompt.
- If a task is running:
  - Request an interrupt for the current turn
  - Insert the steering text at the front of the pending queue
  - Run that steer instruction before any other queued prompt

Compared with `/cancel`:

- `/cancel` only stops the active task
- `/steer` stops the active task and immediately follows with a new instruction

## Backend Notes

### `codex-app-server` (default)

Advantages:

- Persistent threads
- WebSocket streaming notifications
- Protocol-level `turn/interrupt`
- More natural session recovery than `codex exec`

Current implementation:

- Each Telegram session maps to one Codex thread id
- `thread/start` or `thread/resume` binds the thread
- `turn/start` sends a user message
- `item/agentMessage/delta` and `item/completed` reconstruct the streaming text

### `codex-exec`

Advantages:

- Simpler
- No long-running app-server process required

Tradeoffs:

- Weaker session recovery semantics
- Interrupts rely on process termination rather than cleaner app-server interrupts

### `acpx`

Still available as an optional backend, but not recommended as the default path. In earlier testing it showed more edge-case issues, and this repository now focuses its stability work on `codex-app-server`.

## Configuration

### Required

- `TELEGRAM_BOT_TOKEN`
- `BOT_ALLOWED_CHAT_ID`

### Common

- `BOT_BACKEND`
  Choices: `codex-app-server`, `codex-exec`, `acpx`
- `CODEX_COMMAND`
  Default: `/usr/local/bin/codex`
- `TELEGRAM_PROXY_URL`
  Example: `http://127.0.0.1:7890`
- `BOT_STATE_DB`
  SQLite state file path
- `BOT_DEFAULT_SESSION`
  Default session name, defaults to `main`
- `CODEX_DEFAULT_CWD`
  Default app-server thread cwd
- `BOT_POLL_TIMEOUT_SECONDS`
  Telegram long-poll timeout
- `BOT_TYPING_INTERVAL_SECONDS`
  `typing` heartbeat interval
- `BOT_PROGRESS_NOTICE_SECONDS`
  Forced refresh interval for streaming output
- `BOT_STREAM_EDIT_INTERVAL_SECONDS`
  Minimum interval between Telegram message edits

### `codex-exec` or `codex-app-server`

- `CODEX_EXEC_WORKDIR`
- `CODEX_EXEC_ADD_DIRS`
- `CODEX_EXEC_TIMEOUT_SECONDS`
- `CODEX_APP_SERVER_URL`
- `CODEX_APP_SERVER_STARTUP_TIMEOUT_SECONDS`

### `acpx`

- `ACPX_COMMAND`
- `ACPX_TIMEOUT_SECONDS`

See the full config definition in `linu_codex_bot/config.py`.

## systemd Example

User service example:

```ini
[Unit]
Description=Codex Telegram Bridge
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/path/to/codex-telegram-bridge
EnvironmentFile=%h/.config/codex-telegram-bridge.env
Environment=PYTHONUNBUFFERED=1
ExecStart=%h/.local/bin/uv run --directory /path/to/codex-telegram-bridge python /path/to/codex-telegram-bridge/bot.py run
Restart=always
RestartSec=5
TimeoutStopSec=45

[Install]
WantedBy=default.target
```

After deployment:

```bash
systemctl --user daemon-reload
systemctl --user enable --now codex-telegram-bridge.service
systemctl --user status codex-telegram-bridge.service
```

## Testing

```bash
uv run python -m unittest discover -s tests -p 'test_*.py'
```

Current coverage includes:

- Serial queue execution
- `/cancel` behavior
- `/steer` queue-jump behavior
- app-server streaming reconstruction
- app-server interrupt handling

## Known Limits

- Telegram ingress still uses long polling, not webhooks
- Only text messages are supported right now
- The bot only supports one allowed private user, not group chats
- `/steer` currently uses bot-side "interrupt + queue-front follow-up" semantics instead of exposing native `turn/steer`
- If Telegram long polling is blocked during shutdown, systemd may wait for timeout before killing the process. This does not affect normal use, but the shutdown path can still be improved

## Security Notes

- Do not commit `TELEGRAM_BOT_TOKEN`, `.env`, or the state database
- If the bot token leaks, rotate it immediately in BotFather
- `BOT_ALLOWED_CHAT_ID` should only contain your own private chat id
- If you deploy on a public server, use a proxy if needed and lock down the permissions on the systemd `EnvironmentFile`

## Development

The project uses `uv` as its package manager.

Common commands:

```bash
uv sync
uv run python bot.py bootstrap
uv run python bot.py run
uv run python -m unittest discover -s tests -p 'test_*.py'
```

If you add a new Telegram command, you will usually need to update all of these places:

- `KNOWN_COMMANDS` in `linu_codex_bot/common.py`
- `bootstrap_bot` in `linu_codex_bot/app.py`
- `help_text` in `linu_codex_bot/app.py`
- `handle_command` in `linu_codex_bot/app.py`

## License

MIT
