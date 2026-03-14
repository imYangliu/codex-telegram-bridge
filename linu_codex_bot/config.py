from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    telegram_token: str
    telegram_proxy_url: str | None
    allowed_chat_id: str
    state_db_path: Path
    default_session_name: str
    backend_kind: str
    default_cwd: Path
    acpx_command: str
    acpx_timeout_seconds: int
    codex_command: str
    codex_app_server_url: str | None
    codex_app_server_startup_timeout_seconds: int
    codex_exec_workdir: Path
    codex_exec_add_dirs: tuple[Path, ...]
    codex_exec_timeout_seconds: int
    poll_timeout_seconds: int
    typing_interval_seconds: int
    progress_notice_seconds: int
    stream_edit_interval_seconds: float
    bot_description: str
    bot_short_description: str

    @classmethod
    def from_env(cls) -> "Config":
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        token_file = os.environ.get("TELEGRAM_BOT_TOKEN_FILE", "").strip()
        if not token and token_file:
            token = Path(token_file).read_text(encoding="utf-8").strip()
        if not token:
            raise RuntimeError("Telegram bot token is not configured.")

        allowed_chat_id = os.environ.get("BOT_ALLOWED_CHAT_ID", "").strip()
        if not allowed_chat_id:
            raise RuntimeError("BOT_ALLOWED_CHAT_ID is required.")

        state_db = Path(os.environ.get("BOT_STATE_DB", "/root/services/linu-codex-bot/state/bot.sqlite"))
        backend_kind = (os.environ.get("BOT_BACKEND", "codex-app-server").strip() or "codex-app-server").lower()
        if backend_kind not in {"acpx", "codex-exec", "codex-app-server"}:
            raise RuntimeError(f"Unsupported BOT_BACKEND: {backend_kind}")

        default_cwd = Path(os.environ.get("CODEX_DEFAULT_CWD", "/root")).resolve()
        codex_exec_workdir = Path(
            os.environ.get("CODEX_EXEC_WORKDIR", "/var/tmp/linu-codex-bot-workspace")
        ).resolve()
        codex_exec_add_dirs = tuple(
            Path(part).resolve()
            for part in os.environ.get("CODEX_EXEC_ADD_DIRS", "/root").split(os.pathsep)
            if part.strip()
        )

        return cls(
            telegram_token=token,
            telegram_proxy_url=os.environ.get("TELEGRAM_PROXY_URL", "").strip() or None,
            allowed_chat_id=allowed_chat_id,
            state_db_path=state_db,
            default_session_name=os.environ.get("BOT_DEFAULT_SESSION", "main").strip() or "main",
            backend_kind=backend_kind,
            default_cwd=default_cwd,
            acpx_command=os.environ.get(
                "ACPX_COMMAND",
                "/usr/lib/node_modules/openclaw/extensions/acpx/node_modules/.bin/acpx",
            ).strip(),
            acpx_timeout_seconds=max(int(os.environ.get("ACPX_TIMEOUT_SECONDS", "1800")), 30),
            codex_command=os.environ.get("CODEX_COMMAND", "/usr/local/bin/codex").strip() or "/usr/local/bin/codex",
            codex_app_server_url=os.environ.get("CODEX_APP_SERVER_URL", "").strip() or None,
            codex_app_server_startup_timeout_seconds=max(
                int(os.environ.get("CODEX_APP_SERVER_STARTUP_TIMEOUT_SECONDS", "15")),
                5,
            ),
            codex_exec_workdir=codex_exec_workdir,
            codex_exec_add_dirs=codex_exec_add_dirs,
            codex_exec_timeout_seconds=max(int(os.environ.get("CODEX_EXEC_TIMEOUT_SECONDS", "900")), 30),
            poll_timeout_seconds=max(int(os.environ.get("BOT_POLL_TIMEOUT_SECONDS", "30")), 1),
            typing_interval_seconds=max(int(os.environ.get("BOT_TYPING_INTERVAL_SECONDS", "4")), 1),
            progress_notice_seconds=max(int(os.environ.get("BOT_PROGRESS_NOTICE_SECONDS", "20")), 5),
            stream_edit_interval_seconds=max(
                float(os.environ.get("BOT_STREAM_EDIT_INTERVAL_SECONDS", "1.0")),
                0.4,
            ),
            bot_description=os.environ.get(
                "BOT_DESCRIPTION",
                "A private Codex assistant for Telegram with persistent chats, session switching, and reset support.",
            ).strip(),
            bot_short_description=os.environ.get(
                "BOT_SHORT_DESCRIPTION",
                "Private Telegram Codex assistant with multi-session support.",
            ).strip(),
        )
