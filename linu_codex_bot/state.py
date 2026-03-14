from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path

from .common import slugify, utc_now


class StateStore:
    def __init__(
        self,
        db_path: Path,
        default_session_name: str,
        allowed_chat_id: str,
        default_backend_kind: str,
    ) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.default_session_name = default_session_name
        self.allowed_chat_id = allowed_chat_id
        self.default_backend_kind = default_backend_kind
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_db()
        self.ensure_chat(allowed_chat_id)

    def _init_db(self) -> None:
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS bot_state (
                      key TEXT PRIMARY KEY,
                      value TEXT NOT NULL
                    )
                    """
                )
                self.conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS chats (
                      chat_id TEXT PRIMARY KEY,
                      active_session_name TEXT NOT NULL,
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL
                    )
                    """
                )
                self.conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS sessions (
                      chat_id TEXT NOT NULL,
                      session_name TEXT NOT NULL,
                      backend_kind TEXT NOT NULL DEFAULT 'acpx',
                      backend_session_name TEXT NOT NULL,
                      created_at TEXT NOT NULL,
                      updated_at TEXT NOT NULL,
                      last_prompt_at TEXT,
                      PRIMARY KEY (chat_id, session_name)
                    )
                    """
                )
                columns = {row["name"] for row in self.conn.execute("PRAGMA table_info(sessions)").fetchall()}
                if "backend_kind" not in columns:
                    self.conn.execute(
                        "ALTER TABLE sessions ADD COLUMN backend_kind TEXT NOT NULL DEFAULT 'acpx'"
                    )

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def get_offset(self) -> int:
        with self._lock:
            row = self.conn.execute("SELECT value FROM bot_state WHERE key = 'telegram_offset'").fetchone()
        return int(row["value"]) if row else 0

    def set_offset(self, offset: int) -> None:
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    INSERT INTO bot_state(key, value)
                    VALUES('telegram_offset', ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (str(offset),),
                )

    def ensure_chat(self, chat_id: str) -> None:
        now = utc_now()
        with self._lock:
            with self.conn:
                row = self.conn.execute("SELECT chat_id FROM chats WHERE chat_id = ?", (chat_id,)).fetchone()
                if row is None:
                    self.conn.execute(
                        """
                        INSERT INTO chats(chat_id, active_session_name, created_at, updated_at)
                        VALUES(?, ?, ?, ?)
                        """,
                        (chat_id, self.default_session_name, now, now),
                    )
                session = self.conn.execute(
                    """
                    SELECT 1
                    FROM sessions
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (chat_id, self.default_session_name),
                ).fetchone()
                if session is None:
                    self.conn.execute(
                        """
                        INSERT INTO sessions(chat_id, session_name, backend_kind, backend_session_name, created_at, updated_at, last_prompt_at)
                        VALUES(?, ?, ?, ?, ?, ?, NULL)
                        """,
                        (
                            chat_id,
                            self.default_session_name,
                            self.default_backend_kind,
                            self._new_backend_name(chat_id, self.default_session_name, self.default_backend_kind),
                            now,
                            now,
                        ),
                    )

    def _new_backend_name(self, chat_id: str, session_name: str, backend_kind: str | None = None) -> str:
        backend_kind = backend_kind or self.default_backend_kind
        suffix = int(time.time())
        if backend_kind in {"codex-exec", "codex-app-server"}:
            return f"pending-{chat_id}-{slugify(session_name)}-{suffix}"
        return f"tg-{chat_id}-{slugify(session_name)}-{suffix}"

    def create_session(self, chat_id: str, session_name: str, set_active: bool = True) -> tuple[bool, sqlite3.Row]:
        now = utc_now()
        session_name = session_name.strip()
        with self._lock:
            with self.conn:
                row = self.conn.execute(
                    """
                    SELECT *
                    FROM sessions
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (chat_id, session_name),
                ).fetchone()
                created = False
                if row is None:
                    backend_session_name = self._new_backend_name(chat_id, session_name, self.default_backend_kind)
                    self.conn.execute(
                        """
                        INSERT INTO sessions(chat_id, session_name, backend_kind, backend_session_name, created_at, updated_at, last_prompt_at)
                        VALUES(?, ?, ?, ?, ?, ?, NULL)
                        """,
                        (chat_id, session_name, self.default_backend_kind, backend_session_name, now, now),
                    )
                    created = True
                if set_active:
                    self.conn.execute(
                        "UPDATE chats SET active_session_name = ?, updated_at = ? WHERE chat_id = ?",
                        (session_name, now, chat_id),
                    )
        row = self.get_session(chat_id, session_name)
        if row is None:
            raise RuntimeError(f"Failed to create session {session_name}")
        return created, row

    def get_session(self, chat_id: str, session_name: str) -> sqlite3.Row | None:
        with self._lock:
            return self.conn.execute(
                """
                SELECT *
                FROM sessions
                WHERE chat_id = ? AND session_name = ?
                """,
                (chat_id, session_name),
            ).fetchone()

    def ensure_session_backend(self, chat_id: str, session_name: str) -> sqlite3.Row | None:
        session = self.get_session(chat_id, session_name)
        if session is None:
            return None
        if session["backend_kind"] == self.default_backend_kind:
            return session
        now = utc_now()
        backend_session_name = self._new_backend_name(chat_id, session_name, self.default_backend_kind)
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET backend_kind = ?, backend_session_name = ?, updated_at = ?, last_prompt_at = NULL
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (self.default_backend_kind, backend_session_name, now, chat_id, session_name),
                )
        return self.get_session(chat_id, session_name)

    def get_active_session(self, chat_id: str) -> sqlite3.Row:
        self.ensure_chat(chat_id)
        with self._lock:
            row = self.conn.execute("SELECT active_session_name FROM chats WHERE chat_id = ?", (chat_id,)).fetchone()
        if row is None:
            raise RuntimeError("Missing chat row")
        session = self.ensure_session_backend(chat_id, row["active_session_name"])
        if session is None:
            _, session = self.create_session(chat_id, self.default_session_name, set_active=True)
        return session

    def switch_session(self, chat_id: str, session_name: str) -> bool:
        if self.get_session(chat_id, session_name) is None:
            return False
        with self._lock:
            with self.conn:
                self.conn.execute(
                    "UPDATE chats SET active_session_name = ?, updated_at = ? WHERE chat_id = ?",
                    (session_name, utc_now(), chat_id),
                )
        return True

    def list_sessions(self, chat_id: str) -> list[sqlite3.Row]:
        self.ensure_chat(chat_id)
        with self._lock:
            return list(
                self.conn.execute(
                    """
                    SELECT *
                    FROM sessions
                    WHERE chat_id = ?
                    ORDER BY session_name COLLATE NOCASE ASC
                    """,
                    (chat_id,),
                ).fetchall()
            )

    def rename_session(self, chat_id: str, old_name: str, new_name: str) -> tuple[bool, str]:
        if old_name == new_name:
            return False, "New name matches the current name."
        if self.get_session(chat_id, new_name) is not None:
            return False, f"Session `{new_name}` already exists."
        if self.get_session(chat_id, old_name) is None:
            return False, f"Session `{old_name}` does not exist."
        now = utc_now()
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET session_name = ?, updated_at = ?
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (new_name, now, chat_id, old_name),
                )
                self.conn.execute(
                    """
                    UPDATE chats
                    SET active_session_name = CASE WHEN active_session_name = ? THEN ? ELSE active_session_name END,
                        updated_at = ?
                    WHERE chat_id = ?
                    """,
                    (old_name, new_name, now, chat_id),
                )
        return True, f"Renamed `{old_name}` to `{new_name}`."

    def reset_session(self, chat_id: str, session_name: str) -> sqlite3.Row | None:
        session = self.get_session(chat_id, session_name)
        if session is None:
            return None
        now = utc_now()
        backend_kind = session["backend_kind"] or self.default_backend_kind
        backend_session_name = self._new_backend_name(chat_id, session_name, backend_kind)
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET backend_kind = ?, backend_session_name = ?, updated_at = ?, last_prompt_at = NULL
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (backend_kind, backend_session_name, now, chat_id, session_name),
                )
        return self.get_session(chat_id, session_name)

    def remove_session(self, chat_id: str, session_name: str) -> tuple[bool, str]:
        session = self.get_session(chat_id, session_name)
        if session is None:
            return False, f"Session `{session_name}` does not exist."

        sessions = self.list_sessions(chat_id)
        remaining_names = [row["session_name"] for row in sessions if row["session_name"] != session_name]
        next_active = remaining_names[0] if remaining_names else self.default_session_name
        now = utc_now()
        with self._lock:
            with self.conn:
                self.conn.execute(
                    "DELETE FROM sessions WHERE chat_id = ? AND session_name = ?",
                    (chat_id, session_name),
                )
                if not remaining_names:
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO sessions(chat_id, session_name, backend_kind, backend_session_name, created_at, updated_at, last_prompt_at)
                        VALUES(?, ?, ?, ?, ?, ?, NULL)
                        """,
                        (
                            chat_id,
                            self.default_session_name,
                            self.default_backend_kind,
                            self._new_backend_name(chat_id, self.default_session_name, self.default_backend_kind),
                            now,
                            now,
                        ),
                    )
                self.conn.execute(
                    "UPDATE chats SET active_session_name = ?, updated_at = ? WHERE chat_id = ?",
                    (next_active, now, chat_id),
                )
        return True, next_active

    def touch_prompt(self, chat_id: str, session_name: str) -> None:
        now = utc_now()
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET last_prompt_at = ?, updated_at = ?
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (now, now, chat_id, session_name),
                )

    def set_session_backend(
        self,
        chat_id: str,
        session_name: str,
        backend_kind: str,
        backend_session_name: str,
    ) -> None:
        now = utc_now()
        with self._lock:
            with self.conn:
                self.conn.execute(
                    """
                    UPDATE sessions
                    SET backend_kind = ?, backend_session_name = ?, updated_at = ?
                    WHERE chat_id = ? AND session_name = ?
                    """,
                    (backend_kind, backend_session_name, now, chat_id, session_name),
                )
