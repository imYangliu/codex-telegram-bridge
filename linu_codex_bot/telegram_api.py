from __future__ import annotations

import json
import time
from typing import Any

import httpx

from .common import eprint, split_text


class TelegramClient:
    def __init__(self, token: str, proxy_url: str | None) -> None:
        self.client = httpx.Client(
            base_url=f"https://api.telegram.org/bot{token}/",
            proxy=proxy_url,
            follow_redirects=True,
            trust_env=False,
        )

    def call(self, method: str, data: dict[str, Any] | None = None, timeout: int = 30) -> Any:
        form: dict[str, str] | None = None
        if data:
            form = {}
            for key, value in data.items():
                if value is None:
                    continue
                if isinstance(value, (dict, list, tuple)):
                    form[key] = json.dumps(value, ensure_ascii=False)
                else:
                    form[key] = str(value)

        for attempt in range(3):
            try:
                response = self.client.post(method, data=form, timeout=timeout)
                payload = response.json()
                if not payload.get("ok"):
                    error_code = int(payload.get("error_code", 0) or 0)
                    retry_after = payload.get("parameters", {}).get("retry_after")
                    if error_code == 429 and retry_after is not None and attempt < 2:
                        time.sleep(max(int(retry_after), 1))
                        continue
                    description = payload.get("description") or response.text or "unknown Telegram error"
                    raise RuntimeError(f"Telegram API {method} failed: {description}")
                return payload["result"]
            except (httpx.TimeoutException, httpx.TransportError, httpx.DecodingError, ValueError) as err:
                if attempt == 2:
                    raise RuntimeError(f"Telegram API {method} network error: {err}") from err
                time.sleep(1 + attempt)

    def get_me(self) -> Any:
        return self.call("getMe")

    def get_updates(self, offset: int, timeout_seconds: int) -> list[dict[str, Any]]:
        return self.call(
            "getUpdates",
            {
                "offset": offset,
                "timeout": timeout_seconds,
                "allowed_updates": ["message"],
            },
            timeout=timeout_seconds + 10,
        )

    def send_message(self, chat_id: str, text: str) -> list[int]:
        message_ids: list[int] = []
        for part in split_text(text):
            result = self.call("sendMessage", {"chat_id": chat_id, "text": part}, timeout=60)
            message_ids.append(int(result["message_id"]))
        return message_ids

    def edit_message(self, chat_id: str, message_id: int, text: str) -> int:
        result = self.call(
            "editMessageText",
            {"chat_id": chat_id, "message_id": message_id, "text": text},
            timeout=60,
        )
        return int(result["message_id"])

    def send_chat_action(self, chat_id: str, action: str = "typing") -> None:
        self.call("sendChatAction", {"chat_id": chat_id, "action": action}, timeout=15)

    def delete_message(self, chat_id: str, message_id: int) -> None:
        self.call("deleteMessage", {"chat_id": chat_id, "message_id": message_id}, timeout=15)

    def set_commands(self, commands: list[dict[str, str]]) -> None:
        self.call("setMyCommands", {"commands": commands}, timeout=30)

    def set_description(self, description: str) -> None:
        self.call("setMyDescription", {"description": description}, timeout=30)

    def set_short_description(self, short_description: str) -> None:
        self.call("setMyShortDescription", {"short_description": short_description}, timeout=30)


class TelegramStreamWriter:
    def __init__(self, client: TelegramClient, chat_id: str, edit_interval_seconds: float) -> None:
        self.client = client
        self.chat_id = chat_id
        self.edit_interval_seconds = edit_interval_seconds
        self.message_ids = client.send_message(chat_id, "Thinking...")
        self.rendered_segments = ["Thinking..."]
        self.current_text = ""
        self.last_flush_at = 0.0

    def update(self, text: str, force: bool = False) -> None:
        self.current_text = text
        self.flush(force=force, final=False)

    def finish(self, text: str) -> None:
        self.current_text = text
        self.flush(force=True, final=True)

    def abandon(self) -> None:
        if self.current_text:
            self.flush(force=True, final=False)
            return
        for message_id in self.message_ids:
            try:
                self.client.delete_message(self.chat_id, message_id)
            except Exception as err:
                eprint(f"delete abandoned stream segment failed: {err}")
        self.message_ids = []
        self.rendered_segments = []

    def flush(self, force: bool = False, final: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_flush_at < self.edit_interval_seconds:
            return

        target_text = self.current_text or "Thinking..."
        segments = split_text(target_text)
        while len(self.message_ids) < len(segments):
            self.message_ids.extend(self.client.send_message(self.chat_id, "..."))
            self.rendered_segments.extend([""] * (len(self.message_ids) - len(self.rendered_segments)))

        for idx, segment in enumerate(segments):
            if idx >= len(self.rendered_segments):
                self.rendered_segments.append("")
            if self.rendered_segments[idx] == segment:
                continue
            self._edit_or_replace(idx, segment)
            self.rendered_segments[idx] = segment

        if final and len(self.message_ids) > len(segments):
            extra_ids = self.message_ids[len(segments):]
            for message_id in extra_ids:
                try:
                    self.client.delete_message(self.chat_id, message_id)
                except Exception as err:
                    eprint(f"delete extra stream segment failed: {err}")
            self.message_ids = self.message_ids[: len(segments)]
            self.rendered_segments = self.rendered_segments[: len(segments)]

        self.last_flush_at = now

    def _edit_or_replace(self, idx: int, text: str) -> None:
        message_id = self.message_ids[idx]
        try:
            new_id = self.client.edit_message(self.chat_id, message_id, text)
            self.message_ids[idx] = new_id
            return
        except Exception as err:
            error_text = str(err)
            if "message is not modified" in error_text.lower():
                return
            eprint(f"edit stream segment failed: {error_text}")

        try:
            new_ids = self.client.send_message(self.chat_id, text)
            if new_ids:
                old_id = self.message_ids[idx]
                self.message_ids[idx] = new_ids[-1]
                try:
                    self.client.delete_message(self.chat_id, old_id)
                except Exception:
                    pass
        except Exception as err:
            raise RuntimeError(f"stream fallback send failed: {err}") from err
