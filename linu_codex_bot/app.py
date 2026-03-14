from __future__ import annotations

import json
import signal
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

from .backends import Backend, build_backend
from .common import KNOWN_COMMANDS, eprint, slugify
from .config import Config
from .state import StateStore
from .telegram_api import TelegramClient, TelegramStreamWriter


@dataclass
class PendingPrompt:
    chat_id: str
    session_name: str
    prompt_text: str


@dataclass
class PromptJob:
    chat_id: str
    session_name: str
    backend_session_name: str
    prompt_text: str
    started_at: float
    thread: threading.Thread | None = None
    cancel_requested: bool = False


class TelegramCodexBot:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.client = TelegramClient(config.telegram_token, config.telegram_proxy_url)
        self.state = StateStore(
            config.state_db_path,
            config.default_session_name,
            config.allowed_chat_id,
            config.backend_kind,
        )
        self.driver: Backend = build_backend(config)
        self.stop_event = threading.Event()
        self._prompt_lock = threading.RLock()
        self._active_prompt: PromptJob | None = None
        self._pending_prompts: deque[PendingPrompt] = deque()

    def shutdown(self) -> None:
        self.stop_event.set()
        self.driver.shutdown()
        self.wait_for_active_prompt(timeout=8)

    def _get_active_prompt(self) -> PromptJob | None:
        with self._prompt_lock:
            job = self._active_prompt
            if job is None:
                return None
            if job.thread is not None and not job.thread.is_alive():
                self._active_prompt = None
                return self._start_next_prompt_locked()
            return job

    def wait_for_active_prompt(self, timeout: float) -> None:
        job = self._get_active_prompt()
        if job is not None and job.thread is not None:
            job.thread.join(timeout=timeout)

    def _queued_count(self) -> int:
        with self._prompt_lock:
            return len(self._pending_prompts)

    def _pending_snapshot(self) -> tuple[int, PendingPrompt | None]:
        with self._prompt_lock:
            head = self._pending_prompts[0] if self._pending_prompts else None
            return len(self._pending_prompts), head

    def _preview_text(self, text: str) -> str:
        preview = text.strip().replace("\n", " ")
        if len(preview) > 80:
            preview = preview[:77] + "..."
        return preview or "(empty message)"

    def _busy_message(self, job: PromptJob) -> str:
        elapsed = int(max(time.monotonic() - job.started_at, 0))
        queued = self._queued_count()
        queue_text = f"\nQueued: {queued}." if queued else ""
        return (
            f"Another task is already running in session `{job.session_name}` and has been active for about {elapsed}s.\n"
            f"Send /status to inspect it, /cancel to stop the current task, or /steer <text> to interrupt and redirect it.{queue_text}"
        )

    def _status_message(self, chat_id: str) -> str:
        current = self.state.get_active_session(chat_id)["session_name"]
        job = self._get_active_prompt()
        queued, head = self._pending_snapshot()
        if job is None:
            state_text = "pending" if queued else "idle"
            lines = [
                f"Status: {state_text}",
                f"Backend: `{self.config.backend_kind}`",
                f"Current session: `{current}`",
                f"Queued: {queued}",
            ]
            if head is not None:
                lines.append(f"Next: `{self._preview_text(head.prompt_text)}`")
            return "\n".join(lines)
        elapsed = int(max(time.monotonic() - job.started_at, 0))
        lines = [
            "Status: running",
            f"Backend: `{self.config.backend_kind}`",
            f"Session: `{job.session_name}`",
            f"Elapsed: {elapsed}s",
            f"Queued: {queued}",
            f"Request: `{self._preview_text(job.prompt_text)}`",
        ]
        if head is not None:
            lines.append(f"Next: `{self._preview_text(head.prompt_text)}`")
        lines.append("Use /cancel to stop the current task or /steer <text> to interrupt and redirect it.")
        return "\n".join(lines)

    def _queue_message(self, prompt: PendingPrompt, queued: int) -> str:
        return "\n".join(
            [
                f"The previous message in session `{prompt.session_name}` is still running, so this one was queued.",
                f"Queued: {queued}. It will run automatically after the current task finishes.",
                "Use /status to inspect the queue. /cancel stops only the active task, and /steer interrupts and jumps the line.",
            ]
        )

    def _session_locked_message(self, active: PromptJob | None, queued: int) -> str:
        if active is not None:
            return (
                self._busy_message(active)
                + "\nSession changes are disabled while a task is running or queued."
            )
        return f"There are still {queued} queued message(s), so session changes are disabled."

    def _start_prompt_locked(self, pending: PendingPrompt, backend_session_name: str) -> PromptJob:
        job = PromptJob(
            chat_id=pending.chat_id,
            session_name=pending.session_name,
            backend_session_name=backend_session_name,
            prompt_text=pending.prompt_text,
            started_at=time.monotonic(),
        )
        thread = threading.Thread(target=self._run_prompt_job, args=(job,), daemon=True, name="linu-bot-prompt")
        job.thread = thread
        self._active_prompt = job
        thread.start()
        return job

    def _submit_prompt(self, chat_id: str, text: str) -> tuple[PromptJob | None, PendingPrompt | None, int]:
        with self._prompt_lock:
            active = self._get_active_prompt()
            session = self.state.get_active_session(chat_id)
            pending = PendingPrompt(
                chat_id=chat_id,
                session_name=session["session_name"],
                prompt_text=text,
            )
            if active is not None:
                self._pending_prompts.append(pending)
                return None, pending, len(self._pending_prompts)
            return self._start_prompt_locked(pending, session["backend_session_name"]), None, 0

    def _start_next_prompt_locked(self) -> PromptJob | None:
        if self.stop_event.is_set() or self._active_prompt is not None:
            return None
        while self._pending_prompts:
            pending = self._pending_prompts.popleft()
            session = self.state.get_session(pending.chat_id, pending.session_name)
            if session is None:
                self.client.send_message(
                    pending.chat_id,
                    f"Session `{pending.session_name}` was removed before its queued message ran. The message was skipped.",
                )
                continue
            return self._start_prompt_locked(pending, session["backend_session_name"])
        return None

    def _finish_prompt(self, job: PromptJob) -> None:
        with self._prompt_lock:
            if self._active_prompt is job:
                self._active_prompt = None
            self._start_next_prompt_locked()

    def _run_prompt_job(self, job: PromptJob) -> None:
        eprint(f"starting prompt for session={job.session_name}")
        try:
            self.handle_prompt(
                job.chat_id,
                job.prompt_text,
                session_name=job.session_name,
                backend_session_name=job.backend_session_name,
                job=job,
            )
        finally:
            self._finish_prompt(job)
            eprint(f"finished prompt for session={job.session_name}")

    def bootstrap_bot(self) -> None:
        commands = [
            {"command": "start", "description": "Show the welcome text"},
            {"command": "help", "description": "Show command help"},
            {"command": "new", "description": "Create and switch to a new session"},
            {"command": "switch", "description": "Switch to an existing session"},
            {"command": "list", "description": "List all sessions"},
            {"command": "current", "description": "Show the current session"},
            {"command": "status", "description": "Show the current execution status"},
            {"command": "cancel", "description": "Cancel the active task"},
            {"command": "steer", "description": "Interrupt the active task and send a new instruction"},
            {"command": "rename", "description": "Rename a session"},
            {"command": "reset", "description": "Reset a session context"},
            {"command": "close", "description": "Close a session"},
        ]
        self.client.set_commands(commands)
        self.client.set_description(self.config.bot_description)
        self.client.set_short_description(self.config.bot_short_description)

    def run(self) -> None:
        me = self.client.get_me()
        eprint(f"bot ready as @{me['username']} ({me['id']})")

        offset = self.state.get_offset()
        try:
            while not self.stop_event.is_set():
                try:
                    updates = self.client.get_updates(offset, self.config.poll_timeout_seconds)
                except Exception as err:
                    if self.stop_event.is_set():
                        break
                    eprint(f"poll error: {err}")
                    time.sleep(3)
                    continue

                for update in updates:
                    if self.stop_event.is_set():
                        break
                    update_id = int(update["update_id"])
                    try:
                        ack = self.handle_update(update)
                    except Exception as err:
                        ack = False
                        eprint(f"update {update_id} failed: {err}")
                    if ack:
                        offset = update_id + 1
                        self.state.set_offset(offset)
                    else:
                        time.sleep(2)
                        break
        finally:
            self.wait_for_active_prompt(timeout=8)
            self.state.close()

    def handle_update(self, update: dict[str, Any]) -> bool:
        message = update.get("message")
        if not isinstance(message, dict):
            return True

        chat = message.get("chat", {})
        from_user = message.get("from", {})
        chat_id = str(chat.get("id", ""))
        sender_id = str(from_user.get("id", ""))

        if chat_id != self.config.allowed_chat_id or sender_id != self.config.allowed_chat_id:
            eprint(f"ignoring message from unauthorized chat={chat_id} sender={sender_id}")
            return True

        text = (message.get("text") or "").strip()
        if not text:
            self.client.send_message(chat_id, "Only text messages are supported right now.")
            return True

        command, args = self.parse_command(text)
        if command is not None:
            self.handle_command(chat_id, command, args)
            return True

        _job, pending, queued = self._submit_prompt(chat_id, text)
        if pending is not None:
            self.client.send_message(chat_id, self._queue_message(pending, queued))
        return True

    def parse_command(self, text: str) -> tuple[str | None, str]:
        if not text.startswith("/"):
            return None, ""
        head, _, rest = text.partition(" ")
        command = head[1:].split("@", 1)[0].strip().lower()
        if command not in KNOWN_COMMANDS:
            return None, ""
        return command, rest.strip()

    def help_text(self, chat_id: str) -> str:
        active = self.state.get_active_session(chat_id)["session_name"]
        return "\n".join(
            [
                "codex-telegram-bridge commands:",
                "/new <name> - create and switch to a new session",
                "/switch <name> - switch to an existing session",
                "/list - list all sessions",
                "/current - show the current session",
                "/status - show the current execution status",
                "/cancel - cancel the active task",
                "/steer <text> - interrupt the active task and put a new instruction at the front of the queue",
                "/rename <old> <new> - rename a session",
                "/reset <name> - reset a session context while keeping its name",
                "/close <name> - close a session",
                "/help - show this help",
                "",
                f"Current backend: {self.config.backend_kind}",
                f"Current session: {active}",
                "Plain text messages are sent to the current session in order and queued automatically when busy.",
            ]
        )

    def handle_command(self, chat_id: str, command: str, args: str) -> None:
        if command in {"start", "help"}:
            self.state.ensure_chat(chat_id)
            self.client.send_message(chat_id, self.help_text(chat_id))
            return

        if command == "status":
            self.client.send_message(chat_id, self._status_message(chat_id))
            return

        if command == "cancel":
            job = self._get_active_prompt()
            if job is None:
                self.client.send_message(chat_id, "No task is currently running.")
                return
            job.cancel_requested = True
            self.driver.cancel_active_prompt()
            queued = self._queued_count()
            suffix = f"\n{queued} queued message(s) will continue after this task ends." if queued else ""
            self.client.send_message(chat_id, f"Requested cancellation of the current task in session `{job.session_name}`.{suffix}")
            return

        if command == "steer":
            if not args:
                self.client.send_message(chat_id, "Usage: /steer <text>")
                return
            active = self._get_active_prompt()
            if active is None:
                job, pending, queued = self._submit_prompt(chat_id, args)
                if pending is not None:
                    self.client.send_message(chat_id, self._queue_message(pending, queued))
                    return
                active_session = self.state.get_active_session(chat_id)["session_name"]
                self.client.send_message(chat_id, f"No task is currently running. Sent the instruction directly to session `{active_session}`.")
                return

            steer_prompt = PendingPrompt(
                chat_id=chat_id,
                session_name=active.session_name,
                prompt_text=args,
            )
            with self._prompt_lock:
                active.cancel_requested = True
                self._pending_prompts.appendleft(steer_prompt)
                queued = len(self._pending_prompts)
            self.driver.cancel_active_prompt()
            suffix = f"\nThere are now {queued} queued message(s); the new steer instruction was moved to the front."
            self.client.send_message(
                chat_id,
                f"Requested interruption of the current task in session `{active.session_name}` and queued a redirect: `{self._preview_text(args)}`.{suffix}",
            )
            return

        if command == "current":
            current = self.state.get_active_session(chat_id)
            self.client.send_message(chat_id, f"Current session: {current['session_name']}")
            return

        if command == "list":
            sessions = self.state.list_sessions(chat_id)
            active_name = self.state.get_active_session(chat_id)["session_name"]
            lines = ["Sessions:"]
            for row in sessions:
                marker = "*" if row["session_name"] == active_name else "-"
                last_prompt = row["last_prompt_at"] or "never"
                lines.append(
                    f"{marker} {row['session_name']} (backend: {row['backend_kind']}, last_prompt: {last_prompt})"
                )
            self.client.send_message(chat_id, "\n".join(lines))
            return

        active = self._get_active_prompt()
        queued = self._queued_count()
        if active is not None or queued:
            self.client.send_message(chat_id, self._session_locked_message(active, queued))
            return

        if command == "new":
            if not args:
                self.client.send_message(chat_id, "Usage: /new <name>")
                return
            name = slugify(args)
            created, _row = self.state.create_session(chat_id, name, set_active=True)
            if created:
                self.client.send_message(chat_id, f"Created and switched to session `{name}`.")
            else:
                self.client.send_message(chat_id, f"Session `{name}` already exists. Switched to it.")
            return

        if command == "switch":
            if not args:
                self.client.send_message(chat_id, "Usage: /switch <name>")
                return
            name = slugify(args)
            if self.state.switch_session(chat_id, name):
                self.client.send_message(chat_id, f"Switched to session `{name}`.")
            else:
                self.client.send_message(chat_id, f"Session `{name}` was not found.")
            return

        if command == "rename":
            parts = args.split()
            if len(parts) != 2:
                self.client.send_message(chat_id, "Usage: /rename <old> <new>")
                return
            ok, message = self.state.rename_session(chat_id, slugify(parts[0]), slugify(parts[1]))
            self.client.send_message(chat_id, message)
            return

        if command == "reset":
            if not args:
                self.client.send_message(chat_id, "Usage: /reset <name>")
                return
            name = slugify(args)
            current = self.state.get_session(chat_id, name)
            if current is None:
                self.client.send_message(chat_id, f"Session `{name}` was not found.")
                return
            try:
                self.driver.close_session(current["backend_session_name"])
            except Exception as err:
                eprint(f"reset close warning for {name}: {err}")
            self.state.reset_session(chat_id, name)
            self.client.send_message(chat_id, f"Session `{name}` was reset.")
            return

        if command == "close":
            if not args:
                self.client.send_message(chat_id, "Usage: /close <name>")
                return
            name = slugify(args)
            current = self.state.get_session(chat_id, name)
            if current is None:
                self.client.send_message(chat_id, f"Session `{name}` was not found.")
                return
            try:
                self.driver.close_session(current["backend_session_name"])
            except Exception as err:
                eprint(f"close warning for {name}: {err}")
            ok, next_active = self.state.remove_session(chat_id, name)
            if ok:
                self.client.send_message(chat_id, f"Closed session `{name}`. Current session: `{next_active}`.")
            return

        self.client.send_message(chat_id, self.help_text(chat_id))

    def handle_prompt(
        self,
        chat_id: str,
        text: str,
        session_name: str | None = None,
        backend_session_name: str | None = None,
        job: PromptJob | None = None,
    ) -> None:
        if session_name is None or backend_session_name is None:
            session = self.state.get_active_session(chat_id)
            session_name = session["session_name"]
            backend_session_name = session["backend_session_name"]

        stream_writer: TelegramStreamWriter | None = None
        try:
            stream_writer = TelegramStreamWriter(
                self.client,
                chat_id,
                edit_interval_seconds=self.config.stream_edit_interval_seconds,
            )
        except Exception as err:
            eprint(f"stream writer unavailable, falling back to final send: {err}")

        def progress_callback(send_notice: bool) -> None:
            if send_notice and stream_writer is not None:
                stream_writer.flush(force=True, final=False)

        def text_callback(full_text: str) -> None:
            if stream_writer is not None:
                stream_writer.update(full_text)

        try:
            self.client.send_chat_action(chat_id, "typing")
            result = self.driver.prompt(
                backend_session_name,
                text,
                progress_callback=progress_callback,
                text_callback=text_callback,
                progress_notice_seconds=self.config.progress_notice_seconds,
                typing_interval_seconds=self.config.typing_interval_seconds,
            )
            if result.session_id and result.session_id != backend_session_name:
                self.state.set_session_backend(chat_id, session_name, self.config.backend_kind, result.session_id)
            self.state.touch_prompt(chat_id, session_name)
        except Exception as err:
            if job is not None and job.cancel_requested and str(err) == "Current task canceled.":
                if stream_writer is not None:
                    stream_writer.abandon()
                return
            if stream_writer is not None:
                stream_writer.finish(f"Session `{session_name}` failed:\n{err}")
            else:
                self.client.send_message(chat_id, f"Session `{session_name}` failed:\n{err}")
            return

        final_text = result.text or "(no text returned)"
        if stream_writer is not None:
            stream_writer.finish(final_text)
        else:
            self.client.send_message(chat_id, final_text)


def install_signal_handlers(bot: TelegramCodexBot) -> None:
    def handle_signal(_signum: int, _frame: Any) -> None:
        bot.shutdown()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)


def main(argv: list[str]) -> int:
    command = argv[1] if len(argv) > 1 else "run"
    config = Config.from_env()
    bot = TelegramCodexBot(config)
    install_signal_handlers(bot)

    if command == "run":
        bot.run()
        return 0
    if command == "bootstrap":
        bot.bootstrap_bot()
        me = bot.client.get_me()
        print(json.dumps({"ok": True, "username": me["username"]}, ensure_ascii=False))
        return 0
    if command == "get-me":
        print(json.dumps(bot.client.get_me(), ensure_ascii=False))
        return 0

    print("Usage: bot.py [run|bootstrap|get-me]", file=sys.stderr)
    return 2
