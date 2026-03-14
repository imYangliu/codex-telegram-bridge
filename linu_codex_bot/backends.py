from __future__ import annotations

import json
import os
import queue
import shlex
import signal
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from .app_server import AppServerNotification, AppServerTransportProtocol, CodexAppServerTransport
from .common import eprint, is_thread_id
from .config import Config


@dataclass
class BackendResult:
    text: str
    session_id: str | None = None


@dataclass
class ProcessOutcome:
    return_code: int
    stderr_text: str


class Backend(Protocol):
    def prompt(
        self,
        backend_session_name: str,
        prompt_text: str,
        progress_callback: callable | None = None,
        text_callback: callable | None = None,
        progress_notice_seconds: int = 20,
        typing_interval_seconds: int = 4,
    ) -> BackendResult: ...

    def close_session(self, backend_session_name: str) -> None: ...

    def cancel_active_prompt(self) -> None: ...

    def shutdown(self) -> None: ...


class ManagedBackend:
    def __init__(self, timeout_seconds: int) -> None:
        self.timeout_seconds = timeout_seconds
        self._active_process: subprocess.Popen[str] | None = None
        self._cancel_requested = False
        self._process_lock = threading.Lock()

    def _terminate_process(self, process: subprocess.Popen[str], force: bool = False) -> None:
        try:
            if process.poll() is not None:
                return
            if force:
                os.killpg(process.pid, signal.SIGKILL)
            else:
                os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            return

    def _run_json_command(
        self,
        args: list[str],
        *,
        total_timeout_seconds: int,
        parse_json_line: callable,
        cwd: Path | None = None,
        progress_callback: callable | None = None,
        progress_notice_seconds: int = 20,
        typing_interval_seconds: int = 4,
    ) -> ProcessOutcome:
        process = subprocess.Popen(
            args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            text=True,
            bufsize=1,
            start_new_session=True,
            cwd=str(cwd) if cwd is not None else None,
        )
        with self._process_lock:
            self._active_process = process
            cancel_requested = self._cancel_requested
        if cancel_requested:
            self.cancel_active_prompt()

        done = threading.Event()
        stdout_queue: queue.Queue[str | None] = queue.Queue()
        stderr_chunks: list[str] = []
        progress_error: str | None = None
        timed_out = False

        def stdout_reader() -> None:
            if process.stdout is None:
                stdout_queue.put(None)
                return
            try:
                for line in process.stdout:
                    stdout_queue.put(line)
            finally:
                stdout_queue.put(None)

        def stderr_reader() -> None:
            if process.stderr is None:
                return
            for line in process.stderr:
                stderr_chunks.append(line)

        def progress_loop() -> None:
            nonlocal progress_error
            next_notice = time.monotonic() + progress_notice_seconds
            while not done.wait(typing_interval_seconds):
                if progress_callback is not None:
                    try:
                        progress_callback(time.monotonic() >= next_notice)
                    except Exception as err:  # pragma: no cover
                        progress_error = str(err)
                        return
                if time.monotonic() >= next_notice:
                    next_notice = time.monotonic() + progress_notice_seconds

        stdout_thread = threading.Thread(target=stdout_reader, daemon=True)
        stdout_thread.start()
        stderr_thread = threading.Thread(target=stderr_reader, daemon=True)
        stderr_thread.start()
        progress_thread = threading.Thread(target=progress_loop, daemon=True)
        progress_thread.start()

        try:
            deadline = time.monotonic() + total_timeout_seconds
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    self._terminate_process(process, force=False)
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        self._terminate_process(process, force=True)
                    break
                try:
                    raw_line = stdout_queue.get(timeout=min(1.0, remaining))
                except queue.Empty:
                    continue
                if raw_line is None:
                    break
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    continue
                parse_json_line(payload)
        finally:
            done.set()
            stdout_thread.join(timeout=1)
            progress_thread.join(timeout=1)
            stderr_thread.join(timeout=1)
            with self._process_lock:
                cancel_requested = self._cancel_requested
                self._active_process = None
                self._cancel_requested = False

        return_code = process.wait()
        if timed_out:
            raise RuntimeError(f"Timed out after {self.timeout_seconds}s; task was force-stopped.")
        if cancel_requested:
            raise RuntimeError("Current task canceled.")
        if progress_error:
            eprint(f"progress notifier error: {progress_error}")
        return ProcessOutcome(return_code=return_code, stderr_text="".join(stderr_chunks).strip())

    def cancel_active_prompt(self) -> None:
        with self._process_lock:
            process = self._active_process
            self._cancel_requested = True
        if process is None or process.poll() is not None:
            return
        try:
            self._terminate_process(process, force=False)
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self._terminate_process(process, force=True)
            process.wait(timeout=5)

    def shutdown(self) -> None:
        self.cancel_active_prompt()


class AcpxBackend(ManagedBackend):
    def __init__(self, command: str, cwd: Path, timeout_seconds: int) -> None:
        super().__init__(timeout_seconds)
        self.command = shlex.split(command)
        self.cwd = cwd

    def _run_control(self, subcommand: list[str], timeout_seconds: int = 30) -> None:
        args = (
            self.command
            + [
                "--approve-all",
                "--format",
                "json",
                "--json-strict",
                "--timeout",
                str(timeout_seconds),
                "--cwd",
                str(self.cwd),
                "codex",
            ]
            + subcommand
        )
        try:
            result = subprocess.run(args, capture_output=True, text=True, timeout=timeout_seconds + 5)
        except subprocess.TimeoutExpired as err:
            raise RuntimeError(f"acpx control timed out after {timeout_seconds}s") from err
        if result.returncode == 0:
            return
        if result.returncode == 4 and "NO_SESSION" in result.stdout:
            return
        message = result.stderr.strip() or result.stdout.strip() or f"acpx control failed with code {result.returncode}"
        raise RuntimeError(message)

    def ensure_session_record(self, backend_session_name: str) -> None:
        self._run_control(["sessions", "ensure", "--name", backend_session_name], timeout_seconds=30)

    def prompt(
        self,
        backend_session_name: str,
        prompt_text: str,
        progress_callback: callable | None = None,
        text_callback: callable | None = None,
        progress_notice_seconds: int = 20,
        typing_interval_seconds: int = 4,
    ) -> BackendResult:
        self.ensure_session_record(backend_session_name)
        args = (
            self.command
            + [
                "--approve-all",
                "--format",
                "json",
                "--json-strict",
                "--timeout",
                str(self.timeout_seconds),
                "--cwd",
                str(self.cwd),
                "codex",
                "prompt",
                "-s",
                backend_session_name,
                prompt_text,
            ]
        )
        output_chunks: list[str] = []
        parsed_error: str | None = None

        def parse_json_line(payload: dict[str, object]) -> None:
            nonlocal parsed_error
            if "error" in payload:
                error = payload["error"]
                if not isinstance(error, dict):
                    return
                message = str(error.get("message", "unknown acpx error"))
                if message == "Resource not found":
                    return
                parsed_error = message
                return
            if payload.get("method") != "session/update":
                return
            params = payload.get("params", {})
            if not isinstance(params, dict):
                return
            update = params.get("update", {})
            if not isinstance(update, dict) or update.get("sessionUpdate") != "agent_message_chunk":
                return
            content = update.get("content", {})
            if not isinstance(content, dict) or content.get("type") != "text":
                return
            chunk = str(content.get("text", ""))
            if not chunk:
                return
            output_chunks.append(chunk)
            if text_callback is not None:
                try:
                    text_callback("".join(output_chunks))
                except Exception as err:
                    eprint(f"text streaming callback failed: {err}")

        outcome = self._run_json_command(
            args,
            total_timeout_seconds=self.timeout_seconds + 15,
            parse_json_line=parse_json_line,
            progress_callback=progress_callback,
            progress_notice_seconds=progress_notice_seconds,
            typing_interval_seconds=typing_interval_seconds,
        )
        if outcome.return_code != 0:
            message = parsed_error or outcome.stderr_text or f"acpx exited with code {outcome.return_code}"
            raise RuntimeError(message)
        if parsed_error:
            raise RuntimeError(parsed_error)
        return BackendResult(text="".join(output_chunks).strip(), session_id=backend_session_name)

    def close_session(self, backend_session_name: str) -> None:
        self._run_control(["sessions", "close", backend_session_name], timeout_seconds=30)


class CodexExecBackend(ManagedBackend):
    def __init__(self, command: str, workdir: Path, add_dirs: tuple[Path, ...], timeout_seconds: int) -> None:
        super().__init__(timeout_seconds)
        self.command = shlex.split(command)
        self.workdir = workdir
        self.add_dirs = add_dirs
        self.workdir.mkdir(parents=True, exist_ok=True)

    def _build_prompt(self, prompt_text: str) -> str:
        preamble = (
            "You are replying inside a Telegram private chat with the bot owner. "
            "Return only the assistant reply for the user. "
            "Do not send Telegram notifications, do not call tg-stage-notify, and do not use any "
            "external messaging tool unless the user explicitly asks you to send a message."
        )
        return f"{preamble}\n\nUser message:\n{prompt_text}"

    def _base_args(self) -> list[str]:
        args = [*self.command, "-C", str(self.workdir)]
        for add_dir in self.add_dirs:
            args.extend(["--add-dir", str(add_dir)])
        return args

    def _run_once(
        self,
        session_id: str | None,
        prompt_text: str,
        progress_callback: callable | None,
        text_callback: callable | None,
        progress_notice_seconds: int,
        typing_interval_seconds: int,
    ) -> BackendResult:
        prompt_body = self._build_prompt(prompt_text)
        args = self._base_args() + ["exec"]
        if session_id is not None:
            args.extend(
                [
                    "resume",
                    "--skip-git-repo-check",
                    "--dangerously-bypass-approvals-and-sandbox",
                    "--json",
                    session_id,
                    prompt_body,
                ]
            )
        else:
            args.extend(
                [
                    "--skip-git-repo-check",
                    "--dangerously-bypass-approvals-and-sandbox",
                    "--json",
                    prompt_body,
                ]
            )

        thread_id = session_id
        agent_messages: list[str] = []

        def parse_json_line(payload: dict[str, object]) -> None:
            nonlocal thread_id
            if payload.get("type") == "thread.started":
                raw_thread_id = payload.get("thread_id")
                thread_id = str(raw_thread_id) if raw_thread_id else thread_id
                return
            if payload.get("type") != "item.completed":
                return
            item = payload.get("item", {})
            if not isinstance(item, dict) or item.get("type") != "agent_message":
                return
            text = str(item.get("text", "")).strip()
            if not text:
                return
            agent_messages.append(text)
            if text_callback is not None:
                try:
                    text_callback("\n\n".join(agent_messages).strip())
                except Exception as err:
                    eprint(f"text streaming callback failed: {err}")

        outcome = self._run_json_command(
            args,
            total_timeout_seconds=self.timeout_seconds + 30,
            parse_json_line=parse_json_line,
            cwd=self.workdir,
            progress_callback=progress_callback,
            progress_notice_seconds=progress_notice_seconds,
            typing_interval_seconds=typing_interval_seconds,
        )
        if outcome.return_code != 0:
            message = outcome.stderr_text or f"codex exec exited with code {outcome.return_code}"
            raise RuntimeError(message)
        return BackendResult(text="\n\n".join(agent_messages).strip(), session_id=thread_id)

    def prompt(
        self,
        backend_session_name: str,
        prompt_text: str,
        progress_callback: callable | None = None,
        text_callback: callable | None = None,
        progress_notice_seconds: int = 20,
        typing_interval_seconds: int = 4,
    ) -> BackendResult:
        session_id = backend_session_name if is_thread_id(backend_session_name) else None
        try:
            return self._run_once(
                session_id=session_id,
                prompt_text=prompt_text,
                progress_callback=progress_callback,
                text_callback=text_callback,
                progress_notice_seconds=progress_notice_seconds,
                typing_interval_seconds=typing_interval_seconds,
            )
        except RuntimeError as err:
            message = str(err).lower()
            if session_id is not None and "session" in message and "not found" in message:
                eprint(f"codex session {session_id} not found, retrying with a fresh session")
                return self._run_once(
                    session_id=None,
                    prompt_text=prompt_text,
                    progress_callback=progress_callback,
                    text_callback=text_callback,
                    progress_notice_seconds=progress_notice_seconds,
                    typing_interval_seconds=typing_interval_seconds,
                )
            raise

    def close_session(self, backend_session_name: str) -> None:
        return None


class CodexAppServerBackend:
    def __init__(
        self,
        command: str,
        default_cwd: Path,
        startup_timeout_seconds: int,
        timeout_seconds: int,
        url: str | None = None,
        transport: AppServerTransportProtocol | None = None,
    ) -> None:
        self.command = command
        self.default_cwd = default_cwd
        self.startup_timeout_seconds = startup_timeout_seconds
        self.timeout_seconds = timeout_seconds
        self.transport = transport or CodexAppServerTransport(command, url, startup_timeout_seconds)
        self._active_turn_lock = threading.Lock()
        self._active_turn: tuple[str, str] | None = None

    def _thread_params(self) -> dict[str, Any]:
        return {
            "cwd": str(self.default_cwd),
            "approvalPolicy": "never",
            "sandbox": "danger-full-access",
            "serviceName": "linu-codex-bot",
            "developerInstructions": (
                "You are replying inside a Telegram private chat with the bot owner. "
                "Return only the assistant reply for the user. "
                "Do not send Telegram notifications, do not call tg-stage-notify, and do not use any "
                "external messaging tool unless the user explicitly asks you to send a message."
            ),
            "experimentalRawEvents": False,
            "persistExtendedHistory": True,
        }

    def _load_thread(self, backend_session_name: str) -> str:
        if is_thread_id(backend_session_name):
            try:
                result = self.transport.request(
                    "thread/resume",
                    {"threadId": backend_session_name, **self._thread_params()},
                    timeout_seconds=30,
                )
                return str(result["thread"]["id"])
            except RuntimeError as err:
                message = str(err).lower()
                if "not found" not in message:
                    raise
                eprint(f"app-server thread {backend_session_name} not found, starting a fresh thread")

        result = self.transport.request("thread/start", self._thread_params(), timeout_seconds=30)
        return str(result["thread"]["id"])

    def prompt(
        self,
        backend_session_name: str,
        prompt_text: str,
        progress_callback: callable | None = None,
        text_callback: callable | None = None,
        progress_notice_seconds: int = 20,
        typing_interval_seconds: int = 4,
    ) -> BackendResult:
        thread_id = self._load_thread(backend_session_name)
        result = self.transport.request(
            "turn/start",
            {
                "threadId": thread_id,
                "input": [{"type": "text", "text": prompt_text, "text_elements": []}],
            },
            timeout_seconds=30,
        )
        turn_id = str(result["turn"]["id"])
        with self._active_turn_lock:
            self._active_turn = (thread_id, turn_id)

        next_notice = time.monotonic() + progress_notice_seconds
        deadline = time.monotonic() + self.timeout_seconds
        item_phases: dict[str, str | None] = {}
        item_buffers: dict[str, str] = {}
        final_text = ""

        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.cancel_active_prompt()
                    raise RuntimeError(f"Timed out after {self.timeout_seconds}s; interrupt requested.")

                event = self.transport.next_notification(timeout_seconds=min(float(typing_interval_seconds), remaining))
                if event is None:
                    if progress_callback is not None:
                        progress_callback(time.monotonic() >= next_notice)
                    if time.monotonic() >= next_notice:
                        next_notice = time.monotonic() + progress_notice_seconds
                    continue

                if progress_callback is not None and time.monotonic() >= next_notice:
                    progress_callback(True)
                    next_notice = time.monotonic() + progress_notice_seconds

                if event.method == "item/started":
                    self._handle_item_started(event, thread_id, turn_id, item_phases, item_buffers)
                    continue
                if event.method == "item/agentMessage/delta":
                    final_text = self._handle_agent_delta(
                        event,
                        thread_id,
                        turn_id,
                        item_phases,
                        item_buffers,
                        current_text=final_text,
                    )
                    if final_text and text_callback is not None:
                        text_callback(final_text)
                    continue
                if event.method == "item/completed":
                    completed_text = self._handle_item_completed(event, thread_id, turn_id)
                    if completed_text is not None:
                        final_text = completed_text
                        if text_callback is not None:
                            text_callback(final_text)
                    continue
                if event.method != "turn/completed":
                    continue

                params = event.params
                if str(params.get("threadId")) != thread_id:
                    continue
                turn = params.get("turn", {})
                if not isinstance(turn, dict) or str(turn.get("id")) != turn_id:
                    continue

                status = str(turn.get("status", "failed"))
                if status == "completed":
                    return BackendResult(text=final_text.strip(), session_id=thread_id)
                if status == "interrupted":
                    raise RuntimeError("Current task canceled.")
                error = turn.get("error")
                if isinstance(error, dict):
                    message = error.get("message")
                    if message:
                        raise RuntimeError(str(message))
                raise RuntimeError(f"app-server turn ended with status {status}")
        finally:
            with self._active_turn_lock:
                if self._active_turn == (thread_id, turn_id):
                    self._active_turn = None

    def _handle_item_started(
        self,
        event: AppServerNotification,
        thread_id: str,
        turn_id: str,
        item_phases: dict[str, str | None],
        item_buffers: dict[str, str],
    ) -> None:
        params = event.params
        if str(params.get("threadId")) != thread_id or str(params.get("turnId")) != turn_id:
            return
        item = params.get("item", {})
        if not isinstance(item, dict) or item.get("type") != "agentMessage":
            return
        item_id = str(item.get("id", ""))
        item_phases[item_id] = item.get("phase")
        item_buffers[item_id] = str(item.get("text", ""))

    def _handle_agent_delta(
        self,
        event: AppServerNotification,
        thread_id: str,
        turn_id: str,
        item_phases: dict[str, str | None],
        item_buffers: dict[str, str],
        current_text: str,
    ) -> str:
        params = event.params
        if str(params.get("threadId")) != thread_id or str(params.get("turnId")) != turn_id:
            return current_text
        item_id = str(params.get("itemId", ""))
        phase = item_phases.get(item_id)
        if phase not in {None, "final_answer"}:
            return current_text
        delta = str(params.get("delta", ""))
        item_buffers[item_id] = item_buffers.get(item_id, "") + delta
        return item_buffers[item_id]

    def _handle_item_completed(
        self,
        event: AppServerNotification,
        thread_id: str,
        turn_id: str,
    ) -> str | None:
        params = event.params
        if str(params.get("threadId")) != thread_id or str(params.get("turnId")) != turn_id:
            return None
        item = params.get("item", {})
        if not isinstance(item, dict) or item.get("type") != "agentMessage":
            return None
        phase = item.get("phase")
        if phase not in {None, "final_answer"}:
            return None
        return str(item.get("text", "")).strip()

    def close_session(self, backend_session_name: str) -> None:
        if not is_thread_id(backend_session_name):
            return
        try:
            self.transport.request("thread/archive", {"threadId": backend_session_name}, timeout_seconds=15)
        except Exception as err:
            eprint(f"archive thread warning for {backend_session_name}: {err}")

    def cancel_active_prompt(self) -> None:
        with self._active_turn_lock:
            active_turn = self._active_turn
        if active_turn is None:
            return
        thread_id, turn_id = active_turn
        try:
            self.transport.request(
                "turn/interrupt",
                {"threadId": thread_id, "turnId": turn_id},
                timeout_seconds=10,
            )
        except Exception as err:
            eprint(f"app-server interrupt warning for {thread_id}/{turn_id}: {err}")

    def shutdown(self) -> None:
        self.cancel_active_prompt()
        self.transport.close()


def build_backend(config: Config) -> Backend:
    if config.backend_kind == "acpx":
        return AcpxBackend(config.acpx_command, config.default_cwd, config.acpx_timeout_seconds)
    if config.backend_kind == "codex-app-server":
        return CodexAppServerBackend(
            config.codex_command,
            config.default_cwd,
            config.codex_app_server_startup_timeout_seconds,
            config.codex_exec_timeout_seconds,
            url=config.codex_app_server_url,
        )
    return CodexExecBackend(
        config.codex_command,
        config.codex_exec_workdir,
        config.codex_exec_add_dirs,
        config.codex_exec_timeout_seconds,
    )
