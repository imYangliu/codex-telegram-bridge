from __future__ import annotations

import json
import os
import queue
import shlex
import signal
import socket
import subprocess
import threading
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from websockets.sync.client import connect

from .common import eprint

_ERROR_SENTINEL = object()


@dataclass
class AppServerNotification:
    method: str
    params: dict[str, Any]


class AppServerTransportProtocol(Protocol):
    def request(self, method: str, params: dict[str, Any], timeout_seconds: float) -> dict[str, Any]: ...

    def next_notification(self, timeout_seconds: float) -> AppServerNotification | None: ...

    def close(self) -> None: ...


@dataclass
class _PendingResponse:
    event: threading.Event
    result: dict[str, Any] | None = None
    error: str | None = None


class CodexAppServerTransport:
    def __init__(
        self,
        command: str,
        url: str | None,
        startup_timeout_seconds: int,
    ) -> None:
        self.command = shlex.split(command)
        self.url = url
        self.startup_timeout_seconds = startup_timeout_seconds

        self._state_lock = threading.RLock()
        self._send_lock = threading.Lock()
        self._startup_lock = threading.Lock()

        self._process: subprocess.Popen[str] | None = None
        self._receiver_thread: threading.Thread | None = None
        self._log_thread: threading.Thread | None = None
        self._ws = None
        self._started_url: str | None = None
        self._initialized = False
        self._receive_error: RuntimeError | None = None
        self._pending: dict[int, _PendingResponse] = {}
        self._next_request_id = 1
        self._notifications: queue.Queue[AppServerNotification | object] = queue.Queue()
        self._log_tail: deque[str] = deque(maxlen=20)

    def close(self) -> None:
        with self._state_lock:
            ws = self._ws
            self._ws = None
            process = self._process
            self._process = None
            self._initialized = False
            self._started_url = None
            self._receive_error = None
            pending = list(self._pending.values())
            self._pending.clear()
            self._notifications = queue.Queue()
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass
        for entry in pending:
            entry.error = "app-server transport closed"
            entry.event.set()
        if process is not None:
            self._terminate_process(process, force=False)
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._terminate_process(process, force=True)
                process.wait(timeout=5)

    def request(self, method: str, params: dict[str, Any], timeout_seconds: float) -> dict[str, Any]:
        self.ensure_started()
        return self._request_started(method, params, timeout_seconds)

    def _request_started(self, method: str, params: dict[str, Any], timeout_seconds: float) -> dict[str, Any]:
        response = _PendingResponse(event=threading.Event())
        with self._state_lock:
            if self._receive_error is not None:
                raise RuntimeError(str(self._receive_error))
            ws = self._ws
            if ws is None:
                raise RuntimeError("app-server websocket is unavailable")
            request_id = self._next_request_id
            self._next_request_id += 1
            self._pending[request_id] = response

        payload = {"id": request_id, "method": method, "params": params}
        try:
            with self._send_lock:
                ws.send(json.dumps(payload, ensure_ascii=False))
        except Exception as err:
            with self._state_lock:
                self._pending.pop(request_id, None)
            self._mark_broken(RuntimeError(f"app-server send failed: {err}"))
            raise RuntimeError(f"app-server send failed: {err}") from err

        if not response.event.wait(timeout=timeout_seconds):
            with self._state_lock:
                self._pending.pop(request_id, None)
            raise RuntimeError(f"app-server request timed out: {method}")
        if response.error is not None:
            raise RuntimeError(response.error)
        return response.result or {}

    def next_notification(self, timeout_seconds: float) -> AppServerNotification | None:
        self.ensure_started()
        if self._receive_error is not None:
            raise RuntimeError(str(self._receive_error))
        try:
            item = self._notifications.get(timeout=timeout_seconds)
        except queue.Empty:
            if self._receive_error is not None:
                raise RuntimeError(str(self._receive_error))
            return None
        if item is _ERROR_SENTINEL:
            raise RuntimeError(str(self._receive_error or "app-server receiver stopped"))
        return item if isinstance(item, AppServerNotification) else None

    def ensure_started(self) -> None:
        if self._healthy():
            return

        with self._startup_lock:
            if self._healthy():
                return
            self.close()

            started_url = self.url
            if started_url is None:
                started_url = self._start_managed_process()

            ws = self._connect(started_url)
            with self._state_lock:
                self._ws = ws
                self._started_url = started_url
                self._initialized = False
                self._receive_error = None
                self._notifications = queue.Queue()
                receiver = threading.Thread(target=self._receive_loop, daemon=True, name="codex-app-server-recv")
                self._receiver_thread = receiver
                receiver.start()

            self._request_started(
                "initialize",
                {
                    "clientInfo": {
                        "name": "linu-codex-bot",
                        "title": "Linu Codex Telegram Bot",
                        "version": "0.2.0",
                    },
                    "capabilities": {"experimentalApi": True},
                },
                timeout_seconds=15,
            )
            with self._state_lock:
                self._initialized = True

    def _healthy(self) -> bool:
        with self._state_lock:
            if self._receive_error is not None:
                return False
            if self._ws is None:
                return False
            if self._process is not None and self._process.poll() is not None:
                return False
            return self._initialized

    def _start_managed_process(self) -> str:
        port = self._allocate_port()
        url = f"ws://127.0.0.1:{port}"
        args = [*self.command, "app-server", "--listen", url]
        process = subprocess.Popen(
            args,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        self._process = process
        self._log_thread = threading.Thread(target=self._log_output_loop, args=(process,), daemon=True, name="codex-app-server-log")
        self._log_thread.start()
        return url

    def _connect(self, url: str):
        deadline = time.monotonic() + self.startup_timeout_seconds
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            process = self._process
            if process is not None and process.poll() is not None:
                tail = "\n".join(self._log_tail).strip()
                message = f"codex app-server exited with code {process.returncode}"
                if tail:
                    message = f"{message}\n{tail}"
                raise RuntimeError(message)
            try:
                return connect(url, open_timeout=1, max_size=None)
            except Exception as err:
                last_error = err
                time.sleep(0.1)
        raise RuntimeError(f"failed to connect to codex app-server at {url}: {last_error}")

    def _receive_loop(self) -> None:
        try:
            while True:
                ws = self._ws
                if ws is None:
                    return
                raw_message = ws.recv()
                payload = json.loads(raw_message)
                self._handle_incoming(payload)
        except Exception as err:
            self._mark_broken(RuntimeError(f"app-server receiver stopped: {err}"))

    def _handle_incoming(self, payload: dict[str, Any]) -> None:
        request_id = payload.get("id")
        if request_id is not None and ("result" in payload or "error" in payload):
            pending: _PendingResponse | None
            with self._state_lock:
                pending = self._pending.pop(int(request_id), None)
            if pending is None:
                return
            if "error" in payload:
                error = payload["error"]
                if isinstance(error, dict):
                    message = str(error.get("message", "app-server request failed"))
                else:
                    message = str(error)
                pending.error = message
            else:
                result = payload.get("result")
                pending.result = result if isinstance(result, dict) else {}
            pending.event.set()
            return

        method = str(payload.get("method", ""))
        params = payload.get("params")
        if request_id is not None and method:
            self._handle_server_request(int(request_id), method, params if isinstance(params, dict) else {})
            return
        if method:
            self._notifications.put(
                AppServerNotification(method=method, params=params if isinstance(params, dict) else {})
            )

    def _handle_server_request(self, request_id: int, method: str, params: dict[str, Any]) -> None:
        del params
        response = {
            "id": request_id,
            "error": {
                "code": -32000,
                "message": f"unsupported app-server request: {method}",
            },
        }
        with self._send_lock:
            ws = self._ws
            if ws is None:
                return
            try:
                ws.send(json.dumps(response, ensure_ascii=False))
            except Exception as err:
                self._mark_broken(RuntimeError(f"app-server request response failed: {err}"))

    def _mark_broken(self, err: RuntimeError) -> None:
        with self._state_lock:
            if self._receive_error is not None:
                return
            self._receive_error = err
            pending = list(self._pending.values())
            self._pending.clear()
        for entry in pending:
            entry.error = str(err)
            entry.event.set()
        self._notifications.put(_ERROR_SENTINEL)

    def _log_output_loop(self, process: subprocess.Popen[str]) -> None:
        if process.stdout is None:
            return
        for line in process.stdout:
            text = line.rstrip()
            if not text:
                continue
            self._log_tail.append(text)
            if "listening on:" in text or "error" in text.lower():
                eprint(f"codex app-server: {text}")

    def _allocate_port(self) -> int:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])
        finally:
            sock.close()

    def _terminate_process(self, process: subprocess.Popen[str], force: bool) -> None:
        try:
            if process.poll() is not None:
                return
            sig = signal.SIGKILL if force else signal.SIGTERM
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            return
