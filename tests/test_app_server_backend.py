from __future__ import annotations

import queue
import threading
import unittest
from pathlib import Path

from linu_codex_bot.app_server import AppServerNotification
from linu_codex_bot.backends import CodexAppServerBackend


THREAD_ID = "123e4567-e89b-12d3-a456-426614174000"
TURN_ID = "223e4567-e89b-12d3-a456-426614174000"
MISSING_THREAD_ID = "323e4567-e89b-12d3-a456-426614174000"


class FakeTransport:
    def __init__(self) -> None:
        self.requests: list[tuple[str, dict[str, object]]] = []
        self.notifications: queue.Queue[AppServerNotification] = queue.Queue()
        self.resume_error: str | None = None
        self.thread_id = THREAD_ID
        self.turn_id = TURN_ID

    def request(self, method: str, params: dict[str, object], timeout_seconds: float) -> dict[str, object]:
        del timeout_seconds
        self.requests.append((method, params))
        if method == "thread/resume":
            if self.resume_error is not None:
                raise RuntimeError(self.resume_error)
            return {"thread": {"id": self.thread_id}}
        if method == "thread/start":
            return {"thread": {"id": self.thread_id}}
        if method == "turn/start":
            return {"turn": {"id": self.turn_id, "status": "inProgress", "error": None, "items": []}}
        if method == "turn/interrupt":
            self.notifications.put(
                AppServerNotification(
                    method="turn/completed",
                    params={
                        "threadId": self.thread_id,
                        "turn": {"id": self.turn_id, "status": "interrupted", "error": None, "items": []},
                    },
                )
            )
            return {}
        if method == "thread/archive":
            return {}
        raise AssertionError(f"unexpected request: {method}")

    def next_notification(self, timeout_seconds: float) -> AppServerNotification | None:
        try:
            return self.notifications.get(timeout=timeout_seconds)
        except queue.Empty:
            return None

    def close(self) -> None:
        return None


def make_backend(transport: FakeTransport) -> CodexAppServerBackend:
    return CodexAppServerBackend(
        command="/usr/local/bin/codex",
        default_cwd=Path("/root"),
        startup_timeout_seconds=5,
        timeout_seconds=30,
        transport=transport,
    )


class CodexAppServerBackendTests(unittest.TestCase):
    def test_prompt_streams_final_answer_from_notifications(self) -> None:
        transport = FakeTransport()
        transport.notifications.put(
            AppServerNotification(
                method="item/started",
                params={
                    "threadId": THREAD_ID,
                    "turnId": TURN_ID,
                    "item": {"type": "agentMessage", "id": "msg-1", "text": "", "phase": "final_answer"},
                },
            )
        )
        transport.notifications.put(
            AppServerNotification(
                method="item/agentMessage/delta",
                params={"threadId": THREAD_ID, "turnId": TURN_ID, "itemId": "msg-1", "delta": "Hel"},
            )
        )
        transport.notifications.put(
            AppServerNotification(
                method="item/agentMessage/delta",
                params={"threadId": THREAD_ID, "turnId": TURN_ID, "itemId": "msg-1", "delta": "lo"},
            )
        )
        transport.notifications.put(
            AppServerNotification(
                method="item/completed",
                params={
                    "threadId": THREAD_ID,
                    "turnId": TURN_ID,
                    "item": {"type": "agentMessage", "id": "msg-1", "text": "Hello", "phase": "final_answer"},
                },
            )
        )
        transport.notifications.put(
            AppServerNotification(
                method="turn/completed",
                params={
                    "threadId": THREAD_ID,
                    "turn": {"id": TURN_ID, "status": "completed", "error": None, "items": []},
                },
            )
        )

        streamed: list[str] = []
        result = make_backend(transport).prompt("pending-main", "Hello", text_callback=streamed.append)

        self.assertEqual(result.text, "Hello")
        self.assertEqual(result.session_id, THREAD_ID)
        self.assertIn("Hel", streamed)
        self.assertIn("Hello", streamed)
        self.assertEqual(transport.requests[0][0], "thread/start")
        self.assertEqual(transport.requests[1][0], "turn/start")

    def test_missing_resumed_thread_falls_back_to_thread_start(self) -> None:
        transport = FakeTransport()
        transport.resume_error = "thread not found"
        transport.notifications.put(
            AppServerNotification(
                method="turn/completed",
                params={
                    "threadId": THREAD_ID,
                    "turn": {"id": TURN_ID, "status": "completed", "error": None, "items": []},
                },
            )
        )

        result = make_backend(transport).prompt(MISSING_THREAD_ID, "hello")

        self.assertEqual(result.session_id, THREAD_ID)
        self.assertEqual([method for method, _params in transport.requests[:3]], ["thread/resume", "thread/start", "turn/start"])

    def test_cancel_active_prompt_uses_turn_interrupt(self) -> None:
        transport = FakeTransport()
        transport.notifications.put(
            AppServerNotification(
                method="item/started",
                params={
                    "threadId": THREAD_ID,
                    "turnId": TURN_ID,
                    "item": {"type": "reasoning", "id": "reason-1", "summary": [], "content": []},
                },
            )
        )
        backend = make_backend(transport)
        outcome: dict[str, str] = {}

        def run_prompt() -> None:
            try:
                backend.prompt(THREAD_ID, "Please think first")
            except RuntimeError as err:
                outcome["error"] = str(err)

        thread = threading.Thread(target=run_prompt)
        thread.start()

        for _ in range(50):
            with backend._active_turn_lock:
                if backend._active_turn is not None:
                    break
            thread.join(timeout=0.02)
        backend.cancel_active_prompt()
        thread.join(timeout=2)

        self.assertFalse(thread.is_alive())
        self.assertEqual(outcome.get("error"), "Current task canceled.")
        self.assertIn("turn/interrupt", [method for method, _params in transport.requests])


if __name__ == "__main__":
    unittest.main()
