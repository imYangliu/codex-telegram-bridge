from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path

from linu_codex_bot.app import PromptJob, TelegramCodexBot
from linu_codex_bot.config import Config


CHAT_ID = "1000000001"
UPDATED_THREAD_ID = "123e4567-e89b-12d3-a456-426614174000"


class FakeClient:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str]] = []
        self.chat_actions: list[tuple[str, str]] = []
        self.deleted_messages: list[tuple[str, int]] = []
        self._next_message_id = 1
        self._lock = threading.Lock()

    def send_message(self, chat_id: str, text: str) -> list[int]:
        with self._lock:
            self.messages.append((chat_id, text))
            message_id = self._next_message_id
            self._next_message_id += 1
            return [message_id]

    def edit_message(self, chat_id: str, message_id: int, text: str) -> int:
        with self._lock:
            self.messages.append((chat_id, f"[edit:{message_id}] {text}"))
            return message_id

    def delete_message(self, chat_id: str, message_id: int) -> None:
        with self._lock:
            self.deleted_messages.append((chat_id, message_id))
        return None

    def send_chat_action(self, chat_id: str, action: str = "typing") -> None:
        with self._lock:
            self.chat_actions.append((chat_id, action))

    def set_commands(self, commands: list[dict[str, str]]) -> None:
        return None

    def set_description(self, description: str) -> None:
        return None

    def set_short_description(self, short_description: str) -> None:
        return None


class DummyDriver:
    def __init__(self) -> None:
        self.cancel_calls = 0

    def prompt(self, *args, **kwargs):  # pragma: no cover
        raise AssertionError("RecordingBot.handle_prompt should be used in tests.")

    def close_session(self, backend_session_name: str) -> None:
        return None

    def cancel_active_prompt(self) -> None:
        self.cancel_calls += 1

    def shutdown(self) -> None:
        return None


class CancelingDriver(DummyDriver):
    def prompt(self, *args, **kwargs):
        raise RuntimeError("Current task canceled.")


class RecordingBot(TelegramCodexBot):
    def __init__(self, config: Config) -> None:
        super().__init__(config)
        self.client = FakeClient()
        self.driver = DummyDriver()
        self.first_started = threading.Event()
        self.release_first = threading.Event()
        self.second_started = threading.Event()
        self.handled: list[dict[str, str]] = []

    def handle_prompt(
        self,
        chat_id: str,
        text: str,
        session_name: str | None = None,
        backend_session_name: str | None = None,
        job: PromptJob | None = None,
    ) -> None:
        del job
        self.handled.append(
            {
                "chat_id": chat_id,
                "text": text,
                "session_name": session_name or "",
                "backend_session_name": backend_session_name or "",
            }
        )
        if len(self.handled) == 1:
            self.first_started.set()
            while not self.release_first.wait(0.05):
                if self.stop_event.is_set():
                    return
            return
        if len(self.handled) == 2:
            self.second_started.set()


class QueueBehaviorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.bot = RecordingBot(self._make_config(Path(self.tempdir.name)))
        self.addCleanup(self._cleanup_bot)

    def _cleanup_bot(self) -> None:
        self.bot.release_first.set()
        self.bot.shutdown()
        self.bot.state.close()

    def _make_config(self, root: Path) -> Config:
        return Config(
            telegram_token="test-token",
            telegram_proxy_url=None,
            allowed_chat_id=CHAT_ID,
            state_db_path=root / "state.sqlite",
            default_session_name="main",
            backend_kind="codex-exec",
            default_cwd=root,
            acpx_command="acpx",
            acpx_timeout_seconds=30,
            codex_command="codex",
            codex_app_server_url=None,
            codex_app_server_startup_timeout_seconds=5,
            codex_exec_workdir=root / "workdir",
            codex_exec_add_dirs=(root,),
            codex_exec_timeout_seconds=30,
            poll_timeout_seconds=1,
            typing_interval_seconds=1,
            progress_notice_seconds=5,
            stream_edit_interval_seconds=0.4,
            bot_description="test",
            bot_short_description="test",
        )

    def _message_update(self, update_id: int, text: str) -> dict[str, object]:
        return {
            "update_id": update_id,
            "message": {
                "chat": {"id": CHAT_ID},
                "from": {"id": CHAT_ID},
                "text": text,
            },
        }

    def _wait_until(self, predicate, timeout: float = 2.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        self.fail("timed out waiting for condition")

    def test_follow_up_messages_queue_and_run_serially(self) -> None:
        self.assertTrue(self.bot.handle_update(self._message_update(1, "hello")))
        self.assertTrue(self.bot.first_started.wait(timeout=1))

        self.assertTrue(self.bot.handle_update(self._message_update(2, "still busy?")))
        self.assertEqual(self.bot._queued_count(), 1)
        self.assertIn("queued", self.bot.client.messages[-1][1])

        self.bot.release_first.set()
        self.assertTrue(self.bot.second_started.wait(timeout=1))
        self._wait_until(lambda: self.bot._get_active_prompt() is None and self.bot._queued_count() == 0)

        self.assertEqual([entry["text"] for entry in self.bot.handled], ["hello", "still busy?"])

    def test_status_reports_pending_queue_head(self) -> None:
        self.assertTrue(self.bot.handle_update(self._message_update(1, "hello")))
        self.assertTrue(self.bot.first_started.wait(timeout=1))
        self.assertTrue(self.bot.handle_update(self._message_update(2, "second message")))

        status = self.bot._status_message(CHAT_ID)
        self.assertIn("Status: running", status)
        self.assertIn("Queued: 1", status)
        self.assertIn("Next: `second message`", status)

    def test_queued_prompt_uses_latest_backend_session(self) -> None:
        self.assertTrue(self.bot.handle_update(self._message_update(1, "first")))
        self.assertTrue(self.bot.first_started.wait(timeout=1))
        self.assertTrue(self.bot.handle_update(self._message_update(2, "second")))

        self.bot.state.set_session_backend(CHAT_ID, "main", self.bot.config.backend_kind, UPDATED_THREAD_ID)
        self.bot.release_first.set()
        self.assertTrue(self.bot.second_started.wait(timeout=1))
        self._wait_until(lambda: self.bot._get_active_prompt() is None and self.bot._queued_count() == 0)

        self.assertEqual(self.bot.handled[1]["backend_session_name"], UPDATED_THREAD_ID)

    def test_cancel_mentions_remaining_queue(self) -> None:
        self.assertTrue(self.bot.handle_update(self._message_update(1, "first")))
        self.assertTrue(self.bot.first_started.wait(timeout=1))
        self.assertTrue(self.bot.handle_update(self._message_update(2, "second")))

        self.bot.handle_command(CHAT_ID, "cancel", "")

        self.assertEqual(self.bot.driver.cancel_calls, 1)
        self.assertIn("1 queued message(s) will continue after this task ends.", self.bot.client.messages[-1][1])

    def test_steer_cancels_active_prompt_and_jumps_queue(self) -> None:
        self.assertTrue(self.bot.handle_update(self._message_update(1, "first")))
        self.assertTrue(self.bot.first_started.wait(timeout=1))
        self.assertTrue(self.bot.handle_update(self._message_update(2, "second")))

        self.bot.handle_command(CHAT_ID, "steer", "new direction")

        self.assertEqual(self.bot.driver.cancel_calls, 1)
        self.assertEqual(self.bot._queued_count(), 2)
        self.assertIn("Requested interruption of the current task in session `main`", self.bot.client.messages[-1][1])
        self.assertEqual(self.bot.handled[0]["text"], "first")

        self.bot.release_first.set()
        self.assertTrue(self.bot.second_started.wait(timeout=1))
        self._wait_until(lambda: self.bot._get_active_prompt() is None and self.bot._queued_count() == 0)

        self.assertEqual([entry["text"] for entry in self.bot.handled], ["first", "new direction", "second"])


class CancelNoticeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.bot = TelegramCodexBot(self._make_config(Path(self.tempdir.name)))
        self.bot.client = FakeClient()
        self.bot.driver = CancelingDriver()
        self.addCleanup(self.bot.state.close)

    def _make_config(self, root: Path) -> Config:
        return Config(
            telegram_token="test-token",
            telegram_proxy_url=None,
            allowed_chat_id=CHAT_ID,
            state_db_path=root / "state.sqlite",
            default_session_name="main",
            backend_kind="codex-exec",
            default_cwd=root,
            acpx_command="acpx",
            acpx_timeout_seconds=30,
            codex_command="codex",
            codex_app_server_url=None,
            codex_app_server_startup_timeout_seconds=5,
            codex_exec_workdir=root / "workdir",
            codex_exec_add_dirs=(root,),
            codex_exec_timeout_seconds=30,
            poll_timeout_seconds=1,
            typing_interval_seconds=1,
            progress_notice_seconds=5,
            stream_edit_interval_seconds=0.4,
            bot_description="test",
            bot_short_description="test",
        )

    def test_intentional_cancel_does_not_emit_failure_message(self) -> None:
        job = PromptJob(
            chat_id=CHAT_ID,
            session_name="main",
            backend_session_name="pending-main",
            prompt_text="test",
            started_at=time.monotonic(),
            cancel_requested=True,
        )

        self.bot.handle_prompt(CHAT_ID, "test", session_name="main", backend_session_name="pending-main", job=job)

        self.assertEqual([text for _chat_id, text in self.bot.client.messages], ["Thinking..."])
        self.assertEqual(len(self.bot.client.deleted_messages), 1)


if __name__ == "__main__":
    unittest.main()
