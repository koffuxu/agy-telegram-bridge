#!/usr/bin/env python3
"""Unit tests for agy-telegram-bridge (Python 3.9+ stdlib only)."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional
import unittest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import bridge  # noqa: E402


class FakeTelegram:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.messages: List[str] = []
        self.progress_msgs: List[Dict[str, Any]] = []
        self._next_id = 100

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        pass

    def send_message(self, chat_id: int, text: str, format_markdown: bool = True) -> None:
        with self.lock:
            self.messages.append(text)

    def send_message_returning_id(self, chat_id: int, text: str) -> Optional[int]:
        with self.lock:
            self._next_id += 1
            mid = self._next_id
            self.progress_msgs.append({"id": mid, "edits": [text]})
            return mid

    def edit_message_text(self, chat_id: int, message_id: int, text: str) -> bool:
        with self.lock:
            for item in self.progress_msgs:
                if item["id"] == message_id:
                    item["edits"].append(text)
                    return True
            return False


def make_fake_agy(tmpdir: Path, mode: str, child_pid_file: Optional[Path] = None) -> Path:
    script = tmpdir / f"fake_agy_{mode}.py"
    code = f"""#!/usr/bin/env python3
import json, os, subprocess, time

mode = {mode!r}
child_pid_file = {str(child_pid_file) if child_pid_file else ""!r}

print(json.dumps({{"event": "init", "init": {{"cwd": os.getcwd(), "model": "test-model"}}}}), flush=True)

if mode == "streaming_success":
    conv = "conv-stream-123"
    for i in range(4):
        time.sleep(0.55)
        print(json.dumps({{"event": "step_update", "step_update": {{
            "conversation_id": conv,
            "step_index": i + 1,
            "state": "DONE",
            "step_type": "tool",
            "tool_name": "run_command",
            "tool_info": {{"name": "run_command", "parameters": {{"toolSummary": f"step {{i+1}}"}}}}
        }}}}), flush=True)
    print(json.dumps({{"event": "result", "result": {{
        "conversation_id": conv,
        "status": "SUCCESS",
        "response": "All streaming steps succeeded!",
        "duration_seconds": 2.3
    }}}}), flush=True)
elif mode == "idle_timeout":
    p = subprocess.Popen(["sleep", "60"])
    if child_pid_file:
        with open(child_pid_file, "w") as f:
            f.write(str(p.pid))
    print(json.dumps({{"event": "step_update", "step_update": {{
        "conversation_id": "conv-idle-456",
        "step_index": 1,
        "state": "ACTIVE",
        "step_type": "tool",
        "tool_name": "run_command"
    }}}}), flush=True)
    time.sleep(60)
elif mode == "max_timeout":
    p = subprocess.Popen(["sleep", "60"])
    if child_pid_file:
        with open(child_pid_file, "w") as f:
            f.write(str(p.pid))
    i = 0
    while True:
        time.sleep(0.4)
        i += 1
        print(json.dumps({{"event": "step_update", "step_update": {{
            "conversation_id": "conv-max-789",
            "step_index": i,
            "state": "ACTIVE",
            "step_type": "agent_response"
        }}}}), flush=True)
elif mode == "cancel":
    print(json.dumps({{"event": "step_update", "step_update": {{
        "conversation_id": "conv-cancel-999",
        "step_index": 1,
        "state": "ACTIVE",
        "step_type": "tool",
        "tool_name": "read_file"
    }}}}), flush=True)
    time.sleep(60)
"""
    script.write_text(code, encoding="utf-8")
    script.chmod(0o755)
    return script


def is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class BridgeTests(unittest.TestCase):
    def setUp(self) -> None:
        self._orig_state_file = bridge.STATE_FILE
        self._orig_env = dict(os.environ)

    def tearDown(self) -> None:
        bridge.STATE_FILE = self._orig_state_file
        os.environ.clear()
        os.environ.update(self._orig_env)

    def test_markdown_to_telegram_html(self) -> None:
        sample = (
            "# Heading Title\n\n"
            "> Quote line with foo_bar_baz\n\n"
            "Check `inline_var` and **bold** and *italic* and ~~old~~.\n"
            "Visit [docs](https://example.com/docs?a=1&b=2) or [bad](javascript:alert(1)).\n\n"
            "```python\n"
            "def hello_world():\n"
            "    return '<ok>'\n"
            "```\n"
        )
        chunks = bridge.markdown_to_telegram_html_chunks(sample, limit=3800)
        self.assertEqual(len(chunks), 1)
        html_out, _ = chunks[0]
        self.assertIn("<b>Heading Title</b>", html_out)
        self.assertIn("<blockquote>Quote line with foo_bar_baz</blockquote>", html_out)
        self.assertIn("<code>inline_var</code>", html_out)
        self.assertIn("<b>bold</b>", html_out)
        self.assertIn("<i>italic</i>", html_out)
        self.assertIn("<s>old</s>", html_out)
        self.assertIn('<a href="https://example.com/docs?a=1&amp;b=2">docs</a>', html_out)
        self.assertNotIn("javascript:", html_out)
        self.assertIn('<pre><code class="language-python">', html_out)
        self.assertIn("&lt;ok&gt;", html_out)

        long_text = "\n\n".join([f"Paragraph {i}: " + ("x" * 100) for i in range(20)])
        split_chunks = bridge.markdown_to_telegram_html_chunks(long_text, limit=300)
        self.assertGreater(len(split_chunks), 3)
        for h_chunk, _ in split_chunks:
            self.assertLessEqual(len(h_chunk), 300)

    def test_timeout_resolution_and_formatting(self) -> None:
        os.environ.pop("AGY_IDLE_TIMEOUT_SECONDS", None)
        os.environ.pop("AGY_MAX_TIMEOUT_SECONDS", None)
        os.environ.pop("AGY_TIMEOUT_SECONDS", None)
        self.assertEqual(bridge.resolve_timeouts({}), (600, 5400))

        os.environ["AGY_TIMEOUT_SECONDS"] = "1800"
        self.assertEqual(bridge.resolve_timeouts({}), (600, 1800))

        os.environ["AGY_MAX_TIMEOUT_SECONDS"] = "3600"
        os.environ["AGY_IDLE_TIMEOUT_SECONDS"] = "300"
        self.assertEqual(bridge.resolve_timeouts({}), (300, 3600))

        self.assertEqual(
            bridge.resolve_timeouts({"idle_timeout_seconds": 120, "max_timeout_seconds": 0}),
            (120, 0),
        )
        self.assertEqual(bridge.format_duration(0, zero_as_unlimited=True), "Unlimited")
        self.assertEqual(bridge.format_duration(45), "45s")
        self.assertEqual(bridge.format_duration(125), "2m 5s")
        self.assertEqual(bridge.format_duration(3660), "1h 1m")

    def test_streaming_success_beyond_idle_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            fake_agy = make_fake_agy(tmp, "streaming_success")
            os.environ["AGY_BIN"] = str(fake_agy)
            os.environ["AGY_PROGRESS_DELAY_SECONDS"] = "1"
            os.environ["AGY_PROGRESS_INTERVAL_SECONDS"] = "1"

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "",
                "workspace": str(tmp),
                "idle_timeout_seconds": 1,
                "max_timeout_seconds": 10,
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)
            runner.run_prompt(1, "test streaming")

            self.assertEqual(state["conversation_id"], "conv-stream-123")
            self.assertTrue(any("All streaming steps succeeded!" in m for m in tg.messages))
            self.assertEqual(len(tg.progress_msgs), 1)
            self.assertGreaterEqual(len(tg.progress_msgs[0]["edits"]), 2)
            self.assertIn("Task completed", tg.progress_msgs[0]["edits"][-1])

    def test_idle_timeout_and_process_group_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            pid_file = tmp / "child_idle.pid"
            fake_agy = make_fake_agy(tmp, "idle_timeout", pid_file)
            os.environ["AGY_BIN"] = str(fake_agy)

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "",
                "workspace": str(tmp),
                "idle_timeout_seconds": 2,
                "max_timeout_seconds": 30,
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)
            runner.run_prompt(1, "test idle")

            self.assertEqual(state["conversation_id"], "conv-idle-456")
            self.assertTrue(any("Idle timeout" in m for m in tg.messages))
            child_pid = int(pid_file.read_text(encoding="utf-8").strip())
            time.sleep(0.3)
            self.assertFalse(is_pid_alive(child_pid))

    def test_max_timeout_and_process_group_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            pid_file = tmp / "child_max.pid"
            fake_agy = make_fake_agy(tmp, "max_timeout", pid_file)
            os.environ["AGY_BIN"] = str(fake_agy)

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "",
                "workspace": str(tmp),
                "idle_timeout_seconds": 10,
                "max_timeout_seconds": 2,
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)
            runner.run_prompt(1, "test max")

            self.assertEqual(state["conversation_id"], "conv-max-789")
            self.assertTrue(any("Max duration timeout" in m for m in tg.messages))
            child_pid = int(pid_file.read_text(encoding="utf-8").strip())
            time.sleep(0.3)
            self.assertFalse(is_pid_alive(child_pid))

    def test_cancel_graceful_abort(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            fake_agy = make_fake_agy(tmp, "cancel")
            os.environ["AGY_BIN"] = str(fake_agy)

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "",
                "workspace": str(tmp),
                "idle_timeout_seconds": 30,
                "max_timeout_seconds": 60,
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)
            t = threading.Thread(target=runner.run_prompt, args=(1, "test cancel"), daemon=True)
            t.start()
            time.sleep(0.6)
            self.assertTrue(runner.cancel())
            t.join(timeout=8)

            self.assertFalse(t.is_alive())
            self.assertEqual(state["conversation_id"], "conv-cancel-999")
            self.assertTrue(any("Cancelled by user" in m for m in tg.messages))

    def test_slash_commands(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            subdir = tmp / "proj"
            subdir.mkdir()

            tg = FakeTelegram()
            state: Dict[str, Any] = {"conversation_id": "abc-123", "workspace": str(tmp)}
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)

            self.assertTrue(bridge.handle_command("/timeout", 1, tg, runner, state, lock))
            self.assertTrue(bridge.handle_command("/timeout idle 300", 1, tg, runner, state, lock))
            self.assertEqual(state["idle_timeout_seconds"], 300)
            self.assertTrue(bridge.handle_command("/timeout max 0", 1, tg, runner, state, lock))
            self.assertEqual(state["max_timeout_seconds"], 0)
            self.assertTrue(bridge.handle_command("/timeout 7200", 1, tg, runner, state, lock))
            self.assertEqual(state["max_timeout_seconds"], 7200)
            self.assertTrue(bridge.handle_command("/status", 1, tg, runner, state, lock))
            self.assertIn("Timeouts: idle 5m / max 2h", tg.messages[-1])
            self.assertTrue(bridge.handle_command("/timeout reset", 1, tg, runner, state, lock))
            self.assertNotIn("idle_timeout_seconds", state)
            self.assertNotIn("max_timeout_seconds", state)
            self.assertTrue(bridge.handle_command("/timeout badarg", 1, tg, runner, state, lock))
            self.assertIn("Invalid arguments", tg.messages[-1])

            self.assertTrue(bridge.handle_command(f"/cd {subdir}", 1, tg, runner, state, lock))
            self.assertEqual(state["workspace"], str(subdir.resolve()))
            self.assertTrue(bridge.handle_command("/use custom-conv-id", 1, tg, runner, state, lock))
            self.assertEqual(state["conversation_id"], "custom-conv-id")
            self.assertTrue(bridge.handle_command("/new", 1, tg, runner, state, lock))
            self.assertEqual(state["conversation_id"], "")

    def test_cli_check_mode(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            fake_agy = tmp / "agy"
            fake_agy.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            fake_agy.chmod(0o755)

            env_file = tmp / ".env"
            secret_token = "999999999:AAFakeSecretTokenForUnitTestOnly12345"
            env_file.write_text(
                f"TELEGRAM_BOT_TOKEN={secret_token}\n"
                "TELEGRAM_ALLOWED_USER_IDS=123456\n"
                f"AGY_BIN={fake_agy}\n"
                f"AGY_DEFAULT_WORKSPACE={tmp}\n",
                encoding="utf-8",
            )

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = bridge.main(["--env-file", str(env_file), "--data-dir", str(tmp / "data"), "--check"])
            output = buf.getvalue()
            self.assertEqual(rc, 0)
            self.assertIn("Check PASSED.", output)
            self.assertNotIn(secret_token, output)

            bad_env = tmp / "bad.env"
            bad_env.write_text("TELEGRAM_BOT_TOKEN=YOUR_BOT_TOKEN_HERE\n", encoding="utf-8")
            os.environ.pop("TELEGRAM_BOT_TOKEN", None)
            os.environ.pop("TELEGRAM_ALLOWED_USER_IDS", None)
            buf_bad = io.StringIO()
            with redirect_stdout(buf_bad):
                rc_bad = bridge.main(["--env-file", str(bad_env), "--data-dir", str(tmp / "data2"), "--check"])
            self.assertEqual(rc_bad, 1)
            self.assertIn("Check FAILED:", buf_bad.getvalue())


if __name__ == "__main__":
    unittest.main()
