#!/usr/bin/env python3
"""Unit tests for agy-telegram-bridge (Python 3.9+ stdlib only)."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional
import unittest
from unittest.mock import patch
import urllib.error

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

import bridge  # noqa: E402


class FakeTelegram:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.messages: List[str] = []
        self.markups: List[Optional[Dict[str, Any]]] = []
        self.edited_panels: List[Dict[str, Any]] = []
        self.callback_answers: List[Dict[str, Any]] = []
        self.progress_msgs: List[Dict[str, Any]] = []
        self._next_id = 100

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        pass

    def send_message(
        self,
        chat_id: int,
        text: str,
        format_markdown: bool = True,
        reply_markup: Optional[Dict[str, Any]] = None,
    ) -> None:
        with self.lock:
            self.messages.append(text)
            self.markups.append(reply_markup)

    def edit_message_markup(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        reply_markup: Optional[Dict[str, Any]] = None,
        format_markdown: bool = True,
    ) -> bool:
        with self.lock:
            self.edited_panels.append({"chat_id": chat_id, "message_id": message_id, "text": text, "reply_markup": reply_markup})
            return True

    def answer_callback_query(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> bool:
        with self.lock:
            self.callback_answers.append({"id": callback_query_id, "text": text, "show_alert": show_alert})
            return True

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


def encode_varint(val: int) -> bytes:
    out = bytearray()
    while True:
        byte = val & 0x7F
        val >>= 7
        if val:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def encode_pb_varint(field_num: int, val: int) -> bytes:
    return encode_varint((field_num << 3) | 0) + encode_varint(val)


def encode_pb_bytes(field_num: int, data: bytes) -> bytes:
    return encode_varint((field_num << 3) | 2) + encode_varint(len(data)) + data


def make_fake_usage_agy(tmpdir: Path, count_file: Optional[Path] = None) -> Path:
    script = tmpdir / "fake_usage_agy.py"
    payload = {
        "conversation_id": "",
        "status": "SUCCESS",
        "response": "Gemini Models\tWeekly Limit Remaining\t23%\n",
        "command": {
            "name": "usage",
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {
                                "id": "gemini-weekly",
                                "name": "Weekly Limit Remaining",
                                "window": "weekly",
                                "remaining_fraction": 0.23,
                                "reset_time": "2099-12-12T23:03:49Z",
                            },
                            {
                                "id": "gemini-5h",
                                "name": "Five Hour Limit Remaining",
                                "window": "5h",
                                "remaining_fraction": 0.988,
                                "reset_time": "2099-12-10T19:32:54Z",
                            },
                        ],
                    },
                    {
                        "name": "Claude and GPT models",
                        "buckets": [
                            {
                                "id": "3p-weekly",
                                "name": "Weekly Limit Remaining",
                                "window": "weekly",
                                "remaining_fraction": 1.0,
                            },
                            {
                                "id": "3p-5h",
                                "name": "Five Hour Limit Remaining",
                                "window": "5h",
                                "remaining_fraction": 1.0,
                            },
                        ],
                    },
                ]
            },
        },
    }
    code = f"""#!/usr/bin/env python3
import json
count_file = {str(count_file) if count_file else ""!r}
if count_file:
    with open(count_file, "a", encoding="utf-8") as f:
        f.write("1\\n")
print(json.dumps({payload!r}))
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
        with bridge._USAGE_CACHE_LOCK:
            bridge._USAGE_CACHE.clear()

    def tearDown(self) -> None:
        bridge.STATE_FILE = self._orig_state_file
        os.environ.clear()
        os.environ.update(self._orig_env)
        with bridge._USAGE_CACHE_LOCK:
            bridge._USAGE_CACHE.clear()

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

            agy_data = tmp / "agy_data"
            agy_data.mkdir()
            (agy_data / "antigravity-oauth-token").write_text(
                json.dumps({"token": "secret", "auth_method": "consumer", "id_token_email": "u@example.com"}),
                encoding="utf-8",
            )
            (agy_data / "settings.json").write_text(
                json.dumps({
                    "model": "Orchestrator (Neon)",
                    "orchestrator": {"planner": "Gemini 4 Neon (High)", "executor": "Gemini 4 Hydrogen (Medium)"},
                }),
                encoding="utf-8",
            )
            os.environ.pop("AGY_MODEL", None)
            fake_agy = make_fake_usage_agy(tmp)
            os.environ["AGY_BIN"] = str(fake_agy)
            os.environ["AGY_DATA_DIR"] = str(agy_data)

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
            self.assertIn("u@example.com (consumer)", tg.messages[-1])
            self.assertIn(
                "Model: Orchestrator (Neon) [planner: Gemini 4 Neon (High), executor: Gemini 4 Hydrogen (Medium)]",
                tg.messages[-1],
            )
            self.assertIn("Gemini Models: 5h 98.8% | 1w 23%", tg.messages[-1])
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

    def test_account_info_oauth_and_log_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            agy_data = Path(td)
            secret_val = "ya29.super-secret-oauth-token-do-not-leak"
            (agy_data / "antigravity-oauth-token").write_text(
                json.dumps({
                    "token": secret_val,
                    "auth_method": "consumer",
                    "id_token_email": "alice@example.com",
                }),
                encoding="utf-8",
            )
            (agy_data / "settings.json").write_text(
                json.dumps({
                    "model": "Orchestrator (Neon)",
                    "orchestrator": {"planner": "Gemini 4 Neon (High)", "executor": "Gemini 4 Hydrogen (Medium)"},
                }),
                encoding="utf-8",
            )
            os.environ.pop("AGY_MODEL", None)

            info = bridge.get_agy_account_info(agy_data)
            self.assertTrue(info["logged_in"])
            self.assertEqual(info["email"], "alice@example.com")
            self.assertEqual(info["auth_method"], "consumer")
            self.assertEqual(info["model"], "Orchestrator (Neon)")
            detail = bridge.format_account_detail(info)
            self.assertIn("alice@example.com", detail)
            self.assertIn("Orchestrator (Neon)", detail)
            self.assertNotIn(secret_val, detail)
            self.assertNotIn(secret_val, json.dumps(info))

            # Fallback to cli.log when oauth file is missing
            (agy_data / "antigravity-oauth-token").unlink()
            (agy_data / "cli.log").write_text(
                "I1210 10:00:00 server_oauth.go:303] applyAuthResult: email=old@example.com, authMethod=consumer, quotaProject=\n"
                "I1210 22:00:00 server_oauth.go:303] applyAuthResult: email=bob@example.com, authMethod=enterprise, quotaProject=\n",
                encoding="utf-8",
            )
            fallback = bridge.get_agy_account_info(agy_data)
            self.assertTrue(fallback["logged_in"])
            self.assertEqual(fallback["email"], "bob@example.com")
            self.assertEqual(fallback["auth_method"], "enterprise")

    def test_usage_json_parsing_and_cache(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            count_file = tmp / "calls.txt"
            fake_agy = make_fake_usage_agy(tmp, count_file=count_file)

            u1 = bridge.get_agy_usage(str(fake_agy), force_refresh=False)
            self.assertTrue(u1["ok"])
            self.assertEqual(len(u1["groups"]), 2)
            summary = "\n".join(bridge.format_usage_summary(u1))
            self.assertIn("Gemini Models: 5h 98.8% | 1w 23%", summary)
            self.assertIn("Claude and GPT models: 5h 100% | 1w 100%", summary)

            detail = bridge.format_usage_detail(u1)
            self.assertIn("5-Hour: `98.8%`", detail)
            self.assertIn("Weekly: `23%`", detail)
            self.assertIn("resets ", detail)

            # Cached call should not invoke subprocess again
            u2 = bridge.get_agy_usage(str(fake_agy), force_refresh=False)
            self.assertTrue(u2["ok"])
            self.assertEqual(len(count_file.read_text(encoding="utf-8").splitlines()), 1)

            # force_refresh=True bypasses cache
            u3 = bridge.get_agy_usage(str(fake_agy), force_refresh=True)
            self.assertTrue(u3["ok"])
            self.assertEqual(len(count_file.read_text(encoding="utf-8").splitlines()), 2)

            # Non-existent binary returns graceful error
            u_err = bridge.get_agy_usage(str(tmp / "missing_agy"), force_refresh=True)
            self.assertFalse(u_err["ok"])
            self.assertIn("Failed to query quota", bridge.format_usage_detail(u_err))

    def test_context_size_from_conversation_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            agy_data = Path(td)
            conv_id = "conv-ctx-123"
            db_dir = agy_data / "conversations"
            db_dir.mkdir(parents=True)
            db_path = db_dir / f"{conv_id}.db"

            usage_pb = (
                encode_pb_varint(1, 1532)
                + encode_pb_varint(2, 3151)     # input_tokens
                + encode_pb_varint(3, 1708)     # output_tokens
                + encode_pb_varint(4, 250)      # cache_creation_tokens
                + encode_pb_varint(5, 270740)   # cache_read_tokens
                + encode_pb_varint(10, 1680)    # thinking_tokens
            )
            step_meta_pb = encode_pb_bytes(9, usage_pb)

            conn = sqlite3.connect(str(db_path))
            conn.execute("CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer, metadata blob)")
            conn.execute("INSERT INTO steps (idx, step_type, metadata) VALUES (1, 14, NULL)")
            conn.execute("INSERT INTO steps (idx, step_type, metadata) VALUES (2, 15, ?)", (step_meta_pb,))
            conn.commit()
            conn.close()

            ctx = bridge.get_conversation_context_info(conv_id, state={}, agy_data_dir=agy_data)
            self.assertTrue(ctx["available"])
            self.assertEqual(ctx["source"], "db")
            self.assertEqual(ctx["context_tokens"], 3151 + 250 + 270740)
            self.assertEqual(ctx["input_tokens"], 3151)
            self.assertEqual(ctx["cache_read_tokens"], 270740)
            self.assertEqual(ctx["cache_creation_tokens"], 250)
            self.assertEqual(ctx["output_tokens"], 1708)
            self.assertEqual(ctx["thinking_tokens"], 1680)
            self.assertEqual(ctx["step_count"], 2)
            self.assertEqual(ctx["last_model_step_idx"], 2)

            summary = bridge.format_context_summary(ctx)
            self.assertIn("274k tokens", summary)
            self.assertIn("2 steps", summary)

            detail = bridge.format_context_detail(conv_id, ctx)
            self.assertIn("274,141", detail)
            self.assertIn("Last thinking", detail)

            # Unbound session
            unbound = bridge.get_conversation_context_info("", state={}, agy_data_dir=agy_data)
            self.assertEqual(bridge.format_context_summary(unbound), "<no active session>")

            # State fallback when DB does not exist
            state_fb = {
                "last_usage": {
                    "conversation_id": "conv-state-only",
                    "input_tokens": 1200,
                    "cache_read_tokens": 8800,
                    "output_tokens": 300,
                }
            }
            ctx_fb = bridge.get_conversation_context_info("conv-state-only", state=state_fb, agy_data_dir=agy_data)
            self.assertTrue(ctx_fb["available"])
            self.assertEqual(ctx_fb["source"], "state")
            self.assertEqual(ctx_fb["context_tokens"], 10000)

    def test_new_slash_commands_and_bot_menu(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            bridge.STATE_FILE = tmp / "state.json"
            agy_data = tmp / "agy_data"
            agy_data.mkdir()
            (agy_data / "antigravity-oauth-token").write_text(
                json.dumps({"token": "secret", "auth_method": "consumer", "id_token_email": "me@example.com"}),
                encoding="utf-8",
            )
            os.environ["AGY_BIN"] = str(make_fake_usage_agy(tmp))
            os.environ["AGY_DATA_DIR"] = str(agy_data)

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "conv-menu-1",
                "workspace": str(tmp),
                "last_usage": {
                    "conversation_id": "conv-menu-1",
                    "input_tokens": 5000,
                    "cache_read_tokens": 45000,
                    "output_tokens": 400,
                },
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)

            self.assertTrue(bridge.handle_command("/account", 1, tg, runner, state, lock))
            self.assertIn("me@example.com", tg.messages[-1])

            self.assertTrue(bridge.handle_command("/whoami", 1, tg, runner, state, lock))
            self.assertIn("me@example.com", tg.messages[-1])

            self.assertTrue(bridge.handle_command("/usage", 1, tg, runner, state, lock))
            self.assertIn("Gemini Models", tg.messages[-1])
            self.assertIn("98.8%", tg.messages[-1])

            self.assertTrue(bridge.handle_command("/quota", 1, tg, runner, state, lock))
            self.assertIn("Weekly", tg.messages[-1])

            self.assertTrue(bridge.handle_command("/context", 1, tg, runner, state, lock))
            self.assertIn("50k", tg.messages[-1])

            self.assertTrue(bridge.handle_command("/help", 1, tg, runner, state, lock))
            self.assertIn("/account", tg.messages[-1])
            self.assertIn("/usage", tg.messages[-1])
            self.assertIn("/context", tg.messages[-1])

            # Verify BOT_COMMANDS and TelegramClient.set_my_commands
            cmd_names = {c["command"] for c in bridge.BOT_COMMANDS}
            self.assertTrue({"status", "account", "usage", "context", "new", "use", "cd", "timeout", "cancel", "help"}.issubset(cmd_names))
            client = bridge.TelegramClient("dummy-token")
            with patch.object(client, "call", return_value={"ok": True, "result": True}) as mock_call:
                self.assertTrue(client.set_my_commands(bridge.BOT_COMMANDS))
                mock_call.assert_called_once()
                self.assertEqual(mock_call.call_args[0][0], "setMyCommands")
                self.assertEqual(mock_call.call_args[0][1]["commands"], bridge.BOT_COMMANDS)

    def test_account_profile_save_switch_toggle_and_remove(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            data_dir = tmp / "bridge_data"
            data_dir.mkdir()
            bridge.STATE_FILE = data_dir / "state.json"

            agy_data = tmp / "agy_data"
            agy_data.mkdir()
            os.environ["AGY_BIN"] = str(make_fake_usage_agy(tmp))
            os.environ["AGY_DATA_DIR"] = str(agy_data)
            oauth_path = agy_data / "antigravity-oauth-token"

            tok1 = {
                "token": {"access_token": "ya29.secret-one", "refresh_token": "1//refresh-one"},
                "auth_method": "consumer",
                "id_token_email": "alice@example.com",
            }
            tok2 = {
                "token": {"access_token": "ya29.secret-two", "refresh_token": "1//refresh-two"},
                "auth_method": "consumer",
                "id_token_email": "bob123@example.com",
            }
            oauth_path.write_text(json.dumps(tok1), encoding="utf-8")

            tg = FakeTelegram()
            state: Dict[str, Any] = {"conversation_id": "", "workspace": str(tmp)}
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)

            # Save first account as alice
            self.assertTrue(bridge.handle_command("/account save alice", 1, tg, runner, state, lock))
            self.assertIn("Saved account `alice` (`alice@example.com`)", tg.messages[-1])
            accounts_dir = bridge.get_accounts_dir()
            alice_file = accounts_dir / "alice.json"
            self.assertTrue(alice_file.is_file())
            self.assertEqual(accounts_dir.stat().st_mode & 0o777, 0o700)
            self.assertEqual(alice_file.stat().st_mode & 0o777, 0o600)

            # Reject invalid or reserved profile names
            self.assertTrue(bridge.handle_command("/account save ../evil", 1, tg, runner, state, lock))
            self.assertIn("Invalid profile name", tg.messages[-1])
            self.assertTrue(bridge.handle_command("/account save save", 1, tg, runner, state, lock))
            self.assertIn("Invalid profile name", tg.messages[-1])

            # Log in as second account and save both default-named and explicit-named
            oauth_path.write_text(json.dumps(tok2), encoding="utf-8")
            self.assertTrue(bridge.handle_command("/account save", 1, tg, runner, state, lock))
            self.assertIn("Saved account `bob123` (`bob123@example.com`)", tg.messages[-1])
            self.assertTrue(bridge.handle_command("/account save bob", 1, tg, runner, state, lock))
            self.assertIn("Saved account `bob` (`bob123@example.com`)", tg.messages[-1])

            # Remove the redundant default-named profile so exactly 2 remain for toggling
            self.assertTrue(bridge.handle_command("/account remove bob123", 1, tg, runner, state, lock))
            self.assertIn("Removed saved account `bob123`", tg.messages[-1])

            # /account opens interactive panel with ✅ on active profile
            self.assertTrue(bridge.handle_command("/account", 1, tg, runner, state, lock))
            last_markup = tg.markups[-1]
            self.assertIsNotNone(last_markup)
            btn_texts = [btn["text"] for row in last_markup["inline_keyboard"] for btn in row]
            self.assertTrue(any(t.startswith("○ alice") for t in btn_texts))
            self.assertTrue(any(t.startswith("✅ bob") for t in btn_texts))

            # Simulate token refresh on active bob before switching to alice
            tok2_refreshed = {
                "token": {"access_token": "ya29.secret-two-refreshed", "refresh_token": "1//refresh-two"},
                "auth_method": "consumer",
                "id_token_email": "bob123@example.com",
            }
            oauth_path.write_text(json.dumps(tok2_refreshed), encoding="utf-8")

            with bridge._USAGE_CACHE_LOCK:
                bridge._USAGE_CACHE["dummy"] = (time.monotonic(), {"ok": True})

            self.assertTrue(bridge.handle_command("/account use alice", 1, tg, runner, state, lock))
            self.assertIn("Switched account to `alice` (`alice@example.com`)", tg.messages[-1])
            with bridge._USAGE_CACHE_LOCK:
                self.assertNotIn("dummy", bridge._USAGE_CACHE)

            active_data = json.loads(oauth_path.read_text(encoding="utf-8"))
            self.assertEqual(active_data["id_token_email"], "alice@example.com")
            self.assertEqual(oauth_path.stat().st_mode & 0o777, 0o600)
            # Refreshed token for bob was preserved back to bob.json before switching
            bob_saved = json.loads((accounts_dir / "bob.json").read_text(encoding="utf-8"))
            self.assertEqual(bob_saved["token"]["access_token"], "ya29.secret-two-refreshed")

            # Toggle via /account switch (alice -> bob -> alice)
            self.assertTrue(bridge.handle_command("/account switch", 1, tg, runner, state, lock))
            self.assertIn("Switched account to `bob`", tg.messages[-1])
            self.assertEqual(json.loads(oauth_path.read_text(encoding="utf-8"))["id_token_email"], "bob123@example.com")

            self.assertTrue(bridge.handle_command("/account switch", 1, tg, runner, state, lock))
            self.assertIn("Switched account to `alice`", tg.messages[-1])
            self.assertEqual(json.loads(oauth_path.read_text(encoding="utf-8"))["id_token_email"], "alice@example.com")

            # Shorthand /account <name>
            self.assertTrue(bridge.handle_command("/account bob", 1, tg, runner, state, lock))
            self.assertIn("Switched account to `bob`", tg.messages[-1])

            # Blocked while a task is running
            with runner.proc_lock:
                runner.busy = True
            try:
                self.assertTrue(bridge.handle_command("/account use alice", 1, tg, runner, state, lock))
                self.assertIn("currently running", tg.messages[-1])
            finally:
                with runner.proc_lock:
                    runner.busy = False

            # /account remove bob leaves active token untouched
            self.assertTrue(bridge.handle_command("/account remove bob", 1, tg, runner, state, lock))
            self.assertFalse((accounts_dir / "bob.json").exists())
            self.assertTrue(oauth_path.is_file())

            all_msgs = "\n".join(tg.messages)
            for secret in ("ya29.secret-one", "ya29.secret-two", "1//refresh-one", "1//refresh-two"):
                self.assertNotIn(secret, all_msgs)

    def test_interactive_account_callback_switches_quota_and_context(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            data_dir = tmp / "bridge_data"
            data_dir.mkdir()
            bridge.STATE_FILE = data_dir / "state.json"

            agy_data = tmp / "agy_data"
            db_dir = agy_data / "conversations"
            db_dir.mkdir(parents=True)
            os.environ["AGY_DATA_DIR"] = str(agy_data)

            # Create two conversation DBs with distinct context sizes (200k vs 42k)
            for cid, tok_count in (("conv-alice", 200000), ("conv-bob", 42000)):
                db_path = db_dir / f"{cid}.db"
                usage_pb = encode_pb_varint(1, 1532) + encode_pb_varint(2, tok_count) + encode_pb_varint(3, 50)
                conn = sqlite3.connect(str(db_path))
                conn.execute("CREATE TABLE steps (idx integer PRIMARY KEY, step_type integer, metadata blob)")
                conn.execute("INSERT INTO steps (idx, step_type, metadata) VALUES (1, 15, ?)", (encode_pb_bytes(9, usage_pb),))
                conn.commit()
                conn.close()

            # Fake agy binary returning different quotas based on active antigravity-oauth-token
            fake_agy = tmp / "fake_per_acct_agy.py"
            fake_agy.write_text(
                f"""#!/usr/bin/env python3
import json
from pathlib import Path
oauth = json.loads(Path({str(agy_data / "antigravity-oauth-token")!r}).read_text())
email = oauth.get("id_token_email", "")
if "bob" in email:
    f5, fw = 0.95, 0.80
else:
    f5, fw = 0.50, 0.10
print(json.dumps({{
    "status": "SUCCESS",
    "command": {{"name": "usage", "data": {{"groups": [
        {{"name": "Gemini Models", "buckets": [
            {{"id": "gemini-5h", "window": "5h", "remaining_fraction": f5}},
            {{"id": "gemini-weekly", "window": "weekly", "remaining_fraction": fw}},
        ]}}
    ]}}}}
}}))
""",
                encoding="utf-8",
            )
            fake_agy.chmod(0o755)
            os.environ["AGY_BIN"] = str(fake_agy)

            oauth_path = agy_data / "antigravity-oauth-token"
            tok_alice = {
                "token": {"access_token": "ya29.alice", "refresh_token": "1//alice"},
                "auth_method": "consumer",
                "id_token_email": "alice@example.com",
            }
            tok_bob = {
                "token": {"access_token": "ya29.bob", "refresh_token": "1//bob"},
                "auth_method": "consumer",
                "id_token_email": "bob123@example.com",
            }

            tg = FakeTelegram()
            state: Dict[str, Any] = {
                "conversation_id": "conv-bob",
                "workspace": str(tmp),
                "account_sessions": {
                    "alice@example.com": {"conversation_id": "conv-alice", "workspace": str(tmp)},
                    "bob123@example.com": {"conversation_id": "conv-bob", "workspace": str(tmp)},
                },
            }
            lock = threading.Lock()
            runner = bridge.AgyRunner(tg, state, lock)

            # Save bob, then alice (leaving alice active)
            oauth_path.write_text(json.dumps(tok_bob), encoding="utf-8")
            bridge.handle_command("/account save bob", 1, tg, runner, state, lock)
            oauth_path.write_text(json.dumps(tok_alice), encoding="utf-8")
            state["conversation_id"] = "conv-alice"
            bridge.handle_command("/account save alice", 1, tg, runner, state, lock)

            # Open /account panel: alice is ✅, quota 50%/10%, context 200k
            bridge.handle_command("/account", 1, tg, runner, state, lock)
            self.assertIn("5h 50% | 1w 10%", tg.messages[-1])
            self.assertIn("200k tokens", tg.messages[-1])
            self.assertEqual(tg.markups[-1]["inline_keyboard"][0][0]["text"], "✅ alice · alice@example.com")
            self.assertEqual(tg.markups[-1]["inline_keyboard"][1][0]["text"], "○ bob · bob123@example.com")

            # Unauthorized callback must be rejected without switching
            unauth_cb = {
                "id": "cb-unauth",
                "from": {"id": 999999},
                "message": {"chat": {"id": 1}, "message_id": 55},
                "data": "acct:switch:bob",
            }
            bridge.handle_callback_query(unauth_cb, tg, runner, state, lock, {123})
            self.assertTrue(tg.callback_answers[-1]["show_alert"])
            self.assertEqual(json.loads(oauth_path.read_text())["id_token_email"], "alice@example.com")

            # Authorized callback clicks bob -> switches OAuth, quota (95%/80%), and context (42k)
            auth_cb = {
                "id": "cb-switch-bob",
                "from": {"id": 123},
                "message": {"chat": {"id": 1}, "message_id": 55},
                "data": "acct:switch:bob",
            }
            bridge.handle_callback_query(auth_cb, tg, runner, state, lock, {123})
            self.assertEqual(json.loads(oauth_path.read_text())["id_token_email"], "bob123@example.com")
            self.assertEqual(state["conversation_id"], "conv-bob")
            final_panel = tg.edited_panels[-1]
            self.assertIn("5h 95% | 1w 80%", final_panel["text"])
            self.assertIn("42k tokens", final_panel["text"])
            self.assertEqual(final_panel["reply_markup"]["inline_keyboard"][0][0]["text"], "○ alice · alice@example.com")
            self.assertEqual(final_panel["reply_markup"]["inline_keyboard"][1][0]["text"], "✅ bob · bob123@example.com")

            # Refresh callback works
            refresh_cb = {
                "id": "cb-refresh",
                "from": {"id": 123},
                "message": {"chat": {"id": 1}, "message_id": 55},
                "data": "acct:refresh",
            }
            bridge.handle_callback_query(refresh_cb, tg, runner, state, lock, {123})
            self.assertIn("🔄 Refreshing...", tg.callback_answers[-1]["text"])

    def test_edit_message_markup_not_modified_does_not_fallback_to_raw_markdown(self) -> None:
        client = bridge.TelegramClient("dummy-token")
        err_stream = io.BytesIO(b"")  # Simulates stream already drained by TelegramClient.call()
        exc = urllib.error.HTTPError(
            "https://api.telegram.org/botdummy/editMessageText",
            400,
            "Bad Request",
            {},
            err_stream,
        )
        setattr(
            exc,
            "_cached_err_body",
            '{"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}',
        )
        with patch.object(client, "call", side_effect=exc) as mock_call:
            ok = client.edit_message_markup(1, 42, "👤 **AGY Account**", reply_markup={"inline_keyboard": []})
            self.assertTrue(ok)
            mock_call.assert_called_once()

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

    def test_extract_image_attachment(self):
        # 1. 多分辨率 photo 选最大
        msg_photo = {
            "photo": [
                {"file_id": "small_id", "width": 90, "height": 90, "file_size": 1200},
                {"file_id": "large_id", "width": 1280, "height": 720, "file_size": 95000},
                {"file_id": "mid_id", "width": 320, "height": 180, "file_size": 15000},
            ]
        }
        res_photo = bridge.extract_image_attachment(msg_photo)
        self.assertIsNotNone(res_photo)
        self.assertEqual(res_photo["file_id"], "large_id")
        self.assertEqual(res_photo["kind"], "photo")
        self.assertEqual(res_photo["default_ext"], ".jpg")

        # 2. PNG 原图 document
        msg_doc_img = {
            "document": {
                "file_id": "doc_png_id",
                "file_name": "card.png",
                "mime_type": "image/png",
            }
        }
        res_doc = bridge.extract_image_attachment(msg_doc_img)
        self.assertIsNotNone(res_doc)
        self.assertEqual(res_doc["file_id"], "doc_png_id")
        self.assertEqual(res_doc["kind"], "document")
        self.assertEqual(res_doc["default_ext"], ".png")

        # 3. 非图片 PDF 忽略 & 纯文本返回 None
        self.assertIsNone(
            bridge.extract_image_attachment(
                {"document": {"file_id": "pdf_id", "file_name": "a.pdf", "mime_type": "application/pdf"}}
            )
        )
        self.assertIsNone(bridge.extract_image_attachment({"text": "hello"}))

    def test_telegram_client_get_file_and_download_file(self):
        fake_token = "888888888:AAFakeTokenForDownloadTest999"
        tg = bridge.TelegramClient(fake_token)

        with patch.object(tg, "call", return_value={"ok": True, "result": {"file_path": "photos/file_1.png"}}):
            info = tg.get_file("file_id_1")
        self.assertEqual(info["file_path"], "photos/file_1.png")

        class FakeResp:
            def __init__(self, chunks):
                self._chunks = list(chunks)

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self, _n):
                return self._chunks.pop(0) if self._chunks else b""

        with tempfile.TemporaryDirectory() as tmpdir:
            dest = Path(tmpdir) / "inbox" / "test.png"
            with patch.object(bridge.urllib.request, "urlopen", return_value=FakeResp([b"PNG", b"DATA"])):
                saved = tg.download_file("photos/file_1.png", dest)
            self.assertEqual(saved, dest)
            self.assertEqual(dest.read_bytes(), b"PNGDATA")
            self.assertEqual(dest.stat().st_mode & 0o777, 0o600)

            # 超出大小限制应抛错并清理临时文件
            over_dest = Path(tmpdir) / "inbox" / "too_big.png"
            with patch.object(bridge.urllib.request, "urlopen", return_value=FakeResp([b"x" * 20])):
                with self.assertRaises(RuntimeError) as ctx:
                    tg.download_file("photos/file_1.png", over_dest, max_bytes=10)
            self.assertFalse(over_dest.exists())
            self.assertNotIn(fake_token, str(ctx.exception))

            # URL 错误信息不能泄露 token
            with patch.object(
                bridge.urllib.request,
                "urlopen",
                side_effect=OSError(f"Failed fetching {tg.file_base_url}/photos/file_1.png"),
            ):
                with self.assertRaises(RuntimeError) as ctx2:
                    tg.download_file("photos/file_1.png", over_dest)
            self.assertNotIn(fake_token, str(ctx2.exception))
            self.assertIn("[REDACTED]", str(ctx2.exception))

    def test_build_image_prompt(self):
        p1 = Path("/tmp/a.jpg")
        p2 = Path("/tmp/b.png")
        no_cap = bridge.build_image_prompt([p1])
        self.assertIn("1 张图片", no_cap)
        self.assertIn("/tmp/a.jpg", no_cap)
        self.assertIn("read_file", no_cap)
        self.assertNotIn("附言：", no_cap)

        with_cap = bridge.build_image_prompt([p1, p2], "看下这两张")
        self.assertIn("2 张图片", with_cap)
        self.assertIn("1. /tmp/a.jpg", with_cap)
        self.assertIn("2. /tmp/b.png", with_cap)
        self.assertIn("附言：看下这两张", with_cap)

    def test_media_group_buffer_merges_and_sorts(self):
        flushed = []
        done = threading.Event()

        def on_flush(chat_id, items):
            flushed.append((chat_id, items))
            done.set()

        buf = bridge.MediaGroupBuffer(on_flush=on_flush, debounce_seconds=0.05)
        reply_ctx = {"msg_id": 88, "sender": "助手(Bot)", "quote_text": "", "text": "旧消息", "attachment": None}
        # 故意乱序投递 5 张同组图片，仅第 1 张带 caption 和 reply_ctx
        order = [3, 1, 5, 2, 4]
        for msg_id in order:
            buf.add(
                chat_id=1001,
                media_group_id="grp_5",
                msg_id=msg_id,
                attachment={"file_id": f"fid_{msg_id}", "kind": "photo", "default_ext": ".jpg"},
                caption="这5张图" if msg_id == 1 else "",
                reply_ctx=reply_ctx if msg_id == 1 else None,
            )

        self.assertTrue(done.wait(timeout=2.0))
        self.assertEqual(len(flushed), 1)
        chat_id, items = flushed[0]
        self.assertEqual(chat_id, 1001)
        self.assertEqual([x["msg_id"] for x in items], [1, 2, 3, 4, 5])
        self.assertEqual(items[0]["caption"], "这5张图")
        self.assertEqual(items[0]["reply_ctx"], reply_ctx)

    def test_extract_reply_context_and_prompt(self):
        # 1. 无引用返回 None
        self.assertIsNone(bridge.extract_reply_context({"text": "普通消息"}))

        # 2. 引用 Bot 文本 + quote 局部摘录
        msg_quote = {
            "text": "我就改这一段",
            "reply_to_message": {
                "message_id": 201,
                "from": {"is_bot": True, "first_name": "MyBot"},
                "text": "整段长原文...",
            },
            "quote": {"text": "局部摘录片段"},
        }
        ctx_quote = bridge.extract_reply_context(msg_quote)
        self.assertIsNotNone(ctx_quote)
        self.assertEqual(ctx_quote["sender"], "助手(Bot)")
        self.assertEqual(ctx_quote["quote_text"], "局部摘录片段")
        prompt_q = bridge.build_text_prompt("我就改这一段", ctx_quote)
        self.assertIn("[引用 助手(Bot) 的片段]：局部摘录片段", prompt_q)
        self.assertIn("\n---\n我就改这一段", prompt_q)

        # 3. 引用图片消息（含 caption）
        msg_img_reply = {
            "text": "按这张图改",
            "reply_to_message": {
                "message_id": 202,
                "from": {"is_bot": False, "first_name": "Alice"},
                "caption": "旧图说明",
                "photo": [{"file_id": "old_img_id", "width": 800, "height": 600, "file_size": 50000}],
            },
        }
        ctx_img = bridge.extract_reply_context(msg_img_reply)
        self.assertIsNotNone(ctx_img)
        self.assertEqual(ctx_img["sender"], "Alice")
        self.assertEqual(ctx_img["attachment"]["file_id"], "old_img_id")
        prompt_img = bridge.build_text_prompt("按这张图改", ctx_img, reply_image_path=Path("/tmp/old.jpg"))
        self.assertIn("[引用 Alice 的历史消息]：\n旧图说明", prompt_img)
        self.assertIn("[引用的历史图片]：/tmp/old.jpg", prompt_img)
        self.assertIn("\n---\n按这张图改", prompt_img)

        # 4. 超长文本截断
        long_msg = {
            "text": "收到",
            "reply_to_message": {
                "message_id": 203,
                "from": {"is_bot": False, "username": "alice"},
                "text": "x" * (bridge.MAX_REPLY_TEXT_LEN + 50),
            },
        }
        ctx_long = bridge.extract_reply_context(long_msg)
        self.assertEqual(len(ctx_long["text"]), bridge.MAX_REPLY_TEXT_LEN + 1)
        self.assertTrue(ctx_long["text"].endswith("…"))

    def test_keyring_payload_encode_decode(self) -> None:
        sample = {
            "id_token_email": "alice@example.com",
            "auth_method": "consumer",
            "token": {"access_token": "at-1", "refresh_token": "rt-1"},
        }
        encoded = bridge._encode_keyring_oauth_payload(sample)
        self.assertTrue(encoded.startswith(bridge.GO_KEYRING_BASE64_PREFIX))
        self.assertEqual(bridge._decode_keyring_oauth_payload(encoded), sample)

        plain_json = json.dumps(sample)
        self.assertEqual(bridge._decode_keyring_oauth_payload(plain_json), sample)

        hex_encoded = encoded.encode("utf-8").hex()
        self.assertEqual(bridge._decode_keyring_oauth_payload(hex_encoded), sample)

        self.assertIsNone(bridge._decode_keyring_oauth_payload("not-valid-payload"))

    def test_keychain_priority_and_switch_sync(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            agy_dir = root / "agy"
            acct_dir = root / "accounts"
            agy_dir.mkdir(parents=True, exist_ok=True)
            acct_dir.mkdir(parents=True, exist_ok=True)

            alice_stale = {
                "id_token_email": "alice@example.com",
                "auth_method": "consumer",
                "token": {"access_token": "old-at", "refresh_token": "alice-rt"},
            }
            alice_fresh = {
                "id_token_email": "alice@example.com",
                "auth_method": "consumer",
                "token": {"access_token": "fresh-at", "refresh_token": "alice-rt"},
            }
            bob_data = {
                "id_token_email": "bob@example.com",
                "auth_method": "consumer",
                "token": {"access_token": "bob-at", "refresh_token": "bob-rt"},
            }
            (acct_dir / "alice.json").write_text(json.dumps(alice_stale), encoding="utf-8")
            (acct_dir / "bob.json").write_text(json.dumps(bob_data), encoding="utf-8")
            # Disk file is out-of-sync (points to bob), while Keychain holds fresh alice.
            (agy_dir / "antigravity-oauth-token").write_text(json.dumps(bob_data), encoding="utf-8")

            keychain_store = {"value": bridge._encode_keyring_oauth_payload(alice_fresh)}
            seen_argvs: List[List[str]] = []

            def fake_run(cmd, **kwargs):
                seen_argvs.append(list(cmd))
                if "find-generic-password" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, stdout=keychain_store["value"] + "\n", stderr="")
                if "-i" in cmd:
                    stdin_text = kwargs.get("input") or ""
                    marker = '-w "'
                    start = stdin_text.index(marker) + len(marker)
                    end = stdin_text.rindex('"')
                    keychain_store["value"] = stdin_text[start:end]
                    return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
                raise AssertionError(f"Unexpected command: {cmd}")

            with patch.object(bridge.subprocess, "run", side_effect=fake_run):
                info = bridge.get_agy_account_info(agy_data_dir=agy_dir, use_keyring=True)
                self.assertEqual(info["email"], "alice@example.com")
                self.assertEqual(info["source"], "keyring")

                ok, msg, chosen = bridge.switch_account_profile(
                    "bob", agy_data_dir=agy_dir, accounts_dir=acct_dir, use_keyring=True
                )
                self.assertTrue(ok, msg)
                self.assertEqual(chosen["email"], "bob@example.com")

            # Verify no secret token leaked into process argv.
            for argv in seen_argvs:
                joined = " ".join(argv)
                self.assertNotIn("bob-at", joined)
                self.assertNotIn("go-keyring-base64:", joined)

            # Old profile preserved fresh token from Keychain, disk & Keychain updated to bob.
            saved_alice = json.loads((acct_dir / "alice.json").read_text(encoding="utf-8"))
            self.assertEqual(saved_alice["token"]["access_token"], "fresh-at")
            disk_after = json.loads((agy_dir / "antigravity-oauth-token").read_text(encoding="utf-8"))
            self.assertEqual(disk_after["id_token_email"], "bob@example.com")
            self.assertEqual(bridge._decode_keyring_oauth_payload(keychain_store["value"])["id_token_email"], "bob@example.com")

            # If Keychain write fails, switch must fail and NOT overwrite disk file.
            def fail_write(cmd, **kwargs):
                if "-i" in cmd:
                    return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="security: SecKeychainItemModifyAttributesAndData: errSecAuthFailed")
                return subprocess.CompletedProcess(cmd, 0, stdout=keychain_store["value"] + "\n", stderr="")

            with patch.object(bridge.subprocess, "run", side_effect=fail_write):
                ok_fail, err_msg, _ = bridge.switch_account_profile(
                    "alice", agy_data_dir=agy_dir, accounts_dir=acct_dir, use_keyring=True
                )
                self.assertFalse(ok_fail)
                self.assertIn("Keychain update failed", err_msg)
                disk_still_bob = json.loads((agy_dir / "antigravity-oauth-token").read_text(encoding="utf-8"))
                self.assertEqual(disk_still_bob["id_token_email"], "bob@example.com")

    def test_parse_agy_models_output_with_spinner_and_ansi(self) -> None:
        raw = (
            "\r\x1b[2K⠋ Fetching available models...\r"
            "\x1b[2K⠙ Fetching available models...\r"
            "gemini-4-neon-high\tGemini 4 Neon (High)\n"
            "\x1b[32mgemini-pro-orchestrator-neon\x1b[0m   Orchestrator (Neon)\n"
            "claude-opus-5-5-high           Claude Opus 5.5 (High)\n"
            "claude-opus-5-5-high           Claude Opus 5.5 (High)\n"
        )
        parsed = bridge.parse_agy_models_output(raw)
        self.assertEqual(
            parsed,
            [
                {"id": "gemini-4-neon-high", "label": "Gemini 4 Neon (High)"},
                {"id": "gemini-pro-orchestrator-neon", "label": "Orchestrator (Neon)"},
                {"id": "claude-opus-5-5-high", "label": "Claude Opus 5.5 (High)"},
            ],
        )

    def test_model_command_and_callback_switch_reset_and_command_build(self) -> None:
        self.assertIn("model", [c["command"] for c in bridge.BOT_COMMANDS])

        fake_models = {
            "ok": True,
            "models": [
                {"id": "gemini-pro-orchestrator-neon", "label": "Orchestrator (Neon)"},
                {"id": "gemini-4-neon-high", "label": "Gemini 4 Neon (High)"},
                {"id": "claude-opus-5-5-high", "label": "Claude Opus 5.5 (High)"},
            ],
        }
        fake_acct = {
            "logged_in": True,
            "email": "alice@example.com",
            "auth_method": "consumer",
            "model": "Orchestrator (Neon)",
            "orchestrator": {"planner": "Gemini 4 Neon (High)"},
            "source": "oauth",
        }
        fake_usage = {"ok": True, "groups": []}

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_file = root / "state.json"
            state = {
                "offset": 0,
                "conversation_id": "conv-m1",
                "workspace": str(root),
            }
            state_lock = threading.Lock()
            tg = FakeTelegram()
            runner = bridge.AgyRunner(tg, state, state_lock)

            with patch.object(bridge, "STATE_FILE", state_file), \
                 patch.object(bridge, "get_agy_models", return_value=fake_models), \
                 patch.object(bridge, "get_agy_account_info", return_value=fake_acct), \
                 patch.object(bridge, "get_agy_usage", return_value=fake_usage):

                # 1. /model opens interactive panel
                self.assertTrue(bridge.handle_command("/model", 100, tg, runner, state, state_lock))
                self.assertIn("AGY Model", tg.messages[-1])
                self.assertIn("Orchestrator (Neon)", tg.messages[-1])
                markup = tg.markups[-1]
                self.assertIsNotNone(markup)
                cb_datas = [btn["callback_data"] for row in markup["inline_keyboard"] for btn in row]
                self.assertIn("mdl:set:claude-opus-5-5-high", cb_datas)
                self.assertIn("mdl:refresh", cb_datas)
                for cb in cb_datas:
                    self.assertLessEqual(len(cb.encode("utf-8")), 64)

                # 2. Fuzzy switch via `/model opus high`
                self.assertTrue(bridge.handle_command("/model opus high", 100, tg, runner, state, state_lock))
                self.assertEqual(state["model"], "claude-opus-5-5-high")
                self.assertEqual(state["model_label"], "Claude Opus 5.5 (High)")
                saved = json.loads(state_file.read_text(encoding="utf-8"))
                self.assertEqual(saved["model"], "claude-opus-5-5-high")

                # Verify CLI command uses selected model
                cmd = bridge.build_agy_command("hello", "conv-m1", agy_bin="agy", model=state["model"])
                self.assertIn("--model", cmd)
                self.assertEqual(cmd[cmd.index("--model") + 1], "claude-opus-5-5-high")

                # Verify /status reflects model override
                self.assertTrue(bridge.handle_command("/status", 100, tg, runner, state, state_lock))
                self.assertIn("Model: Claude Opus 5.5 (High) (override)", tg.messages[-1])

                # 3. Inline callback switch to gemini-4-neon-high
                cb_set = {
                    "id": "cb-m1",
                    "from": {"id": 1},
                    "message": {"chat": {"id": 100}, "message_id": 55},
                    "data": "mdl:set:gemini-4-neon-high",
                }
                self.assertTrue(bridge.handle_callback_query(cb_set, tg, runner, state, state_lock, {1}))
                self.assertEqual(state["model"], "gemini-4-neon-high")
                self.assertIn("Gemini 4 Neon (High)", tg.edited_panels[-1]["text"])

                # 4. Busy guard rejects model switch while task is running
                with runner.proc_lock:
                    runner.busy = True
                cb_busy = {
                    "id": "cb-m2",
                    "from": {"id": 1},
                    "message": {"chat": {"id": 100}, "message_id": 55},
                    "data": "mdl:reset",
                }
                self.assertTrue(bridge.handle_callback_query(cb_busy, tg, runner, state, state_lock, {1}))
                self.assertEqual(state["model"], "gemini-4-neon-high")
                with runner.proc_lock:
                    runner.busy = False

                # 5. Reset via callback restores default
                cb_reset = {
                    "id": "cb-m3",
                    "from": {"id": 1},
                    "message": {"chat": {"id": 100}, "message_id": 55},
                    "data": "mdl:reset",
                }
                self.assertTrue(bridge.handle_callback_query(cb_reset, tg, runner, state, state_lock, {1}))
                self.assertNotIn("model", state)
                self.assertIn("Reset to default model", tg.edited_panels[-1]["text"])


if __name__ == "__main__":
    unittest.main()
