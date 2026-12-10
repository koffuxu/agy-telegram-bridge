#!/usr/bin/env python3
"""Telegram long-polling bridge for Antigravity CLI (`agy`).

Routes authorized Telegram messages to a persistent `agy` conversation,
streams NDJSON progress events, enforces activity-based and ceiling timeouts,
cleans up child process groups on abort, and formats Markdown responses for Telegram.
"""

import argparse
from collections import deque
import html
import json
import logging
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set, Tuple
import urllib.error
import urllib.request

VERSION = "1.0.0"

HOME = Path.home()
SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = HOME / ".agy-telegram-bridge"
DATA_DIR = DEFAULT_DATA_DIR
STATE_FILE = DATA_DIR / "state.json"
LOG_FILE = DATA_DIR / "bridge.log"

MAX_TG_MSG_LEN = 3900
MAX_TG_HTML_LEN = 3800
DEFAULT_IDLE_TIMEOUT_SECONDS = 600
DEFAULT_MAX_TIMEOUT_SECONDS = 5400
DEFAULT_PROGRESS_DELAY_SECONDS = 15
DEFAULT_PROGRESS_INTERVAL_SECONDS = 45
GRACEFUL_KILL_SECONDS = 5.0

log = logging.getLogger("agy-telegram-bridge")


def configure_logging(log_file: Path, also_stdout: bool = False) -> None:
    """Configure file logging (and optional stdout logging) idempotently."""
    log_file.parent.mkdir(parents=True, exist_ok=True)
    handlers: List[logging.Handler] = [logging.FileHandler(log_file, encoding="utf-8")]
    if also_stdout or sys.stdout.isatty():
        handlers.append(logging.StreamHandler(sys.stdout))

    root_logger = logging.getLogger()
    for existing in list(root_logger.handlers):
        root_logger.removeHandler(existing)
    root_logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
    for h in handlers:
        h.setFormatter(fmt)
        root_logger.addHandler(h)


def resolve_data_dir(cli_data_dir: Optional[str] = None) -> Path:
    """Resolve directory for persistent state.json and bridge.log."""
    raw = (cli_data_dir or os.environ.get("AGY_BRIDGE_DATA_DIR", "")).strip()
    if raw:
        return Path(raw).expanduser().resolve()
    return DEFAULT_DATA_DIR


def resolve_env_file(cli_env_file: Optional[str] = None) -> Path:
    """Resolve .env file path using CLI flag, env var, or standard locations."""
    raw = (cli_env_file or os.environ.get("AGY_BRIDGE_ENV_FILE", "")).strip()
    if raw:
        return Path(raw).expanduser().resolve()
    candidates = [
        Path.cwd() / ".env",
        SCRIPT_DIR / ".env",
        HOME / ".config" / "agy-telegram-bridge" / ".env",
    ]
    for cand in candidates:
        if cand.is_file():
            return cand
    return candidates[-1]


def resolve_agy_bin() -> str:
    """Resolve the `agy` CLI executable path."""
    env_bin = os.environ.get("AGY_BIN", "").strip()
    if env_bin:
        return str(Path(env_bin).expanduser())
    found = shutil.which("agy")
    if found:
        return found
    return str(HOME / ".local" / "bin" / "agy")


def get_default_workspace() -> str:
    """Return default workspace path from env or user home."""
    raw = os.environ.get("AGY_DEFAULT_WORKSPACE", "").strip()
    if raw:
        return str(Path(raw).expanduser().resolve())
    return str(HOME)


def get_default_conversation_id() -> str:
    """Return optional default conversation ID from env."""
    return os.environ.get("AGY_DEFAULT_CONVERSATION_ID", "").strip()


def get_env_bool(name: str, default: bool) -> bool:
    """Parse a boolean from environment variables."""
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    log.warning("Invalid boolean for %s=%r, using default %s", name, raw, default)
    return default


def get_env_int(name: str, default: int) -> int:
    """Parse a non-negative integer from environment variables with fallback."""
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        val = int(raw)
        return val if val >= 0 else default
    except ValueError:
        log.warning("Invalid integer for %s=%r, using default %d", name, raw, default)
        return default


def resolve_timeouts(state: Dict[str, Any]) -> Tuple[int, int]:
    """Resolve (idle_timeout_seconds, max_timeout_seconds) from state, env, and defaults."""
    idle_val = state.get("idle_timeout_seconds")
    if idle_val is not None:
        try:
            idle_timeout = max(0, int(idle_val))
        except (TypeError, ValueError):
            idle_timeout = get_env_int("AGY_IDLE_TIMEOUT_SECONDS", DEFAULT_IDLE_TIMEOUT_SECONDS)
    else:
        idle_timeout = get_env_int("AGY_IDLE_TIMEOUT_SECONDS", DEFAULT_IDLE_TIMEOUT_SECONDS)

    max_val = state.get("max_timeout_seconds")
    if max_val is not None:
        try:
            max_timeout = max(0, int(max_val))
        except (TypeError, ValueError):
            max_timeout = get_env_int(
                "AGY_MAX_TIMEOUT_SECONDS",
                get_env_int("AGY_TIMEOUT_SECONDS", DEFAULT_MAX_TIMEOUT_SECONDS),
            )
    else:
        max_timeout = get_env_int(
            "AGY_MAX_TIMEOUT_SECONDS",
            get_env_int("AGY_TIMEOUT_SECONDS", DEFAULT_MAX_TIMEOUT_SECONDS),
        )

    return idle_timeout, max_timeout


def format_duration(seconds: float, zero_as_unlimited: bool = False) -> str:
    """Format seconds into a compact human-readable duration."""
    total = max(0, int(seconds))
    if total == 0 and zero_as_unlimited:
        return "Unlimited"
    if total < 60:
        return f"{total}s"
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}h {minutes}m" if minutes else f"{hours}h"
    return f"{minutes}m {secs}s" if secs else f"{minutes}m"


def load_env_file(path: Path) -> None:
    """Load KEY=VALUE pairs from env file into os.environ if not already set."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def parse_allowed_ids(raw: str) -> Set[int]:
    """Parse comma-separated Telegram numeric user IDs."""
    ids: Set[int] = set()
    for item in raw.split(","):
        item = item.strip()
        if item.lstrip("-").isdigit():
            ids.add(int(item))
    return ids


def load_state() -> Dict[str, Any]:
    """Load persisted bridge state."""
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
        except Exception as exc:
            log.warning("Failed to parse state.json, using defaults: %s", exc)
    return {
        "conversation_id": get_default_conversation_id(),
        "workspace": get_default_workspace(),
        "offset": 0,
    }


def save_state(state: Dict[str, Any]) -> None:
    """Atomically persist bridge state."""
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(STATE_FILE)


class TelegramClient:
    """Minimal Telegram Bot API client using Python stdlib."""

    def __init__(self, token: str) -> None:
        self.base_url = f"https://api.telegram.org/bot{token}"

    def call(
        self,
        method: str,
        payload: Optional[Dict[str, Any]] = None,
        timeout: int = 40,
        retries: int = 1,
    ) -> Dict[str, Any]:
        url = f"{self.base_url}/{method}"
        data = json.dumps(payload or {}).encode("utf-8")
        last_exc: Optional[Exception] = None
        for attempt in range(retries):
            req = urllib.request.Request(
                url,
                data=data,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                last_exc = exc
                err_body = ""
                try:
                    err_body = exc.read().decode("utf-8", errors="replace")[:500]
                except Exception:
                    pass
                if exc.code in (429, 500, 502, 503, 504) and attempt + 1 < retries:
                    delay = 1.5 * (2 ** attempt)
                    log.warning(
                        "Telegram %s HTTP %d attempt %d/%d (%s), retrying in %.1fs",
                        method,
                        exc.code,
                        attempt + 1,
                        retries,
                        err_body,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                log.warning("Telegram %s HTTP %d: %s", method, exc.code, err_body)
                raise
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                last_exc = exc
                if attempt + 1 < retries:
                    delay = 1.5 * (2 ** attempt)
                    log.warning(
                        "Telegram %s attempt %d/%d failed (%s), retrying in %.1fs",
                        method,
                        attempt + 1,
                        retries,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
        assert last_exc is not None
        raise last_exc

    def get_updates(self, offset: int, timeout: int = 30) -> List[Dict[str, Any]]:
        res = self.call(
            "getUpdates",
            {"offset": offset, "timeout": timeout, "allowed_updates": ["message"]},
            timeout=timeout + 10,
        )
        if not res.get("ok"):
            raise RuntimeError(f"Telegram getUpdates failed: {res}")
        return res.get("result", [])

    def send_chat_action(self, chat_id: int, action: str = "typing") -> None:
        try:
            self.call("sendChatAction", {"chat_id": chat_id, "action": action}, timeout=10)
        except Exception:
            pass

    def send_message_returning_id(self, chat_id: int, text: str) -> Optional[int]:
        """Send a plain-text status message and return its message_id, or None on error."""
        try:
            res = self.call(
                "sendMessage",
                {"chat_id": chat_id, "text": text[:MAX_TG_MSG_LEN]},
                timeout=20,
                retries=2,
            )
            msg = res.get("result") or {}
            msg_id = msg.get("message_id")
            return int(msg_id) if msg_id is not None else None
        except Exception as exc:
            log.warning("Failed to send progress message: %s", exc)
            return None

    def edit_message_text(self, chat_id: int, message_id: int, text: str) -> bool:
        """Edit an existing plain-text message; best-effort without raising."""
        try:
            self.call(
                "editMessageText",
                {"chat_id": chat_id, "message_id": message_id, "text": text[:MAX_TG_MSG_LEN]},
                timeout=20,
                retries=2,
            )
            return True
        except urllib.error.HTTPError as exc:
            err_body = ""
            try:
                err_body = exc.read().decode("utf-8", errors="replace")
            except Exception:
                pass
            if exc.code == 400 and "message is not modified" in err_body.lower():
                return True
            log.warning("Failed to edit progress message %s: HTTP %d %s", message_id, exc.code, err_body[:200])
            return False
        except Exception as exc:
            log.warning("Failed to edit progress message %s: %s", message_id, exc)
            return False

    def send_message(self, chat_id: int, text: str, format_markdown: bool = True) -> None:
        if not format_markdown:
            for chunk in split_message(text, MAX_TG_MSG_LEN):
                self.call("sendMessage", {"chat_id": chat_id, "text": chunk}, timeout=30, retries=3)
            return

        for html_chunk, plain_fallback in markdown_to_telegram_html_chunks(text, MAX_TG_HTML_LEN):
            try:
                self.call(
                    "sendMessage",
                    {"chat_id": chat_id, "text": html_chunk, "parse_mode": "HTML"},
                    timeout=30,
                    retries=3,
                )
            except urllib.error.HTTPError as exc:
                if exc.code == 400:
                    log.warning("Telegram rejected HTML chunk (HTTP 400), falling back to plain text")
                    for plain_chunk in split_message(plain_fallback, MAX_TG_MSG_LEN):
                        self.call("sendMessage", {"chat_id": chat_id, "text": plain_chunk}, timeout=30, retries=3)
                else:
                    raise


def split_message(text: str, limit: int) -> List[str]:
    """Split long text into Telegram-safe chunks, preferring newline boundaries."""
    text = text.strip() or "(empty response)"
    if len(text) <= limit:
        return [text]
    chunks: List[str] = []
    while text:
        if len(text) <= limit:
            chunks.append(text)
            break
        cut = text.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(text[:cut].rstrip())
        text = text[cut:].lstrip("\n")
    return chunks


_FENCE_OPEN_RE = re.compile(r"^ {0,3}```([^\s`]*)\s*$")
_FENCE_CLOSE_RE = re.compile(r"^ {0,3}```\s*$")
_INLINE_CODE_RE = re.compile(r"`([^`\n]+)`")
_LINK_RE = re.compile(r"\[([^\]]+)\]\(([^)\s]+)\)")
_URL_TOKEN_RE = re.compile(r"\[([^\]]+)\]\(\x00URL(\d+)\x00\)")
_HEADING_RE = re.compile(r"^#{1,6}\s+(.+)$")
_QUOTE_RE = re.compile(r"^&gt;\s?(.*)$")
_BOLD_RE = re.compile(r"\*\*(.+?)\*\*")
_STRIKE_RE = re.compile(r"~~(.+?)~~")
_ITALIC_RE = re.compile(r"(?<!\*)\*(?!\s)([^*\n]+?)(?<!\s)\*(?!\*)")
_LANG_SAFE_RE = re.compile(r"^[a-z0-9_+-]+$")
_PLAIN_LANGS = {"text", "plain", "txt", "plaintext"}


def _parse_markdown_blocks(text: str) -> List[Tuple[str, str, str]]:
    """Split Markdown text into ('code', lang, body) and ('text', '', body) blocks."""
    blocks: List[Tuple[str, str, str]] = []
    text_lines: List[str] = []
    code_lines: List[str] = []
    in_code = False
    code_lang = ""

    for line in text.splitlines():
        if not in_code:
            m = _FENCE_OPEN_RE.match(line)
            if m:
                if text_lines:
                    blocks.append(("text", "", "\n".join(text_lines)))
                    text_lines = []
                in_code = True
                code_lang = m.group(1) or ""
                code_lines = []
            else:
                text_lines.append(line)
        else:
            if _FENCE_CLOSE_RE.match(line):
                blocks.append(("code", code_lang, "\n".join(code_lines)))
                in_code = False
                code_lang = ""
                code_lines = []
            else:
                code_lines.append(line)

    if in_code:
        blocks.append(("code", code_lang, "\n".join(code_lines)))
    elif text_lines:
        blocks.append(("text", "", "\n".join(text_lines)))

    return blocks


def _wrap_code_html(lang: str, content: str) -> str:
    """Wrap code block content as Telegram HTML <pre> (with optional language class)."""
    escaped = html.escape(content, quote=False)
    clean_lang = lang.strip().lower()
    if clean_lang and clean_lang not in _PLAIN_LANGS and _LANG_SAFE_RE.match(clean_lang):
        return f'<pre><code class="language-{clean_lang}">{escaped}</code></pre>'
    return f"<pre>{escaped}</pre>"


def _format_inline_and_lines(text: str) -> str:
    """Convert non-code Markdown text to Telegram-safe HTML without altering underscore identifiers."""
    inline_codes: List[str] = []

    def _save_code(m: re.Match) -> str:
        idx = len(inline_codes)
        inline_codes.append(f"<code>{html.escape(m.group(1), quote=False)}</code>")
        return f"\x00IC{idx}\x00"

    work = _INLINE_CODE_RE.sub(_save_code, text)

    urls: List[str] = []

    def _save_link(m: re.Match) -> str:
        idx = len(urls)
        urls.append(m.group(2))
        return f"[{m.group(1)}](\x00URL{idx}\x00)"

    work = _LINK_RE.sub(_save_link, work)
    work = html.escape(work, quote=False)

    out_lines: List[str] = []
    quote_buf: List[str] = []

    def _flush_quote() -> None:
        if quote_buf:
            out_lines.append("<blockquote>" + "\n".join(quote_buf) + "</blockquote>")
            quote_buf.clear()

    for line in work.split("\n"):
        qm = _QUOTE_RE.match(line)
        if qm:
            quote_buf.append(qm.group(1))
            continue
        _flush_quote()
        hm = _HEADING_RE.match(line)
        if hm:
            out_lines.append(f"<b>{hm.group(1)}</b>")
        else:
            out_lines.append(line)
    _flush_quote()

    work = "\n".join(out_lines)
    work = _BOLD_RE.sub(r"<b>\1</b>", work)
    work = _STRIKE_RE.sub(r"<s>\1</s>", work)
    work = _ITALIC_RE.sub(r"<i>\1</i>", work)

    def _restore_link(m: re.Match) -> str:
        label = m.group(1)
        raw_url = urls[int(m.group(2))]
        if raw_url.startswith(("http://", "https://")):
            safe_url = html.escape(raw_url, quote=True)
            return f'<a href="{safe_url}">{label}</a>'
        return label

    work = _URL_TOKEN_RE.sub(_restore_link, work)

    for idx, code_html in enumerate(inline_codes):
        work = work.replace(f"\x00IC{idx}\x00", code_html)

    return work


def _split_code_block_units(lang: str, body: str, limit: int) -> List[Tuple[str, str]]:
    """Ensure a code block fits within `limit` by splitting on lines/chars if needed."""
    wrapped = _wrap_code_html(lang, body)
    if len(wrapped) <= limit:
        return [(wrapped, body)]

    units: List[Tuple[str, str]] = []
    buf: List[str] = []
    for line in body.split("\n"):
        candidate = "\n".join(buf + [line]) if buf else line
        if len(_wrap_code_html(lang, candidate)) <= limit:
            buf.append(line)
            continue
        if buf:
            part = "\n".join(buf)
            units.append((_wrap_code_html(lang, part), part))
            buf = []
        if len(_wrap_code_html(lang, line)) <= limit:
            buf = [line]
        else:
            overhead = len(_wrap_code_html(lang, ""))
            step = max(1, (limit - overhead) // 6)
            pos = 0
            while pos < len(line):
                end = min(len(line), pos + step)
                while end < len(line) and len(_wrap_code_html(lang, line[pos:end + 1])) <= limit:
                    end += 1
                sub = line[pos:end]
                units.append((_wrap_code_html(lang, sub), sub))
                pos = end
    if buf:
        part = "\n".join(buf)
        units.append((_wrap_code_html(lang, part), part))
    return units


def _split_text_block_units(body: str, limit: int) -> List[Tuple[str, str]]:
    """Ensure a text block fits within `limit` by splitting on paragraphs/lines/chars."""
    formatted = _format_inline_and_lines(body)
    if len(formatted) <= limit:
        return [(formatted, body)]

    units: List[Tuple[str, str]] = []
    for para in body.split("\n\n"):
        para_fmt = _format_inline_and_lines(para)
        if len(para_fmt) <= limit:
            units.append((para_fmt, para))
            continue
        buf: List[str] = []
        for line in para.split("\n"):
            cand = "\n".join(buf + [line]) if buf else line
            if len(_format_inline_and_lines(cand)) <= limit:
                buf.append(line)
                continue
            if buf:
                part = "\n".join(buf)
                units.append((_format_inline_and_lines(part), part))
                buf = []
            if len(_format_inline_and_lines(line)) <= limit:
                buf = [line]
            else:
                for sub in split_message(line, max(1, limit // 2)):
                    esc = html.escape(sub, quote=False)
                    if len(esc) <= limit:
                        units.append((esc, sub))
                    else:
                        pos = 0
                        while pos < len(sub):
                            end = min(len(sub), pos + max(1, limit // 6))
                            while end < len(sub) and len(html.escape(sub[pos:end + 1], quote=False)) <= limit:
                                end += 1
                            piece = sub[pos:end]
                            units.append((html.escape(piece, quote=False), piece))
                            pos = end
        if buf:
            part = "\n".join(buf)
            units.append((_format_inline_and_lines(part), part))
    return units


def markdown_to_telegram_html_chunks(text: str, limit: int = MAX_TG_HTML_LEN) -> List[Tuple[str, str]]:
    """Convert Markdown to Telegram HTML chunks, returning (html_chunk, plain_fallback) pairs."""
    cleaned = text.strip() or "(empty response)"
    blocks = _parse_markdown_blocks(cleaned)

    units: List[Tuple[str, str]] = []
    for kind, lang, body in blocks:
        if kind == "code":
            units.extend(_split_code_block_units(lang, body, limit))
        else:
            units.extend(_split_text_block_units(body, limit))

    if not units:
        esc = html.escape(cleaned, quote=False)
        return [(esc, cleaned)]

    chunks: List[Tuple[str, str]] = []
    cur_html = ""
    cur_plain = ""
    for unit_html, unit_plain in units:
        if not cur_html:
            cur_html = unit_html
            cur_plain = unit_plain
        elif len(cur_html) + 1 + len(unit_html) <= limit:
            cur_html += "\n" + unit_html
            cur_plain += "\n" + unit_plain
        else:
            chunks.append((cur_html, cur_plain))
            cur_html = unit_html
            cur_plain = unit_plain
    if cur_html:
        chunks.append((cur_html, cur_plain))
    return chunks


def _terminate_process_group(proc: subprocess.Popen, grace_seconds: float = GRACEFUL_KILL_SECONDS) -> None:
    """Gracefully terminate a process group with SIGTERM, escalating to SIGKILL if needed."""
    if proc.poll() is not None:
        return
    try:
        pgid = os.getpgid(proc.pid)
    except (ProcessLookupError, PermissionError, OSError):
        return

    try:
        os.killpg(pgid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        return

    deadline = time.monotonic() + max(0.0, grace_seconds)
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.2)

    if proc.poll() is None:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            pass
        try:
            proc.wait(timeout=5)
        except (subprocess.TimeoutExpired, ProcessLookupError, OSError):
            pass


def _describe_step_update(payload: Dict[str, Any]) -> Tuple[str, bool]:
    """Return (human_readable_stage, is_tool_step) for an agy stream-json step_update."""
    step_type = str(payload.get("step_type") or "").strip()
    step_state = str(payload.get("state") or "").strip().upper()
    tool_info = payload.get("tool_info") if isinstance(payload.get("tool_info"), dict) else {}
    tool_name = str(payload.get("tool_name") or tool_info.get("name") or "").strip()

    subagent_info = payload.get("subagent_info") if isinstance(payload.get("subagent_info"), dict) else None
    if subagent_info:
        roles: List[str] = []
        for sa in subagent_info.get("subagents") or []:
            if isinstance(sa, dict):
                role = sa.get("role") or sa.get("type_name")
                if role:
                    roles.append(str(role))
        role_text = ", ".join(roles[:3]) if roles else "subagent"
        state_label = "done" if step_state == "DONE" else "running"
        return f"Subagent {role_text} [{state_label}]", bool(tool_name or step_type == "tool")

    if step_type == "tool" or tool_name:
        params = tool_info.get("parameters") if isinstance(tool_info.get("parameters"), dict) else {}
        summary = ""
        if params:
            if params.get("toolSummary"):
                summary = str(params["toolSummary"]).strip()
            elif params.get("CommandLine"):
                summary = str(params["CommandLine"]).strip().splitlines()[0][:45]
            elif params.get("Path"):
                summary = Path(str(params["Path"])).name
            elif params.get("Role"):
                summary = str(params["Role"]).strip()
        state_label = "done" if step_state == "DONE" else "running"
        name_display = tool_name or "tool"
        if summary:
            return f"Tool {name_display}({summary}) [{state_label}]", True
        return f"Tool {name_display} [{state_label}]", True

    if step_type == "agent_response":
        return "Generating response...", False
    if step_type == "checkpoint":
        return "Saving checkpoint...", False
    if step_type == "user_input":
        return "Planning...", False
    if step_type:
        return f"{step_type} ({step_state or 'ACTIVE'})", False
    return "Working...", False


def build_agy_command(prompt: str, conv_id: str, agy_bin: Optional[str] = None) -> List[str]:
    """Build the `agy` CLI invocation from environment configuration."""
    cmd = [
        agy_bin or resolve_agy_bin(),
        "-p",
        prompt,
        "--output-format",
        "stream-json",
    ]
    if get_env_bool("AGY_SKIP_PERMISSIONS", True):
        cmd.append("--dangerously-skip-permissions")
    if get_env_bool("AGY_SANDBOX", False):
        cmd.append("--sandbox")

    model = os.environ.get("AGY_MODEL", "").strip()
    if model:
        cmd.extend(["--model", model])

    effort = os.environ.get("AGY_EFFORT", "").strip()
    if effort:
        cmd.extend(["--effort", effort])

    extra_raw = os.environ.get("AGY_EXTRA_ARGS", "").strip()
    if extra_raw:
        cmd.extend(shlex.split(extra_raw))

    if conv_id:
        cmd.extend(["--conversation", conv_id])

    return cmd


class AgyRunner:
    """Manages single-flight streaming execution of `agy -p` tasks."""

    def __init__(self, tg: TelegramClient, state: Dict[str, Any], state_lock: threading.Lock) -> None:
        self.tg = tg
        self.state = state
        self.state_lock = state_lock
        self.proc_lock = threading.Lock()
        self.current_proc: Optional[subprocess.Popen] = None
        self.busy = False
        self.cancel_event = threading.Event()
        self.task_info: Optional[Dict[str, Any]] = None

    def is_busy(self) -> bool:
        with self.proc_lock:
            return self.busy

    def get_status_snapshot(self) -> Optional[Dict[str, Any]]:
        """Return a snapshot of the active task if busy, else None."""
        with self.proc_lock:
            if not self.busy or not self.task_info:
                return None
            now = time.monotonic()
            snap = dict(self.task_info)
            snap["elapsed"] = now - snap["start_time"]
            snap["idle"] = now - snap["last_activity"]
            return snap

    def cancel(self) -> bool:
        with self.proc_lock:
            if self.busy and self.current_proc and self.current_proc.poll() is None:
                self.cancel_event.set()
                return True
            return False

    def _persist_conversation_id(self, new_conv_id: str) -> None:
        if not new_conv_id:
            return
        with self.state_lock:
            if self.state.get("conversation_id") != new_conv_id:
                self.state["conversation_id"] = new_conv_id
                save_state(self.state)
        with self.proc_lock:
            if self.task_info is not None:
                self.task_info["conv_id"] = new_conv_id

    def run_prompt(self, chat_id: int, prompt: str) -> None:
        with self.proc_lock:
            if self.busy:
                self.tg.send_message(chat_id, "⏳ Another task is currently running. Please wait or send /cancel.")
                return
            self.cancel_event.clear()
            self.busy = True
            now = time.monotonic()

        stop_typing = threading.Event()

        def typing_loop() -> None:
            while not stop_typing.is_set():
                self.tg.send_chat_action(chat_id, "typing")
                stop_typing.wait(4.0)

        typing_thread = threading.Thread(target=typing_loop, daemon=True)
        typing_thread.start()

        progress_msg_id: Optional[int] = None
        last_progress_update = 0.0

        try:
            with self.state_lock:
                conv_id = self.state.get("conversation_id") or ""
                workspace = self.state.get("workspace") or get_default_workspace()

            with self.proc_lock:
                self.task_info = {
                    "prompt": prompt,
                    "start_time": now,
                    "last_activity": now,
                    "step_count": 0,
                    "tool_calls": 0,
                    "last_stage": "Starting agy...",
                    "conv_id": conv_id,
                    "pid": None,
                }

            cmd = build_agy_command(prompt, conv_id)

            log.info("Running agy in %s (conv=%s): %s", workspace, conv_id or "<new>", prompt[:120])
            proc = subprocess.Popen(
                cmd,
                cwd=workspace,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                start_new_session=True,
            )
            with self.proc_lock:
                self.current_proc = proc
                if self.task_info is not None:
                    self.task_info["pid"] = proc.pid

            stream_lock = threading.Lock()
            stderr_tail: Deque[str] = deque(maxlen=200)
            raw_stdout_tail: Deque[str] = deque(maxlen=200)
            streamed_text_parts: List[str] = []
            result_payload: Optional[Dict[str, Any]] = None
            seen_done_steps: Set[Any] = set()
            seen_tool_steps: Set[Any] = set()

            def touch_activity() -> None:
                with self.proc_lock:
                    if self.task_info is not None:
                        self.task_info["last_activity"] = time.monotonic()

            def read_stderr() -> None:
                if proc.stderr is None:
                    return
                try:
                    for raw_line in proc.stderr:
                        line = raw_line.rstrip("\r\n")
                        if line:
                            touch_activity()
                            with stream_lock:
                                stderr_tail.append(line)
                except Exception as exc:
                    log.debug("stderr reader exited: %s", exc)

            def read_stdout() -> None:
                nonlocal result_payload
                if proc.stdout is None:
                    return
                try:
                    for raw_line in proc.stdout:
                        line = raw_line.strip()
                        if not line:
                            continue
                        touch_activity()
                        try:
                            obj = json.loads(line)
                        except json.JSONDecodeError:
                            with stream_lock:
                                raw_stdout_tail.append(line)
                            continue

                        if not isinstance(obj, dict):
                            continue

                        event = obj.get("event")
                        if event == "init":
                            init_data = obj.get("init") if isinstance(obj.get("init"), dict) else {}
                            model = init_data.get("model")
                            stage = f"Session initialized ({model})" if model else "Session initialized..."
                            with self.proc_lock:
                                if self.task_info is not None:
                                    self.task_info["last_stage"] = stage
                        elif event == "step_update":
                            payload = obj.get("step_update") if isinstance(obj.get("step_update"), dict) else {}
                            step_conv_id = str(payload.get("conversation_id") or "").strip()
                            if step_conv_id:
                                self._persist_conversation_id(step_conv_id)

                            delta = payload.get("text_delta")
                            if isinstance(delta, str) and delta:
                                with stream_lock:
                                    streamed_text_parts.append(delta)

                            stage, is_tool = _describe_step_update(payload)
                            step_idx = payload.get("step_index")
                            step_state = str(payload.get("state") or "").upper()
                            with stream_lock:
                                if step_idx is not None and step_state == "DONE":
                                    seen_done_steps.add(step_idx)
                                if step_idx is not None and is_tool:
                                    seen_tool_steps.add(step_idx)
                                step_cnt = len(seen_done_steps)
                                tool_cnt = len(seen_tool_steps)

                            with self.proc_lock:
                                if self.task_info is not None:
                                    self.task_info["last_stage"] = stage
                                    self.task_info["step_count"] = step_cnt
                                    self.task_info["tool_calls"] = tool_cnt
                        elif event == "result":
                            payload = obj.get("result") if isinstance(obj.get("result"), dict) else {}
                            with stream_lock:
                                result_payload = payload
                            res_conv_id = str(payload.get("conversation_id") or "").strip()
                            if res_conv_id:
                                self._persist_conversation_id(res_conv_id)
                        elif "response" in obj and "status" in obj:
                            with stream_lock:
                                result_payload = obj
                            res_conv_id = str(obj.get("conversation_id") or "").strip()
                            if res_conv_id:
                                self._persist_conversation_id(res_conv_id)
                except Exception as exc:
                    log.debug("stdout reader exited: %s", exc)

            stdout_thread = threading.Thread(target=read_stdout, daemon=True)
            stderr_thread = threading.Thread(target=read_stderr, daemon=True)
            stdout_thread.start()
            stderr_thread.start()

            outcome = "completed"
            abort_reason = ""

            while proc.poll() is None:
                with self.state_lock:
                    idle_timeout, max_timeout = resolve_timeouts(self.state)
                progress_delay = get_env_int("AGY_PROGRESS_DELAY_SECONDS", DEFAULT_PROGRESS_DELAY_SECONDS)
                progress_interval = get_env_int("AGY_PROGRESS_INTERVAL_SECONDS", DEFAULT_PROGRESS_INTERVAL_SECONDS)

                cur_time = time.monotonic()
                with self.proc_lock:
                    snap = dict(self.task_info) if self.task_info else {}
                start_t = float(snap.get("start_time", cur_time))
                last_act = float(snap.get("last_activity", cur_time))
                elapsed = cur_time - start_t
                idle = cur_time - last_act

                if self.cancel_event.is_set():
                    outcome = "cancelled"
                    abort_reason = f"Cancelled by user after {format_duration(elapsed)}"
                    log.info("Cancelling agy pid=%s after %.1fs", proc.pid, elapsed)
                    _terminate_process_group(proc)
                    break

                if idle_timeout > 0 and idle >= idle_timeout:
                    outcome = "idle_timeout"
                    abort_reason = (
                        f"Idle timeout (no output for {format_duration(idle)}, "
                        f"elapsed {format_duration(elapsed)})"
                    )
                    log.warning("agy pid=%s idle timeout (idle=%.1fs, elapsed=%.1fs)", proc.pid, idle, elapsed)
                    _terminate_process_group(proc)
                    break

                if max_timeout > 0 and elapsed >= max_timeout:
                    outcome = "max_timeout"
                    abort_reason = f"Max duration timeout reached ({format_duration(max_timeout)})"
                    log.warning("agy pid=%s max timeout (elapsed=%.1fs)", proc.pid, elapsed)
                    _terminate_process_group(proc)
                    break

                if progress_interval > 0 and elapsed >= progress_delay:
                    stage = str(snap.get("last_stage") or "Working...")
                    tools = int(snap.get("tool_calls", 0))
                    active_conv = str(snap.get("conv_id") or "")
                    short_conv = active_conv[:8] if active_conv else "new"
                    progress_text = (
                        f"⏳ Task running ({format_duration(elapsed)} elapsed)\n"
                        f"Stage: {stage}\n"
                        f"Last activity: {format_duration(idle)} ago | Tool calls: {tools}\n"
                        f"Session: {short_conv} | Send /cancel to abort"
                    )
                    if progress_msg_id is None:
                        progress_msg_id = self.tg.send_message_returning_id(chat_id, progress_text)
                        last_progress_update = cur_time
                    elif cur_time - last_progress_update >= progress_interval:
                        self.tg.edit_message_text(chat_id, progress_msg_id, progress_text)
                        last_progress_update = cur_time

                time.sleep(1.0)

            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
            stdout_thread.join(timeout=5)
            stderr_thread.join(timeout=5)

            with self.proc_lock:
                final_snap = dict(self.task_info) if self.task_info else {}
            total_elapsed = time.monotonic() - float(final_snap.get("start_time", now))
            final_tools = int(final_snap.get("tool_calls", 0))
            final_conv = str(final_snap.get("conv_id") or conv_id or "")

            def update_progress_banner(banner: str) -> None:
                if progress_msg_id is not None:
                    self.tg.edit_message_text(chat_id, progress_msg_id, banner)

            log.info(
                "Finished agy (conv=%s, rc=%s, outcome=%s, elapsed=%.1fs, tools=%d)",
                final_conv or "<none>",
                proc.returncode,
                outcome,
                total_elapsed,
                final_tools,
            )

            if outcome == "cancelled":
                update_progress_banner(
                    f"🛑 Task cancelled ({format_duration(total_elapsed)}, {final_tools} tool calls)"
                )
                conv_hint = (
                    f"\nSession `{final_conv}` is preserved; send a message to continue."
                    if final_conv
                    else ""
                )
                self.tg.send_message(chat_id, f"🛑 {abort_reason}.{conv_hint}")
                return

            if outcome in ("idle_timeout", "max_timeout"):
                update_progress_banner(
                    f"❌ Task timed out ({format_duration(total_elapsed)}, {final_tools} tool calls)"
                )
                conv_hint = (
                    f"\nSession `{final_conv}` is preserved. Reply to continue, or use `/timeout` to adjust limits."
                    if final_conv
                    else "\nUse `/timeout` to adjust timeout limits."
                )
                self.tg.send_message(chat_id, f"❌ {abort_reason}. Task terminated.{conv_hint}")
                return

            with stream_lock:
                res_data = result_payload
                streamed_reply = "".join(streamed_text_parts).strip()
                err_lines = "\n".join(stderr_tail).strip()
                raw_out = "\n".join(raw_stdout_tail).strip()

            if res_data is not None:
                reply = (res_data.get("response") or "").strip() or streamed_reply
                if proc.returncode != 0 and not reply:
                    update_progress_banner(f"❌ Task failed ({format_duration(total_elapsed)})")
                    err_detail = str(res_data.get("error") or err_lines or f"exit code {proc.returncode}").strip()
                    self.tg.send_message(chat_id, f"❌ agy failed (code={proc.returncode}):\n{err_detail[:3000]}")
                    return
                update_progress_banner(
                    f"✅ Task completed ({format_duration(total_elapsed)}, {final_tools} tool calls)"
                )
                self.tg.send_message(chat_id, reply or f"(status={res_data.get('status')}, empty response)")
                return

            if proc.returncode != 0:
                update_progress_banner(f"❌ Task failed ({format_duration(total_elapsed)})")
                err_msg = (err_lines or raw_out or f"exit code {proc.returncode}").strip()
                self.tg.send_message(chat_id, f"❌ agy failed (code={proc.returncode}):\n{err_msg[:3000]}")
                return

            update_progress_banner(
                f"✅ Task completed ({format_duration(total_elapsed)}, {final_tools} tool calls)"
            )
            self.tg.send_message(chat_id, streamed_reply or raw_out or "(empty output)")
        except Exception as exc:
            log.exception("Unexpected error running agy")
            try:
                self.tg.send_message(chat_id, f"❌ Bridge execution error: {exc}")
            except Exception:
                log.exception("Failed to send error notification to Telegram")
        finally:
            stop_typing.set()
            with self.proc_lock:
                self.current_proc = None
                self.busy = False
                self.task_info = None
                self.cancel_event.clear()


def handle_command(
    text: str,
    chat_id: int,
    tg: TelegramClient,
    runner: AgyRunner,
    state: Dict[str, Any],
    state_lock: threading.Lock,
) -> bool:
    """Handle slash commands. Returns True if handled."""
    parts = text.strip().split(maxsplit=1)
    cmd = parts[0].split("@")[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd in ("/start", "/help"):
        with state_lock:
            conv = state.get("conversation_id") or "<unbound, next message starts a new session>"
            ws = state.get("workspace") or get_default_workspace()
            idle_t, max_t = resolve_timeouts(state)
        tg.send_message(
            chat_id,
            "🤖 Antigravity (`agy`) Telegram Bridge connected.\n\n"
            f"Session: `{conv}`\n"
            f"Workspace: `{ws}`\n"
            f"Timeouts: idle `{format_duration(idle_t, True)}` / max `{format_duration(max_t, True)}`\n\n"
            "Commands:\n"
            "/status - Show session and task status\n"
            "/new - Start a new conversation\n"
            "/use <conversation_id> - Switch to an existing conversation\n"
            "/cd <path> - Change working directory\n"
            "/timeout [idle|max <sec>|reset] - View or update timeout limits\n"
            "/cancel - Abort the currently running task\n"
            "Send any plain text message to run a prompt.",
        )
        return True

    if cmd == "/status":
        with state_lock:
            conv = state.get("conversation_id") or "<unbound>"
            ws = state.get("workspace") or get_default_workspace()
            idle_t, max_t = resolve_timeouts(state)
        snap = runner.get_status_snapshot()
        if snap:
            prompt_preview = str(snap.get("prompt") or "").replace("\n", " ")[:60]
            msg = (
                f"Status: Running ⏳ (PID {snap.get('pid')})\n"
                f"Elapsed: {format_duration(snap['elapsed'])} | Last activity: {format_duration(snap['idle'])} ago\n"
                f"Stage: {snap.get('last_stage')}\n"
                f"Tool calls: {snap.get('tool_calls', 0)}\n"
                f"Prompt: {prompt_preview}\n"
                f"Session ID: {snap.get('conv_id') or conv}\n"
                f"Workspace: {ws}\n"
                f"Timeouts: idle {format_duration(idle_t, True)} / max {format_duration(max_t, True)}"
            )
        else:
            msg = (
                f"Status: Idle ✅\n"
                f"Session ID: {conv}\n"
                f"Workspace: {ws}\n"
                f"Timeouts: idle {format_duration(idle_t, True)} / max {format_duration(max_t, True)}"
            )
        tg.send_message(chat_id, msg)
        return True

    if cmd == "/timeout":
        if not arg:
            with state_lock:
                idle_t, max_t = resolve_timeouts(state)
            tg.send_message(
                chat_id,
                f"⏱️ Current timeouts:\n"
                f"- Idle timeout (`idle`): `{idle_t}s` ({format_duration(idle_t, True)})\n"
                f"- Max duration (`max`): `{max_t}s` ({format_duration(max_t, True)})\n\n"
                "Usage:\n"
                "`/timeout idle <seconds>` - Set idle timeout (`0` = unlimited)\n"
                "`/timeout max <seconds>` or `/timeout <seconds>` - Set max duration (`0` = unlimited)\n"
                "`/timeout reset` - Restore defaults",
            )
            return True

        sub_parts = arg.split()
        if len(sub_parts) == 1 and sub_parts[0].lower() == "reset":
            with state_lock:
                state.pop("idle_timeout_seconds", None)
                state.pop("max_timeout_seconds", None)
                save_state(state)
                idle_t, max_t = resolve_timeouts(state)
            tg.send_message(
                chat_id,
                f"🔄 Timeout overrides cleared: idle `{format_duration(idle_t, True)}` / max `{format_duration(max_t, True)}`.",
            )
            return True

        if len(sub_parts) == 1 and sub_parts[0].isdigit():
            val = int(sub_parts[0])
            with state_lock:
                state["max_timeout_seconds"] = val
                save_state(state)
                idle_t, max_t = resolve_timeouts(state)
            tg.send_message(
                chat_id,
                f"✅ Max timeout updated to `{val}s` ({format_duration(max_t, True)}); idle remains `{format_duration(idle_t, True)}`.",
            )
            return True

        if len(sub_parts) == 2 and sub_parts[0].lower() in ("idle", "max") and sub_parts[1].isdigit():
            target_key = "idle_timeout_seconds" if sub_parts[0].lower() == "idle" else "max_timeout_seconds"
            val = int(sub_parts[1])
            with state_lock:
                state[target_key] = val
                save_state(state)
                idle_t, max_t = resolve_timeouts(state)
            tg.send_message(
                chat_id,
                f"✅ Timeouts updated: idle `{format_duration(idle_t, True)}` / max `{format_duration(max_t, True)}`.",
            )
            return True

        tg.send_message(
            chat_id,
            "❌ Invalid arguments.\nUsage:\n"
            "`/timeout` - View current limits\n"
            "`/timeout idle <seconds>` - Set idle timeout (0 = unlimited)\n"
            "`/timeout max <seconds>` - Set max duration (0 = unlimited)\n"
            "`/timeout reset` - Restore defaults",
        )
        return True

    if cmd == "/new":
        if runner.is_busy():
            tg.send_message(chat_id, "⏳ A task is currently running. Send /cancel or wait for it to finish before /new.")
            return True
        with state_lock:
            state["conversation_id"] = ""
            save_state(state)
        tg.send_message(chat_id, "🆕 Session reset. Your next message will start a new agy conversation.")
        return True

    if cmd == "/use":
        if not arg:
            tg.send_message(chat_id, "Usage: /use <conversation_id>")
            return True
        with state_lock:
            state["conversation_id"] = arg
            save_state(state)
        tg.send_message(chat_id, f"🔗 Bound to session: `{arg}`")
        return True

    if cmd == "/cd":
        if not arg:
            tg.send_message(chat_id, "Usage: /cd <path>")
            return True
        target = Path(arg).expanduser().resolve()
        if not target.is_dir():
            tg.send_message(chat_id, f"❌ Directory does not exist: `{target}`")
            return True
        with state_lock:
            state["workspace"] = str(target)
            save_state(state)
        tg.send_message(chat_id, f"📁 Workspace changed to: `{target}`")
        return True

    if cmd == "/cancel":
        if runner.cancel():
            tg.send_message(chat_id, "🛑 Cancellation signal sent.")
        else:
            tg.send_message(chat_id, "No task is currently running.")
        return True

    return False


def run_check(env_file: Path, data_dir: Path) -> int:
    """Validate configuration and environment without printing secret values."""
    errors: List[str] = []
    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    allowed_raw = os.environ.get("TELEGRAM_ALLOWED_USER_IDS", "").strip()
    allowed_ids = parse_allowed_ids(allowed_raw)
    agy_bin = resolve_agy_bin()
    workspace = Path(get_default_workspace())

    if not token or token == "YOUR_BOT_TOKEN_HERE":
        errors.append(f"TELEGRAM_BOT_TOKEN is missing or still a placeholder (checked {env_file})")
    if not allowed_ids:
        errors.append(f"TELEGRAM_ALLOWED_USER_IDS is missing or contains no valid numeric IDs (checked {env_file})")
    if not (Path(agy_bin).is_file() and os.access(agy_bin, os.X_OK)):
        errors.append(f"agy binary not found or not executable at: {agy_bin}")
    if not workspace.is_dir():
        errors.append(f"Default workspace directory does not exist: {workspace}")

    print(f"agy-telegram-bridge v{VERSION} configuration check")
    print(f"  env_file:   {env_file} ({'found' if env_file.is_file() else 'not found'})")
    print(f"  data_dir:   {data_dir}")
    print(f"  agy_bin:    {agy_bin}")
    print(f"  workspace:  {workspace}")
    print(f"  token:      {'configured' if token and token != 'YOUR_BOT_TOKEN_HERE' else 'MISSING'}")
    print(f"  allowed_id: {sorted(allowed_ids) if allowed_ids else 'MISSING'}")

    if errors:
        print("\nCheck FAILED:")
        for err in errors:
            print(f"  - {err}")
        return 1

    print("\nCheck PASSED.")
    return 0


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="agy-telegram-bridge",
        description="Zero-dependency Telegram long-polling bridge for Antigravity CLI (agy).",
    )
    parser.add_argument("--env-file", help="Path to .env file containing TELEGRAM_BOT_TOKEN and settings")
    parser.add_argument("--data-dir", help="Directory for persistent state.json and bridge.log")
    parser.add_argument("--check", action="store_true", help="Validate configuration and exit without starting polling")
    parser.add_argument("--version", action="store_true", help="Print version and exit")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    global DATA_DIR, STATE_FILE, LOG_FILE

    args = parse_args(argv)
    if args.version:
        print(f"agy-telegram-bridge {VERSION}")
        return 0

    DATA_DIR = resolve_data_dir(args.data_dir)
    STATE_FILE = DATA_DIR / "state.json"
    LOG_FILE = DATA_DIR / "bridge.log"

    env_file = resolve_env_file(args.env_file)
    load_env_file(env_file)

    if args.check:
        return run_check(env_file, DATA_DIR)

    configure_logging(LOG_FILE)

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    allowed_raw = os.environ.get("TELEGRAM_ALLOWED_USER_IDS", "").strip()

    if not token or token == "YOUR_BOT_TOKEN_HERE":
        log.error("Missing TELEGRAM_BOT_TOKEN in %s", env_file)
        return 1

    allowed_ids = parse_allowed_ids(allowed_raw)
    if not allowed_ids:
        log.error("Missing valid TELEGRAM_ALLOWED_USER_IDS in %s", env_file)
        return 1

    tg = TelegramClient(token)
    state = load_state()
    state_lock = threading.Lock()
    runner = AgyRunner(tg, state, state_lock)

    running = True

    def handle_sig(signum: int, _frame: Any) -> None:
        nonlocal running
        log.info("Received signal %s, shutting down...", signum)
        running = False

    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    idle_t, max_t = resolve_timeouts(state)
    log.info(
        "agy-telegram-bridge v%s started (allowed_users=%s, conv=%s, idle_timeout=%ss, max_timeout=%ss)",
        VERSION,
        sorted(allowed_ids),
        state.get("conversation_id") or "<new>",
        idle_t,
        max_t,
    )

    while running:
        try:
            with state_lock:
                offset = int(state.get("offset", 0))
            updates = tg.get_updates(offset=offset, timeout=30)
            for upd in updates:
                upd_id = upd.get("update_id", 0)
                with state_lock:
                    state["offset"] = max(int(state.get("offset", 0)), upd_id + 1)
                    save_state(state)

                msg = upd.get("message") or {}
                text = (msg.get("text") or "").strip()
                user_id = (msg.get("from") or {}).get("id")
                chat_id = (msg.get("chat") or {}).get("id")

                if not text or user_id is None or chat_id is None:
                    continue

                if int(user_id) not in allowed_ids:
                    log.warning("Unauthorized access attempt from user_id=%s chat_id=%s", user_id, chat_id)
                    continue

                if text.startswith("/") and handle_command(text, int(chat_id), tg, runner, state, state_lock):
                    continue

                threading.Thread(
                    target=runner.run_prompt,
                    args=(int(chat_id), text),
                    daemon=True,
                ).start()

        except urllib.error.HTTPError as exc:
            log.error("Telegram HTTP error: %s", exc)
            time.sleep(5)
        except Exception as exc:
            log.error("Polling error: %s", exc)
            time.sleep(5)

    return 0


if __name__ == "__main__":
    sys.exit(main())
