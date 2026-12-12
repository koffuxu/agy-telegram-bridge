#!/usr/bin/env python3
"""Telegram long-polling bridge for Antigravity CLI (`agy`).

Routes authorized Telegram messages to a persistent `agy` conversation,
streams NDJSON progress events, enforces activity-based and ceiling timeouts,
cleans up child process groups on abort, and formats Markdown responses for Telegram.
"""

import argparse
import base64
from collections import deque
from datetime import datetime, timezone
import html
import json
import logging
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from typing import Any, Deque, Dict, List, Optional, Set, Tuple
import urllib.error
import urllib.request
import uuid

VERSION = "1.2.3"

AGY_KEYRING_SERVICE = "gemini"
AGY_KEYRING_ACCOUNT = "antigravity"
GO_KEYRING_BASE64_PREFIX = "go-keyring-base64:"

HOME = Path.home()
SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = HOME / ".agy-telegram-bridge"
DEFAULT_AGY_DATA_DIR = HOME / ".gemini" / "antigravity-cli"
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
USAGE_CACHE_TTL_SECONDS = 60.0
MODELS_CACHE_TTL_SECONDS = 300.0
MEDIA_GROUP_DEBOUNCE_SECONDS = 1.5
MAX_INBOX_IMAGE_BYTES = 25 * 1024 * 1024
MAX_INBOX_FILES = 100
IMAGE_EXTENSIONS = (".jpg", ".jpeg", ".png", ".webp", ".gif")
MAX_REPLY_TEXT_LEN = 2000

_USAGE_CACHE_LOCK = threading.Lock()
_USAGE_CACHE: Dict[str, Tuple[float, Dict[str, Any]]] = {}
_MODELS_CACHE_LOCK = threading.Lock()
_MODELS_CACHE: Dict[str, Tuple[float, Dict[str, Any]]] = {}

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_MODEL_LINE_RE = re.compile(r"^([a-zA-Z0-9][a-zA-Z0-9._:-]+)(?:\t|\s{2,})(.+?)\s*$")

BOT_COMMANDS: List[Dict[str, str]] = [
    {"command": "status", "description": "Show session, account, quota, context & task status"},
    {"command": "account", "description": "View, save, or switch agy accounts"},
    {"command": "model", "description": "View or switch the active agy model"},
    {"command": "usage", "description": "Show 5-hour and weekly remaining quota"},
    {"command": "context", "description": "Show current conversation context size"},
    {"command": "new", "description": "Start a new conversation"},
    {"command": "use", "description": "Switch to an existing conversation ID"},
    {"command": "cd", "description": "Change working directory"},
    {"command": "timeout", "description": "View or update idle/max timeout limits"},
    {"command": "cancel", "description": "Abort the currently running task"},
    {"command": "help", "description": "Show available commands"},
]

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


def resolve_agy_data_dir() -> Path:
    """Resolve the `agy` CLI data directory (~/.gemini/antigravity-cli by default)."""
    raw = os.environ.get("AGY_DATA_DIR", "").strip()
    if raw:
        return Path(raw).expanduser().resolve()
    return DEFAULT_AGY_DATA_DIR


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


def format_tokens(count: Optional[int]) -> str:
    """Format a token count into a compact human-readable string."""
    if count is None:
        return "N/A"
    n = max(0, int(count))
    if n >= 1_000_000:
        val = n / 1_000_000
        return f"{val:.1f}M" if n % 1_000_000 >= 100_000 else f"{int(round(val))}M"
    if n >= 1_000:
        val = n / 1_000
        return f"{val:.1f}k" if n < 100_000 and (n % 1_000 >= 100) else f"{int(round(val))}k"
    return str(n)


def format_bytes(num_bytes: Optional[int]) -> str:
    """Format a byte count into a human-readable size string."""
    if num_bytes is None:
        return "N/A"
    size = float(max(0, int(num_bytes)))
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024.0 or unit == "GB":
            if unit == "B":
                return f"{int(size)} B"
            return f"{size:.1f} {unit}"
        size /= 1024.0
    return f"{size:.1f} GB"


def format_quota_pct(fraction: Optional[float]) -> str:
    """Format a 0..1 remaining fraction as a percentage string."""
    if fraction is None:
        return "N/A"
    try:
        pct = max(0.0, min(100.0, float(fraction) * 100.0))
    except (TypeError, ValueError):
        return "N/A"
    if abs(pct - round(pct)) < 0.05:
        return f"{int(round(pct))}%"
    return f"{pct:.1f}%"


def format_reset_time(iso_utc: str) -> str:
    """Format an ISO-8601 UTC timestamp into local time with remaining countdown."""
    raw = str(iso_utc or "").strip()
    if not raw:
        return ""
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return str(iso_utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    local_dt = dt.astimezone()
    formatted = local_dt.strftime("%m-%d %H:%M")
    delta_sec = int((dt - datetime.now(timezone.utc)).total_seconds())
    if delta_sec > 0:
        days, rem = divmod(delta_sec, 86400)
        hours, rem_m = divmod(rem, 3600)
        mins = rem_m // 60
        if days > 0:
            countdown = f"{days}d {hours}h"
        elif hours > 0:
            countdown = f"{hours}h {mins}m"
        else:
            countdown = f"{mins}m"
        return f"{formatted} (in {countdown})"
    return formatted


_AUTH_LOG_RE = re.compile(r"applyAuthResult:\s*email=([^,\s]+),\s*authMethod=([^,\s]+)")


def get_agy_account_info(
    agy_data_dir: Optional[Path] = None,
    use_keyring: Optional[bool] = None,
) -> Dict[str, Any]:
    """Read current agy login account and configured model without touching secrets."""
    data_dir = agy_data_dir or resolve_agy_data_dir()
    email = ""
    auth_method = ""
    source = ""
    logged_in = False

    oauth_data, active_source = _read_active_oauth_data(
        agy_data_dir=data_dir if agy_data_dir is not None else None,
        use_keyring=use_keyring,
        require_token=False,
    )
    if oauth_data is not None:
        # Never read or expose oauth_data["token"].
        email = str(oauth_data.get("id_token_email") or "").strip()
        auth_method = str(oauth_data.get("auth_method") or "").strip()
        if email or auth_method:
            logged_in = True
            source = active_source

    if not email:
        log_candidates: List[Path] = []
        cli_log = data_dir / "cli.log"
        if cli_log.is_file():
            log_candidates.append(cli_log)
        log_dir = data_dir / "log"
        if log_dir.is_dir():
            log_candidates.extend(
                sorted(log_dir.glob("cli-*.log"), key=lambda p: p.stat().st_mtime, reverse=True)[:3]
            )
        for cand in log_candidates:
            try:
                content = cand.read_text(encoding="utf-8", errors="replace")
                matches = _AUTH_LOG_RE.findall(content)
                if matches:
                    email, auth_method = matches[-1][0].strip(), matches[-1][1].strip()
                    logged_in = bool(email)
                    source = "cli.log"
                    break
            except Exception:
                continue

    model = os.environ.get("AGY_MODEL", "").strip()
    orchestrator: Dict[str, str] = {}
    settings_file = data_dir / "settings.json"
    if settings_file.is_file():
        try:
            settings = json.loads(settings_file.read_text(encoding="utf-8"))
            if isinstance(settings, dict):
                if not model:
                    model = str(settings.get("model") or "").strip()
                orch = settings.get("orchestrator")
                if isinstance(orch, dict):
                    for key in ("planner", "executor"):
                        val = str(orch.get(key) or "").strip()
                        if val:
                            orchestrator[key] = val
        except Exception as exc:
            log.debug("Failed to read agy settings.json: %s", exc)

    return {
        "logged_in": logged_in,
        "email": email,
        "auth_method": auth_method,
        "model": model,
        "orchestrator": orchestrator,
        "source": source,
    }


def format_account_summary(info: Dict[str, Any]) -> str:
    """Format a compact single-line account summary."""
    if not info.get("logged_in"):
        return "Not logged in"
    email = info.get("email") or "<unknown>"
    method = info.get("auth_method") or ""
    return f"{email} ({method})" if method else email


def format_account_detail(
    info: Dict[str, Any],
    saved_profiles: Optional[List[Dict[str, Any]]] = None,
) -> str:
    """Format full account details and saved profiles for /account."""
    lines = ["👤 **AGY Account**", ""]
    if info.get("logged_in"):
        lines.append(f"- Email: `{info.get('email') or '<unknown>'}`")
        if info.get("auth_method"):
            lines.append(f"- Auth method: `{info['auth_method']}`")
    else:
        lines.append("- Status: Not logged in (run `agy login` on the host)")

    if info.get("model"):
        lines.append(f"- Model: `{info['model']}`")
    orch = info.get("orchestrator") or {}
    if orch:
        parts = [f"{k}: `{v}`" for k, v in orch.items()]
        lines.append(f"- Orchestrator: {', '.join(parts)}")

    if saved_profiles is not None:
        active_email = str(info.get("email") or "").strip().lower()
        lines.append("")
        lines.append("**Saved profiles:**")
        if saved_profiles:
            for prof in saved_profiles:
                is_active = bool(active_email and prof.get("email", "").lower() == active_email)
                marker = " ✅" if is_active else ""
                lines.append(f"- `{prof['name']}` → `{prof['email']}`{marker}")
        else:
            lines.append("- (none yet)")
        lines.extend(
            [
                "",
                "Usage:",
                "`/account save [name]` - Save current login as a profile",
                "`/account use <name|email>` - Switch to a saved profile",
                "`/account switch` - Toggle between saved profiles",
                "`/account remove <name>` - Delete a saved profile",
            ]
        )
    return "\n".join(lines)


def format_model_summary(
    info: Dict[str, Any],
    runtime_model: str = "",
    state_model: str = "",
    state_model_label: str = "",
) -> str:
    """Format a compact single-line model summary for /status and /account."""
    rt = str(runtime_model or "").strip()
    if rt:
        orch = info.get("orchestrator") or {}
        if orch and "orchestrator" in rt.lower():
            parts = [f"{k}: {v}" for k, v in orch.items()]
            return f"{rt} [{', '.join(parts)}]"
        return rt

    override = str(state_model or "").strip()
    if override:
        display = str(state_model_label or "").strip() or override
        orch = info.get("orchestrator") or {}
        if orch and "orchestrator" in display.lower():
            parts = [f"{k}: {v}" for k, v in orch.items()]
            return f"{display} [{', '.join(parts)}] (override)"
        return f"{display} (override)"

    model = str(info.get("model") or "").strip()
    if not model:
        return "N/A"
    orch = info.get("orchestrator") or {}
    if orch and "orchestrator" in model.lower():
        parts = [f"{k}: {v}" for k, v in orch.items()]
        return f"{model} [{', '.join(parts)}]"
    return model


def parse_agy_models_output(raw_text: str) -> List[Dict[str, str]]:
    """Parse `agy models` stdout into ordered unique {'id', 'label'} entries."""
    models: List[Dict[str, str]] = []
    seen: Set[str] = set()
    for raw_line in str(raw_text or "").splitlines():
        # Discard terminal spinner updates separated by '\r'.
        line = raw_line.rsplit("\r", 1)[-1]
        line = _ANSI_ESCAPE_RE.sub("", line).strip()
        if not line:
            continue
        match = _MODEL_LINE_RE.match(line)
        if not match:
            continue
        model_id = match.group(1).strip()
        label = match.group(2).strip()
        key = model_id.lower()
        if key in seen:
            continue
        seen.add(key)
        models.append({"id": model_id, "label": label})
    return models


def get_agy_models(
    agy_bin: Optional[str] = None,
    force_refresh: bool = False,
    timeout: int = 15,
) -> Dict[str, Any]:
    """Fetch available models via `agy models` with short in-memory caching."""
    bin_path = agy_bin or resolve_agy_bin()
    cache_key = str(bin_path)
    now = time.monotonic()

    if not force_refresh:
        with _MODELS_CACHE_LOCK:
            cached = _MODELS_CACHE.get(cache_key)
            if cached and (now - cached[0]) < MODELS_CACHE_TTL_SECONDS:
                return {"ok": cached[1]["ok"], "models": list(cached[1].get("models") or []), "fetched_at": cached[1].get("fetched_at"), "error": cached[1].get("error", "")}

    try:
        proc = subprocess.run(
            [bin_path, "models"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": f"agy models timed out after {timeout}s", "models": []}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "models": []}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        return {"ok": False, "error": err[:300], "models": []}

    models = parse_agy_models_output(proc.stdout or "")
    if not models:
        return {"ok": False, "error": "No models returned by agy models", "models": []}

    result: Dict[str, Any] = {
        "ok": True,
        "models": models,
        "fetched_at": time.time(),
    }
    with _MODELS_CACHE_LOCK:
        _MODELS_CACHE[cache_key] = (time.monotonic(), result)
    return {"ok": True, "models": list(models), "fetched_at": result["fetched_at"]}


def find_agy_model(
    query: str,
    models: List[Dict[str, str]],
) -> Tuple[Optional[Dict[str, str]], List[Dict[str, str]]]:
    """Match a model by exact ID, exact label, or multi-token substring match."""
    q = str(query or "").strip().lower()
    if not q or not models:
        return None, []

    for m in models:
        if m["id"].lower() == q:
            return m, [m]
    for m in models:
        if m["label"].lower() == q:
            return m, [m]

    tokens = [t for t in q.split() if t]
    matches = [
        m for m in models
        if all(tok in m["id"].lower() or tok in m["label"].lower() for tok in tokens)
    ]
    if len(matches) == 1:
        return matches[0], matches
    return None, matches


def resolve_effective_model(
    state: Dict[str, Any],
    account_info: Optional[Dict[str, Any]] = None,
) -> Tuple[str, str, str]:
    """Return (model_id_or_name, display_label, source) for active agy execution."""
    override_id = str(state.get("model") or "").strip()
    if override_id:
        override_label = str(state.get("model_label") or "").strip() or override_id
        return override_id, override_label, "override"

    env_model = os.environ.get("AGY_MODEL", "").strip()
    if env_model:
        return env_model, env_model, "env"

    default_model = str((account_info or {}).get("model") or "").strip()
    if default_model:
        return default_model, default_model, "default"

    return "", "N/A", "none"


def build_model_panel(
    state: Dict[str, Any],
    state_lock: threading.Lock,
    force_refresh: bool = False,
    status_note: str = "",
    agy_data_dir: Optional[Path] = None,
    agy_bin: Optional[str] = None,
) -> Tuple[str, Dict[str, Any]]:
    """Build interactive /model panel text and inline_keyboard markup."""
    info = get_agy_account_info(agy_data_dir)
    with state_lock:
        state_copy = dict(state)

    eff_id, eff_label, eff_source = resolve_effective_model(state_copy, info)
    default_model = str(info.get("model") or "").strip() or "N/A"
    models_res = get_agy_models(agy_bin=agy_bin, force_refresh=force_refresh)
    models = models_res.get("models") or []

    # Match effective model against fetched catalog so both id and label highlight cleanly.
    matched_active_id = ""
    if eff_id and models:
        hit, _ = find_agy_model(eff_id, models)
        if not hit and eff_label and eff_label != eff_id:
            hit, _ = find_agy_model(eff_label, models)
        if hit:
            matched_active_id = hit["id"].lower()

    lines = ["🤖 **AGY Model**"]
    if status_note:
        lines.append(status_note)
    lines.append("")
    if eff_source == "override":
        lines.append(f"• **Active**: `{eff_label}` (`{eff_id}`, bridge override)")
    elif eff_source == "env":
        lines.append(f"• **Active**: `{eff_label}` (from `AGY_MODEL` env)")
    elif eff_source == "default":
        lines.append(f"• **Active**: `{eff_label}` (from `agy` settings)")
    else:
        lines.append("• **Active**: `N/A`")
    lines.append(f"• **CLI default**: `{default_model}`")

    rows: List[List[Dict[str, str]]] = []
    if models_res.get("ok") and models:
        cur_row: List[Dict[str, str]] = []
        for m in models:
            mid = m["id"]
            label = m["label"] or mid
            cb_data = f"mdl:set:{mid}"
            if len(cb_data.encode("utf-8")) > 64:
                continue
            is_active = bool(
                (matched_active_id and mid.lower() == matched_active_id)
                or (eff_id and mid.lower() == eff_id.lower())
                or (eff_label and label.lower() == eff_label.lower())
            )
            prefix = "✅ " if is_active else "○ "
            cur_row.append({"text": f"{prefix}{label}", "callback_data": cb_data})
            if len(cur_row) == 2:
                rows.append(cur_row)
                cur_row = []
        if cur_row:
            rows.append(cur_row)
    else:
        err = models_res.get("error") or "unavailable"
        lines.append(f"⚠️ Failed to fetch model list: `{err}`")

    action_row: List[Dict[str, str]] = []
    if state_copy.get("model"):
        action_row.append({"text": "↩️ Reset default", "callback_data": "mdl:reset"})
    action_row.append({"text": "🔄 Refresh", "callback_data": "mdl:refresh"})
    rows.append(action_row)

    lines.append("")
    lines.append("Tap a button below to switch model, or run `/model <name|id>` / `/model reset`.")
    return "\n".join(lines), {"inline_keyboard": rows}


_ACCOUNT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,31}$")
_ACCOUNT_RESERVED_NAMES = {"save", "use", "switch", "list", "remove", "rm", "del", "delete", "help"}


def get_accounts_dir() -> Path:
    """Return directory for saved agy account OAuth profiles."""
    return STATE_FILE.parent / "accounts"


def _write_secret_json_atomic(path: Path, data: Dict[str, Any]) -> None:
    """Atomically write sensitive JSON data with 0600 permissions (and 0700 accounts dir)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.parent == get_accounts_dir():
        try:
            os.chmod(path.parent, 0o700)
        except OSError:
            pass
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def _validate_oauth_payload(data: Any) -> Optional[Dict[str, Any]]:
    """Validate that an OAuth payload has token dict and non-empty id_token_email."""
    if not isinstance(data, dict):
        return None
    if not isinstance(data.get("token"), dict):
        return None
    email = str(data.get("id_token_email") or "").strip()
    if not email:
        return None
    return data


def _read_oauth_json(path: Path) -> Optional[Dict[str, Any]]:
    """Read and validate an antigravity-oauth-token JSON file."""
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None
    return _validate_oauth_payload(data)


def _should_use_macos_keychain(
    agy_data_dir: Optional[Path] = None,
    use_keyring: Optional[bool] = None,
) -> bool:
    """Return True when active agy OAuth tokens should sync with macOS Keychain."""
    if use_keyring is not None:
        return bool(use_keyring)
    return (
        sys.platform == "darwin"
        and agy_data_dir is None
        and resolve_agy_data_dir() == (Path.home() / ".gemini" / "antigravity-cli")
    )


def _decode_keyring_oauth_payload(raw: str) -> Optional[Dict[str, Any]]:
    """Decode macOS Keychain secret (go-keyring-base64, hex, or plain JSON) into OAuth dict."""
    text = str(raw or "").strip()
    if not text:
        return None
    if not text.startswith("{") and not text.startswith(GO_KEYRING_BASE64_PREFIX):
        if len(text) % 2 == 0 and all(ch in "0123456789abcdefABCDEF" for ch in text):
            try:
                text = bytes.fromhex(text).decode("utf-8")
            except Exception:
                return None
    if text.startswith(GO_KEYRING_BASE64_PREFIX):
        b64_part = text[len(GO_KEYRING_BASE64_PREFIX):].strip()
        try:
            text = base64.b64decode(b64_part).decode("utf-8")
        except Exception:
            return None
    try:
        parsed = json.loads(text)
    except Exception:
        return None
    return _validate_oauth_payload(parsed)


def _encode_keyring_oauth_payload(data: Dict[str, Any]) -> str:
    """Encode OAuth dict in zalando/go-keyring `go-keyring-base64:` format."""
    compact = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return GO_KEYRING_BASE64_PREFIX + base64.b64encode(compact).decode("ascii")


def _read_macos_keychain_oauth(
    service: str = AGY_KEYRING_SERVICE,
    account: str = AGY_KEYRING_ACCOUNT,
) -> Optional[Dict[str, Any]]:
    """Read and decode the active agy OAuth payload from macOS Keychain."""
    try:
        proc = subprocess.run(
            ["/usr/bin/security", "find-generic-password", "-s", service, "-a", account, "-w"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5,
        )
    except Exception as exc:
        log.debug("Failed to query macOS Keychain for %s/%s: %s", service, account, exc)
        return None
    if proc.returncode != 0:
        return None
    return _decode_keyring_oauth_payload(proc.stdout)


def _write_macos_keychain_oauth(
    data: Dict[str, Any],
    service: str = AGY_KEYRING_SERVICE,
    account: str = AGY_KEYRING_ACCOUNT,
) -> Tuple[bool, str]:
    """Update macOS Keychain agy OAuth item via `security -i` stdin (no secret in argv)."""
    encoded = _encode_keyring_oauth_payload(data)
    cmd_line = f'add-generic-password -U -s "{service}" -a "{account}" -w "{encoded}"\n'
    try:
        proc = subprocess.run(
            ["/usr/bin/security", "-i"],
            input=cmd_line,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=10,
        )
    except Exception as exc:
        return False, f"Failed to run security -i: {type(exc).__name__}"

    stderr_text = (proc.stderr or "").replace(encoded, "<redacted>").strip()
    if proc.returncode != 0 or "security:" in stderr_text.lower():
        detail = stderr_text[:200] if stderr_text else f"exit code {proc.returncode}"
        return False, f"Keychain update failed: {detail}"
    return True, ""


def _read_active_oauth_data(
    agy_data_dir: Optional[Path] = None,
    use_keyring: Optional[bool] = None,
    require_token: bool = True,
) -> Tuple[Optional[Dict[str, Any]], str]:
    """Read active OAuth data following agy ChainedAuth priority (Keychain before file)."""
    if _should_use_macos_keychain(agy_data_dir=agy_data_dir, use_keyring=use_keyring):
        kr_data = _read_macos_keychain_oauth()
        if kr_data is not None:
            return kr_data, "keyring"
    data_dir = agy_data_dir or resolve_agy_data_dir()
    oauth_path = data_dir / "antigravity-oauth-token"
    if require_token:
        file_data = _read_oauth_json(oauth_path)
        if file_data is not None:
            return file_data, "oauth"
    elif oauth_path.is_file():
        try:
            raw = json.loads(oauth_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and (raw.get("id_token_email") or raw.get("auth_method")):
                return raw, "oauth"
        except Exception as exc:
            log.debug("Failed to read oauth token metadata: %s", exc)
    return None, ""


def normalize_account_name(raw: str) -> Optional[str]:
    """Validate and normalize a saved account profile name."""
    name = str(raw or "").strip().lower()
    if not name or name in _ACCOUNT_RESERVED_NAMES:
        return None
    if not _ACCOUNT_NAME_RE.match(name):
        return None
    return name


def derive_default_account_name(email: str) -> str:
    """Derive a safe default profile name from an email address."""
    local = str(email or "").split("@", 1)[0].strip().lower()
    cleaned = re.sub(r"[^a-z0-9._-]+", "-", local).strip("._-")
    if not cleaned:
        cleaned = "account"
    cleaned = cleaned[:32].rstrip("._-") or "account"
    if cleaned in _ACCOUNT_RESERVED_NAMES:
        cleaned = f"{cleaned[:27]}-acct"
    return cleaned


def list_saved_accounts(accounts_dir: Optional[Path] = None) -> List[Dict[str, Any]]:
    """List saved account profiles without exposing token secrets."""
    target_dir = accounts_dir or get_accounts_dir()
    if not target_dir.is_dir():
        return []
    profiles: List[Dict[str, Any]] = []
    for fp in sorted(target_dir.glob("*.json"), key=lambda p: p.stem.lower()):
        data = _read_oauth_json(fp)
        if not data:
            continue
        token_obj = data.get("token") or {}
        profiles.append(
            {
                "name": fp.stem,
                "email": str(data.get("id_token_email") or "").strip(),
                "auth_method": str(data.get("auth_method") or "").strip(),
                "has_refresh_token": bool(token_obj.get("refresh_token")),
                "path": str(fp),
            }
        )
    return profiles


def _find_saved_account(target: str, profiles: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Find a saved account profile by profile name or email (case-insensitive)."""
    needle = str(target or "").strip().lower()
    if not needle:
        return None
    for prof in profiles:
        if prof["name"].lower() == needle:
            return prof
    for prof in profiles:
        if prof["email"].lower() == needle:
            return prof
    return None


def save_current_account_profile(
    name: Optional[str] = None,
    agy_data_dir: Optional[Path] = None,
    accounts_dir: Optional[Path] = None,
    use_keyring: Optional[bool] = None,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Save the currently active agy OAuth token as a named profile."""
    oauth_data, _ = _read_active_oauth_data(agy_data_dir=agy_data_dir, use_keyring=use_keyring)
    if not oauth_data:
        return False, "No valid logged-in agy OAuth token found. Run `agy login` first.", None

    email = str(oauth_data.get("id_token_email") or "").strip()
    auth_method = str(oauth_data.get("auth_method") or "").strip()

    if name is not None and name.strip():
        profile_name = normalize_account_name(name)
        if not profile_name:
            return (
                False,
                "Invalid profile name. Use 1-32 chars (`a-z`, `0-9`, `.`, `_`, `-`, starting with alphanumeric, not a reserved keyword).",
                None,
            )
    else:
        profile_name = derive_default_account_name(email)

    target_dir = accounts_dir or get_accounts_dir()
    profile_path = target_dir / f"{profile_name}.json"
    _write_secret_json_atomic(profile_path, oauth_data)
    return (
        True,
        f"Saved account `{profile_name}` (`{email}`).",
        {"name": profile_name, "email": email, "auth_method": auth_method},
    )


def switch_account_profile(
    target: Optional[str] = None,
    agy_data_dir: Optional[Path] = None,
    accounts_dir: Optional[Path] = None,
    use_keyring: Optional[bool] = None,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Switch active agy OAuth token to a saved profile (or toggle when target is None)."""
    target_dir = accounts_dir or get_accounts_dir()
    profiles = list_saved_accounts(target_dir)
    if not profiles:
        return False, "No saved account profiles yet. Use `/account save <name>` first.", None

    data_dir = agy_data_dir or resolve_agy_data_dir()
    oauth_path = data_dir / "antigravity-oauth-token"
    cur_data, _ = _read_active_oauth_data(agy_data_dir=agy_data_dir, use_keyring=use_keyring)
    current_email = str((cur_data or {}).get("id_token_email") or "").strip().lower()

    chosen: Optional[Dict[str, Any]] = None
    if target is None or not target.strip():
        if len(profiles) < 2:
            return False, "Need at least 2 saved accounts to toggle. Save another account with `/account save <name>`.", None
        cur_idx = -1
        for i, prof in enumerate(profiles):
            if prof["email"].lower() == current_email:
                cur_idx = i
                break
        chosen = profiles[(cur_idx + 1) % len(profiles)] if cur_idx >= 0 else profiles[0]
    else:
        chosen = _find_saved_account(target, profiles)
        if not chosen:
            avail = ", ".join(f"`{p['name']}` ({p['email']})" for p in profiles)
            return False, f"Saved account `{target}` not found. Available: {avail}", None

    # Preserve any refreshed token on the currently active account before switching away.
    if cur_data and current_email:
        for prof in profiles:
            if prof["email"].lower() == current_email and prof["path"] != chosen["path"]:
                try:
                    _write_secret_json_atomic(Path(prof["path"]), cur_data)
                except Exception as exc:
                    log.debug("Failed to sync active token back to %s: %s", prof["name"], exc)

    chosen_data = _read_oauth_json(Path(chosen["path"]))
    if not chosen_data:
        return False, f"Saved profile `{chosen['name']}` is invalid or unreadable.", None

    if _should_use_macos_keychain(agy_data_dir=agy_data_dir, use_keyring=use_keyring):
        kr_ok, kr_err = _write_macos_keychain_oauth(chosen_data)
        if not kr_ok:
            return False, kr_err, None
        verify_data = _read_macos_keychain_oauth()
        verify_email = str((verify_data or {}).get("id_token_email") or "").strip().lower()
        if verify_email != chosen["email"].strip().lower():
            return (
                False,
                f"Keychain verification mismatch after switch (got `{verify_email or '<empty>'}` instead of `{chosen['email']}`).",
                None,
            )

    _write_secret_json_atomic(oauth_path, chosen_data)
    with _USAGE_CACHE_LOCK:
        _USAGE_CACHE.clear()

    return True, f"Switched account to `{chosen['name']}` (`{chosen['email']}`).", chosen


def remove_account_profile(
    target: str,
    accounts_dir: Optional[Path] = None,
) -> Tuple[bool, str]:
    """Delete a saved account profile file without modifying active agy login."""
    profiles = list_saved_accounts(accounts_dir)
    match = _find_saved_account(target, profiles)
    if not match:
        return False, f"Saved account `{target}` not found."
    try:
        Path(match["path"]).unlink()
    except OSError as exc:
        return False, f"Failed to remove `{match['name']}`: {exc}"
    return True, f"Removed saved account `{match['name']}` (`{match['email']}`)."


def sync_active_account_session(
    state: Dict[str, Any],
    email: Optional[str] = None,
    agy_data_dir: Optional[Path] = None,
) -> None:
    """Persist current conversation_id, workspace, and last_usage under state['account_sessions'][email]."""
    acct_email = (email or str(get_agy_account_info(agy_data_dir).get("email") or "")).strip().lower()
    if not acct_email:
        return
    sessions = state.get("account_sessions")
    if not isinstance(sessions, dict):
        sessions = {}
        state["account_sessions"] = sessions
    entry: Dict[str, Any] = {
        "conversation_id": str(state.get("conversation_id") or ""),
        "workspace": str(state.get("workspace") or get_default_workspace()),
    }
    if isinstance(state.get("last_usage"), dict):
        entry["last_usage"] = dict(state["last_usage"])
    sessions[acct_email] = entry


def restore_account_session(state: Dict[str, Any], target_email: str) -> None:
    """Restore saved conversation_id, workspace, and last_usage for target_email (or reset if new)."""
    key = str(target_email or "").strip().lower()
    sessions = state.get("account_sessions")
    if not isinstance(sessions, dict):
        sessions = {}
        state["account_sessions"] = sessions

    saved = sessions.get(key) if key else None
    if isinstance(saved, dict):
        state["conversation_id"] = str(saved.get("conversation_id") or "")
        saved_ws = str(saved.get("workspace") or "").strip()
        if saved_ws:
            state["workspace"] = saved_ws
        elif not state.get("workspace"):
            state["workspace"] = get_default_workspace()
        if isinstance(saved.get("last_usage"), dict):
            state["last_usage"] = dict(saved["last_usage"])
        else:
            state.pop("last_usage", None)
    else:
        state["conversation_id"] = ""
        state.pop("last_usage", None)
        if not state.get("workspace"):
            state["workspace"] = get_default_workspace()
        if key:
            sessions[key] = {
                "conversation_id": "",
                "workspace": str(state["workspace"]),
            }


def switch_account_and_session(
    target: Optional[str],
    state: Dict[str, Any],
    state_lock: threading.Lock,
    agy_data_dir: Optional[Path] = None,
    accounts_dir: Optional[Path] = None,
) -> Tuple[bool, str, Optional[Dict[str, Any]]]:
    """Switch active agy account AND swap per-account conversation/workspace/context state."""
    prev_email = str(get_agy_account_info(agy_data_dir).get("email") or "").strip().lower()
    with state_lock:
        sync_active_account_session(state, prev_email, agy_data_dir=agy_data_dir)
        save_state(state)

    ok, msg, chosen = switch_account_profile(target, agy_data_dir=agy_data_dir, accounts_dir=accounts_dir)
    if not ok or not chosen:
        return ok, msg, chosen

    with state_lock:
        restore_account_session(state, chosen["email"])
        save_state(state)

    return True, msg, chosen


def build_account_panel(
    state: Dict[str, Any],
    state_lock: threading.Lock,
    include_quota: bool = True,
    force_refresh_quota: bool = False,
    status_note: str = "",
    agy_data_dir: Optional[Path] = None,
    accounts_dir: Optional[Path] = None,
) -> Tuple[str, Dict[str, Any]]:
    """Build interactive /account panel text and inline_keyboard markup."""
    info = get_agy_account_info(agy_data_dir)
    profiles = list_saved_accounts(accounts_dir)
    with state_lock:
        conv_id = str(state.get("conversation_id") or "")
        ws = str(state.get("workspace") or get_default_workspace())
        state_model = str(state.get("model") or "")
        state_model_label = str(state.get("model_label") or "")
        state_copy = dict(state)

    ctx_summary = format_context_summary(
        get_conversation_context_info(conv_id, state=state_copy, agy_data_dir=agy_data_dir)
    )
    model_summary = format_model_summary(
        info,
        state_model=state_model,
        state_model_label=state_model_label,
    )
    if include_quota:
        quota_lines = format_usage_summary(get_agy_usage(force_refresh=force_refresh_quota))
    else:
        quota_lines = ["  - Fetching quota..."]

    lines = ["👤 **AGY Account**"]
    if status_note:
        lines.append(status_note)
    lines.append("")

    if info.get("logged_in"):
        email_str = info.get("email") or "<unknown>"
        method_str = info.get("auth_method") or ""
        acct_str = f"`{email_str}` (`{method_str}`)" if method_str else f"`{email_str}`"
        lines.append(f"📧 **Email**: {acct_str}")
    else:
        lines.append("📧 **Status**: Not logged in (run `agy login` on the host)")

    lines.append(f"🤖 **Model**: `{model_summary}`")
    lines.append("📊 **Quota**:")
    lines.extend([line.replace("  - ", "  • ", 1) for line in quota_lines])
    lines.append(f"💬 **Session**: `{conv_id or '<new>'}`")
    lines.append(f"🧠 **Context**: `{ctx_summary}`")
    lines.append(f"📁 **Workspace**: `{ws}`")

    active_email = str(info.get("email") or "").strip().lower()
    rows: List[List[Dict[str, str]]] = []
    for prof in profiles:
        is_active = bool(active_email and prof.get("email", "").lower() == active_email)
        prefix = "✅" if is_active else "○"
        rows.append(
            [
                {
                    "text": f"{prefix} {prof['name']} · {prof['email']}",
                    "callback_data": f"acct:switch:{prof['name']}",
                }
            ]
        )

    action_row: List[Dict[str, str]] = []
    saved_emails = {p.get("email", "").lower() for p in profiles}
    if info.get("logged_in") and active_email and active_email not in saved_emails:
        action_row.append({"text": "💾 Save current", "callback_data": "acct:save"})
    action_row.append({"text": "🔄 Refresh", "callback_data": "acct:refresh"})
    rows.append(action_row)

    lines.append("")
    if profiles:
        lines.append("Tap a button below to switch account (with its quota & context).")
    else:
        lines.append("No saved profiles yet. Tap `💾 Save current` or run `/account save <name>`.")

    return "\n".join(lines), {"inline_keyboard": rows}


def get_agy_usage(
    agy_bin: Optional[str] = None,
    force_refresh: bool = False,
    timeout: int = 15,
) -> Dict[str, Any]:
    """Fetch 5-hour and weekly quota usage via `agy usage --json` with short caching."""
    bin_path = agy_bin or resolve_agy_bin()
    active_email = str(get_agy_account_info().get("email") or "").strip().lower()
    cache_key = f"{bin_path}|{active_email}"
    now = time.monotonic()

    if not force_refresh:
        with _USAGE_CACHE_LOCK:
            cached = _USAGE_CACHE.get(cache_key)
            if cached and (now - cached[0]) < USAGE_CACHE_TTL_SECONDS:
                return dict(cached[1])

    try:
        proc = subprocess.run(
            [bin_path, "usage", "--json"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": f"agy usage timed out after {timeout}s"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}

    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
        return {"ok": False, "error": err[:300]}

    stdout = (proc.stdout or "").strip()
    payload: Optional[Dict[str, Any]] = None
    try:
        parsed = json.loads(stdout)
        if isinstance(parsed, dict):
            payload = parsed
    except json.JSONDecodeError:
        for line in reversed(stdout.splitlines()):
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                parsed = json.loads(line)
                if isinstance(parsed, dict):
                    payload = parsed
                    break
            except json.JSONDecodeError:
                continue

    if payload is None:
        return {"ok": False, "error": "Invalid JSON output from agy usage"}

    groups_raw = ((payload.get("command") or {}).get("data") or {}).get("groups") or []
    groups: List[Dict[str, Any]] = []
    for grp in groups_raw:
        if not isinstance(grp, dict):
            continue
        buckets: List[Dict[str, Any]] = []
        for b in grp.get("buckets") or []:
            if not isinstance(b, dict):
                continue
            buckets.append(
                {
                    "id": str(b.get("id") or ""),
                    "name": str(b.get("name") or ""),
                    "window": str(b.get("window") or ""),
                    "remaining_fraction": b.get("remaining_fraction"),
                    "reset_time": str(b.get("reset_time") or ""),
                    "description": str(b.get("description") or ""),
                }
            )
        groups.append({"name": str(grp.get("name") or "Models"), "buckets": buckets})

    result: Dict[str, Any] = {
        "ok": True,
        "groups": groups,
        "raw_text": str(payload.get("response") or "").strip(),
        "fetched_at": time.time(),
    }
    with _USAGE_CACHE_LOCK:
        _USAGE_CACHE[cache_key] = (time.monotonic(), result)
    return dict(result)


def _extract_5h_weekly_buckets(buckets: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    b_5h: Optional[Dict[str, Any]] = None
    b_1w: Optional[Dict[str, Any]] = None
    for b in buckets:
        win = str(b.get("window") or "").lower()
        bid = str(b.get("id") or "").lower()
        bname = str(b.get("name") or "").lower()
        if win == "5h" or "5h" in bid or "five hour" in bname:
            b_5h = b
        elif win == "weekly" or "week" in bid or "weekly" in bname:
            b_1w = b
    return b_5h, b_1w


def format_usage_summary(usage: Dict[str, Any]) -> List[str]:
    """Format compact quota lines for /status."""
    if not usage.get("ok"):
        err = usage.get("error") or "unavailable"
        return [f"  - Unavailable ({err})"]

    groups = usage.get("groups") or []
    if not groups:
        return ["  - No quota data"]

    lines: List[str] = []
    for grp in groups:
        b_5h, b_1w = _extract_5h_weekly_buckets(grp.get("buckets") or [])
        parts: List[str] = []
        if b_5h is not None:
            parts.append(f"5h {format_quota_pct(b_5h.get('remaining_fraction'))}")
        if b_1w is not None:
            parts.append(f"1w {format_quota_pct(b_1w.get('remaining_fraction'))}")
        if parts:
            lines.append(f"  - {grp['name']}: {' | '.join(parts)}")
    return lines or ["  - No quota data"]


def format_usage_detail(usage: Dict[str, Any]) -> str:
    """Format detailed 5-hour and weekly quota breakdown for /usage."""
    if not usage.get("ok"):
        return f"❌ Failed to query quota: {usage.get('error') or 'unknown error'}"

    groups = usage.get("groups") or []
    if not groups:
        raw_text = usage.get("raw_text") or "No quota data returned."
        return f"📊 **AGY Quota**\n\n{raw_text}"

    lines = ["📊 **AGY Quota Remaining**"]
    for grp in groups:
        lines.append("")
        lines.append(f"**{grp['name']}**")
        b_5h, b_1w = _extract_5h_weekly_buckets(grp.get("buckets") or [])
        ordered = [item for item in (("5-Hour", b_5h), ("Weekly", b_1w)) if item[1] is not None]
        if not ordered:
            ordered = [(b.get("name") or b.get("window") or "Quota", b) for b in (grp.get("buckets") or [])]
        for label, bucket in ordered:
            pct = format_quota_pct(bucket.get("remaining_fraction"))
            reset_str = format_reset_time(str(bucket.get("reset_time") or ""))
            if reset_str:
                lines.append(f"- {label}: `{pct}` (resets {reset_str})")
            else:
                lines.append(f"- {label}: `{pct}`")
    return "\n".join(lines)


def _parse_protobuf_fields(data: bytes) -> List[Tuple[int, int, Any]]:
    """Minimal protobuf wire-format decoder for extracting varint & bytes fields."""
    fields: List[Tuple[int, int, Any]] = []
    idx = 0
    length = len(data)

    def read_varint() -> Optional[int]:
        nonlocal idx
        val = 0
        shift = 0
        while idx < length:
            byte = data[idx]
            idx += 1
            val |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                return val
            shift += 7
            if shift > 63:
                return None
        return None

    while idx < length:
        tag = read_varint()
        if tag is None:
            break
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num == 0:
            break
        if wire_type == 0:
            val = read_varint()
            if val is None:
                break
            fields.append((field_num, wire_type, val))
        elif wire_type == 1:
            if idx + 8 > length:
                break
            idx += 8
            fields.append((field_num, wire_type, None))
        elif wire_type == 2:
            seg_len = read_varint()
            if seg_len is None or seg_len < 0 or idx + seg_len > length:
                break
            sub = data[idx:idx + seg_len]
            idx += seg_len
            fields.append((field_num, wire_type, sub))
        elif wire_type == 5:
            if idx + 4 > length:
                break
            idx += 4
            fields.append((field_num, wire_type, None))
        else:
            break
    return fields


def get_conversation_context_info(
    conv_id: str,
    state: Optional[Dict[str, Any]] = None,
    agy_data_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Read current conversation context token size from local agy SQLite DB or state fallback."""
    if not conv_id:
        return {"available": False, "reason": "unbound"}

    data_dir = agy_data_dir or resolve_agy_data_dir()
    db_path = data_dir / "conversations" / f"{conv_id}.db"

    if db_path.is_file():
        conn: Optional[sqlite3.Connection] = None
        try:
            db_size_bytes = db_path.stat().st_size
            db_uri = db_path.resolve().as_uri()
            try:
                conn = sqlite3.connect(f"{db_uri}?mode=ro", uri=True, timeout=2.0)
            except sqlite3.OperationalError:
                conn = sqlite3.connect(f"{db_uri}?mode=ro&immutable=1", uri=True, timeout=2.0)
            row_cnt = conn.execute("SELECT COUNT(*) FROM steps").fetchone()
            step_count = int(row_cnt[0]) if row_cnt else 0

            rows = conn.execute(
                "SELECT idx, metadata FROM steps WHERE metadata IS NOT NULL ORDER BY idx DESC LIMIT 50"
            ).fetchall()
            for step_idx, meta_blob in rows:
                if not meta_blob:
                    continue
                for fnum, wtype, fval in _parse_protobuf_fields(bytes(meta_blob)):
                    if fnum != 9 or wtype != 2:
                        continue
                    varints = {
                        k: v
                        for k, wt, v in _parse_protobuf_fields(fval)
                        if wt == 0 and isinstance(v, int)
                    }
                    input_tokens = int(varints.get(2, 0))
                    output_tokens = int(varints.get(3, 0))
                    cache_creation_tokens = int(varints.get(4, 0))
                    cache_read_tokens = int(varints.get(5, 0))
                    thinking_tokens = int(varints.get(10, 0))
                    context_tokens = input_tokens + cache_read_tokens + cache_creation_tokens
                    if context_tokens > 0:
                        return {
                            "available": True,
                            "source": "db",
                            "conversation_id": conv_id,
                            "context_tokens": context_tokens,
                            "input_tokens": input_tokens,
                            "cache_read_tokens": cache_read_tokens,
                            "cache_creation_tokens": cache_creation_tokens,
                            "output_tokens": output_tokens,
                            "thinking_tokens": thinking_tokens,
                            "step_count": step_count,
                            "last_model_step_idx": int(step_idx),
                            "db_size_bytes": db_size_bytes,
                        }

            return {
                "available": True,
                "source": "db",
                "conversation_id": conv_id,
                "context_tokens": None,
                "step_count": step_count,
                "db_size_bytes": db_size_bytes,
            }
        except Exception as exc:
            log.debug("Failed to read conversation db %s: %s", db_path, exc)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    if isinstance(state, dict):
        last_usage = state.get("last_usage")
        if isinstance(last_usage, dict) and last_usage.get("conversation_id") == conv_id:
            input_tokens = int(last_usage.get("input_tokens") or 0)
            cache_read_tokens = int(last_usage.get("cache_read_tokens") or 0)
            cache_creation_tokens = int(last_usage.get("cache_creation_tokens") or 0)
            context_tokens = input_tokens + cache_read_tokens + cache_creation_tokens
            if context_tokens == 0 and last_usage.get("total_tokens"):
                context_tokens = int(last_usage.get("total_tokens") or 0)
            if context_tokens > 0:
                return {
                    "available": True,
                    "source": "state",
                    "conversation_id": conv_id,
                    "context_tokens": context_tokens,
                    "input_tokens": input_tokens,
                    "cache_read_tokens": cache_read_tokens,
                    "cache_creation_tokens": cache_creation_tokens,
                    "output_tokens": int(last_usage.get("output_tokens") or 0),
                    "thinking_tokens": int(last_usage.get("thinking_tokens") or 0),
                    "step_count": None,
                    "db_size_bytes": None,
                }

    return {"available": False, "reason": "not_found", "conversation_id": conv_id}


def format_context_summary(ctx: Dict[str, Any]) -> str:
    """Format a compact single-line context summary for /status."""
    if not ctx.get("available"):
        if ctx.get("reason") == "unbound":
            return "<no active session>"
        return "N/A"
    tokens = ctx.get("context_tokens")
    tok_str = f"{format_tokens(tokens)} tokens" if tokens is not None else "N/A"
    extras: List[str] = []
    if ctx.get("step_count") is not None:
        extras.append(f"{ctx['step_count']} steps")
    if ctx.get("db_size_bytes") is not None:
        extras.append(format_bytes(ctx["db_size_bytes"]))
    if extras:
        return f"{tok_str} ({', '.join(extras)})"
    return tok_str


def format_context_detail(conv_id: str, ctx: Dict[str, Any]) -> str:
    """Format detailed context size breakdown for /context."""
    if not conv_id or ctx.get("reason") == "unbound":
        return "🧠 **Context Size**\n\nNo active conversation bound yet. Send a message first or use `/use <conversation_id>`."

    if not ctx.get("available"):
        return f"🧠 **Context Size**\n\n- Session: `{conv_id}`\n- Context: Not available yet (no local conversation data found)"

    lines = ["🧠 **Context Size**", "", f"- Session: `{conv_id}`"]
    tokens = ctx.get("context_tokens")
    if tokens is not None:
        lines.append(f"- Context tokens: `{format_tokens(tokens)}` (`{tokens:,}`)")
        lines.append(f"- Uncached input: `{format_tokens(ctx.get('input_tokens'))}`")
        lines.append(f"- Cache read: `{format_tokens(ctx.get('cache_read_tokens'))}`")
        if ctx.get("cache_creation_tokens"):
            lines.append(f"- Cache write: `{format_tokens(ctx.get('cache_creation_tokens'))}`")
        if ctx.get("output_tokens") is not None:
            lines.append(f"- Last output: `{format_tokens(ctx.get('output_tokens'))}`")
        if ctx.get("thinking_tokens"):
            lines.append(f"- Last thinking: `{format_tokens(ctx.get('thinking_tokens'))}`")
    else:
        lines.append("- Context tokens: `N/A` (no model step recorded yet)")

    if ctx.get("step_count") is not None:
        step_line = f"- Steps: `{ctx['step_count']}`"
        if ctx.get("last_model_step_idx") is not None:
            step_line += f" (last model step #{ctx['last_model_step_idx']})"
        lines.append(step_line)
    if ctx.get("db_size_bytes") is not None:
        lines.append(f"- DB size: `{format_bytes(ctx['db_size_bytes'])}`")
    return "\n".join(lines)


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
        self.file_base_url = f"https://api.telegram.org/file/bot{token}"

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
                setattr(exc, "_cached_err_body", err_body)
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
                if not (method == "editMessageText" and exc.code == 400 and "message is not modified" in err_body.lower()):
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
            {"offset": offset, "timeout": timeout, "allowed_updates": ["message", "callback_query"]},
            timeout=timeout + 10,
        )
        if not res.get("ok"):
            raise RuntimeError(f"Telegram getUpdates failed: {res}")
        return res.get("result", [])

    def get_file(self, file_id: str, timeout: int = 20) -> Dict[str, Any]:
        """Resolve a Telegram file_id via Bot API getFile."""
        res = self.call("getFile", {"file_id": file_id}, timeout=timeout, retries=2)
        if not res.get("ok"):
            raise RuntimeError(f"Telegram getFile failed: {res}")
        return res.get("result") or {}

    def download_file(
        self,
        file_path: str,
        dest: Path,
        timeout: int = 60,
        max_bytes: int = MAX_INBOX_IMAGE_BYTES,
    ) -> Path:
        """Stream a Telegram file to disk atomically with size limits and redacted errors."""
        rel_path = str(file_path or "").lstrip("/")
        if not rel_path:
            raise ValueError("Empty Telegram file_path")
        url = f"{self.file_base_url}/{rel_path}"
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_dest = dest.with_name(f".{dest.name}.{uuid.uuid4().hex[:8]}.tmp")
        req = urllib.request.Request(url, method="GET")
        total = 0
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                with open(tmp_dest, "wb") as handle:
                    while True:
                        chunk = resp.read(64 * 1024)
                        if not chunk:
                            break
                        total += len(chunk)
                        if total > max_bytes:
                            raise ValueError(f"File exceeds {max_bytes} bytes limit")
                        handle.write(chunk)
            os.chmod(tmp_dest, 0o600)
            os.replace(tmp_dest, dest)
            return dest
        except Exception as exc:
            try:
                if tmp_dest.exists():
                    tmp_dest.unlink()
            except OSError:
                pass
            sanitized = str(exc).replace(self.file_base_url, "[REDACTED]")
            raise RuntimeError(f"Telegram file download failed: {sanitized}") from None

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
            err_body = str(getattr(exc, "_cached_err_body", "") or "")
            if not err_body:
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

    def send_message(
        self,
        chat_id: int,
        text: str,
        format_markdown: bool = True,
        reply_markup: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not format_markdown:
            chunks = split_message(text, MAX_TG_MSG_LEN)
            for idx, chunk in enumerate(chunks):
                payload: Dict[str, Any] = {"chat_id": chat_id, "text": chunk}
                if reply_markup is not None and idx == len(chunks) - 1:
                    payload["reply_markup"] = reply_markup
                self.call("sendMessage", payload, timeout=30, retries=3)
            return

        html_chunks = markdown_to_telegram_html_chunks(text, MAX_TG_HTML_LEN)
        for idx, (html_chunk, plain_fallback) in enumerate(html_chunks):
            attach_markup = reply_markup is not None and idx == len(html_chunks) - 1
            try:
                payload = {"chat_id": chat_id, "text": html_chunk, "parse_mode": "HTML"}
                if attach_markup:
                    payload["reply_markup"] = reply_markup
                self.call("sendMessage", payload, timeout=30, retries=3)
            except urllib.error.HTTPError as exc:
                if exc.code == 400:
                    log.warning("Telegram rejected HTML chunk (HTTP 400), falling back to plain text")
                    plain_chunks = split_message(plain_fallback, MAX_TG_MSG_LEN)
                    for p_idx, plain_chunk in enumerate(plain_chunks):
                        p_payload: Dict[str, Any] = {"chat_id": chat_id, "text": plain_chunk}
                        if attach_markup and p_idx == len(plain_chunks) - 1:
                            p_payload["reply_markup"] = reply_markup
                        self.call("sendMessage", p_payload, timeout=30, retries=3)
                else:
                    raise

    def edit_message_markup(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        reply_markup: Optional[Dict[str, Any]] = None,
        format_markdown: bool = True,
    ) -> bool:
        """Edit an existing message with Markdown/HTML formatting and optional inline keyboard."""
        payload: Dict[str, Any] = {"chat_id": chat_id, "message_id": message_id}
        plain_fallback = text[:MAX_TG_MSG_LEN]
        if format_markdown:
            chunks = markdown_to_telegram_html_chunks(text, MAX_TG_HTML_LEN)
            html_chunk, plain_fallback = chunks[0]
            payload["text"] = html_chunk
            payload["parse_mode"] = "HTML"
        else:
            payload["text"] = plain_fallback
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup

        try:
            self.call("editMessageText", payload, timeout=20, retries=2)
            return True
        except urllib.error.HTTPError as exc:
            err_body = str(getattr(exc, "_cached_err_body", "") or "")
            if not err_body:
                try:
                    err_body = exc.read().decode("utf-8", errors="replace")
                except Exception:
                    pass
            if exc.code == 400 and "message is not modified" in err_body.lower():
                return True
            if exc.code == 400 and format_markdown and "message is not modified" not in err_body.lower():
                try:
                    fallback_payload: Dict[str, Any] = {
                        "chat_id": chat_id,
                        "message_id": message_id,
                        "text": plain_fallback[:MAX_TG_MSG_LEN],
                    }
                    if reply_markup is not None:
                        fallback_payload["reply_markup"] = reply_markup
                    self.call("editMessageText", fallback_payload, timeout=20, retries=2)
                    return True
                except Exception:
                    pass
            log.warning("Failed to edit interactive message %s: HTTP %d %s", message_id, exc.code, err_body[:200])
            return False
        except Exception as exc:
            log.warning("Failed to edit interactive message %s: %s", message_id, exc)
            return False

    def answer_callback_query(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> bool:
        """Acknowledge a Telegram inline keyboard callback query; best-effort."""
        payload: Dict[str, Any] = {"callback_query_id": callback_query_id}
        if text:
            payload["text"] = text[:190]
        if show_alert:
            payload["show_alert"] = True
        try:
            self.call("answerCallbackQuery", payload, timeout=15, retries=1)
            return True
        except Exception as exc:
            log.warning("Failed to answer callback query: %s", exc)
            return False

    def set_my_commands(self, commands: List[Dict[str, str]]) -> bool:
        """Register the bot's slash command menu with Telegram; best-effort."""
        try:
            res = self.call("setMyCommands", {"commands": commands}, timeout=20, retries=2)
            return bool(res.get("ok"))
        except Exception as exc:
            log.warning("Failed to register Telegram bot commands: %s", exc)
            return False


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


def build_agy_command(
    prompt: str,
    conv_id: str,
    agy_bin: Optional[str] = None,
    model: Optional[str] = None,
) -> List[str]:
    """Build the `agy` CLI invocation from environment and runtime state configuration."""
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

    effective_model = (model if model is not None else os.environ.get("AGY_MODEL", "")).strip()
    if effective_model:
        cmd.extend(["--model", effective_model])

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
                sync_active_account_session(self.state)
                save_state(self.state)
        with self.proc_lock:
            if self.task_info is not None:
                self.task_info["conv_id"] = new_conv_id

    def _persist_last_usage(self, conv_id: str, usage_obj: Any) -> None:
        if not conv_id or not isinstance(usage_obj, dict):
            return
        with self.state_lock:
            self.state["last_usage"] = {
                "conversation_id": conv_id,
                "input_tokens": int(usage_obj.get("input_tokens") or 0),
                "output_tokens": int(usage_obj.get("output_tokens") or 0),
                "thinking_tokens": int(usage_obj.get("thinking_tokens") or 0),
                "cache_read_tokens": int(usage_obj.get("cache_read_tokens") or 0),
                "cache_creation_tokens": int(usage_obj.get("cache_creation_tokens") or 0),
                "total_tokens": int(usage_obj.get("total_tokens") or 0),
            }
            sync_active_account_session(self.state)
            save_state(self.state)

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
                selected_model = str(self.state.get("model") or "").strip()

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

            cmd = build_agy_command(prompt, conv_id, model=selected_model or None)

            log.info(
                "Running agy in %s (conv=%s, model=%s): %s",
                workspace,
                conv_id or "<new>",
                selected_model or "<default>",
                prompt[:120],
            )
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
                                    if model:
                                        self.task_info["model"] = str(model)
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
                                    if model:
                                        self.task_info["model"] = str(model)
                                    self.task_info["step_count"] = step_cnt
                                    self.task_info["tool_calls"] = tool_cnt
                        elif event == "result":
                            payload = obj.get("result") if isinstance(obj.get("result"), dict) else {}
                            with stream_lock:
                                result_payload = payload
                            res_conv_id = str(payload.get("conversation_id") or "").strip()
                            if res_conv_id:
                                self._persist_conversation_id(res_conv_id)
                            if isinstance(payload.get("usage"), dict):
                                self._persist_last_usage(res_conv_id or conv_id, payload.get("usage"))
                        elif "response" in obj and "status" in obj:
                            with stream_lock:
                                result_payload = obj
                            res_conv_id = str(obj.get("conversation_id") or "").strip()
                            if res_conv_id:
                                self._persist_conversation_id(res_conv_id)
                            if isinstance(obj.get("usage"), dict):
                                self._persist_last_usage(res_conv_id or conv_id, obj.get("usage"))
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
        account_summary = format_account_summary(get_agy_account_info())
        tg.send_message(
            chat_id,
            "🤖 Antigravity (`agy`) Telegram Bridge connected.\n\n"
            f"Account: `{account_summary}`\n"
            f"Session: `{conv}`\n"
            f"Workspace: `{ws}`\n"
            f"Timeouts: idle `{format_duration(idle_t, True)}` / max `{format_duration(max_t, True)}`\n\n"
            "Commands:\n"
            "/status - Show session, account, quota, context & task status\n"
            "/account [save|use|switch|remove] - View, save, or switch agy accounts\n"
            "/model [name|reset] - View or switch the active agy model\n"
            "/usage - Show 5-hour and weekly remaining quota\n"
            "/context - Show current conversation context size\n"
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
            raw_conv_id = str(state.get("conversation_id") or "")
            ws = state.get("workspace") or get_default_workspace()
            idle_t, max_t = resolve_timeouts(state)
            state_model = str(state.get("model") or "")
            state_model_label = str(state.get("model_label") or "")
            state_copy = dict(state)
        snap = runner.get_status_snapshot()
        account_info = get_agy_account_info()
        account_summary = format_account_summary(account_info)
        model_summary = format_model_summary(
            account_info,
            runtime_model=str((snap.get("model") if snap else "") or ""),
            state_model=state_model,
            state_model_label=state_model_label,
        )
        active_conv_id = str((snap.get("conv_id") if snap else "") or raw_conv_id)
        ctx_summary = format_context_summary(get_conversation_context_info(active_conv_id, state=state_copy))
        quota_lines = format_usage_summary(get_agy_usage(force_refresh=False))
        quota_block = "\n".join(quota_lines)
        if snap:
            prompt_preview = str(snap.get("prompt") or "").replace("\n", " ")[:60]
            msg = (
                f"Status: Running ⏳ (PID {snap.get('pid')})\n"
                f"Elapsed: {format_duration(snap['elapsed'])} | Last activity: {format_duration(snap['idle'])} ago\n"
                f"Stage: {snap.get('last_stage')}\n"
                f"Tool calls: {snap.get('tool_calls', 0)}\n"
                f"Prompt: {prompt_preview}\n"
                f"Account: {account_summary}\n"
                f"Model: {model_summary}\n"
                f"Quota:\n{quota_block}\n"
                f"Context: {ctx_summary}\n"
                f"Session ID: {snap.get('conv_id') or conv}\n"
                f"Workspace: {ws}\n"
                f"Timeouts: idle {format_duration(idle_t, True)} / max {format_duration(max_t, True)}"
            )
        else:
            msg = (
                f"Status: Idle ✅\n"
                f"Account: {account_summary}\n"
                f"Model: {model_summary}\n"
                f"Quota:\n{quota_block}\n"
                f"Context: {ctx_summary}\n"
                f"Session ID: {conv}\n"
                f"Workspace: {ws}\n"
                f"Timeouts: idle {format_duration(idle_t, True)} / max {format_duration(max_t, True)}"
            )
        tg.send_message(chat_id, msg)
        return True

    if cmd == "/model":
        if not arg or arg.lower() in ("list", "refresh"):
            tg.send_chat_action(chat_id, "typing")
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=(arg.lower() == "refresh"),
            )
            tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            return True

        if arg.lower() in ("reset", "default", "auto", "clear"):
            if runner.is_busy():
                tg.send_message(
                    chat_id,
                    "⏳ A task is currently running. Wait for it to finish or send /cancel before switching models.",
                )
                return True
            with state_lock:
                state.pop("model", None)
                state.pop("model_label", None)
                save_state(state)
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=False,
                status_note="↩️ Reset to default model.",
            )
            tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            return True

        if runner.is_busy():
            tg.send_message(
                chat_id,
                "⏳ A task is currently running. Wait for it to finish or send /cancel before switching models.",
            )
            return True

        tg.send_chat_action(chat_id, "typing")
        models_res = get_agy_models(force_refresh=False)
        if not models_res.get("ok"):
            tg.send_message(chat_id, f"❌ Failed to query models: {models_res.get('error') or 'unknown error'}")
            return True

        models = models_res.get("models") or []
        chosen_model, candidates = find_agy_model(arg, models)
        if chosen_model:
            with state_lock:
                state["model"] = chosen_model["id"]
                state["model_label"] = chosen_model["label"]
                save_state(state)
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=False,
                status_note=f"✅ Switched model to `{chosen_model['label']}` (`{chosen_model['id']}`).",
            )
            tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            return True

        if candidates:
            cand_lines = "\n".join(f"- `{c['id']}` ({c['label']})" for c in candidates[:10])
            tg.send_message(
                chat_id,
                f"Multiple models match `{arg}`:\n{cand_lines}\n\nSpecify a more exact ID or tap a button in `/model`.",
            )
            return True

        tg.send_message(chat_id, f"❌ Model `{arg}` not found. Run `/model` to view available models.")
        return True

    if cmd in ("/account", "/whoami"):
        if not arg or arg.lower() in ("list", "help"):
            tg.send_chat_action(chat_id, "typing")
            panel_text, panel_markup = build_account_panel(
                state,
                state_lock,
                include_quota=True,
                force_refresh_quota=False,
            )
            tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            return True

        sub_parts = arg.split(maxsplit=1)
        sub = sub_parts[0].lower()
        rest = sub_parts[1].strip() if len(sub_parts) > 1 else ""

        if sub == "save":
            ok, msg, saved_info = save_current_account_profile(rest or None)
            if ok:
                with state_lock:
                    sync_active_account_session(state, (saved_info or {}).get("email"))
                    save_state(state)
                panel_text, panel_markup = build_account_panel(
                    state,
                    state_lock,
                    include_quota=True,
                    force_refresh_quota=False,
                    status_note=f"✅ {msg}",
                )
                tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            else:
                tg.send_message(chat_id, f"❌ {msg}")
            return True

        if sub in ("use", "switch"):
            if runner.is_busy():
                tg.send_message(
                    chat_id,
                    "⏳ A task is currently running. Wait for it to finish or send /cancel before switching accounts.",
                )
                return True
            if sub == "use" and not rest:
                tg.send_message(chat_id, "Usage: /account use <name|email>")
                return True
            tg.send_chat_action(chat_id, "typing")
            ok, msg, _ = switch_account_and_session(rest or None, state, state_lock)
            if ok:
                panel_text, panel_markup = build_account_panel(
                    state,
                    state_lock,
                    include_quota=True,
                    force_refresh_quota=True,
                    status_note=f"🔄 {msg}",
                )
                tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            else:
                tg.send_message(chat_id, f"❌ {msg}")
            return True

        if sub in ("remove", "rm", "del", "delete"):
            if not rest:
                tg.send_message(chat_id, "Usage: /account remove <name|email>")
                return True
            ok, msg = remove_account_profile(rest)
            tg.send_message(chat_id, f"🗑️ {msg}" if ok else f"❌ {msg}")
            return True

        # Shorthand: `/account <name|email>` switches to a matching saved profile.
        if _find_saved_account(arg, list_saved_accounts()):
            if runner.is_busy():
                tg.send_message(
                    chat_id,
                    "⏳ A task is currently running. Wait for it to finish or send /cancel before switching accounts.",
                )
                return True
            tg.send_chat_action(chat_id, "typing")
            ok, msg, _ = switch_account_and_session(arg, state, state_lock)
            if ok:
                panel_text, panel_markup = build_account_panel(
                    state,
                    state_lock,
                    include_quota=True,
                    force_refresh_quota=True,
                    status_note=f"🔄 {msg}",
                )
                tg.send_message(chat_id, panel_text, reply_markup=panel_markup)
            else:
                tg.send_message(chat_id, f"❌ {msg}")
            return True

        tg.send_message(
            chat_id,
            "❌ Unknown account or subcommand. Use `/account` to open the interactive switcher.",
        )
        return True

    if cmd in ("/usage", "/quota"):
        tg.send_chat_action(chat_id, "typing")
        tg.send_message(chat_id, format_usage_detail(get_agy_usage(force_refresh=True)))
        return True

    if cmd == "/context":
        with state_lock:
            conv_id = str(state.get("conversation_id") or "")
            state_copy = dict(state)
        tg.send_message(chat_id, format_context_detail(conv_id, get_conversation_context_info(conv_id, state=state_copy)))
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
            state.pop("last_usage", None)
            sync_active_account_session(state)
            save_state(state)
        tg.send_message(chat_id, "🆕 Session reset. Your next message will start a new agy conversation.")
        return True

    if cmd == "/use":
        if not arg:
            tg.send_message(chat_id, "Usage: /use <conversation_id>")
            return True
        with state_lock:
            state["conversation_id"] = arg
            state.pop("last_usage", None)
            sync_active_account_session(state)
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
            sync_active_account_session(state)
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


def handle_callback_query(
    cb: Dict[str, Any],
    tg: TelegramClient,
    runner: AgyRunner,
    state: Dict[str, Any],
    state_lock: threading.Lock,
    allowed_ids: Set[int],
) -> bool:
    """Handle Telegram inline keyboard callback queries."""
    cb_id = str(cb.get("id") or "")
    user_id = (cb.get("from") or {}).get("id")
    msg = cb.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    message_id = msg.get("message_id")
    data = str(cb.get("data") or "").strip()

    if user_id is None or int(user_id) not in allowed_ids:
        log.warning("Unauthorized callback_query from user_id=%s chat_id=%s", user_id, chat_id)
        if cb_id:
            tg.answer_callback_query(cb_id, "Unauthorized", show_alert=True)
        return True

    if data.startswith("mdl:"):
        if chat_id is None or message_id is None:
            if cb_id:
                tg.answer_callback_query(cb_id)
            return True

        cid = int(chat_id)
        mid = int(message_id)

        if data == "mdl:refresh":
            if cb_id:
                tg.answer_callback_query(cb_id, "🔄 Refreshing models...")
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=True,
            )
            tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
            return True

        if data == "mdl:reset":
            if runner.is_busy():
                if cb_id:
                    tg.answer_callback_query(
                        cb_id,
                        "⏳ A task is currently running. Wait or send /cancel first.",
                        show_alert=True,
                    )
                return True
            with state_lock:
                state.pop("model", None)
                state.pop("model_label", None)
                save_state(state)
            if cb_id:
                tg.answer_callback_query(cb_id, "↩️ Reset to default model")
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=False,
                status_note="↩️ Reset to default model.",
            )
            tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
            return True

        if data.startswith("mdl:set:"):
            target_id = data[len("mdl:set:"):].strip()
            if runner.is_busy():
                if cb_id:
                    tg.answer_callback_query(
                        cb_id,
                        "⏳ A task is currently running. Wait or send /cancel first.",
                        show_alert=True,
                    )
                return True

            models_res = get_agy_models(force_refresh=False)
            models = models_res.get("models") or []
            chosen_model, _ = find_agy_model(target_id, models)
            if not chosen_model:
                if cb_id:
                    tg.answer_callback_query(cb_id, f"❌ Model `{target_id}` unavailable", show_alert=True)
                return True

            with state_lock:
                current_override = str(state.get("model") or "").strip().lower()
                if current_override == chosen_model["id"].lower():
                    if cb_id:
                        tg.answer_callback_query(cb_id, f"✅ Already using {chosen_model['label']}")
                    return True
                state["model"] = chosen_model["id"]
                state["model_label"] = chosen_model["label"]
                save_state(state)

            if cb_id:
                tg.answer_callback_query(cb_id, f"✅ Switched to {chosen_model['label']}")
            panel_text, panel_markup = build_model_panel(
                state,
                state_lock,
                force_refresh=False,
                status_note=f"✅ Switched model to `{chosen_model['label']}` (`{chosen_model['id']}`).",
            )
            tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
            return True

        if cb_id:
            tg.answer_callback_query(cb_id)
        return True

    if not data.startswith("acct:"):
        if cb_id:
            tg.answer_callback_query(cb_id)
        return False

    if chat_id is None or message_id is None:
        if cb_id:
            tg.answer_callback_query(cb_id)
        return True

    cid = int(chat_id)
    mid = int(message_id)

    if data == "acct:refresh":
        if cb_id:
            tg.answer_callback_query(cb_id, "🔄 Refreshing...")
        panel_text, panel_markup = build_account_panel(
            state,
            state_lock,
            include_quota=True,
            force_refresh_quota=True,
        )
        tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
        return True

    if data == "acct:save":
        ok, status_msg, saved_info = save_current_account_profile(None)
        if ok:
            with state_lock:
                sync_active_account_session(state, (saved_info or {}).get("email"))
                save_state(state)
        if cb_id:
            tg.answer_callback_query(cb_id, status_msg)
        note = f"✅ {status_msg}" if ok else f"❌ {status_msg}"
        panel_text, panel_markup = build_account_panel(
            state,
            state_lock,
            include_quota=True,
            force_refresh_quota=False,
            status_note=note,
        )
        tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
        return True

    if data.startswith("acct:switch:"):
        target_name = data[len("acct:switch:"):].strip()
        if runner.is_busy():
            if cb_id:
                tg.answer_callback_query(
                    cb_id,
                    "⏳ A task is currently running. Wait or send /cancel first.",
                    show_alert=True,
                )
            return True

        current_email = str(get_agy_account_info().get("email") or "").strip().lower()
        target_prof = _find_saved_account(target_name, list_saved_accounts())
        if target_prof and current_email and target_prof.get("email", "").lower() == current_email:
            if cb_id:
                tg.answer_callback_query(cb_id, f"✅ Already using {target_prof['name']}")
            panel_text, panel_markup = build_account_panel(
                state,
                state_lock,
                include_quota=True,
                force_refresh_quota=True,
            )
            tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
            return True

        if cb_id:
            tg.answer_callback_query(cb_id, f"🔄 Switching to {target_name}...")

        ok, status_msg, chosen = switch_account_and_session(target_name, state, state_lock)
        if not ok:
            panel_text, panel_markup = build_account_panel(
                state,
                state_lock,
                include_quota=True,
                force_refresh_quota=False,
                status_note=f"❌ {status_msg}",
            )
            tg.edit_message_markup(cid, mid, panel_text, reply_markup=panel_markup)
            return True

        # Flip ✅ immediately while fetching live quota for the newly selected account.
        loading_text, loading_markup = build_account_panel(
            state,
            state_lock,
            include_quota=False,
            status_note=f"🔄 Switched to `{(chosen or {}).get('name', target_name)}` — loading quota...",
        )
        tg.edit_message_markup(cid, mid, loading_text, reply_markup=loading_markup)

        final_text, final_markup = build_account_panel(
            state,
            state_lock,
            include_quota=True,
            force_refresh_quota=True,
            status_note=f"✅ {status_msg}",
        )
        tg.edit_message_markup(cid, mid, final_text, reply_markup=final_markup)
        return True

    if cb_id:
        tg.answer_callback_query(cb_id)
    return True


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


def get_inbox_dir(data_dir: Optional[Path] = None) -> Path:
    """Resolve and create local directory for downloaded Telegram images."""
    raw = os.environ.get("AGY_BRIDGE_INBOX_DIR", "").strip()
    inbox_dir = Path(raw).expanduser().resolve() if raw else (data_dir or DATA_DIR) / "inbox"
    inbox_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(inbox_dir, 0o700)
    except OSError:
        pass
    return inbox_dir


def prune_inbox_dir(inbox_dir: Path, max_files: int = MAX_INBOX_FILES) -> None:
    """Keep only the newest `max_files` image files inside `inbox_dir`."""
    if max_files <= 0 or not inbox_dir.is_dir():
        return
    try:
        files = [
            p for p in inbox_dir.iterdir()
            if p.is_file() and not p.name.startswith(".") and p.suffix.lower() in IMAGE_EXTENSIONS
        ]
    except OSError:
        return
    if len(files) <= max_files:
        return
    files.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    for old_file in files[max_files:]:
        try:
            old_file.unlink()
        except OSError:
            pass


def extract_image_attachment(msg: Dict[str, Any]) -> Optional[Dict[str, str]]:
    """Extract highest-resolution photo or image document metadata from a Telegram message."""
    photos = msg.get("photo")
    if isinstance(photos, list) and photos:
        valid_photos = [p for p in photos if isinstance(p, dict) and p.get("file_id")]
        if valid_photos:
            best = max(
                valid_photos,
                key=lambda p: (
                    int(p.get("file_size") or 0),
                    int(p.get("width") or 0) * int(p.get("height") or 0),
                ),
            )
            return {
                "file_id": str(best["file_id"]),
                "kind": "photo",
                "default_ext": ".jpg",
            }

    doc = msg.get("document")
    if isinstance(doc, dict) and doc.get("file_id"):
        mime = str(doc.get("mime_type") or "").strip().lower()
        file_name = str(doc.get("file_name") or "").strip()
        ext = Path(file_name).suffix.lower() if file_name else ""
        if mime.startswith("image/") or ext in IMAGE_EXTENSIONS:
            mime_ext_map = {
                "image/jpeg": ".jpg",
                "image/jpg": ".jpg",
                "image/png": ".png",
                "image/webp": ".webp",
                "image/gif": ".gif",
            }
            default_ext = ext if ext in IMAGE_EXTENSIONS else mime_ext_map.get(mime, ".png")
            return {
                "file_id": str(doc["file_id"]),
                "kind": "document",
                "file_name": file_name,
                "default_ext": default_ext,
            }
    return None


def download_message_image(
    tg: TelegramClient,
    attachment: Dict[str, str],
    msg_id: int,
    inbox_dir: Optional[Path] = None,
) -> Path:
    """Download a Telegram image attachment to local inbox and prune old files."""
    target_dir = inbox_dir or get_inbox_dir()
    file_info = tg.get_file(attachment["file_id"])
    remote_path = str(file_info.get("file_path") or "").strip()
    remote_ext = Path(remote_path).suffix.lower() if remote_path else ""
    ext = remote_ext if remote_ext in IMAGE_EXTENSIONS else attachment.get("default_ext", ".jpg")
    if ext not in IMAGE_EXTENSIONS:
        ext = ".jpg"
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    dest = target_dir / f"{stamp}-{int(msg_id)}-{uuid.uuid4().hex[:6]}{ext}"
    tg.download_file(remote_path, dest)
    prune_inbox_dir(target_dir)
    return dest


def build_image_prompt(image_paths: List[Path], caption: str = "") -> str:
    """Build an agy prompt referencing locally saved Telegram images."""
    count = len(image_paths)
    lines = [
        f"用户通过 Telegram 发送了 {count} 张图片，已保存到本地（请先使用 read_file 工具查看以下图片）：",
    ]
    for idx, p in enumerate(image_paths, 1):
        lines.append(f"{idx}. {str(p)}")
    clean_caption = (caption or "").strip()
    if clean_caption:
        lines.append("")
        lines.append(f"附言：{clean_caption}")
    else:
        lines.append("")
        lines.append("用户未附带文字说明，请先查看以上图片并结合当前上下文回复。")
    return "\n".join(lines)


def extract_reply_context(msg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Extract quoted/replied message text, snippet quote, and image attachment."""
    reply = msg.get("reply_to_message")
    if not isinstance(reply, dict) or not reply:
        return None

    sender_info = reply.get("from") or {}
    if sender_info.get("is_bot"):
        sender = "助手(Bot)"
    else:
        sender = str(
            sender_info.get("first_name")
            or sender_info.get("username")
            or "用户"
        ).strip() or "用户"

    quote_obj = msg.get("quote")
    quote_text = ""
    if isinstance(quote_obj, dict):
        quote_text = str(quote_obj.get("text") or "").strip()

    raw_text = str(reply.get("text") or reply.get("caption") or "").strip()
    if len(raw_text) > MAX_REPLY_TEXT_LEN:
        raw_text = raw_text[:MAX_REPLY_TEXT_LEN] + "…"

    attachment = extract_image_attachment(reply)
    if not quote_text and not raw_text and attachment is None:
        return None

    return {
        "msg_id": int(reply.get("message_id") or 0),
        "sender": sender,
        "quote_text": quote_text,
        "text": raw_text,
        "attachment": attachment,
    }


def format_reply_prefix(
    reply_ctx: Dict[str, Any],
    reply_image_path: Optional[Path] = None,
    reply_image_failed: bool = False,
) -> str:
    """Format quoted/replied context into a clear prompt prefix."""
    lines: List[str] = []
    sender = reply_ctx.get("sender") or "历史消息"
    quote_text = (reply_ctx.get("quote_text") or "").strip()
    text = (reply_ctx.get("text") or "").strip()

    if quote_text:
        lines.append(f"[引用 {sender} 的片段]：{quote_text}")
    elif text:
        lines.append(f"[引用 {sender} 的历史消息]：\n{text}")

    if reply_image_path is not None:
        lines.append(f"[引用的历史图片]：{str(reply_image_path)}（请先使用 read_file 工具查看）")
    elif reply_image_failed:
        lines.append("[引用的历史图片]：图片下载失败，未获取到本地文件。")

    return "\n".join(lines)


def build_text_prompt(
    text: str,
    reply_ctx: Optional[Dict[str, Any]] = None,
    reply_image_path: Optional[Path] = None,
    reply_image_failed: bool = False,
) -> str:
    """Combine optional reply context with the user's current text message."""
    if not reply_ctx:
        return text
    prefix = format_reply_prefix(reply_ctx, reply_image_path, reply_image_failed)
    if not prefix:
        return text
    return f"{prefix}\n---\n{text}"


class MediaGroupBuffer:
    """Debounce and merge Telegram media_group_id image albums into a single callback."""

    def __init__(
        self,
        on_flush: Any,
        debounce_seconds: float = MEDIA_GROUP_DEBOUNCE_SECONDS,
    ) -> None:
        self._on_flush = on_flush
        self._debounce_seconds = float(debounce_seconds)
        self._lock = threading.Lock()
        self._groups: Dict[Tuple[int, str], List[Dict[str, Any]]] = {}
        self._timers: Dict[Tuple[int, str], threading.Timer] = {}

    def add(
        self,
        chat_id: int,
        media_group_id: str,
        msg_id: int,
        attachment: Dict[str, str],
        caption: str = "",
        reply_ctx: Optional[Dict[str, Any]] = None,
    ) -> None:
        key = (int(chat_id), str(media_group_id))
        with self._lock:
            self._groups.setdefault(key, []).append(
                {
                    "msg_id": int(msg_id),
                    "attachment": attachment,
                    "caption": (caption or "").strip(),
                    "reply_ctx": reply_ctx,
                }
            )
            old_timer = self._timers.pop(key, None)
            if old_timer is not None:
                old_timer.cancel()
            timer = threading.Timer(self._debounce_seconds, self._flush_group, args=(key,))
            timer.daemon = True
            self._timers[key] = timer
            timer.start()

    def _flush_group(self, key: Tuple[int, str]) -> None:
        with self._lock:
            self._timers.pop(key, None)
            items = self._groups.pop(key, [])
        if not items:
            return
        items.sort(key=lambda item: item["msg_id"])
        self._on_flush(key[0], items)

    def flush_all(self) -> None:
        with self._lock:
            keys = list(self._groups.keys())
            for timer in self._timers.values():
                timer.cancel()
            self._timers.clear()
            pending = [(k[0], sorted(self._groups.pop(k, []), key=lambda item: item["msg_id"])) for k in keys]
        for chat_id, items in pending:
            if items:
                self._on_flush(chat_id, items)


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
    if tg.set_my_commands(BOT_COMMANDS):
        log.info("Registered %d Telegram bot commands.", len(BOT_COMMANDS))
    state = load_state()
    state_lock = threading.Lock()
    runner = AgyRunner(tg, state, state_lock)

    def _download_reply_image(reply_ctx: Optional[Dict[str, Any]]) -> Tuple[Optional[Path], bool]:
        if not reply_ctx or not reply_ctx.get("attachment"):
            return None, False
        try:
            saved = download_message_image(tg, reply_ctx["attachment"], int(reply_ctx.get("msg_id") or 0))
            return saved, False
        except Exception as exc:
            log.error("Failed to download replied Telegram image msg_id=%s: %s", reply_ctx.get("msg_id"), exc)
            return None, True

    def _dispatch_images_sync(target_chat_id: int, items: List[Dict[str, Any]]) -> None:
        paths: List[Path] = []
        captions: List[str] = []
        seen_captions: Set[str] = set()
        first_reply_ctx: Optional[Dict[str, Any]] = None
        for item in items:
            cap = (item.get("caption") or "").strip()
            if cap and cap not in seen_captions:
                seen_captions.add(cap)
                captions.append(cap)
            if first_reply_ctx is None and item.get("reply_ctx"):
                first_reply_ctx = item["reply_ctx"]
            try:
                saved = download_message_image(tg, item["attachment"], int(item["msg_id"]))
                paths.append(saved)
            except Exception as exc:
                log.error("Failed to download Telegram image msg_id=%s: %s", item.get("msg_id"), exc)
        if not paths:
            tg.send_message(target_chat_id, "⚠️ 图片下载失败，请稍后重试。")
            return
        combined_caption = "\n".join(captions)
        prompt = build_image_prompt(paths, combined_caption)
        if first_reply_ctx is not None:
            reply_img, reply_failed = _download_reply_image(first_reply_ctx)
            prefix = format_reply_prefix(first_reply_ctx, reply_img, reply_failed)
            if prefix:
                prompt = f"{prefix}\n---\n{prompt}"
        runner.run_prompt(target_chat_id, prompt)

    def _dispatch_images_async(target_chat_id: int, items: List[Dict[str, Any]]) -> None:
        threading.Thread(
            target=_dispatch_images_sync,
            args=(int(target_chat_id), items),
            daemon=True,
        ).start()

    def _dispatch_text_sync(target_chat_id: int, msg_text: str, reply_ctx: Optional[Dict[str, Any]]) -> None:
        reply_img, reply_failed = _download_reply_image(reply_ctx)
        prompt = build_text_prompt(msg_text, reply_ctx, reply_img, reply_failed)
        runner.run_prompt(target_chat_id, prompt)

    media_group_buffer = MediaGroupBuffer(on_flush=_dispatch_images_async)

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

                if "callback_query" in upd and isinstance(upd["callback_query"], dict):
                    handle_callback_query(upd["callback_query"], tg, runner, state, state_lock, allowed_ids)
                    continue

                msg = upd.get("message") or {}
                text = (msg.get("text") or "").strip()
                caption = (msg.get("caption") or "").strip()
                attachment = extract_image_attachment(msg)
                user_id = (msg.get("from") or {}).get("id")
                chat_id = (msg.get("chat") or {}).get("id")

                if (not text and attachment is None) or user_id is None or chat_id is None:
                    continue

                if int(user_id) not in allowed_ids:
                    log.warning("Unauthorized access attempt from user_id=%s chat_id=%s", user_id, chat_id)
                    continue

                reply_ctx = extract_reply_context(msg)

                if attachment is not None:
                    msg_id = int(msg.get("message_id") or upd_id or 0)
                    media_group_id = str(msg.get("media_group_id") or "").strip()
                    if media_group_id:
                        media_group_buffer.add(
                            int(chat_id),
                            media_group_id,
                            msg_id,
                            attachment,
                            caption,
                            reply_ctx=reply_ctx,
                        )
                    else:
                        _dispatch_images_async(
                            int(chat_id),
                            [{
                                "msg_id": msg_id,
                                "attachment": attachment,
                                "caption": caption,
                                "reply_ctx": reply_ctx,
                            }],
                        )
                    continue

                if text.lower() == "account":
                    handle_command("/account", int(chat_id), tg, runner, state, state_lock)
                    continue

                if text.startswith("/") and handle_command(text, int(chat_id), tg, runner, state, state_lock):
                    continue

                threading.Thread(
                    target=_dispatch_text_sync,
                    args=(int(chat_id), text, reply_ctx),
                    daemon=True,
                ).start()

        except urllib.error.HTTPError as exc:
            log.error("Telegram HTTP error: %s", exc)
            time.sleep(5)
        except Exception as exc:
            log.error("Polling error: %s", exc)
            time.sleep(5)

    media_group_buffer.flush_all()
    return 0


if __name__ == "__main__":
    sys.exit(main())
