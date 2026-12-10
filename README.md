# agy-telegram-bridge

**English** | [简体中文](README.zh-CN.md)

A **zero-dependency**, single-file Telegram long-polling bridge for [Antigravity CLI (`agy`)](https://antigravity.google/docs/cli/reference). Control long-running `agy` agent tasks from Telegram with streaming progress updates, activity-based timeouts, process-group cleanup, persistent conversation state, and Telegram-safe Markdown formatting.

---

## Features

- **Zero external Python dependencies**: Uses only the Python 3.9+ standard library (`urllib`, `subprocess`, `json`, `threading`).
- **Streaming NDJSON monitoring (`--output-format stream-json`)**: Parses `init`, `step_update`, and `result` events in real time instead of blocking blindly until completion.
- **Dual-layer timeouts for long-running tasks**:
  - **Idle timeout (`AGY_IDLE_TIMEOUT_SECONDS`, default `600s`)**: Only triggers if `agy` produces zero stdout/stderr activity for the configured window. Active long tasks keep running!
  - **Max ceiling timeout (`AGY_MAX_TIMEOUT_SECONDS`, default `5400s`)**: Optional hard upper bound (`0` = unlimited).
- **Live Telegram progress card**: Automatically posts a status message after `15s` and edits it in place every `45s` with elapsed time, current stage/tool, last activity age, and tool call count.
- **Early `conversation_id` persistence**: Saves the session ID as soon as the first `step_update` arrives. Even if a task is cancelled or times out, you can simply reply to continue in the same context.
- **Process-group graceful termination**: Launches `agy` in its own session (`start_new_session=True`) and sends `SIGTERM` (5s grace) followed by `SIGKILL` to the entire process group on `/cancel` or timeout, preventing orphan child processes.
- **Rich Markdown → Telegram HTML converter**: Converts fenced code blocks, inline code, headings, blockquotes, bold/italic/strikethrough, and links to Telegram HTML with automatic chunk splitting and plain-text fallback.
- **Strict user whitelist**: Only numeric user IDs listed in `TELEGRAM_ALLOWED_USER_IDS` can interact with the bot.

---

## Architecture

```text
Telegram User ──▶ Bot API (long polling) ──▶ bridge.py
                                               ├── Slash commands (/status, /account, /usage, /context, /timeout, /cd, /new, /use, /cancel)
                                               └── AgyRunner (single-flight)
                                                     ├── agy -p ... --output-format stream-json
                                                     ├── stdout/stderr reader threads (heartbeat + conv_id)
                                                     └── monitor loop (idle/max timeout + live progress edits)
```

---

## Requirements

- **Python 3.9+** (works out of the box with macOS system `/usr/bin/python3` and Linux `python3`)
- **Antigravity CLI (`agy`)** installed and already authenticated (run `agy` interactively once to sign in)
- A **Telegram Bot Token** (from [@BotFather](https://t.me/BotFather))
- Your **numeric Telegram User ID** (from [@userinfobot](https://t.me/userinfobot) or [@RawDataBot](https://t.me/RawDataBot))

---

## Quick Start

1. **Clone the repository**

   ```bash
   git clone https://github.com/koffuxu/agy-telegram-bridge.git
   cd agy-telegram-bridge
   ```

2. **Create and lock down your `.env` file**

   ```bash
   cp .env.example .env
   chmod 600 .env
   ```

   Edit `.env` and set at least:

   ```ini
   TELEGRAM_BOT_TOKEN=123456789:ABCdef...
   TELEGRAM_ALLOWED_USER_IDS=123456789
   ```

3. **Verify configuration**

   ```bash
   python3 bridge.py --check
   ```

4. **Run in the foreground**

   ```bash
   python3 bridge.py
   ```

   Open your bot in Telegram and send `/start`.

---

## Background Daemon Setup

### macOS (`launchd`)

```bash
./deploy/launchd/install_macos.sh
```

- On first run (if `~/.config/agy-telegram-bridge/.env` does not exist), it creates the template and exits so you can fill in your token and user ID.
- Re-run `./deploy/launchd/install_macos.sh` to validate and install `~/Library/LaunchAgents/com.agy.telegram-bridge.plist` with `KeepAlive`.
- Logs & state are stored in `~/.agy-telegram-bridge/`.

### Linux (`systemd --user`)

```bash
./deploy/systemd/install_linux.sh
```

- Uses `~/.config/agy-telegram-bridge/.env` and installs `~/.config/systemd/user/agy-telegram-bridge.service`.
- Manage with `systemctl --user status agy-telegram-bridge.service` and `tail -f ~/.agy-telegram-bridge/bridge.log`.

---

## Telegram Commands

| Command | Description |
|---|---|
| `/start`, `/help` | Show active account, session, workspace, timeout settings, and command list |
| `/status` | Show task status (PID, elapsed, last activity, stage, tool calls), logged-in account, 5h/weekly quota, and context size |
| `/account`, `account`, `/whoami` | Open the interactive account switcher (shows ✅ on active account, quota, context & inline buttons) |
| `/account save [name]` | Save the current `agy` login token as a named profile (`0600` under `<data_dir>/accounts/`) |
| `/account use <name\|email>` | Switch the active `agy` account to a saved profile |
| `/account switch` | Toggle between saved `agy` accounts |
| `/account remove <name>` | Remove a saved account profile |
| `/usage`, `/quota` | Query 5-hour and weekly remaining quota with reset times |
| `/context` | Show current conversation context token size, step count, and DB size |
| `/new` | Clear the current conversation binding (next message starts a fresh `agy` session) |
| `/use <conversation_id>` | Bind to an existing `agy` conversation ID |
| `/cd <path>` | Switch the working directory for `agy` |
| `/timeout` | View current `idle` and `max` timeout limits |
| `/timeout idle <seconds>` | Set idle timeout (`0` = unlimited), persisted in `state.json` |
| `/timeout max <seconds>` | Set max duration ceiling (`0` = unlimited), persisted in `state.json` |
| `/timeout <seconds>` | Shorthand for `/timeout max <seconds>` |
| `/timeout reset` | Clear `/timeout` overrides and restore env/default values |
| `/cancel` | Gracefully abort the currently running `agy` process group |

Any non-command text message is forwarded to `agy -p`. On startup, `bridge.py` automatically registers the slash command menu with Telegram via `setMyCommands`.

---

## Configuration Reference

| Environment Variable | Default | Description |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | *(required)* | Bot token from `@BotFather` |
| `TELEGRAM_ALLOWED_USER_IDS` | *(required)* | Comma-separated numeric Telegram user IDs |
| `AGY_BIN` | auto (`which agy` or `~/.local/bin/agy`) | Path to the `agy` executable |
| `AGY_DATA_DIR` | `~/.gemini/antigravity-cli` | Directory containing `agy` OAuth token, settings, and conversation DBs |
| `AGY_DEFAULT_WORKSPACE` | `$HOME` | Initial working directory when `state.json` has none |
| `AGY_DEFAULT_CONVERSATION_ID` | `""` | Initial conversation ID when `state.json` has none |
| `AGY_BRIDGE_DATA_DIR` | `~/.agy-telegram-bridge` | Directory for `state.json` and `bridge.log` |
| `AGY_BRIDGE_ENV_FILE` | `./.env` → script `.env` → `~/.config/agy-telegram-bridge/.env` | Path to `.env` file |
| `AGY_IDLE_TIMEOUT_SECONDS` | `600` | Seconds of zero stdout/stderr activity before aborting (`0` = unlimited) |
| `AGY_MAX_TIMEOUT_SECONDS` | `5400` | Hard wall-clock limit per task (`0` = unlimited) |
| `AGY_PROGRESS_DELAY_SECONDS` | `15` | Delay before posting the live progress message |
| `AGY_PROGRESS_INTERVAL_SECONDS` | `45` | Minimum interval between progress edits (`0` = disable progress card) |
| `AGY_SKIP_PERMISSIONS` | `true` | Pass `--dangerously-skip-permissions` to `agy` |
| `AGY_SANDBOX` | `false` | Pass `--sandbox` to `agy` |
| `AGY_MODEL` | `""` | Optional `--model` override |
| `AGY_EFFORT` | `""` | Optional `--effort` override |
| `AGY_EXTRA_ARGS` | `""` | Additional CLI flags parsed with `shlex.split` |

CLI flags: `--env-file PATH`, `--data-dir PATH`, `--check`, `--version`.

---

## Security Best Practices

- **Restrict access**: Always set `TELEGRAM_ALLOWED_USER_IDS` to your own numeric Telegram ID. Unauthorized messages are ignored and logged.
- **Permissions vs Sandbox**: By default `AGY_SKIP_PERMISSIONS=true` is enabled for unattended headless execution. If you want OS-level terminal restrictions, set `AGY_SANDBOX=true` (and optionally `AGY_SKIP_PERMISSIONS=false` if your workflow allows).
- **Protect secrets**: Keep `.env` permissions at `chmod 600` and never commit `.env`, `state.json`, or `*.log` files.

---

## Testing

Run the full unit test suite (no network or live Telegram bot required):

```bash
python3 -m unittest discover -s tests -v
```

---

## Author & Community

- **Koffu Xu (可夫小子)**
- X (Twitter): [@koffuxu](https://x.com/koffuxu)
- Telegram Group: [https://t.me/aixgrowth](https://t.me/aixgrowth)
- GitHub: [@koffuxu](https://github.com/koffuxu)

---

## License

[MIT](LICENSE)
