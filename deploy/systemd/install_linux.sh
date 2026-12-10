#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BRIDGE_SCRIPT="$REPO_ROOT/bridge.py"
TEMPLATE_SERVICE="$SCRIPT_DIR/agy-telegram-bridge.service.example"

DATA_DIR="${AGY_BRIDGE_DATA_DIR:-$HOME/.agy-telegram-bridge}"
ENV_FILE="${AGY_BRIDGE_ENV_FILE:-$HOME/.config/agy-telegram-bridge/.env}"
PYTHON_BIN="${PYTHON_BIN:-$(command -v python3)}"
SYSTEMD_USER_DIR="$HOME/.config/systemd/user"
TARGET_SERVICE="$SYSTEMD_USER_DIR/agy-telegram-bridge.service"
SERVICE_PATH="$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"

if [ ! -f "$ENV_FILE" ]; then
    mkdir -p "$(dirname "$ENV_FILE")"
    cp "$REPO_ROOT/.env.example" "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    echo "Created config template at: $ENV_FILE"
    echo "Please edit it to set TELEGRAM_BOT_TOKEN and TELEGRAM_ALLOWED_USER_IDS, then re-run this script."
    exit 0
fi

"$PYTHON_BIN" "$BRIDGE_SCRIPT" --env-file "$ENV_FILE" --data-dir "$DATA_DIR" --check

mkdir -p "$DATA_DIR" "$SYSTEMD_USER_DIR"

"$PYTHON_BIN" - "$TEMPLATE_SERVICE" "$TARGET_SERVICE" \
    "$PYTHON_BIN" "$BRIDGE_SCRIPT" "$ENV_FILE" "$DATA_DIR" "$SERVICE_PATH" <<'PYEOF'
import sys
from pathlib import Path

tpl_path, out_path, py_bin, bridge_script, env_file, data_dir, svc_path = sys.argv[1:8]
content = Path(tpl_path).read_text(encoding="utf-8")
replacements = {
    "__PYTHON_BIN__": py_bin,
    "__BRIDGE_SCRIPT__": bridge_script,
    "__ENV_FILE__": env_file,
    "__DATA_DIR__": data_dir,
    "__PATH__": svc_path,
}
for k, v in replacements.items():
    content = content.replace(k, v)
Path(out_path).write_text(content, encoding="utf-8")
PYEOF

systemctl --user daemon-reload
systemctl --user enable --now agy-telegram-bridge.service

echo ""
echo "Installed and started agy-telegram-bridge.service."
echo "Check status: systemctl --user status agy-telegram-bridge.service"
echo "View logs:    tail -f \"$DATA_DIR/bridge.log\""
