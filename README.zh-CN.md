# agy-telegram-bridge

[English](README.md) | **简体中文**

一个**零第三方依赖**、单文件实现的 [Antigravity CLI (`agy`)](https://antigravity.google/docs/cli/reference) Telegram 长轮询桥接器。让你直接在 Telegram 里远程驱动 `agy` 执行长程任务，支持流式进度卡片、基于活跃心跳的双重超时控制、进程组优雅清理、会话持久化以及 Telegram HTML 自动排版分片。

---

## 核心特性

- **零外部依赖**：仅使用 Python 3.9+ 标准库（`urllib`、`subprocess`、`json`、`threading`），开箱即用。
- **流式 NDJSON 监听（`--output-format stream-json`）**：实时解析 `init`、`step_update`、`result` 事件，不再黑盒阻塞等待。
- **双层超时保护（专为长程任务设计）**：
  - **静默超时（`AGY_IDLE_TIMEOUT_SECONDS`，默认 `600s`）**：仅当 `agy` 在设定时间内完全没有任何 `stdout`/`stderr` 输出事件时才判定卡死并终止；只要仍在持续思考或调用工具就会不断重置计时。
  - **总时长上限（`AGY_MAX_TIMEOUT_SECONDS`，默认 `5400s`）**：防止极端死循环兜底（设为 `0` 表示不限制）。
- **实时进度卡片**：任务运行超过 `15s` 后自动发送一条进度消息，之后每 `45s` 原地编辑更新「已耗时、当前阶段/工具、最近活跃时间、工具调用次数」，任务结束自动更新为最终状态横幅。
- **首事件落盘 `conversation_id`**：收到第一条 `step_update` 时即刻持久化会话 ID 到 `state.json`。即使中途 `/cancel` 或超时，下一条消息仍可接着同一上下文继续。
- **进程组优雅终止**：通过 `start_new_session=True` 在独立进程组中运行 `agy`，取消或超时时先向整棵进程组发送 `SIGTERM`（宽限 5 秒）再发 `SIGKILL`，杜绝后台孤儿进程残留。
- **Markdown → Telegram HTML 排版与分片**：自动转换代码块、行内代码、标题、引用、加粗/斜体/删除线与链接，超长输出按段落边界自动分片，遇到格式异常自动回退纯文本。
- **严格白名单鉴权**：仅允许 `TELEGRAM_ALLOWED_USER_IDS` 中的数字用户 ID 下发指令。

---

## 架构概览

```text
Telegram 用户 ──▶ Bot API (长轮询) ──▶ bridge.py
                                          ├── 斜杠指令 (/status, /account, /usage, /context, /timeout, /cd, /new, /use, /cancel)
                                          └── AgyRunner (单任务并发锁)
                                                ├── agy -p ... --output-format stream-json
                                                ├── stdout/stderr 读取线程 (活跃心跳 + 会话落盘)
                                                └── 监控循环 (静默/总时长超时 + 进度消息刷新)
```

---

## 环境要求

- **Python 3.9+**（兼容 macOS 自带 `/usr/bin/python3` 与主流 Linux `python3`）
- 已安装并完成登录授权的 **Antigravity CLI (`agy`)**（首次请先交互式运行一次 `agy` 完成认证）
- 一个 **Telegram Bot Token**（通过 [@BotFather](https://t.me/BotFather) 创建）
- 你的 **Telegram 数字 User ID**（可通过 [@userinfobot](https://t.me/userinfobot) 或 [@RawDataBot](https://t.me/RawDataBot) 查询）

---

## 快速开始

1. **克隆仓库**

   ```bash
   git clone https://github.com/koffuxu/agy-telegram-bridge.git
   cd agy-telegram-bridge
   ```

2. **创建并配置 `.env`**

   ```bash
   cp .env.example .env
   chmod 600 .env
   ```

   编辑 `.env`，至少填写以下两项：

   ```ini
   TELEGRAM_BOT_TOKEN=123456789:ABCdef...
   TELEGRAM_ALLOWED_USER_IDS=123456789
   ```

3. **自检配置**

   ```bash
   python3 bridge.py --check
   ```

4. **前台启动**

   ```bash
   python3 bridge.py
   ```

   打开你的 Telegram Bot 发送 `/start` 即可使用。

---

## 后台常驻运行

### macOS (`launchd`)

```bash
./deploy/launchd/install_macos.sh
```

- 首次运行若 `~/.config/agy-telegram-bridge/.env` 不存在，会自动复制 `.env.example` 并提示你先填写 Token 与 User ID。
- 填好后再次执行脚本，会自动自检并安装 `~/Library/LaunchAgents/com.agy.telegram-bridge.plist`（含 `KeepAlive` 保活）。
- 运行状态与日志存放在 `~/.agy-telegram-bridge/`。

### Linux (`systemd --user`)

```bash
./deploy/systemd/install_linux.sh
```

- 默认读取 `~/.config/agy-telegram-bridge/.env` 并安装 `~/.config/systemd/user/agy-telegram-bridge.service`。
- 可通过 `systemctl --user status agy-telegram-bridge.service` 与 `tail -f ~/.agy-telegram-bridge/bridge.log` 查看状态与日志。

---

## Telegram 指令一览

| 指令 | 说明 |
|---|---|
| `/start`, `/help` | 查看当前账号、会话、工作区、超时策略及可用指令 |
| `/status` | 查看运行状态（执行中显示 PID、耗时、最近活跃、阶段、工具调用次数）、当前登录账号、5h/1w 剩余额度与 Context 大小 |
| `/account`, `account`, `/whoami` | 打开交互式账号切换面板（当前账号带 ✅ 勾选，并展示对应配额、Context 与一键切换按钮） |
| `/account save [name]` | 将当前登录的 `agy` 凭据保存为命名档案（`0600` 权限存于 `<data_dir>/accounts/`） |
| `/account use <name\|email>` | 切换到指定的已保存账号 |
| `/account switch` | 在已保存的多个 `agy` 账号之间轮换切换 |
| `/account remove <name>` | 删除指定的已保存账号档案 |
| `/usage`, `/quota` | 实时查询当前 5 小时和 1 周剩余额度及重置时间 |
| `/context` | 查看当前会话的 Context token 大小、步数与数据库体积 |
| `/new` | 重置当前会话绑定，下一条消息将创建新会话 |
| `/use <conversation_id>` | 切换到指定的历史会话 ID |
| `/cd <path>` | 切换 `agy` 的工作目录 |
| `/timeout` | 查看当前 `idle`（静默）与 `max`（总时长）超时阈值 |
| `/timeout idle <秒>` | 动态设置静默超时（`0` 为不限，持久化到 `state.json`） |
| `/timeout max <秒>` | 动态设置总时长上限（`0` 为不限，持久化到 `state.json`） |
| `/timeout <秒>` | `/timeout max <秒>` 的简写 |
| `/timeout reset` | 清除手动覆盖，恢复环境变量/默认值 |
| `/cancel` | 优雅中止当前正在运行的 `agy` 进程组 |

直接发送任意普通文本即可向 `agy -p` 下发任务。启动时 `bridge.py` 会自动调用 Telegram `setMyCommands` 同步斜杠命令菜单。

---

## 环境变量说明

| 变量名 | 默认值 | 说明 |
|---|---|---|
| `TELEGRAM_BOT_TOKEN` | *(必填)* | `@BotFather` 提供的 Bot Token |
| `TELEGRAM_ALLOWED_USER_IDS` | *(必填)* | 允许使用的 Telegram 数字用户 ID（逗号分隔） |
| `AGY_BIN` | 自动探测（`which agy` 或 `~/.local/bin/agy`） | `agy` 可执行文件路径 |
| `AGY_DATA_DIR` | `~/.gemini/antigravity-cli` | `agy` OAuth 凭据、配置与会话数据库目录 |
| `AGY_DEFAULT_WORKSPACE` | `$HOME` | 初始默认工作目录 |
| `AGY_DEFAULT_CONVERSATION_ID` | `""` | 初始默认会话 ID（留空则自动新建） |
| `AGY_BRIDGE_DATA_DIR` | `~/.agy-telegram-bridge` | `state.json` 与 `bridge.log` 存储目录 |
| `AGY_BRIDGE_ENV_FILE` | `./.env` → 脚本目录 `.env` → `~/.config/agy-telegram-bridge/.env` | `.env` 配置文件路径 |
| `AGY_IDLE_TIMEOUT_SECONDS` | `600` | 无任何输出事件的静默超时秒数（`0` = 不限） |
| `AGY_MAX_TIMEOUT_SECONDS` | `5400` | 单次任务总时长上限秒数（`0` = 不限） |
| `AGY_PROGRESS_DELAY_SECONDS` | `15` | 任务运行超过多少秒后发送进度卡片 |
| `AGY_PROGRESS_INTERVAL_SECONDS` | `45` | 进度卡片刷新间隔秒数（`0` = 关闭进度卡片） |
| `AGY_SKIP_PERMISSIONS` | `true` | 是否向 `agy` 传递 `--dangerously-skip-permissions` |
| `AGY_SANDBOX` | `false` | 是否向 `agy` 传递 `--sandbox` |
| `AGY_MODEL` | `""` | 可选 `--model` 参数 |
| `AGY_EFFORT` | `""` | 可选 `--effort` 参数 |
| `AGY_EXTRA_ARGS` | `""` | 其他附加 CLI 参数（按 `shlex.split` 解析） |

---

## 安全建议

- **严格配置白名单**：务必将 `TELEGRAM_ALLOWED_USER_IDS` 设为自己的数字 ID，未授权消息会被直接拦截并记录日志。
- **权限与沙箱**：无头自动化模式默认开启 `AGY_SKIP_PERMISSIONS=true`。如需限制终端操作范围，可开启 `AGY_SANDBOX=true`。
- **保护凭证文件**：确保 `.env` 权限为 `chmod 600`，切勿将 `.env`、`state.json` 或 `*.log` 提交到版本库。

---

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```

---

## 作者与交流

- **可夫小子 (Koffu Xu)**
- X 账号：[@koffuxu](https://x.com/koffuxu)
- Telegram 交流群：[https://t.me/aixgrowth](https://t.me/aixgrowth)
- GitHub：[@koffuxu](https://github.com/koffuxu)

---

## 开源协议

[MIT](LICENSE)
