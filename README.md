# Antigravity Codex Subagent Orchestrator (`codex-subagent`)

> Turn your local **OpenAI Codex CLI** into a managed, schema-validated, Git-worktree-isolated pool of subagents under **Google Antigravity** — with built-in native `image_gen` delegation, adversarial code review, human-voice translation rules, and automatic Git self-sync.

[English](#features) · [中文说明](#中文简介)

---

## Features

- **Zero-Dependency Control Plane (`codex_agent.py`)**: Pure Python standard library. Automatically resolves the official local `codex` binary (including Windows Store / Codex Desktop App bundled `codex.exe` or `codex` on `PATH`).
- **Smart Model & Reasoning Effort Routing**: Dynamically inspects your local Codex models (`codex_agent.py models`) and routes simple / standard / complex / review tasks across tiers while capping default reasoning effort at `low`/`medium`.
- **Turn-Based Multi-Round Sessions (`spawn` / `send` / `fork`)**: Start named subagents, continue conversations with exact session continuity, or fork an idle session into an isolated Git worktree.
- **Strict Structured Contracts & Process Safety**: Enforces `--output-schema` JSON reports (`done | needs_guidance | blocked` for tasks; `approve | request_changes | needs_discussion` + structured `findings` for reviews), with per-session locks, Windows Job Object (`KILL_ON_JOB_CLOSE`) cleanup, dual-PID orphan protection, and crash reconciliation.
- **Low-Turn Orchestration (`--oneshot` & `--with-diff`)**:
  - `--oneshot`: Auto-archives non-worktree runs on valid `status=="done"` (saving a separate `close` turn).
  - `--with-diff`: Attaches a bounded 3-tree `diff_summary` inline on `spawn`/`send`/`fork` (saving a separate `diff` turn).
- **Native Codex Image Generation & Inline Chat Display**: Delegates AI bitmap generation/editing via `-c features.image_generation=true --oneshot` (with optional `--image <ref>`) and renders outputs inline in Antigravity chat.
- **Read-Only Standard & Adversarial Code Review**: Runs isolated read-only reviews anchored cleanly at `git merge-base` (`--uncommitted`, `--base`, or `--commit`).
- **Human-Voice Intermediary Rule ("上传下达，说人话")**: Keeps Antigravity acting as a thoughtful human teammate rather than pasting robotic subagent JSON receipts verbatim.
- **Built-In Git Auto-Sync (`hooks.json` + `update`)**: Automatically checks upstream Git updates on `SessionStart` with a 12-hour cooldown and safely fast-forwards (`git pull --ff-only`) when the working tree is clean — zero risk of clobbering local changes, zero slowdown when offline.

---

## Requirements

- [Google Antigravity](https://antigravity.google/) (2.0 / IDE / CLI)
- [OpenAI Codex CLI](https://github.com/openai/codex) or Codex Desktop App (logged in locally via ChatGPT subscription or API key)
- Python 3.10+ and Git

---

## Quick Install

### Windows (PowerShell)
```powershell
git clone https://github.com/fisherish/antigravity-codex-subagent.git "$env:USERPROFILE\.gemini\config\plugins\codex-subagent"
```
Or run the bundled installer (handles both fresh install and fast-forward update):
```powershell
irm https://raw.githubusercontent.com/fisherish/antigravity-codex-subagent/main/install.ps1 | iex
```

### macOS / Linux
```bash
git clone https://github.com/fisherish/antigravity-codex-subagent.git "$HOME/.gemini/config/plugins/codex-subagent"
```
Or run the bundled installer:
```bash
curl -fsSL https://raw.githubusercontent.com/fisherish/antigravity-codex-subagent/main/install.sh | bash
```

Once cloned into `~/.gemini/config/plugins/codex-subagent`, Antigravity discovers the plugin automatically (no build step required).

---

## Configuration (Optional)

All configuration is done via environment variables so your plugin Git working tree stays clean for automatic updates:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `CODEX_SUBAGENT_HOME` | `~/.codex-subagent/state` | Directory for session registry, run journals, logs, managed worktrees, and update cache |
| `CODEX_BIN` | Auto-detected | Explicit path to `codex` / `codex.exe` |
| `CODEX_SUBAGENT_AUTO_UPDATE` | `auto` | Git auto-sync mode on `SessionStart`: `auto` (silent `--ff-only` when clean), `check` (notify only), or `off` |
| `CODEX_SUBAGENT_UPDATE_COOLDOWN_HOURS` | `12` | Minimum hours between automatic hook checks |

---

## Manual CLI & Git Update Commands

```bash
# List available local Codex models
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py models

# Check for upstream plugin updates without modifying files
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py update --check

# Apply fast-forward update immediately (refuses if working tree is dirty or diverged)
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py update

# Run portable regression test suite
python ~/.gemini/config/plugins/codex-subagent/tests/test_codex_agent.py
```

For maintainers publishing updates back to GitHub:
```bash
# Dry-run privacy audit + full test suite
python scripts/publish.py --dry-run

# Audit + test + bump patch version + commit + push
python scripts/publish.py --bump patch --message "feat: improve update module" --push
```

---

## Responsible Use Note

This plugin invokes your **official local `codex` CLI binary** on demand under single-user interactive sessions — it does **not** expose an HTTP reverse proxy, extract OAuth tokens, or bypass account rate limits. Please keep concurrency modest (1–3 interactive subagents) and use an official OpenAI Developer API key if you build high-concurrency unattended automation pipelines.

---

## 中文简介

**Antigravity Codex Subagent Orchestrator** 是一个零依赖的 Google Antigravity 全局插件，用来把本机正版 **OpenAI Codex CLI** 编排成受控的子代理池：

- **Antigravity 主控 + Codex 干活（Hub-and-Spoke）**：支持多轮对话（`spawn` / `send` / `fork`）、独立 Git Worktree 隔离修改与内联 Diff 审计（`--with-diff`）、一次性任务自动归档（`--oneshot`）、只读标准/对抗式 Code Review，以及调用 Codex 原生 `image_gen` 生图并在对话中直接内嵌展示。
- **内置“上传下达、说人话”规则**：要求 Antigravity 消化并转译子代理的 JSON 报告，不再原样复读机器腔。
- **内置自动同步 Git 更新模块**：通过 `hooks.json` 在 `SessionStart` 按 12 小时冷却静默检查 GitHub 更新；工作区干净时自动 `git pull --ff-only` 同步，存在未提交改动或离线时自动跳过、绝不覆盖本地修改。支持通过环境变量 `CODEX_SUBAGENT_AUTO_UPDATE=check|off` 切换为仅提醒或关闭。

### 一键安装（Windows PowerShell）
```powershell
git clone https://github.com/fisherish/antigravity-codex-subagent.git "$env:USERPROFILE\.gemini\config\plugins\codex-subagent"
```

### 手动检查 / 立即更新
```powershell
$py = Join-Path $env:USERPROFILE ".gemini\config\plugins\codex-subagent\skills\codex-subagent\scripts\codex_agent.py"
python $py update --check   # 仅检查
python $py update           # 立即快进同步
```

---

## License

[MIT](./LICENSE)
