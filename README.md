# Antigravity Codex Subagent Orchestrator (`codex-subagent`)

> Turn your local **OpenAI Codex CLI** into a managed, schema-validated, Git-worktree-isolated pool of subagents under **Google Antigravity** — with parallel `batch` barrier return, single-layer `PreInvocation` cache compact gate, native `image_gen` delegation, adversarial code review, human-voice translation rules, and safe Git sync.

[English](#features) · [中文说明](#中文简介)

---

## Features

- **Zero-Dependency Control Plane (`codex_agent.py`)**: Pure Python standard library. Automatically resolves the official local `codex` binary (including Windows Store / Codex Desktop App bundled `codex.exe` or `codex` on `PATH`).
- **Smart Model & Reasoning Effort Routing**: Dynamically inspects your local Codex models (`codex_agent.py models`) and routes simple / standard / complex / review tasks across tiers while capping default reasoning effort at `low`/`medium`.
- **Turn-Based Multi-Round Sessions (`spawn` / `send` / `fork` / `adopt`)**: Start named subagents, continue conversations with exact session continuity, fork an idle session into an isolated Git worktree, or adopt an existing local Codex Desktop/CLI thread (`codex://threads/<uuid>`) via safe `fork` (default) or in-place `resume`.
- **Parallel Multi-Subagent Unified Return (`batch`)**: Launch multiple independent Codex subagents concurrently under a single background command (`codex_agent.py batch --spec -`) and wake Antigravity **once** after all workers finish — cutting wall time and eliminating fragmented intermediate wakeups.
- **Opportunistic Async Parallel Overlap**: Encourages Antigravity to background heavy Codex runs (`WaitMsBeforeAsync: 500`) and advance already-planned independent work (keeping the main conversation's prefix cache naturally warm) while strictly forbidding invented busywork or polling.
- **Single-Layer `PreInvocation` Compact Gate (disabled by default)**. Antigravity retries unconsumed background-task wakeups when a `PreInvocation` hook returns `terminate`. To opt in, set the hook's `enabled` flag to `true` in `hooks.json` and set `CODEX_SUBAGENT_COMPACT_GATE=on`. The gate pauses when wait time exceeds **180s** and context reaches **200k tokens**. A built-in circuit breaker releases the pause on a retry within five seconds or when the next retry follows three consecutive blocks for the same planner step.
- **Strict Structured Contracts & Process Safety**: Enforces `--output-schema` JSON reports (`done | needs_guidance | blocked` for tasks; `approve | request_changes | needs_discussion` + structured `findings` for reviews), with per-session locks, Windows Job Object (`KILL_ON_JOB_CLOSE`) cleanup, dual-PID orphan protection, and crash reconciliation.
- **Low-Turn Orchestration (`--oneshot` & `--with-diff`)**:
  - `--oneshot`: Auto-archives non-worktree runs on valid `status=="done"` (saving a separate `close` turn).
  - `--with-diff`: Attaches a bounded 3-tree `diff_summary` inline on `spawn`/`send`/`fork` (saving a separate `diff` turn).
- **Native Codex Image Generation & Inline Chat Display**: Delegates AI bitmap generation/editing via `-c features.image_generation=true --oneshot` (with optional `--image <ref>`) and renders outputs inline in Antigravity chat.
- **Read-Only Standard & Adversarial Code Review**: Runs isolated read-only reviews anchored cleanly at `git merge-base` (`--uncommitted`, `--base`, or `--commit`).
- **Human-Voice Intermediary Rule ("上传下达，说人话")**: Keeps Antigravity acting as a thoughtful human teammate rather than pasting robotic subagent JSON receipts verbatim.
- **Safe Git Update Module (`update` + Opt-In Auto-Sync)**: Manual updates by default (`python codex_agent.py update`, using safe `git pull --ff-only` only when clean); opt into automatic `SessionStart` sync with `CODEX_SUBAGENT_AUTO_UPDATE=auto`.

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

All configuration is done via environment variables so your plugin Git working tree stays clean:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `CODEX_SUBAGENT_HOME` | `~/.codex-subagent/state` | Directory for session registry, run journals, logs, managed worktrees, hook state, and update cache |
| `CODEX_BIN` | Auto-detected | Explicit path to `codex` / `codex.exe` |
| `CODEX_SUBAGENT_AUTO_UPDATE` | `off` (manual) | `SessionStart` Git sync mode: `off` (default manual update via `update`), `auto` (silent `--ff-only` when clean), or `check` (notify only) |
| `CODEX_SUBAGENT_UPDATE_COOLDOWN_HOURS` | `12` | Minimum hours between automatic `SessionStart` checks when auto-update is enabled |
| `CODEX_SUBAGENT_COMPACT_GATE` | `off` | Set to `on` after enabling the compact-gate hook in `hooks.json` |
| `CODEX_SUBAGENT_COMPACT_GATE_SECONDS` | `180` | Minimum wait duration (seconds) before the compact gate can trigger |
| `CODEX_SUBAGENT_COMPACT_GATE_TOKENS` | `200000` | Minimum context token count before the compact gate can trigger |
| `CODEX_SUBAGENT_COMPACT_GATE_DEBUG` | `off` | Set `1`/`true`/`on` to also record normal `allow` events in the bounded diagnostic log (`hook_state/compact_gate_diag.jsonl`; records sanitized conversation key and timing/scan metadata only — no prompts or transcript content) |
| `CODEX_SUBAGENT_DEFAULT_TIMEOUT` | `1800` | Default per-turn hard timeout in seconds for `spawn`/`send`/`fork`/`adopt`/`review` (`0` = unlimited) |

---

## Manual CLI & Git Update Commands

```bash
# List available local Codex models
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py models

# Run multiple Codex subagents concurrently with one unified return
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py batch --spec jobs.json

# Check for upstream plugin updates without modifying files
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py update --check

# Apply fast-forward update manually (refuses if working tree is dirty or diverged)
python ~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py update

# Run portable regression test suite
python ~/.gemini/config/plugins/codex-subagent/tests/test_codex_agent.py
```

For maintainers publishing updates back to GitHub:
```bash
# Dry-run privacy audit + full test suite
python scripts/publish.py --dry-run

# Audit + test + bump patch version + commit + push
python scripts/publish.py --bump patch --message "feat: improve orchestration" --push
```

---

## Responsible Use Note

This plugin invokes your **official local `codex` CLI binary** on demand under single-user interactive sessions — it does **not** expose an HTTP reverse proxy, extract OAuth tokens, or bypass account rate limits. Please keep concurrency modest (1–4 interactive subagents) and use an official OpenAI Developer API key if you build high-concurrency unattended automation pipelines.

---

## 中文简介

**Antigravity Codex Subagent Orchestrator** 是一个零依赖的 Google Antigravity 全局插件，用来把本机正版 **OpenAI Codex CLI** 编排成受控的子代理池：

- **Antigravity 主控 + Codex 干重活（Hub-and-Spoke）**：支持多轮对话（`spawn` / `send` / `fork`）、独立 Git Worktree 隔离修改与内联 Diff 审计（`--with-diff`）、一次性任务自动归档（`--oneshot`）、只读标准/对抗式 Code Review，以及调用 Codex 原生 `image_gen` 生图并在对话中直接内嵌展示。
- **异步并行 + 多子代理统一回传（`batch`）**：派发 Codex 重活时若有现成独立步骤可顺手推进（`WaitMsBeforeAsync: 500`，严禁伪工作/轮询）；派发多个独立子代理时用 `codex_agent.py batch --spec -` 并发跑完后**一次性统一唤醒**，避免碎片化打断和重复掉缓存。
- **单层 `PreInvocation` 缓存压缩门禁（默认关闭）**。门禁返回 `terminate` 时，Antigravity 会重试尚未消费的后台任务唤醒。手动启用须同时在 `hooks.json` 中将该钩子的 `enabled` 改为 `true` 并设置 `CODEX_SUBAGENT_COMPACT_GATE=on`。启用后，等待超过 180 秒且上下文达到 200k token 时会暂停。同一规划步骤在五秒内重试，或连续阻止三次后再次唤醒时，内置熔断器会解除暂停。
- **内置“上传下达、说人话”规则**：要求 Antigravity 消化并转译子代理的 JSON 报告，不再原样复读机器腔。
- **安全的 Git 更新模块（默认手动更新，可选自动同步）**：默认采用**手动更新**（随时运行 `python $py update` 安全 `git pull --ff-only`，工作区有改动绝不覆盖）；如需开启 `SessionStart` 自动同步，设置环境变量 `CODEX_SUBAGENT_AUTO_UPDATE=auto` 即可。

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
