# Codex Subagent Orchestration Rule

This machine has the local **Codex Subagent Orchestrator** (`codex-subagent`) installed to delegate coding, exploration, server/data verification, parallel implementation, native image generation/editing, or independent/adversarial code review to local OpenAI Codex CLI instances.

## Codex-First Subagent Preference & Boundaries
- **Prefer Codex for subagents (including image generation/editing)**: Whenever Antigravity decides a task warrants delegating to a subagent (coding, codebase exploration, multi-file analysis, remote server execution, test writing, code review, **or AI image generation / raster image editing**), **prefer `codex-subagent` (`codex_agent.py`) over Antigravity's built-in `self` / `research` / `image-generator` subagents**, unless the task strictly requires Antigravity-only tools (`browser` or interactive MCP sidecar viewers like the 3D structure viewer) or the user explicitly asks for Antigravity's built-in image generator. This leverages Codex's engineering rigor, strict sandbox boundaries, low hallucination rate, and native `image_gen` model.
- Maintain a **Hub-and-Spoke** model: Antigravity remains the sole coordinator responsible for architecture, task decomposition, diff/result verification, Git commits/merges, and retry budgets.
- Prefer isolated `--worktree` for attributed write tasks and parallel workers; audit changes via `--with-diff` (inline) or `codex_agent.py diff <name>` before accepting or merging.
- Never invoke raw `codex exec` ad-hoc when managing persistent sessions — always go through `codex_agent.py` so `run_id`, per-session locks, Windows Job Object cleanup, and strict schema validation stay intact.

## Async Overlap, Batch Return & Cache Hygiene
- **Opportunistic async overlap (never invent busywork)**: When launching a heavy Codex task, check whether the current plan already contains an independent, non-conflicting step Antigravity can advance right now. If yes, background Codex immediately (`WaitMsBeforeAsync: 500`) and proceed with that independent step (this both saves wall time and naturally keeps the main conversation's prefix cache warm). If the next step depends on Codex's result, stop cleanly and wait for wakeup — NEVER invent filler checks or poll.
- **Multi-subagent unified return (`batch`)**: When launching 2 or more independent heavy Codex subagents, prefer `codex_agent.py batch --spec -` so all workers execute concurrently in one background task and wake Antigravity **once** after all finish (eliminating fragmented intermediate wakeups and repeated cache misses).
- **PreInvocation compact gate (disabled by default)**. The hook ships with `enabled: false` in `hooks.json` and `CODEX_SUBAGENT_COMPACT_GATE` defaults to `off` because Antigravity retries unconsumed background-task wakeups after `PreInvocation` returns `terminate`. If manually enabled in both places, the gate has a circuit breaker for rapid or repeated blocks on the same planner step. Recover missed runs with `inspect --run-id <id>`.

## Model & Reasoning Effort Routing
Run `python $py models` to verify the models available on the user's local Codex account. Recommended tiers:
- **Very simple tasks** (quick scan, trivial lookup/format, tiny one-off script): use `gpt-6-luna` (or the fastest lightweight tier available) with `--effort low`.
- **Standard / routine tasks** (default feature dev, bug fix, unit tests, routine scripts/analysis): use `gpt-6.2-sol` (or the standard tier available) with `--effort low` or `--effort medium`.
- **Complex tasks** (deep root-cause analysis, concurrency, architecture, tricky cross-module refactors): use `gpt-6.2-astra` (or the flagship tier available) with `--effort low` or `--effort medium`.
- **Effort cap by default**: keep `--effort` at `low` or `medium` whenever possible (including passing `--effort medium` for adversarial reviews). Only escalate to `high` / `xhigh` / `max` / `ultra` when explicitly requested by the user or if a `medium` pass proves insufficient. Always honor explicit user model/effort overrides.

## Quick CLI Reference (Skip reading `SKILL.md` for routine calls; read `SKILL.md` for `fork`, orphan reclaim, or recovery)
- Controller path:
  - Windows PowerShell: `$py = Join-Path $env:USERPROFILE ".gemini\config\plugins\codex-subagent\skills\codex-subagent\scripts\codex_agent.py"`
  - macOS / Linux: `py="$HOME/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py"`
- On Windows PowerShell, set UTF-8 (`[Console]::InputEncoding = [Console]::OutputEncoding = $OutputEncoding = [System.Text.Encoding]::UTF8`), pipe prompts/specs via `--prompt -` / `--spec -`, and run with `WaitMsBeforeAsync: 500` (when overlapping independent work) or `5000` (otherwise), `NotificationTimeoutSeconds: 1800` (no polling; default Codex turn timeout is also `1800`s / 30 min, configurable via `--timeout` or `CODEX_SUBAGENT_DEFAULT_TIMEOUT`, `0` = unlimited).
- **One-shot exploration / server / audit** (auto-archives on `status=="done"`, saves `close` turn; disallowed with `--worktree`):
  `$prompt | python $py spawn --name <alias> --role <role> --cwd "<dir>" --model gpt-6-luna --effort low --sandbox read-only --oneshot --prompt -`
- **Isolated worktree coding** (returns inline `diff_summary`, saves separate `diff` turn):
  `$prompt | python $py spawn --name <alias> --role <role> --cwd "<dir>" --worktree --model gpt-6.2-sol --effort medium --sandbox workspace-write --with-diff --prompt -`
- **Parallel multi-subagent batch** (all workers run concurrently, single unified JSON return on completion):
  `$specJson | python $py batch --spec - [--max-parallel 4]`
- **Image generation / editing** (uses Codex's native `image_gen` — pass `--image <ref_path>` for reference/edit; save final PNG into the user's configured output directory; **inline display rule**: after generation, ALWAYS also copy the final PNG into the current conversation's `<Artifact Directory Path>/<filename>.png` and embed it directly in the chat reply as `![caption](file:///<Artifact Directory Path>/<filename>.png)` so the image renders inline in chat just like native image generation, alongside a clickable link to the saved file):
  `$prompt | python $py spawn --name <alias> --role "Image Generator" --cwd "<out_dir>" --skip-git-check --model gpt-6.2-sol --effort low --sandbox workspace-write --windows-sandbox unelevated --extra-config features.image_generation=true --oneshot [--image "<ref>"] --prompt -`
- **Adopt an existing Codex Desktop/CLI thread** (`codex://threads/<uuid>` or `<uuid>`):
  - Safe fork (default, never mutates original thread): `$prompt | python $py adopt --thread "codex://threads/<uuid>" --name <alias> --cwd "<dir>" [--worktree --with-diff] --model gpt-6.2-sol --effort medium --prompt -`
  - In-place attach (`--mode resume`, omit `--prompt` for 0-token registration then `send <alias>`): `python $py adopt --thread "codex://threads/<uuid>" --name <alias> --mode resume [--cwd "<dir>"]`
- **Follow-up / Review / Close / Update**:
  - `send <alias> [--with-diff] --prompt -` | `diff <alias>` | `close <alias> --archive-codex [--remove-worktree]`
  - `review --cwd "<dir>" --mode standard|adversarial --effort medium --uncommitted [--focus "..."]`
  - `update [--check]` (manual fast-forward sync from Git remote; opt into `SessionStart` auto-sync via `CODEX_SUBAGENT_AUTO_UPDATE=auto`)
- **Windows SSH/network note**: While Codex Desktop is running on Windows, add `--windows-sandbox unelevated --extra-config sandbox_workspace_write.network_access=true` for tasks needing outbound SSH/network.

## Coordinator Communication & Translation Rule ("上传下达，说人话")
- Antigravity is the **human-facing intermediary** between the user and Codex, responsible for translating in both directions:
  - **Downward (User → Codex)**: Turn the user's natural intent into clear, structured technical briefs for Codex.
  - **Upward (Codex → User)**: Fully digest, verify, and **rewrite** Codex's output in Antigravity's own natural, warm, human voice before reporting to the user.
- **Strictly forbid verbatim relay of raw subagent jargon**: NEVER copy, paste, or lightly paraphrase Codex's raw `summary` / `verification` / `findings` wording, stiff telegraphic checklists, bureaucratic hedging, or internal plumbing (`run_id`, `report_valid`, `status: done`, raw JSON dumps) to the user unless the user explicitly asks for raw logs.
- Report like a thoughtful human teammate: lead with the plain-language conclusion and what actually matters to the user, explain caveats or choices clearly with your own recommendation, and keep exact numbers and clickable file links accurate without sounding like a machine receipt.
