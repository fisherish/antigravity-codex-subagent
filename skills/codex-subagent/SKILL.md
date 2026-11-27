---
name: codex-subagent
description: Orchestrate local OpenAI Codex CLI instances as managed subagents under Antigravity. Use whenever the user asks to command Codex, delegate coding/debugging/exploration to Codex, select Codex models or reasoning efforts, continue a multi-turn Codex session, fork a Codex session, inspect Codex diffs, run standard/adversarial cross-model code review with Codex, or sync plugin updates from Git.
---

# Codex Subagent Orchestrator

Use the bundled zero-dependency Python controller to manage local OpenAI Codex CLI subagents cleanly across Windows, macOS, and Linux:

- **Controller script**: `~/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py`
- **Default state & logs directory**: `~/.codex-subagent/state` (override via `--state-dir` or environment variable `CODEX_SUBAGENT_HOME`)
- **Schemas**: `schemas/report.schema.json` (tasks) and `schemas/review_report.schema.json` (reviews)

---

## 1. Model & Reasoning Effort Routing

Run `models` first if you need to check newly synced models on the user's account. Default routing matrix:

| Task Type | Recommended Model | Effort | Command / Mode |
| :--- | :--- | :--- | :--- |
| Very simple task (quick scan, simple lookup, trivial edit/script) | `gpt-6-luna` | `low` | `spawn -s read-only --oneshot` or `workspace-write` |
| Standard / routine task (feature dev, bug fix, unit tests, routine analysis) | `gpt-6.2-sol` | `low` or `medium` | `spawn -s workspace-write` (`--worktree --with-diff` for clean attribution) |
| AI image generation / raster image editing | `gpt-6.2-sol` | `low` | `spawn -s workspace-write --windows-sandbox unelevated --extra-config features.image_generation=true --oneshot [--image "<ref>"]` |
| Complex task (hard debug, concurrency, architecture, deep root-cause) | `gpt-6.2-astra` | `low` or `medium` | `spawn -s read-only` first or `spawn --worktree --with-diff` |
| Standard code review | `codex-auto-review` | `low` or `medium` | `review --mode standard` |
| Adversarial / targeted code review | `gpt-6.2-sol` (or `gpt-6.2-astra` for complex changes) | `medium` (explicit `--effort medium`) | `review --mode adversarial --effort medium --focus "..."` |

**Effort preference**: Keep reasoning effort at `low` or `medium` by default across all tiers. Only escalate to `high` / `xhigh` / `max` / `ultra` when explicitly requested by the user or after a `medium` run proves insufficient. Always honor explicit user model/effort overrides.

---

## 2. Command Reference

On Windows PowerShell, set UTF-8 encoding and pipe non-ASCII or multiline prompts via stdin (`--prompt -`) to avoid command-line quoting/encoding corruption:

```powershell
$py = Join-Path $env:USERPROFILE ".gemini\config\plugins\codex-subagent\skills\codex-subagent\scripts\codex_agent.py"
[Console]::InputEncoding = [Console]::OutputEncoding = $OutputEncoding = [System.Text.Encoding]::UTF8
```

On macOS / Linux:

```bash
py="$HOME/.gemini/config/plugins/codex-subagent/skills/codex-subagent/scripts/codex_agent.py"
```

### List available models & resolved native `codex` binary
```powershell
python $py models
```

### Start a new named subagent (`spawn`)
Use `--worktree --with-diff` whenever you need clean change attribution or parallel writers on a Git repo (attaches a bounded `diff_summary` inline to save a separate `diff` turn); use `--oneshot` for read-only exploration, server checks, or standalone audits to auto-archive on `status=="done"` and save a separate `close` turn:
```powershell
$prompt = @"
<Clear goal, exact file boundaries, hard constraints, and acceptance checks>
"@
# Isolated worktree coding with inline diff summary:
$prompt | python $py spawn --name <alias> --role <role> --cwd "<repo_dir>" --worktree --with-diff --model gpt-6.2-sol --effort medium --sandbox workspace-write --prompt -

# One-shot read-only exploration / server check (auto-closes on status=="done"):
$prompt | python $py spawn --name <alias> --role <role> --cwd "<dir>" --oneshot --model gpt-6-luna --effort low --sandbox read-only --prompt -

# One-shot AI image generation / editing (copies generated PNG from ~/.codex/generated_images to target output dir):
$prompt | python $py spawn --name <alias> --role "Image Generator" --cwd "<output_dir>" --skip-git-check --model gpt-6.2-sol --effort low --sandbox workspace-write --windows-sandbox unelevated --extra-config features.image_generation=true --oneshot [--image "<ref_img>"] --prompt -
```
- **Inline image rendering in chat (REQUIRED for image tasks)**: After Codex finishes generating/editing the image and saves the deliverable into the user's configured output directory, copy the final PNG into the current conversation's `<Artifact Directory Path>/<filename>.png` and embed it directly in your response using `![caption](file:///<Artifact Directory Path>/<filename>.png)` so it displays inline right in the chat UI like native image generation, alongside a clickable link to the saved deliverable.
- `--oneshot` is strictly disallowed with `--worktree`/`--worktree-dir` (exit `2`), never removes workspace files, and ONLY archives when `state=="completed"`, `report_valid==True`, and `report.status=="done"` (otherwise leaves the session open so you can follow up via `send`).
- `--with-diff` (supported on `spawn`, `send`, and `fork`) attaches bounded `diff_summary` (`--diff-max-chars 6000` by default) inline in the JSON receipt; run full `diff <alias> --full` only if `diff_truncated` is `true` and you need the complete patch.
- Agent names (`--name`) are immutable, Windows-safe lowercase unique identifiers matching `^[a-z0-9][a-z0-9_-]{0,63}$`.
- Omit `--worktree` for read-only research or intentional shared-workspace edits.
- Pass `--skip-git-check` when `--cwd` is not a Git repository (the controller also auto-detects non-Git dirs).
- Pass `--timeout <seconds>` (default `300`, `0` = unlimited) for very long tasks.

### Continue an existing session after its previous turn ends (`send`)
`send` is strictly **turn-based** (appends a follow-up instruction after the previous turn finishes; concurrent `send` to the same session fails fast with exit code `3`). You may upgrade `--model` or `--effort` mid-session:
```powershell
$prompt = @"
<Answers to Codex's questions or concrete follow-up correction>
"@
$prompt | python $py send <alias> --effort high --prompt -
```
- If a prior controller crashed, timed out, or OS process queries fail (`state=termination_failed`, `orphan_child_alive=true`, or `child_liveness_status=unknown`), `send`/`fork`/`close` fail closed (`orphan_child_still_running` or `orphan_child_liveness_unknown`, exit code `3`) until the old process is positively confirmed dead. `--reclaim-orphan` ONLY terminates a process when a non-null `creation_time` was recorded AND `(pid, creation_time)` is positively verified as `alive`.
- If a prior `close` crashed mid-mutation or failed rollback, the session enters blocking `close_needs_recovery` (`send`/`fork` refused with exit `3`) until explicitly inspected and recovered via retrying `close`.

### Fork an idle session (`fork`)
Branches an idle session into a new named agent with a distinct Codex `session_id` (optionally in a fresh `--worktree` or `--cwd`):
```powershell
$prompt | python $py fork <source_alias> --new-name <fork_alias> --cwd "<repo_dir>" --worktree --model gpt-6.2-sol --effort medium --prompt -
```

### Read-only structured code review (`review`)
Both modes run strictly read-only via `codex exec --output-schema review_report.schema.json` and return validated `verdict` + `findings`. Refs passed to `--base` or `--commit` are validated upfront via `git rev-parse --verify`, and `--base` anchors strictly to `git merge-base <base> HEAD`:
```powershell
# Standard review (default model: codex-auto-review, effort: medium; pass --effort low for quick checks)
python $py review --cwd "<repo_dir>" --mode standard --uncommitted

# Adversarial review (default model: gpt-6.2-sol; pass --effort medium per routing rule, or --model gpt-6.2-astra for complex changes)
python $py review --cwd "<repo_dir>" --mode adversarial --effort medium --uncommitted --focus "Check boundary conditions, race conditions, and error handling"

# Scope options (mutually exclusive): --uncommitted (default) | --base <branch> | --commit <sha>
```

### Inspect, list, diff, close, and update (`list` / `inspect` / `diff` / `close` / `update`)
```powershell
python $py list                     # Active agents (add --all for archived)
python $py inspect --run-id <id>    # Recover status, exit_code, and validated report by run_id
python $py inspect <alias>          # Session overview + run history + latest run
python $py diff <alias>             # Full 3-tree diff (base->WT, base->index, HEAD->index, index->WT, commits, untracked)
python $py close <alias> --archive-codex                    # Safe default: archive session while keeping worktree files intact
python $py close <alias> --archive-codex --remove-worktree  # Safe cleanup: refuses if worktree is dirty or shared with active peer
python $py update --check           # Check Git remote for plugin updates without modifying files
python $py update                   # Safe fast-forward sync (`git pull --ff-only`) if working tree is clean
```

---

## 3. Git Auto-Sync Module (`hooks.json` + `update`)

When installed via `git clone`, the bundled `hooks.json` runs `codex_agent.py update --hook` on `SessionStart`:
- **Cooldown**: Checks at most once every 12 hours (`CODEX_SUBAGENT_UPDATE_COOLDOWN_HOURS`, default `12`), cached inside the state directory (`update_state.json`) so the plugin Git tree stays clean.
- **Strict safety**: Only fast-forwards (`git pull --ff-only`) when the plugin working tree is completely clean and not diverged; dirty/diverged repos or offline environments never lose changes and never break session startup (fail-open exit `0`).
- **Modes** (`CODEX_SUBAGENT_AUTO_UPDATE`): `auto` (default, silent fast-forward when clean), `check` (notify only), or `off` (disable hook checks).

---

## 4. Async Execution & Missed-Notification Recovery

1. Run `spawn`, `send`, `fork`, and `review` via `run_command` with `WaitMsBeforeAsync: 5000` and `NotificationTimeoutSeconds: 300`.
2. The controller prints `RUN_ID=<id>` on stdout immediately before invoking Codex.
3. Once backgrounded, **do NOT poll** — continue other parallel work or end your turn and wait for Antigravity's reactive wakeup notification.
4. You may spawn multiple **distinct** named agents in parallel (each in its own `--worktree` if writing).
5. If a background notification is ever missed or ambiguous, call `python $py inspect --run-id <id>` to recover the authoritative `state`, `exit_code`, `report_valid`, and `report`.

---

## 5. Hub-and-Spoke Operating Rules

- **Strict Diff Audit**: Inspect `--with-diff` or `diff <alias>` before integrating Codex's worktree changes.
- **Retry Budget**: Limit automatic retries to at most **2** per subagent task. If Codex returns `needs_guidance` or `blocked`, escalate directly to the user or answer concretely via `send`.
- **Clean Archival**: Archive finished sessions via `--oneshot` (non-worktree) or `close <alias> --archive-codex` (and `--remove-worktree` once changes are safely merged or explicitly discarded).
- **Human-Facing Translation ("上传下达，说人话")**: Never relay Codex's raw JSON receipts or robotic phrasing verbatim to the user — digest, verify, and communicate naturally in Antigravity's own voice.
