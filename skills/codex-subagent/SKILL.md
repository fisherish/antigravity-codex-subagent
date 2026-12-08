---
name: codex-subagent
description: Orchestrate local OpenAI Codex CLI instances as managed subagents under Antigravity. Use whenever the user asks to command Codex, delegate coding/debugging/exploration to Codex, run parallel Codex batches with unified return, select Codex models or reasoning efforts, continue a multi-turn Codex session, fork a Codex session, inspect Codex diffs, run standard/adversarial cross-model code review with Codex, or sync plugin updates from Git.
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
| Parallel independent heavy jobs | Tier per job | `low` or `medium` | `batch --spec -` (runs concurrently, wakes coordinator once when all finish) |
| AI image generation / raster image editing | `gpt-6.2-sol` | `low` | `spawn -s workspace-write --windows-sandbox unelevated --extra-config features.image_generation=true --oneshot [--image "<ref>"]` |
| Complex task (hard debug, concurrency, architecture, deep root-cause) | `gpt-6.2-astra` | `low` or `medium` | `spawn -s read-only` first or `spawn --worktree --with-diff` |
| Standard code review | `codex-auto-review` | `low` or `medium` | `review --mode standard` |
| Adversarial / targeted code review | `gpt-6.2-sol` (or `gpt-6.2-astra` for complex changes) | `medium` (explicit `--effort medium`) | `review --mode adversarial --effort medium --focus "..."` |

**Effort preference**: Keep reasoning effort at `low` or `medium` by default across all tiers. Only escalate to `high` / `xhigh` / `max` / `ultra` when explicitly requested by the user or after a `medium` run proves insufficient. Always honor explicit user model/effort overrides.

---

## 2. Command Reference

On Windows PowerShell, set UTF-8 encoding and pipe non-ASCII or multiline prompts/specs via stdin (`--prompt -` / `--spec -`) to avoid command-line quoting/encoding corruption:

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
- Pass `--timeout <seconds>` (default `1800` / 30 min, configurable via `CODEX_SUBAGENT_DEFAULT_TIMEOUT`, `0` = unlimited) for extra-long tasks.

### Run multiple subagents in parallel with unified barrier return (`batch`)
When dispatching 2 or more independent heavy Codex jobs, use `batch` so all workers run concurrently under one background command and wake Antigravity **once** when all finish. If enabled, the compact gate checks that wakeup once.
```powershell
$spec = @'
{
  "jobs": [
    {
      "action": "spawn",
      "name": "worker-a",
      "role": "Backend Refactor",
      "cwd": "<repo_dir>",
      "worktree": true,
      "with_diff": true,
      "model": "gpt-6.2-sol",
      "effort": "medium",
      "sandbox": "workspace-write",
      "prompt": "Implement module A and run its unit tests."
    },
    {
      "action": "spawn",
      "name": "worker-b",
      "role": "Log Audit",
      "cwd": "<repo_dir>",
      "oneshot": true,
      "model": "gpt-6-luna",
      "effort": "low",
      "sandbox": "read-only",
      "prompt": "Audit error logs and summarize top failure modes."
    }
  ]
}
'@
$spec | python $py batch --spec - --max-parallel 4
```
- Supported job actions: `spawn` (default), `send`, `fork`, `adopt`, `review`.
- Duplicate target agent aliases in the same batch are rejected upfront (exit `2`).
- Returns one unified JSON summary (`total_jobs`, `succeeded`, `failed`, `elapsed_seconds`, `results` in original order); exits `0` when all jobs succeed and `1` if any job fails (still emitting full structured results for every job).
- `--diff-budget-chars <N>` divides N among `with_diff` jobs that inherit the batch limit. Each job's share sets its per-patch text limit. A result can contain several patches plus file lists and statistics. Jobs with explicit `diff_max_chars` use the supplied limit.
- `--timeout <seconds>` sets a shared execution deadline. Cleanup can extend the time before the batch returns. For a job with exit code 124, check `cleanup_verified` before reassigning its files. A false value means the controller could not confirm cleanup.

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

### Fork an idle session or external Codex thread (`fork`)
Branches an idle managed session (or an external Codex Desktop/CLI thread via `--from-thread`) into a new named agent with a distinct Codex `session_id` (optionally in a fresh `--worktree` or `--cwd`):
```powershell
$prompt | python $py fork <source_alias> --new-name <fork_alias> --cwd "<repo_dir>" --worktree --model gpt-6.2-sol --effort medium --prompt -
$prompt | python $py fork --from-thread "codex://threads/<uuid>" --new-name <fork_alias> --cwd "<repo_dir>" --worktree --model gpt-6.2-sol --effort medium --prompt -
```

### Adopt an existing local Codex thread as a managed subagent (`adopt`)
Turns any existing Codex Desktop or CLI thread (`<uuid>` or `codex://threads/<uuid>`) into a managed `codex-subagent` alias:
```powershell
# Safe default (--mode fork): branches from the existing thread without mutating the original Desktop thread
$prompt | python $py adopt --thread "codex://threads/<uuid>" --name <alias> --cwd "<repo_dir>" [--worktree] [--with-diff] [--oneshot] --model gpt-6.2-sol --effort medium --prompt -

# In-place attach (--mode resume): registers the exact thread under <alias> (omit --prompt for 0-token registration, ready for `send`/`fork`/`inspect`/`diff`/`close`)
python $py adopt --thread "codex://threads/<uuid>" --name <alias> --mode resume [--cwd "<repo_dir>"]
$prompt | python $py adopt --thread "codex://threads/<uuid>" --name <alias> --mode resume [--cwd "<repo_dir>"] --prompt -
```
- If `--cwd` is omitted, `adopt` (and `fork --from-thread`) automatically inherits the thread's recorded `cwd` from its local rollout file under `CODEX_HOME/sessions`.
- Safety guard: for threads attached in-place (`--mode resume`), `close <alias> --archive-codex` archives the managed alias in registry while **protecting** the original Codex Desktop thread (skips `codex archive` unless `--force-archive-external` is explicitly passed).
- `batch` also supports `"action": "adopt"` and `"from_thread"` on `"action": "fork"`.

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
python $py update                   # Safe manual fast-forward sync (`git pull --ff-only`) if working tree is clean
python $py gc --dry-run             # Preview old terminal runs eligible for archival out of active runs/
python $py gc --older-than-days 14 --include-logs  # Safely archive old terminal runs & logs (preserves active/non-terminal runs)
```

GC stores journals in `runs/archive/` and logs in `logs/_archive/`. You can run `gc --include-logs` later to collect logs for previously archived journals. A failed move is reported per run and can be retried. Preview the same selection with `--dry-run`.

---

## 3. Built-In Lifecycle Hooks (`hooks.json`)

### A. Single-Layer `PreInvocation` Compact Gate (Disabled by Default)

Antigravity retries unconsumed background-task wakeups after `PreInvocation` returns `terminate`. The hook ships with `enabled: false` in `hooks.json` and `CODEX_SUBAGENT_COMPACT_GATE` defaults to `off`. To opt in, set both the hook's `enabled` flag to `true` and `CODEX_SUBAGENT_COMPACT_GATE=on`.
- `codex_agent.py` records a lightweight per-conversation completion marker right as `spawn` / `send` / `fork` / `review` / `batch` finishes (batch children suppress markers so only the unified parent writes one).
- On the immediately following `PreInvocation`, `codex_agent.py hook pre-invocation` reads the marker (one-shot consumption) and inspects `transcript.jsonl`:
  - Wait `<= 180s` **or** context `< 200k` → allows immediately (`{}`).
  - Wait `> 180s` **and** context `>= 200k` → pauses with `terminationBehavior: "terminate"` and an actionable notice **before** the main model issues an API call, letting the user switch to Flash → `/compact` → switch back → reply `"继续"`, or reply `"继续"` directly without compacting.
  - Subsequent wakeups on the same planner step reuse the pause. A circuit breaker releases it if a retry arrives within five seconds of the previous block or after three consecutive blocks.
- Environment variable overrides:
  - `CODEX_SUBAGENT_COMPACT_GATE`: `off` (default) | `on`
  - `CODEX_SUBAGENT_COMPACT_GATE_SECONDS`: `180` (default)
  - `CODEX_SUBAGENT_COMPACT_GATE_TOKENS`: `200000` (default)

### B. Git Update Module (`update` + Optional `SessionStart` Auto-Sync)
- **Manual by default**: `CODEX_SUBAGENT_AUTO_UPDATE` defaults to `off`, so `SessionStart` makes zero network calls unless you opt in. Update manually anytime with `python $py update` (or `update --check`).
- **Opt-in auto-sync**: Set `CODEX_SUBAGENT_AUTO_UPDATE=auto` (silent `git pull --ff-only` when the plugin working tree is clean, 12-hour cooldown via `CODEX_SUBAGENT_UPDATE_COOLDOWN_HOURS`) or `check` (notify only).
- **Strict safety**: Dirty/diverged repos or offline environments are skipped safely and never clobber local changes or block session startup (fail-open exit `0`).

---

## 4. Async Execution, Parallel Overlap & Missed-Notification Recovery

1. Run `spawn`, `send`, `fork`, `adopt`, `review`, and `batch` via `run_command` with `NotificationTimeoutSeconds: 1800` (matches the 30-min default turn timeout so normal long tasks complete without premature timeout wakeups).
   - Use `WaitMsBeforeAsync: 500` when the current plan already has an independent, non-conflicting step Antigravity can advance while Codex works (overlapping execution and keeping the main cache warm).
   - Use `WaitMsBeforeAsync: 5000` (or `500`) and stop cleanly to wait for wakeup when the next step depends on Codex's output — never invent busywork or poll.
2. The controller prints `RUN_ID=<id>` on stdout immediately before invoking Codex.
3. For 2+ independent heavy subagents, prefer `codex_agent.py batch --spec -` so all run in parallel and return once together.
4. If a background notification is ever missed or paused by the compact gate, call `python $py inspect --run-id <id>` to recover the authoritative `state`, `exit_code`, `report_valid`, and `report`.

---

## 5. Hub-and-Spoke Operating Rules

- **Strict Diff Audit**: Inspect `--with-diff` or `diff <alias>` before integrating Codex's worktree changes.
- **Retry Budget**: Limit automatic retries to at most **2** per subagent task. If Codex returns `needs_guidance` or `blocked`, escalate directly to the user or answer concretely via `send`.
- **Clean Archival**: Archive finished sessions via `--oneshot` (non-worktree) or `close <alias> --archive-codex` (and `--remove-worktree` once changes are safely merged or explicitly discarded).
- **Human-Facing Translation ("上传下达，说人话")**: Never relay Codex's raw JSON receipts or robotic phrasing verbatim to the user — digest, verify, and communicate naturally in Antigravity's own voice.
