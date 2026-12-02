"""Define the command-line interface and dispatch controller commands."""

from __future__ import annotations

import argparse
import json
import sys

from .batch import run_batch
from .close import cmd_close
from .codex import cmd_models
from .compact_gate import cmd_hook_pre_invocation
from .diff import _non_negative_int, cmd_diff
from .gc import DEFAULT_GC_OLDER_THAN_DAYS, cmd_gc
from .inspection import cmd_inspect, cmd_list
from .reviews import cmd_review
from .sessions import cmd_send, cmd_spawn
from .settings import (
    DEFAULT_BATCH_MAX_PARALLEL,
    DEFAULT_EFFORT,
    DEFAULT_INLINE_DIFF_MAX_CHARS,
    DEFAULT_MODEL,
    DEFAULT_UPDATE_COOLDOWN_HOURS,
    DEFAULT_WINDOWS_SANDBOX,
    VALID_EFFORTS,
    VALID_SANDBOXES,
    VALID_WINDOWS_SANDBOXES,
    _default_turn_timeout_seconds,
)
from .storage import UnreadableRunJournalError
from .threads import VALID_ADOPT_MODES, cmd_adopt, cmd_fork
from .update import cmd_update


class _BatchPreflightParser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        # Batch job data cannot request interactive CLI help.
        super().__init__(*args, **{**kwargs, "add_help": False})

    def error(self, message: str) -> None:
        raise ValueError(message)


def cmd_batch(args: argparse.Namespace) -> int:
    return run_batch(args, build_parser(_BatchPreflightParser))


def build_parser(parser_class: type[argparse.ArgumentParser] = argparse.ArgumentParser) -> argparse.ArgumentParser:
    p = parser_class(
        prog="codex_agent.py",
        description="Antigravity control plane for OpenAI Codex subagents (ExecBackend).",
    )
    p.add_argument("--state-dir", default=None, help="Override state directory")
    sub = p.add_subparsers(dest="command", required=True)

    # models
    p_models = sub.add_parser("models", help="List available local Codex models")
    p_models.set_defaults(func=cmd_models)

    # spawn
    p_spawn = sub.add_parser("spawn", help="Start a new named Codex subagent")
    p_spawn.add_argument("--name", required=True, help="Unique agent alias")
    p_spawn.add_argument("--role", default="worker", help="Role label")
    p_spawn.add_argument("--cwd", required=True, help="Working directory")
    p_spawn.add_argument("--model", default=None, help=f"Model slug (default: {DEFAULT_MODEL})")
    p_spawn.add_argument("--effort", choices=VALID_EFFORTS, default=None, help=f"Reasoning effort (default: {DEFAULT_EFFORT})")
    p_spawn.add_argument("--sandbox", choices=VALID_SANDBOXES, default="workspace-write")
    p_spawn.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode when ignoring user config (default: {DEFAULT_WINDOWS_SANDBOX}; "
        "unelevated has weaker network isolation and no deny-read paths)",
    )
    p_spawn.add_argument("--worktree", action="store_true", help="Create a clean locked git worktree for strict attribution")
    p_spawn.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_spawn.add_argument("--skip-git-check", action="store_true")
    p_spawn.add_argument("--search", action="store_true", help="Enable web search")
    p_spawn.add_argument("--add-dir", action="append", default=[])
    p_spawn.add_argument("--image", action="append", default=[])
    p_spawn.add_argument("--extra-config", action="append", default=[], help="Extra -c key=value")
    p_spawn.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml (default ignores desktop MCPs for speed/stability)")
    default_timeout = _default_turn_timeout_seconds()
    p_spawn.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_spawn.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in spawn JSON output to save a separate diff turn",
    )
    p_spawn.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_spawn.add_argument(
        "--oneshot",
        action="store_true",
        help="Auto-archive session (--archive-codex, never removing worktrees) when status=='done' and report is valid; disallowed with --worktree",
    )
    p_spawn.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_spawn.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_spawn.set_defaults(func=cmd_spawn)

    # send (append instruction after previous turn ends)
    p_send = sub.add_parser(
        "send",
        help="Append a follow-up instruction to an existing session after its previous turn ends",
    )
    p_send.add_argument("name", help="Target agent alias")
    p_send.add_argument("--model", default=None, help="Optional model override for this turn")
    p_send.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Optional effort override")
    p_send.add_argument("--skip-git-check", action="store_true")
    p_send.add_argument("--image", action="append", default=[])
    p_send.add_argument("--extra-config", action="append", default=[])
    p_send.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml")
    p_send.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help="Optional Windows sandbox mode override (default: inherit from session or elevated)",
    )
    p_send.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_send.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in send JSON output",
    )
    p_send.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_send.add_argument(
        "--reclaim-orphan",
        action="store_true",
        help="If a previous controller crashed leaving an orphaned codex.exe alive, terminate it first",
    )
    p_send.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_send.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_send.set_defaults(func=cmd_send)

    # fork
    p_fork = sub.add_parser("fork", help="Fork an idle session or external Codex thread into a new named subagent")
    p_fork.add_argument("source_name", nargs="?", default=None, help="Source managed agent alias (omit when using --from-thread)")
    p_fork.add_argument(
        "--from-thread",
        default=None,
        help="External Codex thread UUID or 'codex://threads/<uuid>' to fork directly",
    )
    p_fork.add_argument("--new-name", required=True, help="New unique agent alias for the fork")
    p_fork.add_argument("--role", default=None, help="Optional role override")
    p_fork.add_argument("--cwd", default=None, help="Optional explicit target working directory")
    p_fork.add_argument("--worktree", action="store_true", help="Create a fresh locked git worktree for the fork")
    p_fork.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_fork.add_argument("--model", default=None, help="Optional model override")
    p_fork.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Optional effort override")
    p_fork.add_argument("--sandbox", choices=VALID_SANDBOXES, default=None, help="Optional sandbox override")
    p_fork.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help="Optional Windows sandbox mode override (default: inherit from source or elevated)",
    )
    p_fork.add_argument("--skip-git-check", action="store_true")
    p_fork.add_argument(
        "--skip-rollout-check",
        action="store_true",
        help="Skip verifying that --from-thread exists under CODEX_HOME/sessions",
    )
    p_fork.add_argument("--image", action="append", default=[])
    p_fork.add_argument("--extra-config", action="append", default=[])
    p_fork.add_argument("--use-user-config", action="store_true")
    p_fork.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_fork.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in fork JSON output",
    )
    p_fork.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_fork.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_fork.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_fork.set_defaults(func=cmd_fork)

    # adopt (attach or fork an existing external Codex thread as a managed subagent)
    p_adopt = sub.add_parser(
        "adopt",
        help="Attach or fork an existing local Codex thread (UUID or codex://threads/<uuid>) as a managed subagent",
    )
    p_adopt.add_argument(
        "--thread",
        required=True,
        help="Existing Codex thread UUID or 'codex://threads/<uuid>' URI",
    )
    p_adopt.add_argument("--name", required=True, help="Unique managed agent alias")
    p_adopt.add_argument(
        "--mode",
        choices=VALID_ADOPT_MODES,
        default="fork",
        help="fork (default, safe: branches without mutating original thread) or resume (attach in place)",
    )
    p_adopt.add_argument("--role", default="worker", help="Role label")
    p_adopt.add_argument(
        "--cwd",
        default=None,
        help="Target working directory (defaults to the thread's recorded rollout cwd if available)",
    )
    p_adopt.add_argument("--worktree", action="store_true", help="Create a locked git worktree (--mode fork only)")
    p_adopt.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_adopt.add_argument("--model", default=None, help=f"Model slug (default: {DEFAULT_MODEL})")
    p_adopt.add_argument("--effort", choices=VALID_EFFORTS, default=None, help=f"Reasoning effort (default: {DEFAULT_EFFORT})")
    p_adopt.add_argument("--sandbox", choices=VALID_SANDBOXES, default="workspace-write")
    p_adopt.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode when ignoring user config (default: {DEFAULT_WINDOWS_SANDBOX})",
    )
    p_adopt.add_argument("--add-dir", action="append", default=[])
    p_adopt.add_argument("--skip-git-check", action="store_true")
    p_adopt.add_argument(
        "--skip-rollout-check",
        action="store_true",
        help="Skip verifying that --thread exists under CODEX_HOME/sessions",
    )
    p_adopt.add_argument("--image", action="append", default=[])
    p_adopt.add_argument("--extra-config", action="append", default=[], help="Extra -c key=value")
    p_adopt.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml")
    p_adopt.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_adopt.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in adopt JSON output",
    )
    p_adopt.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_adopt.add_argument(
        "--oneshot",
        action="store_true",
        help="Auto-archive managed session when status=='done' and report is valid (protects original thread in --mode resume)",
    )
    p_adopt.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin (optional in --mode resume)")
    p_adopt.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_adopt.set_defaults(func=cmd_adopt)

    # review
    p_rev = sub.add_parser("review", help="Run read-only standard or adversarial code review")
    p_rev.add_argument("--cwd", required=True, help="Target repository directory")
    p_rev.add_argument("--mode", choices=("standard", "adversarial"), default="standard")
    p_rev.add_argument("--uncommitted", action="store_true", help="Review uncommitted changes (default)")
    p_rev.add_argument("--base", default=None, help="Review changes against base branch")
    p_rev.add_argument("--commit", default=None, help="Review changes in a specific commit")
    p_rev.add_argument("--focus", default=None, help="Custom adversarial focus prompt (requires --mode adversarial)")
    p_rev.add_argument("--model", default=None, help="Model override")
    p_rev.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Effort override")
    p_rev.add_argument("--skip-git-check", action="store_true")
    p_rev.add_argument("--extra-config", action="append", default=[])
    p_rev.add_argument("--use-user-config", action="store_true")
    p_rev.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode override (default: {DEFAULT_WINDOWS_SANDBOX})",
    )
    p_rev.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_rev.set_defaults(func=cmd_review)

    # list
    p_list = sub.add_parser("list", help="List managed Codex subagents")
    p_list.add_argument("--all", action="store_true", help="Include archived agents")
    p_list.set_defaults(func=cmd_list)

    # inspect
    p_insp = sub.add_parser("inspect", help="Inspect agent or specific run_id")
    p_insp.add_argument("name", nargs="?", default=None, help="Agent alias")
    p_insp.add_argument("--run-id", default=None, help="Inspect specific run_id directly")
    p_insp.add_argument("--turn", type=int, default=None, help="Inspect specific turn number")
    p_insp.add_argument("--stderr-tail", type=int, default=20, help="Include last N stderr lines")
    p_insp.set_defaults(func=cmd_inspect)

    # diff
    p_diff = sub.add_parser("diff", help="Inspect full baseline-to-working-tree changes for an agent")
    p_diff.add_argument("name", help="Target agent alias")
    p_diff.add_argument("--full", action="store_true", help="Do not truncate large patches")
    p_diff.add_argument(
        "--include-untracked-content",
        action="store_true",
        help="Include file content preview for untracked files",
    )
    p_diff.set_defaults(func=cmd_diff)

    # close
    p_close = sub.add_parser("close", help="Archive a completed/idle agent session")
    p_close.add_argument("name", help="Target agent alias")
    p_close.add_argument(
        "--archive-codex",
        action="store_true",
        help="Also archive the underlying Codex CLI session via `codex archive` (skips external --mode resume threads unless --force-archive-external)",
    )
    p_close.add_argument(
        "--force-archive-external",
        action="store_true",
        help="Allow --archive-codex to archive an external Codex thread adopted in --mode resume",
    )
    p_close.add_argument(
        "--remove-worktree",
        action="store_true",
        help="Safely unlock and remove a CLEAN managed worktree (refuses if uncommitted/untracked files exist)",
    )
    p_close.add_argument(
        "--force-remove-worktree",
        action="store_true",
        help="Explicitly discard uncommitted/untracked files and force-remove the managed worktree",
    )
    p_close.set_defaults(func=cmd_close)

    # batch (parallel multi-subagent unified barrier return)
    p_batch = sub.add_parser(
        "batch",
        help="Run multiple independent Codex subagents in parallel and return one unified JSON result",
    )
    p_batch.add_argument(
        "--spec",
        required=True,
        help="Path to JSON batch spec file (list or {'jobs': [...]}) or '-' for stdin",
    )
    p_batch.add_argument(
        "--max-parallel",
        type=int,
        default=DEFAULT_BATCH_MAX_PARALLEL,
        help=f"Maximum concurrent subagents (default: {DEFAULT_BATCH_MAX_PARALLEL})",
    )
    p_batch.add_argument(
        "--diff-budget-chars",
        type=_non_negative_int,
        default=None,
        help="Optional total inline diff char budget split evenly across with_diff jobs lacking explicit diff_max_chars",
    )
    p_batch.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=None,
        help="Optional batch-level wall-clock timeout in seconds (0 or omitted = unlimited)",
    )
    p_batch.set_defaults(func=cmd_batch)

    # gc (safe archival of old terminal runs/logs)
    p_gc = sub.add_parser(
        "gc",
        help="Safely archive old terminal run journals (and optionally logs) out of active runs/ to keep reconciliation fast",
    )
    p_gc.add_argument(
        "--older-than-days",
        type=float,
        default=DEFAULT_GC_OLDER_THAN_DAYS,
        help=f"Archive terminal runs older than N days (default: {DEFAULT_GC_OLDER_THAN_DAYS})",
    )
    p_gc.add_argument(
        "--dry-run",
        action="store_true",
        help="Report eligible runs/logs without moving files",
    )
    p_gc.add_argument(
        "--include-logs",
        action="store_true",
        help="Also move matching logs/<run_id>.* files into logs/archive/",
    )
    p_gc.set_defaults(func=cmd_gc)

    # hook (Antigravity lifecycle hook handlers)
    p_hook = sub.add_parser("hook", help="Internal Antigravity lifecycle hook handlers")
    hook_sub = p_hook.add_subparsers(dest="hook_command", required=True)
    p_hook_pre = hook_sub.add_parser(
        "pre-invocation",
        help="Fail-open PreInvocation compact-gate hook for Codex subagent returns",
    )
    p_hook_pre.set_defaults(func=cmd_hook_pre_invocation)

    # update (Git auto-sync / self-update module)
    p_upd = sub.add_parser("update", help="Check or fast-forward sync this plugin from its Git remote")
    p_upd.add_argument("--check", action="store_true", help="Fetch and report available updates without pulling")
    p_upd.add_argument("--force", action="store_true", help="Ignore cooldown cache when running in --hook mode")
    p_upd.add_argument("--hook", action="store_true", help="Run in fail-open Antigravity SessionStart hook mode")
    p_upd.add_argument("--remote", default="origin", help="Git remote name (default: origin)")
    p_upd.add_argument("--branch", default=None, help="Override target branch (default: current branch)")
    p_upd.add_argument("--repo-dir", default=None, help="Override plugin Git repository path (default: auto-detected plugin root)")
    p_upd.add_argument("--cooldown-hours", type=float, default=None, help=f"Minimum hours between automatic hook checks (default: {DEFAULT_UPDATE_COOLDOWN_HOURS})")
    p_upd.add_argument("--timeout", type=float, default=None, help="Git network timeout in seconds (default: 8s hook / 20s CLI)")
    p_upd.set_defaults(func=cmd_update)

    return p


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except UnreadableRunJournalError as exc:
        print(
            json.dumps(
                {
                    "error": "run_journal_unreadable",
                    "detail": str(exc),
                    "hint": (
                        "Refusing operation because an existing runs/*.json journal could not "
                        "be read or parsed (fail-closed concurrency guard). Inspect state/runs "
                        "to resolve the corrupted or locked journal file."
                    ),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 3
