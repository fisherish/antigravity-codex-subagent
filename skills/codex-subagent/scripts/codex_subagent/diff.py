"""Collect and format workspace changes for a managed session."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from .registry import reconcile_state_locked
from .settings import DEFAULT_INLINE_DIFF_MAX_CHARS
from .storage import get_state_dir, state_lock
from .worktrees import GitCommandError, _capture_non_git_snapshot, _run_git, _run_git_checked


EMPTY_TREE_SHA = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"


def _truncate_text(text: str, limit: int | None) -> tuple[str, bool]:
    if limit is None or len(text) <= limit:
        return (text, False)
    return (text[:limit] + f"\n... [truncated {len(text) - limit} chars; pass --full for complete output]", True)


def _non_negative_int(value: str) -> int:
    try:
        iv = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid integer value: {value!r}") from exc
    if iv < 0:
        raise argparse.ArgumentTypeError("value must be >= 0")
    return iv


def _collect_agent_diff(
    state_dir: Path,
    agent_name: str,
    *,
    full: bool = False,
    include_untracked_content: bool = False,
    max_chars_override: int | None = None,
) -> tuple[int, dict[str, Any]]:
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    sess = reg["sessions"].get(agent_name)
    if not sess:
        return 2, {"error": f"agent not found: {agent_name}"}

    exec_cwd = Path(sess.get("effective_cwd") or sess["cwd"]).resolve()
    if not exec_cwd.is_dir():
        return 2, {"error": f"effective_cwd does not exist: {exec_cwd}"}

    baseline = sess.get("baseline") or {}
    workspace_mode = sess.get("workspace_mode") or "shared"
    if full:
        max_chars: int | None = None
    elif max_chars_override is not None:
        max_chars = max_chars_override
    else:
        max_chars = 20000

    result: dict[str, Any] = {
        "agent_name": agent_name,
        "workspace_mode": workspace_mode,
        "effective_cwd": str(exec_cwd),
        "worktree_branch": sess.get("worktree_branch"),
        "is_git_repo": bool(baseline.get("is_git_repo")),
        "base_branch": baseline.get("base_branch"),
        "base_commit": baseline.get("base_commit"),
    }

    if not baseline.get("is_git_repo"):
        result["attribution_scope"] = "NON_GIT_WORKSPACE_SNAPSHOT_DIFF"
        result["attribution_note"] = (
            "Non-Git directory; changes computed relative to file snapshot at spawn time."
        )
        old_snap = baseline.get("non_git_snapshot") or {}
        cur_snap = _capture_non_git_snapshot(exec_cwd)
        result["added_files"] = sorted(set(cur_snap) - set(old_snap))
        result["deleted_files"] = sorted(set(old_snap) - set(cur_snap))
        result["modified_files"] = sorted(
            k for k in (set(cur_snap) & set(old_snap)) if cur_snap[k] != old_snap[k]
        )
        return 0, result

    if workspace_mode == "worktree":
        result["attribution_scope"] = "ISOLATED_WORKTREE_AGENT_DIFF"
        result["attribution_note"] = (
            "Isolated clean worktree branched from HEAD; all changes below belong to this subagent."
        )
    else:
        result["attribution_scope"] = "SHARED_WORKSPACE_TOTAL_DIFF"
        result["attribution_note"] = (
            "Shared workspace total diff (includes any pre-existing user modifications/untracked files "
            "present before spawn). Compare against preexisting_status / preexisting_untracked."
        )
        result["preexisting_status"] = baseline.get("preexisting_status") or []
        result["preexisting_untracked"] = baseline.get("preexisting_untracked") or []

    try:
        status_p = _run_git_checked(exec_cwd, ["status", "--short"])
        result["status_short"] = [
            line for line in status_p.stdout.splitlines() if line.strip()
        ]
        untr_p = _run_git_checked(exec_cwd, ["ls-files", "--others", "--exclude-standard"])
        untracked = [line for line in untr_p.stdout.splitlines() if line.strip()]
        result["untracked_files"] = untracked

        if include_untracked_content:
            untracked_contents = {}
            for rel in untracked:
                fp = exec_cwd / rel
                if fp.is_file():
                    try:
                        raw = fp.read_text(encoding="utf-8", errors="replace")
                        txt, _ = _truncate_text(raw, 4000 if not full else None)
                        untracked_contents[rel] = txt
                    except OSError as exc:
                        untracked_contents[rel] = f"<unreadable: {exc}>"
            result["untracked_contents"] = untracked_contents

        base_commit = baseline.get("base_commit")
        cur_head_p = _run_git(exec_cwd, ["rev-parse", "--verify", "HEAD"])
        has_current_head = cur_head_p.returncode == 0
        result["current_head"] = cur_head_p.stdout.strip() if has_current_head else "UNBORN_HEAD"

        if base_commit and base_commit != "UNBORN_HEAD":
            # Verify base_commit still resolves cleanly in this repo
            _run_git_checked(exec_cwd, ["rev-parse", "--verify", f"{base_commit}^{{commit}}"])
            log_p = _run_git_checked(exec_cwd, ["log", "--oneline", f"{base_commit}..HEAD"])
            result["commits_since_base"] = [
                line for line in log_p.stdout.splitlines() if line.strip()
            ]
            # Layer 1: Baseline -> Working Tree
            stat_p = _run_git_checked(exec_cwd, ["diff", "--stat", base_commit])
            patch_p = _run_git_checked(exec_cwd, ["diff", base_commit])
            patch_txt, patch_trunc = _truncate_text(patch_p.stdout, max_chars)

            # Layer 2: Baseline -> Index AND HEAD -> Index (exact contents of next commit!)
            svb_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat", base_commit])
            svb_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached", base_commit])
            svb_txt, svb_trunc = _truncate_text(svb_patch_p.stdout, max_chars)

            svh_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"])
            svh_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached"])
            svh_txt, svh_trunc = _truncate_text(svh_patch_p.stdout, max_chars)

            # Layer 3: Index -> Working Tree (unstaged edits, including staged-then-reverted!)
            uns_stat_p = _run_git_checked(exec_cwd, ["diff", "--stat"])
            uns_patch_p = _run_git_checked(exec_cwd, ["diff"])
            uns_txt, uns_trunc = _truncate_text(uns_patch_p.stdout, max_chars)

            result["diff_stat"] = stat_p.stdout.strip()
            result["diff_patch"] = patch_txt
            result["staged_vs_base_stat"] = svb_stat_p.stdout.strip()
            result["staged_vs_base_patch"] = svb_txt
            result["staged_vs_head_stat"] = svh_stat_p.stdout.strip()
            result["staged_vs_head_patch"] = svh_txt
            result["unstaged_diff_stat"] = uns_stat_p.stdout.strip()
            result["unstaged_diff_patch"] = uns_txt
            result["diff_truncated"] = patch_trunc or svb_trunc or svh_trunc or uns_trunc
        elif not has_current_head:
            # True UNBORN_HEAD: capture BOTH staged (git diff --cached) AND post-stage unstaged (git diff)!
            result["commits_since_base"] = []
            staged_stat = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"]).stdout.strip()
            staged_patch, staged_trunc = _truncate_text(
                _run_git_checked(exec_cwd, ["diff", "--cached"]).stdout, max_chars
            )
            unstaged_stat = _run_git_checked(exec_cwd, ["diff", "--stat"]).stdout.strip()
            unstaged_patch, unstaged_trunc = _truncate_text(
                _run_git_checked(exec_cwd, ["diff"]).stdout, max_chars
            )
            result["staged_diff_stat"] = staged_stat
            result["staged_diff_patch"] = staged_patch
            result["unstaged_diff_stat"] = unstaged_stat
            result["unstaged_diff_patch"] = unstaged_patch
            result["diff_truncated"] = staged_trunc or unstaged_trunc
        else:
            # Started at UNBORN_HEAD, then subagent created initial commit(s)
            log_p = _run_git_checked(exec_cwd, ["log", "--oneline", "HEAD"])
            result["commits_since_base"] = [
                line for line in log_p.stdout.splitlines() if line.strip()
            ]
            stat_p = _run_git_checked(exec_cwd, ["diff", "--stat", EMPTY_TREE_SHA])
            patch_p = _run_git_checked(exec_cwd, ["diff", EMPTY_TREE_SHA])
            patch_txt, patch_trunc = _truncate_text(patch_p.stdout, max_chars)

            svb_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat", EMPTY_TREE_SHA])
            svb_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached", EMPTY_TREE_SHA])
            svb_txt, svb_trunc = _truncate_text(svb_patch_p.stdout, max_chars)

            svh_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"])
            svh_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached"])
            svh_txt, svh_trunc = _truncate_text(svh_patch_p.stdout, max_chars)

            uns_stat_p = _run_git_checked(exec_cwd, ["diff", "--stat"])
            uns_patch_p = _run_git_checked(exec_cwd, ["diff"])
            uns_txt, uns_trunc = _truncate_text(uns_patch_p.stdout, max_chars)

            result["diff_stat"] = stat_p.stdout.strip()
            result["diff_patch"] = patch_txt
            result["staged_vs_base_stat"] = svb_stat_p.stdout.strip()
            result["staged_vs_base_patch"] = svb_txt
            result["staged_vs_head_stat"] = svh_stat_p.stdout.strip()
            result["staged_vs_head_patch"] = svh_txt
            result["unstaged_diff_stat"] = uns_stat_p.stdout.strip()
            result["unstaged_diff_patch"] = uns_txt
            result["diff_truncated"] = patch_trunc or svb_trunc or svh_trunc or uns_trunc
    except GitCommandError as exc:
        return 1, {
            "error": "git_command_failed",
            "agent_name": agent_name,
            "effective_cwd": str(exec_cwd),
            "command": ["git", *exc.args_list],
            "returncode": exc.returncode,
            "stderr": exc.stderr,
        }

    return 0, result


def _attach_inline_diff_if_requested(
    state_dir: Path,
    args: argparse.Namespace,
    final_run: dict[str, Any],
    summary: dict[str, Any],
) -> None:
    if not getattr(args, "with_diff", False):
        return
    if final_run.get("state") in ("running", "termination_failed"):
        summary["diff_summary"] = {
            "skipped": True,
            "reason": f"run_state_{final_run.get('state')}",
        }
        return
    max_chars = getattr(args, "diff_max_chars", DEFAULT_INLINE_DIFF_MAX_CHARS)
    diff_rc, diff_payload = _collect_agent_diff(
        state_dir,
        final_run["agent_name"],
        full=False,
        include_untracked_content=False,
        max_chars_override=max_chars,
    )
    summary["diff_summary"] = diff_payload
    if diff_rc != 0:
        summary["diff_rc"] = diff_rc


def cmd_diff(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    rc, result = _collect_agent_diff(
        state_dir,
        args.name,
        full=bool(args.full),
        include_untracked_content=bool(args.include_untracked_content),
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return rc
