"""Run standard and adversarial code reviews."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from . import codex, execution
from .execution import (
    _append_clean_config_flags,
    _extra_config_overrides_windows_sandbox,
    _resolve_windows_sandbox,
)
from .guards import _find_closing_worktree_conflict_locked
from .processes import get_process_identity
from .registry import reconcile_state_locked
from .reports import build_adversarial_review_prompt, build_standard_review_prompt
from .settings import DEFAULT_MODEL, DEFAULT_REVIEW_MODEL, REVIEW_SCHEMA_PATH
from .storage import (
    _new_run_id,
    atomic_write_json,
    atomic_write_text,
    get_state_dir,
    now_iso,
    state_lock,
)
from .worktrees import _run_git, capture_workspace_baseline


def cmd_review(args: argparse.Namespace) -> int:
    """Run read-only standard or adversarial code review with unified strict JSON schema output."""
    state_dir = get_state_dir(args.state_dir)
    codex_exe = codex.resolve_codex_binary(state_dir)
    cwd = Path(args.cwd).resolve()
    if not cwd.is_dir():
        print(json.dumps({"error": f"cwd does not exist: {cwd}"}, ensure_ascii=False))
        return 2

    # Early fail-fast check before reading git or creating log dirs
    with state_lock(state_dir):
        reconcile_state_locked(state_dir)
        wt_review_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_review_conflict:
            print(json.dumps(wt_review_conflict, ensure_ascii=False, indent=2))
            return 3

    scope_flags = sum(bool(x) for x in (args.uncommitted, args.base, args.commit))
    if scope_flags > 1:
        print(
            json.dumps(
                {"error": "Specify at most one of --uncommitted, --base, or --commit."},
                ensure_ascii=False,
            )
        )
        return 2

    mode = args.mode
    if mode == "standard":
        model = args.model or DEFAULT_REVIEW_MODEL
        effort = args.effort or "medium"
    else:
        model = args.model or DEFAULT_MODEL
        effort = args.effort or "high"

    baseline = capture_workspace_baseline(cwd)
    resolved_base: str | None = None
    merge_base: str | None = None
    resolved_commit: str | None = None

    if args.commit:
        if not baseline["is_git_repo"]:
            print(json.dumps({"error": f"--commit requires a Git repository: {cwd}"}, ensure_ascii=False))
            return 2
        cp = _run_git(cwd, ["rev-parse", "--verify", f"{args.commit}^{{commit}}"])
        if cp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_commit_ref",
                        "ref": args.commit,
                        "detail": (cp.stderr or cp.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        resolved_commit = cp.stdout.strip()
        scope_desc = f"Commit {resolved_commit} (inspect strictly with `git show {resolved_commit}`)"
    elif args.base:
        if not baseline["is_git_repo"]:
            print(json.dumps({"error": f"--base requires a Git repository: {cwd}"}, ensure_ascii=False))
            return 2
        bp = _run_git(cwd, ["rev-parse", "--verify", f"{args.base}^{{commit}}"])
        if bp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_base_ref",
                        "ref": args.base,
                        "detail": (bp.stderr or bp.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        resolved_base = bp.stdout.strip()
        hp = _run_git(cwd, ["rev-parse", "--verify", "HEAD^{commit}"])
        if hp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_head_for_merge_base",
                        "detail": "HEAD has no commit; cannot compute merge-base with --base.",
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        mb = _run_git(cwd, ["merge-base", resolved_base, "HEAD"])
        if mb.returncode != 0 or not mb.stdout.strip():
            print(
                json.dumps(
                    {
                        "error": "merge_base_not_found",
                        "base": args.base,
                        "detail": (mb.stderr or mb.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        merge_base = mb.stdout.strip()
        scope_desc = (
            f"Changes introduced on the current branch since merge-base {merge_base} with base ref '{args.base}' "
            f"(resolved base tip {resolved_base}). Inspect ONLY changes relative to merge-base {merge_base}: "
            f"committed branch changes via `git diff {merge_base}..HEAD` (same as `git diff {args.base}...HEAD`), "
            f"staged/unstaged working-tree changes via `git diff --cached {merge_base}`, `git diff {merge_base}`, "
            f"`git status --short`, and untracked files via `git ls-files --others --exclude-standard`. "
            f"Do NOT diff directly against the tip of '{args.base}' and do NOT review commits that exist only on '{args.base}'."
        )
    else:
        scope_desc = (
            "All uncommitted changes (staged, unstaged, and untracked files via `git status --short`, "
            "`git diff --cached`, `git diff`, and reading untracked files from `git ls-files --others --exclude-standard`)"
        )

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    log_dir = state_dir / "logs" / "_reviews" / run_id
    log_dir.mkdir(parents=True, exist_ok=True)
    prompt_path = log_dir / "prompt.txt"
    events_path = log_dir / "events.jsonl"
    stderr_path = log_dir / "stderr.log"
    report_path = log_dir / "report.json"

    # Note: Empirically on codex-cli 0.171.0-alpha.13.2, `codex exec review --uncommitted`
    # silently ignores `--output-schema` and outputs hardcoded markdown (and reports 0 tokens).
    # Both standard and adversarial review therefore use read-only `codex exec --output-schema`
    # to guarantee strict JSON schema compliance, accurate token tracking, and inspect readback.
    if mode == "standard":
        stdin_prompt = build_standard_review_prompt(cwd=cwd, scope_desc=scope_desc, focus=args.focus)
    else:
        stdin_prompt = build_adversarial_review_prompt(cwd=cwd, scope_desc=scope_desc, focus=args.focus)
    atomic_write_text(prompt_path, stdin_prompt)

    cmd = [
        str(codex_exe),
        "exec",
        "--json",
        "--color",
        "never",
        "-C",
        str(cwd),
        "-s",
        "read-only",
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "--output-schema",
        str(REVIEW_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    review_windows_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=review_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.append("-")

    run_record: dict[str, Any] = {
        "run_id": run_id,
        "kind": f"review_{mode}",
        "schema_kind": "review",
        "agent_name": None,
        "role": f"reviewer-{mode}",
        "turn": 1,
        "state": "running",
        "started_at": now_iso(),
        "finished_at": None,
        "controller_pid": os.getpid(),
        "controller_ctime": ctrl_ctime,
        "child_pid": None,
        "child_ctime": None,
        "job_object_assigned": False,
        "orphan_child_alive": False,
        "cwd": str(cwd),
        "effective_cwd": str(cwd),
        "workspace_mode": "read-only",
        "sandbox": "read-only",
        "windows_sandbox": review_windows_sandbox,
        "model": model,
        "effort": effort,
        "review_mode": mode,
        "review_scope": scope_desc,
        "review_resolved_base": resolved_base,
        "review_merge_base": merge_base,
        "review_resolved_commit": resolved_commit,
        "baseline": baseline,
        "session_id": None,
        "exit_code": None,
        "tokens_used": 0,
        "token_breakdown": {},
        "report_exists": False,
        "report_valid": False,
        "report": None,
        "error_reason": None,
        "paths": {
            "prompt": str(prompt_path),
            "events": str(events_path),
            "stderr": str(stderr_path),
            "report": str(report_path),
        },
    }
    run_path = state_dir / "runs" / f"{run_id}.json"
    with state_lock(state_dir):
        reconcile_state_locked(state_dir)
        wt_review_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_review_conflict:
            print(json.dumps(wt_review_conflict, ensure_ascii=False, indent=2))
            return 3
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    final_run = execution.execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=cwd,
        stdin_prompt=stdin_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="review",
        timeout_s=args.timeout,
    )

    rep = final_run.get("report") or {}
    summary = {
        "run_id": final_run["run_id"],
        "mode": mode,
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "model": final_run["model"],
        "effort": final_run["effort"],
        "resolved_base": final_run.get("review_resolved_base"),
        "merge_base": final_run.get("review_merge_base"),
        "resolved_commit": final_run.get("review_resolved_commit"),
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "verdict": rep.get("verdict") if isinstance(rep, dict) else None,
        "finding_count": len(rep.get("findings", [])) if isinstance(rep, dict) else 0,
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1
