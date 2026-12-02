"""Start and continue managed Codex sessions."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from . import codex, execution
from .close import _apply_oneshot_close_if_eligible
from .diff import _attach_inline_diff_if_requested
from .execution import (
    _append_clean_config_flags,
    _extra_config_overrides_windows_sandbox,
    _extract_extra_config_writable_roots,
    _read_prompt_arg,
    _resolve_windows_sandbox,
)
from .guards import (
    _check_session_idle_locked,
    _find_closing_worktree_conflict_locked,
    _find_worktree_target_conflict_locked,
)
from .processes import get_process_identity
from .registry import reconcile_state_locked
from .reports import build_exec_contract_prompt
from .settings import (
    DEFAULT_EFFORT,
    DEFAULT_INLINE_DIFF_MAX_CHARS,
    DEFAULT_MODEL,
    REPORT_SCHEMA_PATH,
    canonical_agent_key,
    validate_agent_name,
)
from .storage import (
    _new_run_id,
    atomic_write_json,
    atomic_write_text,
    get_state_dir,
    now_iso,
    state_lock,
)
from .worktrees import (
    _normalize_worktree_dir,
    _worktree_requested,
    capture_workspace_baseline,
    compute_worktree_target_path,
    create_managed_worktree,
    get_dir_identity,
    resolve_primary_repo_root,
    stamp_worktree_owner_token,
)


def cmd_spawn(args: argparse.Namespace) -> int:
    name_err = validate_agent_name(args.name)
    if name_err:
        print(json.dumps({"error": name_err}, ensure_ascii=False))
        return 2

    worktree_dir = _normalize_worktree_dir(args.worktree_dir)
    use_worktree = _worktree_requested(args.worktree, worktree_dir)

    if getattr(args, "oneshot", False) and use_worktree:
        print(
            json.dumps(
                {
                    "error": "oneshot_disallows_worktree",
                    "message": (
                        "--oneshot cannot be combined with --worktree/--worktree-dir. "
                        "Inspect and merge/commit worktree changes before closing."
                    ),
                },
                ensure_ascii=False,
            )
        )
        return 2

    diff_max_chars = getattr(args, "diff_max_chars", DEFAULT_INLINE_DIFF_MAX_CHARS)
    if diff_max_chars is not None and diff_max_chars < 0:
        print(json.dumps({"error": "--diff-max-chars must be >= 0"}, ensure_ascii=False))
        return 2

    state_dir = get_state_dir(args.state_dir)
    codex_exe = codex.resolve_codex_binary(state_dir)
    cwd = Path(args.cwd).resolve()
    if not cwd.is_dir():
        print(json.dumps({"error": f"cwd does not exist: {cwd}"}, ensure_ascii=False))
        return 2

    raw_prompt = _read_prompt_arg(args)
    model = args.model or DEFAULT_MODEL
    effort = args.effort or DEFAULT_EFFORT
    sandbox = args.sandbox or "workspace-write"
    windows_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )
    workspace_mode = "worktree" if use_worktree else "shared"
    worktree_branch = None
    source_repo_cwd = str(resolve_primary_repo_root(cwd)) if use_worktree else None
    exec_cwd = cwd

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        target_canon = canonical_agent_key(args.name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            existing = reg["sessions"][colliding]
            print(
                json.dumps(
                    {
                        "error": f"agent '{args.name}' collides with existing agent '{colliding}' "
                        f"(status={existing.get('status')}). "
                        "Agent names are immutable and case-insensitively unique on Windows; "
                        "use 'send' to continue an active session or choose a new --name."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        agent_log_dir = state_dir / "logs" / args.name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for agent '{args.name}': {agent_log_dir}. "
                        "Refusing to overwrite existing logs; choose a new --name."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3

        resolved_add_dirs = [str(Path(ad).resolve()) for ad in (args.add_dir or [])]
        extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, cwd)
        for ad in [*resolved_add_dirs, *extra_writable_roots]:
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(ad))
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3

        if use_worktree:
            planned_wt = compute_worktree_target_path(
                state_dir, args.name, custom_dir=worktree_dir
            )
            wt_target_conflict = _find_worktree_target_conflict_locked(
                state_dir, reg, planned_wt
            )
            if wt_target_conflict:
                print(json.dumps(wt_target_conflict, ensure_ascii=False, indent=2))
                return 3
            try:
                exec_cwd, worktree_branch = create_managed_worktree(
                    state_dir, cwd, args.name, custom_dir=worktree_dir
                )
            except Exception as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 2
            worktree_git_dir, worktree_token = stamp_worktree_owner_token(exec_cwd, args.name)
            worktree_dir_id = get_dir_identity(exec_cwd)
        else:
            worktree_git_dir = None
            worktree_token = None
            worktree_dir_id = None

        baseline = capture_workspace_baseline(exec_cwd)

        turn = 1
        agent_log_dir.mkdir(parents=True, exist_ok=False)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=args.role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=False,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "spawn",
            "schema_kind": "exec",
            "agent_name": args.name,
            "role": args.role,
            "turn": turn,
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
            "effective_cwd": str(exec_cwd),
            "add_dirs": resolved_add_dirs,
            "extra_writable_roots": extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd if use_worktree else None,
            "sandbox": sandbox,
            "windows_sandbox": windows_sandbox,
            "model": model,
            "effort": effort,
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
        # Strict write order: 1) runs/<run_id>.json  2) registry.json
        atomic_write_json(run_path, run_record)
        if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_INIT_RUN_WRITE") == "1":
            print(f"RUN_ID={run_id}", flush=True)
            os._exit(96)
        reconcile_state_locked(state_dir)

    # Emit run_id immediately so caller can always recover via inspect --run-id
    print(f"RUN_ID={run_id}", flush=True)

    cmd = [
        str(codex_exe),
        "exec",
        "--json",
        "--color",
        "never",
        "-C",
        str(exec_cwd),
        "-s",
        sandbox,
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "--output-schema",
        str(REPORT_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    if args.search:
        cmd.append("--search")
    for ad in resolved_add_dirs:
        cmd.extend(["--add-dir", ad])
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.append("-")

    final_run = execution.execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "turn": final_run["turn"],
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "workspace_mode": final_run["workspace_mode"],
        "effective_cwd": final_run["effective_cwd"],
        "worktree_branch": final_run.get("worktree_branch"),
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    if getattr(args, "oneshot", False):
        _apply_oneshot_close_if_eligible(args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def cmd_send(args: argparse.Namespace) -> int:
    """Append a follow-up instruction to an existing session after its previous turn ended."""
    state_dir = get_state_dir(args.state_dir)
    codex_exe = codex.resolve_codex_binary(state_dir)
    raw_prompt = _read_prompt_arg(args)

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"].get(args.name)
        if not sess:
            print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
            return 2
        if sess.get("archived"):
            print(
                json.dumps(
                    {"error": f"agent '{args.name}' is archived; spawn a fresh session instead."},
                    ensure_ascii=False,
                )
            )
            return 2

        busy_err = _check_session_idle_locked(
            state_dir, sess, reclaim_orphan=bool(args.reclaim_orphan)
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3

        # Re-read reconciled session after any stale lock cleanup
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"][args.name]

        session_id = sess.get("session_id")
        if not session_id:
            print(
                json.dumps(
                    {
                        "error": f"agent '{args.name}' has no recorded Codex session_id yet "
                        "(initial spawn failed before session started)."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        exec_cwd = Path(sess.get("effective_cwd") or sess["cwd"]).resolve()
        if not exec_cwd.is_dir():
            print(
                json.dumps(
                    {"error": f"recorded effective_cwd no longer exists: {exec_cwd}"},
                    ensure_ascii=False,
                )
            )
            return 2

        wt_send_conflict = _find_closing_worktree_conflict_locked(state_dir, exec_cwd)
        if wt_send_conflict:
            print(json.dumps(wt_send_conflict, ensure_ascii=False, indent=2))
            return 3
        sess_add_dirs = [str(ad) for ad in (sess.get("add_dirs") or []) if ad]
        send_extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, exec_cwd)
        for wr in send_extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
                return 3
        for ad in sess_add_dirs:
            ad_path = Path(ad)
            if not ad_path.is_dir():
                print(
                    json.dumps(
                        {"error": f"recorded add_dir no longer exists: {ad_path}"},
                        ensure_ascii=False,
                    )
                )
                return 2
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, ad_path)
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3

        model = args.model or sess.get("model") or DEFAULT_MODEL
        effort = args.effort or sess.get("effort") or DEFAULT_EFFORT
        turn = int(sess.get("turns") or 0) + 1
        workspace_mode = sess.get("workspace_mode") or "shared"
        baseline = sess.get("baseline") or {}

        agent_log_dir = state_dir / "logs" / args.name
        agent_log_dir.mkdir(parents=True, exist_ok=True)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=sess.get("role") or "worker",
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "send",
            "schema_kind": "exec",
            "agent_name": args.name,
            "role": sess.get("role") or "worker",
            "turn": turn,
            "state": "running",
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "cwd": sess.get("cwd"),
            "effective_cwd": str(exec_cwd),
            "add_dirs": sess_add_dirs,
            "extra_writable_roots": send_extra_writable_roots,
            "workspace_mode": workspace_mode,
            "sandbox": sess.get("sandbox") or "workspace-write",
            "windows_sandbox": _resolve_windows_sandbox(
                args.use_user_config,
                explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
                inherited_windows_sandbox=sess.get("windows_sandbox"),
                extra_configs=args.extra_config,
            ),
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": session_id,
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
        # Strict write order: 1) runs/<run_id>.json  2) registry.json
        atomic_write_json(run_path, run_record)
        if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_INIT_RUN_WRITE") == "1":
            print(f"RUN_ID={run_id}", flush=True)
            os._exit(96)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    sandbox = sess.get("sandbox") or "workspace-write"
    cmd = [
        str(codex_exe),
        "exec",
    ]
    for ad in sess_add_dirs:
        cmd.extend(["--add-dir", ad])
    cmd.extend(
        [
            "resume",
            "--json",
            "-m",
            model,
            "-c",
            f'model_reasoning_effort="{effort}"',
            "-c",
            f'sandbox_mode="{sandbox}"',
            "--output-schema",
            str(REPORT_SCHEMA_PATH),
            "-o",
            str(report_path),
        ]
    )
    if args.skip_git_check or not baseline.get("is_git_repo"):
        cmd.append("--skip-git-repo-check")
    send_windows_sandbox = run_record["windows_sandbox"]
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=send_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([session_id, "-"])

    final_run = execution.execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "turn": final_run["turn"],
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1
