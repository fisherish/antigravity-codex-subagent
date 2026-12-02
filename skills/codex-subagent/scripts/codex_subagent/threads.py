"""Fork sessions and adopt external Codex threads."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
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
    _check_thread_id_idle_locked,
    _find_closing_worktree_conflict_locked,
    _find_worktree_target_conflict_locked,
)
from .processes import get_process_identity
from .registry import reconcile_state_locked
from .reports import build_exec_contract_prompt
from .settings import (
    DEFAULT_EFFORT,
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


_EXTERNAL_THREAD_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
VALID_ADOPT_MODES = ("fork", "resume")


def _parse_external_thread_ref(raw: str) -> str:
    """Parse a Codex thread URI (`codex://threads/<uuid>`) or raw UUID into a normalized lowercase UUID."""
    s = str(raw or "").strip()
    if s.lower().startswith("codex://threads/"):
        s = s[len("codex://threads/") :]
    s = s.strip().rstrip("/")
    if not _EXTERNAL_THREAD_UUID_RE.match(s):
        raise ValueError(
            f"Invalid Codex thread reference {raw!r}. Expected UUID or 'codex://threads/<uuid>'."
        )
    return s.lower()


def _find_local_codex_rollout(thread_id: str) -> tuple[Path | None, dict[str, Any], bool]:
    """Locate a local Codex rollout file under CODEX_HOME/sessions (or archived_sessions).

    Returns ``(rollout_path, session_meta_dict, is_archived)``.
    """
    codex_home = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    tid_low = thread_id.lower()

    def _search(root: Path) -> Path | None:
        if not root.is_dir():
            return None
        matches: list[Path] = []
        for p in root.rglob(f"*{tid_low}.jsonl"):
            if p.is_file():
                matches.append(p)
        if not matches:
            # Case-insensitive fallback if filename had uppercase hex
            for p in root.rglob("*.jsonl"):
                if p.is_file() and p.name.lower().endswith(f"{tid_low}.jsonl"):
                    matches.append(p)
                    break
        if not matches:
            return None
        matches.sort(key=lambda x: x.stat().st_mtime, reverse=True)
        return matches[0]

    def _read_meta(p: Path) -> dict[str, Any]:
        meta: dict[str, Any] = {}
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                first_line = f.readline().strip()
            if first_line:
                obj = json.loads(first_line)
                pl = obj.get("payload") if isinstance(obj, dict) else None
                if isinstance(pl, dict):
                    for k in ("id", "cwd", "originator", "source", "cli_version", "model_provider"):
                        if pl.get(k) is not None:
                            meta[k] = pl.get(k)
        except Exception:
            pass
        return meta

    active_match = _search(codex_home / "sessions")
    if active_match is not None:
        return active_match, _read_meta(active_match), False
    archived_match = _search(codex_home / "archived_sessions")
    if archived_match is not None:
        return archived_match, _read_meta(archived_match), True
    return None, {}, False


def _read_optional_prompt_arg(args: argparse.Namespace) -> str | None:
    if getattr(args, "prompt_file", None):
        return Path(args.prompt_file).read_text(encoding="utf-8")
    if getattr(args, "prompt", None) is not None:
        if args.prompt == "-":
            return sys.stdin.read()
        return str(args.prompt)
    return None


def _resolve_external_thread_source(
    raw_thread: str,
    *,
    skip_rollout_check: bool = False,
) -> tuple[str | None, dict[str, Any], dict[str, Any] | None]:
    """Parse and optionally verify an external Codex thread reference.

    Returns ``(thread_id, meta, error_payload)``.
    """
    try:
        thread_id = _parse_external_thread_ref(raw_thread)
    except ValueError as exc:
        return None, {}, {"error": "invalid_thread_ref", "detail": str(exc)}

    rollout_path, meta, is_archived = _find_local_codex_rollout(thread_id)
    if rollout_path is not None:
        meta["rollout_path"] = str(rollout_path)
    if not skip_rollout_check:
        if is_archived:
            return (
                None,
                meta,
                {
                    "error": "external_thread_archived",
                    "thread_id": thread_id,
                    "detail": (
                        f"Codex thread '{thread_id}' is currently archived under archived_sessions. "
                        "Run `codex unarchive <thread_id>` first or pass --skip-rollout-check."
                    ),
                },
            )
        if rollout_path is None:
            return (
                None,
                meta,
                {
                    "error": "external_thread_not_found",
                    "thread_id": thread_id,
                    "detail": (
                        f"Could not locate local rollout file for Codex thread '{thread_id}' under "
                        "CODEX_HOME/sessions. Verify the thread UUID or pass --skip-rollout-check."
                    ),
                },
            )
    return thread_id, meta, None


def _validate_adopt_options(
    *,
    name: str,
    mode: Any,
    worktree: Any,
    worktree_dir: Any,
    oneshot: Any,
    has_prompt: bool,
    thread_ref: str | None = None,
    diff_max_chars: Any = None,
) -> tuple[str, bool, str | None, dict[str, Any] | None]:
    """Validate adopt mode and option combinations shared by CLI (`cmd_adopt`) and `batch`.

    Returns ``(normalized_mode, use_worktree, normalized_worktree_dir, error_payload_or_none)``.
    """
    name_err = validate_agent_name(name)
    if name_err:
        return "fork", False, None, {"error": name_err}

    norm_mode = str(mode if mode is not None else "fork").strip().lower() or "fork"
    if norm_mode not in VALID_ADOPT_MODES:
        return norm_mode, False, None, {"error": f"invalid adopt mode: {norm_mode!r}"}

    norm_wt_dir = _normalize_worktree_dir(worktree_dir)
    use_worktree = _worktree_requested(worktree, norm_wt_dir)

    if bool(oneshot) and use_worktree:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "oneshot_disallows_worktree",
                "detail": "--oneshot cannot be combined with --worktree/--worktree-dir.",
            },
        )

    if norm_mode == "resume" and use_worktree:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "adopt_resume_disallows_worktree",
                "detail": (
                    "--mode resume attaches to the existing thread in place and cannot create a "
                    "new managed worktree. Use --mode fork (default) with --worktree instead."
                ),
            },
        )

    if norm_mode == "fork" and not has_prompt:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "adopt_fork_requires_prompt",
                "detail": (
                    "--mode fork requires --prompt or --prompt-file to create the forked turn. "
                    "To register an existing thread without sending a turn yet, use --mode resume."
                ),
            },
        )

    if bool(oneshot) and not has_prompt:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "oneshot_requires_prompt",
                "detail": "--oneshot requires --prompt or --prompt-file.",
            },
        )

    if diff_max_chars is not None:
        if isinstance(diff_max_chars, (bool, float)):
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be an integer >= 0"}
        try:
            dmc = int(diff_max_chars)
        except Exception:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be an integer >= 0"}
        if dmc < 0:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be >= 0"}

    if thread_ref is not None:
        try:
            _parse_external_thread_ref(thread_ref)
        except ValueError as exc:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "invalid_thread_ref", "detail": str(exc)}

    return norm_mode, use_worktree, norm_wt_dir, None


def cmd_fork(args: argparse.Namespace) -> int:
    """Fork an idle managed session (or an external Codex thread via --from-thread) into a new named subagent."""
    name_err = validate_agent_name(args.new_name)
    if name_err:
        print(json.dumps({"error": name_err}, ensure_ascii=False))
        return 2

    from_thread_raw = getattr(args, "from_thread", None)
    if bool(args.source_name) == bool(from_thread_raw):
        print(
            json.dumps(
                {
                    "error": "invalid_fork_source",
                    "detail": "Specify exactly one of positional <source_name> or --from-thread <uuid|codex://threads/uuid>.",
                },
                ensure_ascii=False,
            )
        )
        return 2

    ext_thread_id: str | None = None
    ext_meta: dict[str, Any] = {}
    if from_thread_raw:
        ext_thread_id, ext_meta, ext_err = _resolve_external_thread_source(
            from_thread_raw,
            skip_rollout_check=bool(getattr(args, "skip_rollout_check", False)),
        )
        if ext_err:
            print(json.dumps(ext_err, ensure_ascii=False, indent=2))
            return 2

    state_dir = get_state_dir(args.state_dir)
    codex_exe = codex.resolve_codex_binary(state_dir)
    raw_prompt = _read_prompt_arg(args)

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        src: dict[str, Any] | None = None
        if args.source_name:
            src = reg["sessions"].get(args.source_name)
            if not src:
                print(json.dumps({"error": f"source agent not found: {args.source_name}"}, ensure_ascii=False))
                return 2
        target_canon = canonical_agent_key(args.new_name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            print(
                json.dumps(
                    {
                        "error": f"target agent name '{args.new_name}' collides with existing agent '{colliding}'"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        agent_log_dir = state_dir / "logs" / args.new_name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for target agent '{args.new_name}': {agent_log_dir}"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        if src is not None:
            busy_err = _check_session_idle_locked(state_dir, src, reclaim_orphan=False)
            if busy_err:
                print(json.dumps(busy_err, ensure_ascii=False, indent=2))
                return 3

            reg = reconcile_state_locked(state_dir)
            src = reg["sessions"][args.source_name]
            source_sid = src.get("session_id")
            if not source_sid:
                print(json.dumps({"error": f"source agent '{args.source_name}' has no Codex session_id"}, ensure_ascii=False))
                return 2
            raw_base_cwd = args.cwd or src.get("effective_cwd") or src["cwd"]
        else:
            source_sid = str(ext_thread_id)
            busy_err = _check_thread_id_idle_locked(
                state_dir, reg, source_sid, reclaim_orphan=False
            )
            if busy_err:
                print(json.dumps(busy_err, ensure_ascii=False, indent=2))
                return 3
            reg = reconcile_state_locked(state_dir)
            raw_base_cwd = args.cwd or ext_meta.get("cwd")
            if not raw_base_cwd:
                print(
                    json.dumps(
                        {
                            "error": "missing_target_cwd",
                            "detail": "External thread has no recorded cwd; pass --cwd explicitly.",
                        },
                        ensure_ascii=False,
                    )
                )
                return 2

        base_cwd = Path(str(raw_base_cwd)).resolve()
        if not base_cwd.is_dir():
            print(json.dumps({"error": f"target cwd does not exist: {base_cwd}"}, ensure_ascii=False))
            return 2

        worktree_dir = _normalize_worktree_dir(args.worktree_dir)
        use_worktree = _worktree_requested(args.worktree, worktree_dir)
        workspace_mode = "worktree" if use_worktree else "shared"
        worktree_branch = None
        # Anchor worktree cleanup to the canonical primary repo root (NEVER another linked worktree)
        source_repo_cwd = str(resolve_primary_repo_root(base_cwd)) if use_worktree else None
        exec_cwd = base_cwd

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, base_cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3
        fork_extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, base_cwd)
        for wr in fork_extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
                return 3

        if use_worktree:
            planned_wt = compute_worktree_target_path(
                state_dir, args.new_name, custom_dir=worktree_dir
            )
            wt_target_conflict = _find_worktree_target_conflict_locked(
                state_dir, reg, planned_wt
            )
            if wt_target_conflict:
                print(json.dumps(wt_target_conflict, ensure_ascii=False, indent=2))
                return 3
            try:
                exec_cwd, worktree_branch = create_managed_worktree(
                    state_dir, base_cwd, args.new_name, custom_dir=worktree_dir
                )
            except Exception as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 2
            worktree_git_dir, worktree_token = stamp_worktree_owner_token(exec_cwd, args.new_name)
            worktree_dir_id = get_dir_identity(exec_cwd)
        else:
            worktree_git_dir = None
            worktree_token = None
            worktree_dir_id = None

        baseline = capture_workspace_baseline(exec_cwd)
        src_map = src or {}
        model = args.model or src_map.get("model") or DEFAULT_MODEL
        effort = args.effort or src_map.get("effort") or DEFAULT_EFFORT
        role = args.role or src_map.get("role") or "worker"
        turn = 1

        agent_log_dir.mkdir(parents=True, exist_ok=False)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "fork",
            "schema_kind": "exec",
            "agent_name": args.new_name,
            "forked_from": args.source_name or f"thread:{source_sid}",
            "source_session_id": source_sid,
            "adopted_thread_id": ext_thread_id,
            "external_thread_mode": "fork" if ext_thread_id else None,
            "source_originator": ext_meta.get("originator") if ext_thread_id else None,
            "role": role,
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
            "cwd": str(base_cwd),
            "effective_cwd": str(exec_cwd),
            "extra_writable_roots": fork_extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd,
            "sandbox": args.sandbox or src_map.get("sandbox") or "workspace-write",
            "windows_sandbox": _resolve_windows_sandbox(
                args.use_user_config,
                explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
                inherited_windows_sandbox=src_map.get("windows_sandbox"),
                extra_configs=args.extra_config,
            ),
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
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    fork_sandbox = args.sandbox or src_map.get("sandbox") or "workspace-write"
    cmd = [
        str(codex_exe),
        "exec",
        "fork",
        "--json",
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "-c",
        f'sandbox_mode="{fork_sandbox}"',
        "--output-schema",
        str(REPORT_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    fork_windows_sandbox = run_record["windows_sandbox"]
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=fork_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([source_sid, "-"])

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

    summary: dict[str, Any] = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "forked_from": args.source_name or f"thread:{source_sid}",
        "source_session_id": source_sid,
        "session_id": final_run["session_id"],
        "session_id_distinct": bool(final_run["session_id"] and final_run["session_id"] != source_sid),
        "turn": final_run["turn"],
        "state": final_run["state"],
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
    if ext_meta.get("originator"):
        summary["source_originator"] = ext_meta.get("originator")
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def cmd_adopt(args: argparse.Namespace) -> int:
    """Adopt an existing local Codex thread (e.g. from Codex Desktop) as a managed subagent.

    Modes:
      - ``fork`` (default, safe): branches the external thread into a new managed Codex session
        without mutating the original Desktop/CLI thread. Supports ``--worktree``, ``--with-diff``,
        and ``--oneshot``. Requires ``--prompt`` / ``--prompt-file``.
      - ``resume`` (in-place): binds the exact external thread UUID to a managed alias.
        Without ``--prompt``/``--prompt-file``, registers the alias immediately (0 LLM tokens) so
        subsequent ``send``/``fork``/``inspect``/``diff``/``close`` commands manage it directly.
        With a prompt, runs turn 1 immediately via ``codex exec resume``.
    """
    prompt_supplied = bool(getattr(args, "prompt_file", None)) or (
        getattr(args, "prompt", None) is not None
        and (args.prompt == "-" or str(args.prompt).strip() != "")
    )
    mode, use_worktree, worktree_dir, opt_err = _validate_adopt_options(
        name=args.name,
        mode=getattr(args, "mode", None),
        worktree=args.worktree,
        worktree_dir=args.worktree_dir,
        oneshot=getattr(args, "oneshot", False),
        has_prompt=prompt_supplied,
        thread_ref=args.thread,
        diff_max_chars=getattr(args, "diff_max_chars", None),
    )
    if opt_err is not None:
        print(json.dumps(opt_err, ensure_ascii=False))
        return 2

    thread_id, ext_meta, ext_err = _resolve_external_thread_source(
        args.thread,
        skip_rollout_check=bool(getattr(args, "skip_rollout_check", False)),
    )
    if ext_err or not thread_id:
        print(json.dumps(ext_err or {"error": "invalid_thread_ref"}, ensure_ascii=False, indent=2))
        return 2

    raw_prompt = _read_optional_prompt_arg(args)
    has_prompt = raw_prompt is not None and raw_prompt.strip() != ""
    mode, use_worktree, worktree_dir, opt_err = _validate_adopt_options(
        name=args.name,
        mode=mode,
        worktree=args.worktree,
        worktree_dir=worktree_dir,
        oneshot=getattr(args, "oneshot", False),
        has_prompt=has_prompt,
        thread_ref=thread_id,
        diff_max_chars=getattr(args, "diff_max_chars", None),
    )
    if opt_err is not None:
        print(json.dumps(opt_err, ensure_ascii=False))
        return 2

    raw_base_cwd = args.cwd or ext_meta.get("cwd")
    if not raw_base_cwd:
        print(
            json.dumps(
                {
                    "error": "missing_target_cwd",
                    "detail": "External thread has no recorded cwd; pass --cwd explicitly.",
                },
                ensure_ascii=False,
            )
        )
        return 2

    base_cwd = Path(str(raw_base_cwd)).resolve()
    if not base_cwd.is_dir():
        print(json.dumps({"error": f"target cwd does not exist: {base_cwd}"}, ensure_ascii=False))
        return 2

    state_dir = get_state_dir(args.state_dir)
    model = args.model or DEFAULT_MODEL
    effort = args.effort or DEFAULT_EFFORT
    sandbox = args.sandbox or "workspace-write"
    role = args.role or "worker"
    resolved_add_dirs = [str(Path(ad).resolve()) for ad in (args.add_dir or [])]
    extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, base_cwd)
    win_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())
    workspace_mode = "worktree" if use_worktree else "shared"
    worktree_branch = None
    source_repo_cwd = str(resolve_primary_repo_root(base_cwd)) if use_worktree else None
    exec_cwd = base_cwd

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        target_canon = canonical_agent_key(args.name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            print(
                json.dumps(
                    {
                        "error": f"target agent name '{args.name}' collides with existing agent '{colliding}'"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        if mode == "resume":
            dup_owner = next(
                (
                    k
                    for k, s in reg["sessions"].items()
                    if not s.get("archived") and str(s.get("session_id") or "").lower() == thread_id
                ),
                None,
            )
            if dup_owner is not None:
                print(
                    json.dumps(
                        {
                            "error": "external_thread_already_attached",
                            "thread_id": thread_id,
                            "existing_agent": dup_owner,
                            "detail": (
                                f"Codex thread '{thread_id}' is already managed by active agent '{dup_owner}'. "
                                "Use `send` on that agent, `close` it first, or use --mode fork."
                            ),
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 3

        busy_err = _check_thread_id_idle_locked(
            state_dir, reg, thread_id, reclaim_orphan=False
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3
        reg = reconcile_state_locked(state_dir)

        agent_log_dir = state_dir / "logs" / args.name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for target agent '{args.name}': {agent_log_dir}"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, base_cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3
        for ad in resolved_add_dirs:
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(ad))
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3
        for wr in extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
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
                    state_dir, base_cwd, args.name, custom_dir=worktree_dir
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
        agent_log_dir.mkdir(parents=True, exist_ok=False)

        # Registration-only resume adopt (no prompt -> 0 LLM calls, ready for send/fork/inspect/diff)
        if mode == "resume" and not has_prompt:
            ts_now_iso = now_iso()
            run_record: dict[str, Any] = {
                "run_id": run_id,
                "kind": "adopt",
                "schema_kind": "adopt",
                "agent_name": args.name,
                "adopted_thread_id": thread_id,
                "source_session_id": thread_id,
                "external_thread_mode": "resume",
                "source_originator": ext_meta.get("originator"),
                "role": role,
                "turn": 0,
                "state": "completed",
                "started_at": ts_now_iso,
                "finished_at": ts_now_iso,
                "controller_pid": os.getpid(),
                "controller_ctime": ctrl_ctime,
                "child_pid": None,
                "child_ctime": None,
                "job_object_assigned": False,
                "orphan_child_alive": False,
                "cwd": str(base_cwd),
                "effective_cwd": str(exec_cwd),
                "add_dirs": resolved_add_dirs,
                "extra_writable_roots": extra_writable_roots,
                "workspace_mode": workspace_mode,
                "worktree_branch": None,
                "worktree_git_dir": None,
                "worktree_token": None,
                "worktree_dir_id": None,
                "source_repo_cwd": None,
                "sandbox": sandbox,
                "windows_sandbox": win_sandbox,
                "model": model,
                "effort": effort,
                "baseline": baseline,
                "session_id": thread_id,
                "exit_code": 0,
                "tokens_used": 0,
                "token_breakdown": {},
                "report_exists": False,
                "report_valid": True,
                "report": None,
                "error_reason": None,
                "paths": {},
            }
            run_path = state_dir / "runs" / f"{run_id}.json"
            atomic_write_json(run_path, run_record)
            reconcile_state_locked(state_dir)

            print(
                json.dumps(
                    {
                        "run_id": run_id,
                        "agent_name": args.name,
                        "adopt_mode": "resume",
                        "registered_only": True,
                        "adopted_thread_id": thread_id,
                        "session_id": thread_id,
                        "source_originator": ext_meta.get("originator"),
                        "effective_cwd": str(exec_cwd),
                        "model": model,
                        "effort": effort,
                        "sandbox": sandbox,
                        "state": "completed",
                        "hint": (
                            f"External thread registered as '{args.name}'. Use `send {args.name}`, "
                            f"`fork {args.name} --new-name ...`, `inspect {args.name}`, `diff {args.name}`, "
                            f"or `close {args.name}`."
                        ),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        turn = 1
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=str(raw_prompt),
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record = {
            "run_id": run_id,
            "kind": f"adopt_{mode}",
            "schema_kind": "exec",
            "agent_name": args.name,
            "adopted_thread_id": thread_id,
            "source_session_id": thread_id,
            "external_thread_mode": mode,
            "source_originator": ext_meta.get("originator"),
            "role": role,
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
            "cwd": str(base_cwd),
            "effective_cwd": str(exec_cwd),
            "add_dirs": resolved_add_dirs,
            "extra_writable_roots": extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd,
            "sandbox": sandbox,
            "windows_sandbox": win_sandbox,
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": thread_id if mode == "resume" else None,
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
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    codex_exe = codex.resolve_codex_binary(state_dir)
    print(f"RUN_ID={run_id}", flush=True)

    cmd: list[str] = [str(codex_exe), "exec"]
    for ad in resolved_add_dirs:
        cmd.extend(["--add-dir", ad])
    cmd.extend(
        [
            "fork" if mode == "fork" else "resume",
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
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=win_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([thread_id, "-"])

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
        "adopt_mode": mode,
        "adopted_thread_id": thread_id,
        "source_session_id": thread_id,
        "session_id": final_run["session_id"],
        "session_id_distinct": bool(final_run["session_id"] and final_run["session_id"] != thread_id),
        "source_originator": ext_meta.get("originator"),
        "turn": final_run["turn"],
        "state": final_run["state"],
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
