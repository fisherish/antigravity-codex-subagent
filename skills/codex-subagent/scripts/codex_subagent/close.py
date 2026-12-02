"""Archive sessions and safely release managed worktrees."""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from . import codex, processes
from .guards import _check_session_idle_locked, _find_active_runs_on_path_locked
from .processes import (
    CREATE_SUSPENDED,
    WindowsKillOnCloseJob,
    get_handle_creation_time,
    get_process_identity,
    terminate_process_tree,
)
from .registry import _inspect_run_children, reconcile_state_locked
from .settings import canonical_path_key, paths_overlap
from .storage import (
    _new_run_id,
    atomic_write_json,
    get_state_dir,
    now_iso,
    read_run_journal_strict,
    state_lock,
)
from .worktrees import (
    WORKTREE_OWNER_TOKEN_FILENAME,
    _gitdir_file_points_to_worktree,
    _list_worktree_registrations,
    _run_git,
    _verify_relock_target_ownership,
    _worktree_has_initialized_submodules,
    capture_worktree_integrity_snapshot,
    find_registered_worktree_by_gitdir,
    get_dir_identity,
    is_reparse_point,
    is_worktree_locked,
    read_worktree_owner_token,
    resolve_primary_repo_root,
    resolve_worktree_git_dir,
    verify_worktree_integrity,
    verify_worktree_ownership,
)


def _apply_oneshot_close_if_eligible(
    args: argparse.Namespace,
    final_run: dict[str, Any],
    summary: dict[str, Any],
) -> None:
    """
    For `spawn --oneshot`, automatically run the exact `cmd_close --archive-codex`
    state machine (never removing worktrees) ONLY when the turn completed cleanly
    with a valid report whose status is 'done'. On needs_guidance / blocked / error,
    leave the session open so the coordinator can follow up via `send`.
    """
    summary["oneshot_requested"] = True
    if final_run.get("state") != "completed":
        summary["oneshot_closed"] = False
        summary["oneshot_skip_reason"] = f"run_state_{final_run.get('state')}"
        return
    if not final_run.get("report_valid"):
        summary["oneshot_closed"] = False
        summary["oneshot_skip_reason"] = "report_invalid"
        return
    rep = final_run.get("report")
    rep_status = rep.get("status") if isinstance(rep, dict) else None
    if rep_status != "done":
        summary["oneshot_closed"] = False
        summary["oneshot_skip_reason"] = f"report_status_{rep_status or 'unknown'}"
        return

    close_ns = argparse.Namespace(
        state_dir=args.state_dir,
        name=final_run["agent_name"],
        archive_codex=True,
        remove_worktree=False,
        force_remove_worktree=False,
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        close_rc = int(cmd_close(close_ns))
    raw_out = buf.getvalue().strip()
    try:
        close_payload = json.loads(raw_out) if raw_out else {}
    except json.JSONDecodeError:
        close_payload = {"raw_output": raw_out}
    summary["oneshot_closed"] = (close_rc == 0)
    summary["oneshot_close_rc"] = close_rc
    summary["oneshot_close"] = close_payload


def cmd_close(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    want_remove_wt = bool(args.remove_worktree or args.force_remove_worktree)
    force_remove_wt = bool(args.force_remove_worktree)
    _, ctrl_ctime = get_process_identity(os.getpid())

    close_run_id = _new_run_id()
    close_run_path = state_dir / "runs" / f"{close_run_id}.json"

    # Phase 1: Pre-flight validation + exclusive `closing` reservation under lock.
    # Prevents any concurrent `send`/`fork`/`close` from entering during Phases 2-3.
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"].get(args.name)
        if not sess:
            print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
            return 2

        busy_err = _check_session_idle_locked(
            state_dir, sess, reclaim_orphan=False, allow_close_recovery=True
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3

        session_id = sess.get("session_id")
        external_thread_mode = sess.get("external_thread_mode")
        workspace_mode = sess.get("workspace_mode")
        effective_cwd = sess.get("effective_cwd")
        source_repo_cwd = sess.get("source_repo_cwd")
        expected_wt_branch = sess.get("worktree_branch")
        expected_wt_git_dir = sess.get("worktree_git_dir")
        expected_wt_token = sess.get("worktree_token")
        expected_wt_dir_id = sess.get("worktree_dir_id")
        baseline = sess.get("baseline") or {}

        # Pre-flight safety checks BEFORE claiming reservation or doing any external mutation:
        # 1) Unconditionally prioritize any existing `staged_worktree_path` from prior
        #    `close_needs_recovery` runs EVEN IF the original path was externally reused!
        # 2) Verify strict worktree ownership (`worktree_token` / `worktree_git_dir` / `worktree_dir_id`
        #    / exact bidirectional `.git` backlink) so we NEVER delete a foreign directory.
        # 3) Never remove a worktree shared with ANY other non-archived or active peer session/run.
        # 4) Check BOTH uncommitted/untracked AND .gitignore-matched files (`--ignored=matching`).
        unmerged_commits: list[str] = []
        primary_repo_p: Path | None = None
        orig_wt_p: Path | None = Path(effective_cwd) if effective_cwd else None
        wt_p: Path | None = orig_wt_p
        recovering_staged_wt = False
        has_prior_recovery_runs = False
        recovering_missing_gitfile = False
        recovering_unrepaired_staged = False
        unrepaired_origin_p: Path | None = None

        if workspace_mode == "worktree" and orig_wt_p is not None:
            prior_recovery_runs: list[dict[str, Any]] = []
            for rp_prev in (state_dir / "runs").glob("*.json"):
                prev_r = read_run_journal_strict(rp_prev)
                if (
                    isinstance(prev_r, dict)
                    and prev_r.get("agent_name") == args.name
                    and prev_r.get("kind") == "close"
                    and prev_r.get("state") == "close_needs_recovery"
                ):
                    prior_recovery_runs.append(prev_r)

            has_prior_recovery_runs = bool(prior_recovery_runs)

            # Sort newest-first by microsecond `started_at` (then `finished_at`, `run_id`),
            # never relying on 1-second filename + random hex suffix ordering!
            prior_recovery_runs.sort(
                key=lambda r: (
                    str(r.get("started_at") or ""),
                    str(r.get("finished_at") or ""),
                    str(r.get("run_id") or ""),
                ),
                reverse=True,
            )

            prior_staged_candidates: list[Path] = []
            prior_staged_origin_map: dict[str, Path] = {}
            seen_staged_keys: set[str] = set()
            for prev_r in prior_recovery_runs:
                # NEVER harvest `worktree_token`, `worktree_git_dir`, or `worktree_dir_id` from
                # prior `close` records: ownership identity MUST originate strictly from `spawn`/`fork`.
                if prev_r.get("staged_worktree_path"):
                    cand_sp = Path(prev_r["staged_worktree_path"])
                    if cand_sp.is_dir():
                        ck = canonical_path_key(cand_sp)
                        if ck not in seen_staged_keys:
                            seen_staged_keys.add(ck)
                            prior_staged_candidates.append(cand_sp)
                            if prev_r.get("worktree_path"):
                                prior_staged_origin_map[ck] = Path(prev_r["worktree_path"])

            def _matches_owned_worktree_dir(cand_p: Path) -> bool:
                if not expected_wt_token or not cand_p.is_dir() or is_reparse_point(cand_p):
                    return False
                if expected_wt_dir_id is not None and get_dir_identity(cand_p) != expected_wt_dir_id:
                    return False
                if read_worktree_owner_token(cand_p) != expected_wt_token:
                    return False
                if expected_wt_git_dir:
                    actual_gd = resolve_worktree_git_dir(cand_p)
                    if not actual_gd or canonical_path_key(actual_gd) != canonical_path_key(expected_wt_git_dir):
                        return False
                return True

            selected_wt_p: Path | None = None
            # 1) Prioritize any prior staged recovery directory that actually holds this
            #    session's cryptographic ownership token (skipping any reused old staged paths!).
            for cand_sp in prior_staged_candidates:
                if _matches_owned_worktree_dir(cand_sp):
                    selected_wt_p = cand_sp
                    break

            # 2) If none of the staged candidates hold the token, check if `orig_wt_p` itself
            #    still holds the token (so a stale reused staged path never shadows our real worktree).
            if selected_wt_p is None and _matches_owned_worktree_dir(orig_wt_p):
                selected_wt_p = orig_wt_p

            # 3) Next, scan Git's authoritative worktree registry by immutable token/gitdir
            #    (even when stale `prior_staged_candidates` exist!).
            if selected_wt_p is None and (expected_wt_token or expected_wt_git_dir):
                cand_primary: Path | None = None
                if source_repo_cwd and Path(source_repo_cwd).is_dir():
                    cand_primary = resolve_primary_repo_root(Path(source_repo_cwd))
                if cand_primary is None and orig_wt_p.is_dir():
                    cand_primary = resolve_primary_repo_root(orig_wt_p)
                if cand_primary is None:
                    for cand_sp in prior_staged_candidates:
                        cand_primary = resolve_primary_repo_root(cand_sp)
                        if cand_primary is not None:
                            break
                if cand_primary and cand_primary.is_dir():
                    found_wt = find_registered_worktree_by_gitdir(
                        cand_primary, expected_wt_git_dir, expected_token=expected_wt_token
                    )
                    if found_wt is not None:
                        selected_wt_p = found_wt

            # 4) Handle partially-deleted directory (`.git` removed during prior failed remove)
            #    still registered directly to `<expected_wt_git_dir>/gitdir` with matching token & dir_id.
            if selected_wt_p is None and expected_wt_token and has_prior_recovery_runs:
                for cand_sp in [*prior_staged_candidates, orig_wt_p]:
                    if cand_sp.is_dir():
                        ok_broken, _ = _verify_relock_target_ownership(
                            cand_sp,
                            expected_wt_token,
                            expected_wt_git_dir,
                            expected_dir_id=expected_wt_dir_id,
                        )
                        if ok_broken:
                            selected_wt_p = cand_sp
                            break

            # 5) Fallback: if no candidate matched our token, retain newest prior staged path
            #    (if any) or `orig_wt_p` so `verify_worktree_ownership` cleanly refuses (exit 4).
            if selected_wt_p is not None:
                wt_p = selected_wt_p
                recovering_staged_wt = canonical_path_key(wt_p) != canonical_path_key(orig_wt_p)
                unrepaired_origin_p = prior_staged_origin_map.get(canonical_path_key(wt_p))
            elif prior_staged_candidates:
                wt_p = prior_staged_candidates[0]
                recovering_staged_wt = True
                unrepaired_origin_p = prior_staged_origin_map.get(canonical_path_key(wt_p))

        if workspace_mode == "worktree" and wt_p is not None and wt_p.is_dir():
            base_commit = baseline.get("base_commit")
            if base_commit and base_commit != "UNBORN_HEAD" and (wt_p / ".git").exists():
                lp = _run_git(wt_p, ["log", "--oneline", f"{base_commit}..HEAD"])
                if lp.returncode == 0:
                    unmerged_commits = [line for line in lp.stdout.splitlines() if line.strip()]

            if want_remove_wt:
                # Resolve canonical primary repo root FIRST so ownership check and cleanup never depend on another worktree.
                if source_repo_cwd and Path(source_repo_cwd).is_dir():
                    primary_repo_p = resolve_primary_repo_root(Path(source_repo_cwd))
                else:
                    primary_repo_p = resolve_primary_repo_root(wt_p)
                if (
                    (not primary_repo_p or not primary_repo_p.is_dir())
                    and expected_wt_git_dir
                    and Path(expected_wt_git_dir).is_dir()
                    and Path(expected_wt_git_dir).parent.name == "worktrees"
                ):
                    primary_repo_p = resolve_primary_repo_root(Path(expected_wt_git_dir).parent.parent)

                if not primary_repo_p or not primary_repo_p.is_dir():
                    print(
                        json.dumps(
                            {
                                "error": "worktree_primary_repo_missing",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "source_repo_cwd": source_repo_cwd,
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4

                owned_ok, owned_detail = verify_worktree_ownership(
                    primary_repo_p,
                    wt_p,
                    args.name,
                    expected_wt_git_dir,
                    expected_wt_branch,
                    expected_token=expected_wt_token,
                    allow_missing_gitfile=has_prior_recovery_runs,
                    expected_dir_id=expected_wt_dir_id,
                    allow_unrepaired_from_path=unrepaired_origin_p if has_prior_recovery_runs else None,
                )
                if not owned_ok:
                    is_legacy_missing_tok = (
                        owned_detail.get("reason") == "worktree_owner_token_missing_legacy_session"
                    )
                    print(
                        json.dumps(
                            {
                                "error": (
                                    "worktree_identity_unverifiable_legacy_session"
                                    if is_legacy_missing_tok
                                    else "worktree_identity_mismatch"
                                ),
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "detail": owned_detail,
                                "hint": (
                                    "This legacy session predates cryptographic worktree_token "
                                    "ownership tracking. Refusing automatic worktree deletion to "
                                    "prevent deleting a replacement worktree; inspect/remove the "
                                    "directory manually and archive with `close` without --remove-worktree."
                                    if is_legacy_missing_tok
                                    else (
                                        "Refusing to remove directory because it does not match this "
                                        "session's registered Git worktree ownership token (path may "
                                        "have been reused by another worktree). Inspect manually or "
                                        "archive without --remove-worktree."
                                    )
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4
                recovering_missing_gitfile = bool(owned_detail.get("missing_gitfile_partial_delete"))
                recovering_unrepaired_staged = bool(owned_detail.get("unrepaired_staged_recovery"))
                if not expected_wt_git_dir and owned_detail.get("actual_git_dir"):
                    expected_wt_git_dir = owned_detail["actual_git_dir"]

                sharing_peers = []
                for other_name, other_sess in reg["sessions"].items():
                    if other_name == args.name:
                        continue
                    other_paths = [
                        p
                        for p in (other_sess.get("effective_cwd"), other_sess.get("cwd"))
                        if p
                    ]
                    for ad in other_sess.get("add_dirs") or []:
                        if ad:
                            other_paths.append(ad)
                    for wr in other_sess.get("extra_writable_roots") or []:
                        if wr:
                            other_paths.append(wr)
                    if not other_paths:
                        continue
                    if any(paths_overlap(wt_p, p) for p in other_paths) and (
                        not other_sess.get("archived") or other_sess.get("active_run_id") is not None
                    ):
                        sharing_peers.append(
                            {
                                "name": other_name,
                                "status": other_sess.get("status"),
                                "active_run_id": other_sess.get("active_run_id"),
                                "effective_cwd": other_sess.get("effective_cwd") or other_sess.get("cwd"),
                                "add_dirs": list(other_sess.get("add_dirs") or []),
                                "extra_writable_roots": list(other_sess.get("extra_writable_roots") or []),
                            }
                        )
                if sharing_peers:
                    print(
                        json.dumps(
                            {
                                "error": "worktree_shared_by_other_sessions",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "sharing_sessions": sharing_peers,
                                "hint": (
                                    "Refusing to remove worktree still referenced by other active or "
                                    "unarchived sessions. Close those sessions first, or archive this "
                                    "session without --remove-worktree."
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4

                active_runs_on_wt = _find_active_runs_on_path_locked(
                    state_dir, wt_p, exclude_agent=args.name
                )
                if active_runs_on_wt:
                    print(
                        json.dumps(
                            {
                                "error": "worktree_in_use_by_active_runs",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "active_runs": active_runs_on_wt,
                                "hint": (
                                    "Refusing to remove worktree while active runs (such as code reviews) "
                                    "are still using it. Wait for those runs to finish or archive this "
                                    "session without --remove-worktree."
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 3

                if recovering_missing_gitfile:
                    if not force_remove_wt:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_partially_deleted_gitfile_missing",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "worktree_git_dir": expected_wt_git_dir,
                                    "hint": (
                                        "Worktree ownership is verified via its Git admin record, "
                                        "but `.git` inside the directory was removed by an earlier "
                                        "partial deletion so cleanliness cannot be verified. Inspect "
                                        "any leftover files first, then re-run with "
                                        "--force-remove-worktree to finish cleanup or run `close` "
                                        "without --remove-worktree."
                                    ),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4
                else:
                    st_p = _run_git(wt_p, ["status", "--porcelain", "--ignored=matching"])
                    if st_p.returncode != 0:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_status_check_failed",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "stderr": (st_p.stderr or st_p.stdout).strip(),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4
                    all_lines = [line for line in st_p.stdout.splitlines() if line.strip()]
                    ignored_lines = [line for line in all_lines if line.startswith("!! ")]
                    dirty_lines = [line for line in all_lines if not line.startswith("!! ")]
                    if (dirty_lines or ignored_lines) and not force_remove_wt:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_has_uncommitted_or_ignored_files",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "dirty_files": dirty_lines,
                                    "ignored_files": ignored_lines,
                                    "unmerged_commits_on_branch": unmerged_commits,
                                    "hint": (
                                        "Refusing to remove worktree containing uncommitted, untracked, "
                                        "or gitignored files. Inspect/copy outputs first, run `close` "
                                        "without --remove-worktree to keep the directory, or explicitly "
                                        "pass --force-remove-worktree to discard all files inside it."
                                    ),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4

        close_run: dict[str, Any] = {
            "run_id": close_run_id,
            "kind": "close",
            "schema_kind": "close",
            "agent_name": args.name,
            "turn": 0,
            "state": "closing",
            "phase": "reserved",
            "external_mutations_started": False,
            "want_remove_worktree": want_remove_wt,
            "worktree_path": str(wt_p) if (workspace_mode == "worktree" and wt_p is not None) else None,
            "staged_worktree_path": str(wt_p) if recovering_staged_wt and wt_p is not None else None,
            "worktree_git_dir": expected_wt_git_dir,
            "worktree_token": expected_wt_token,
            "worktree_unlock_attempted": False,
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "tracked_children": [],
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "error_reason": None,
        }
        atomic_write_json(close_run_path, close_run)
        reconcile_state_locked(state_dir)

    def _update_close_run(**updates: Any) -> None:
        close_run.update(updates)
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            reconcile_state_locked(state_dir)

    def _refresh_close_children_locked_view() -> tuple[str, list[dict[str, Any]], str | None]:
        st, live, err = _inspect_run_children(close_run)
        close_run["tracked_children"] = live
        if live:
            close_run["child_pid"] = live[0]["pid"]
            close_run["child_ctime"] = live[0].get("ctime")
            close_run["child_liveness_status"] = st
            close_run["child_liveness_error"] = err
            close_run["orphan_child_alive"] = True
        else:
            close_run["child_pid"] = None
            close_run["child_ctime"] = None
            close_run["child_liveness_status"] = "dead"
            close_run["child_liveness_error"] = None
            close_run["orphan_child_alive"] = False
        return (st, live, err)

    def _run_tracked_close_subproc(
        cmd: list[str], cwd: Path | None, timeout_s: int, phase: str
    ) -> tuple[int, str, str]:
        """
        Run a close external command inside a Job Object while appending its PID/ctime
        to `tracked_children` (never overwriting any prior unkilled child).
        """
        job = WindowsKillOnCloseJob()
        c_pid: int | None = None
        c_ctime: int | None = None
        try:
            popen_kwargs: dict[str, Any] = {
                "cwd": str(cwd) if cwd else None,
                "stdout": subprocess.PIPE,
                "stderr": subprocess.PIPE,
                "text": True,
                "encoding": "utf-8",
                "errors": "replace",
            }
            launch_suspended = os.name == "nt"
            if launch_suspended:
                popen_kwargs["creationflags"] = (
                    subprocess.CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED
                )
            else:
                popen_kwargs["start_new_session"] = True
                group_token = uuid.uuid4().hex
                popen_kwargs["env"] = {**os.environ, "CODEX_SUBAGENT_GROUP_TOKEN": group_token}
            proc = subprocess.Popen(cmd, **popen_kwargs)
            resumed_ok = not launch_suspended
            try:
                job.assign(proc)
                c_pid = proc.pid
                c_ctime = get_handle_creation_time(proc)
                if c_ctime is None:
                    _, c_ctime = get_process_identity(proc.pid)

                entry = {"pid": c_pid, "ctime": c_ctime, "phase": phase}
                if not launch_suspended:
                    entry["group_token"] = group_token
                existing = list(close_run.get("tracked_children") or [])
                existing.append(entry)
                close_run["tracked_children"] = existing
                close_run["phase"] = phase
                close_run["child_pid"] = existing[0]["pid"]
                close_run["child_ctime"] = existing[0].get("ctime")
                close_run["job_object_assigned"] = job.assigned
                with state_lock(state_dir):
                    atomic_write_json(close_run_path, close_run)
                    reconcile_state_locked(state_dir)

                if launch_suspended:
                    resumed_ok = processes._resume_suspended_process(proc.pid)
                    if not resumed_ok:
                        raise RuntimeError(f"failed to resume suspended close child pid={proc.pid}")
            except BaseException:
                if launch_suspended and not resumed_ok:
                    with contextlib.suppress(Exception):
                        proc.kill()
                        proc.wait(timeout=3)
                raise

            try:
                stdout_s, stderr_s = proc.communicate(timeout=timeout_s)
                return (proc.returncode, stdout_s, stderr_s)
            except subprocess.TimeoutExpired:
                if os.environ.get("CODEX_AGENT_TEST_SIMULATE_KILL_FAIL") != "1":
                    terminate_process_tree(c_pid, c_ctime, owned_group=os.name != "nt")
                    with contextlib.suppress(Exception):
                        proc.communicate(timeout=3)
                raise
        finally:
            job.close()
            _refresh_close_children_locked_view()
            with state_lock(state_dir):
                atomic_write_json(close_run_path, close_run)
                reconcile_state_locked(state_dir)

    def _finalize_close_error(state: str, reason: str, **extra: Any) -> None:
        # Never release lock or claim `failed`/`done` if ANY tracked child subprocess is not dead!
        st, live, err = _refresh_close_children_locked_view()
        if live:
            state = "termination_failed"
            extra["rollback_complete"] = False
            extra["tracked_children"] = live
            extra["orphan_child_alive"] = True
            extra["child_liveness_status"] = st
            extra["child_liveness_error"] = err
        close_run["state"] = state
        close_run["finished_at"] = None if live else now_iso()
        close_run["error_reason"] = reason
        close_run.update(extra)
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            reconcile_state_locked(state_dir)

    def _rollback_codex_archive() -> tuple[bool, str | None]:
        nonlocal codex_archived_by_this_run
        # If `codex archive` was attempted and interrupted (e.g. KeyboardInterrupt inside
        # child cleanup) before setting `codex_archived_by_this_run`, verify actual disk state
        # so we never skip unarchive and falsely claim `rollback_complete=True`!
        if (
            codex_archive_attempted
            and not codex_pre_archived
            and not codex_archived_by_this_run
            and session_id
            and codex._is_codex_session_already_archived(session_id)
        ):
            codex_archived_by_this_run = True
        if not (codex_archived_by_this_run and session_id):
            return (False, None)
        if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_UNARCHIVE") == "1":
            return (False, "simulated_codex_unarchive_failure")
        try:
            codex_exe_rb = codex.resolve_codex_binary(state_dir)
            rc_u, out_u, err_u = _run_tracked_close_subproc(
                [str(codex_exe_rb), "unarchive", session_id],
                cwd=None,
                timeout_s=20,
                phase="rollback_codex_unarchive",
            )
            if rc_u == 0:
                _update_close_run(codex_archived=False)
                return (True, None)
            return (False, (err_u or out_u).strip())
        except Exception as exc:
            return (False, f"{type(exc).__name__}: {exc}")

    codex_archived = False
    codex_archived_by_this_run = False
    codex_already_archived = False
    codex_archive_attempted = False
    codex_archive_skipped_reason: str | None = None
    codex_pre_archived = False
    worktree_removed = False
    worktree_unlock_attempted = False
    worktree_remove_attempted = False
    pre_wt_snapshot: dict[str, Any] | None = None
    staged_wt_p: Path | None = None
    worktree_quarantined = False
    worktree_quarantined_via_os_rename = False
    close_committed_completed = False

    try:
        delay_ms = int(os.environ.get("CODEX_AGENT_TEST_CLOSE_DELAY_MS") or "0")
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)

        # Phase 2: Reversible external op (`codex archive`) BEFORE irreversible worktree removal.
        # Protect external threads attached in-place (`external_thread_mode == "resume"`) from
        # accidental archival unless --force-archive-external is explicitly passed.
        if (
            args.archive_codex
            and session_id
            and external_thread_mode == "resume"
            and not getattr(args, "force_archive_external", False)
        ):
            codex_archive_skipped_reason = "external_resume_thread_protected"
        elif args.archive_codex and session_id:
            codex_pre_archived = codex._is_codex_session_already_archived(session_id)
            codex_archive_attempted = True
            _update_close_run(external_mutations_started=True, phase="archiving_codex")
            if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_ARCHIVE") == "1":
                _finalize_close_error("failed", "simulated_codex_archive_failure")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": session_id,
                            "detail": "simulated_codex_archive_failure",
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            try:
                codex_exe = codex.resolve_codex_binary(state_dir)
                rc_a, out_a, err_a = _run_tracked_close_subproc(
                    [str(codex_exe), "archive", session_id],
                    cwd=None,
                    timeout_s=20,
                    phase="archiving_codex",
                )
            except Exception as exc:
                detail = f"{type(exc).__name__}: {exc}"
                _finalize_close_error("close_needs_recovery", f"codex_archive_exception: {detail}")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": session_id,
                            "detail": detail,
                            "session_status": close_run["state"],
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            if rc_a != 0:
                if codex._is_codex_session_already_archived(session_id):
                    # Idempotent recovery: session is already confirmed in `<CODEX_HOME>/archived_sessions`
                    codex_archived = True
                    codex_already_archived = True
                    _update_close_run(codex_archived=True, codex_already_archived=True)
                else:
                    detail = (err_a or out_a).strip()
                    _finalize_close_error("failed", f"codex_archive_failed({rc_a}): {detail}")
                    print(
                        json.dumps(
                            {
                                "error": "codex_archive_failed",
                                "agent_name": args.name,
                                "session_id": session_id,
                                "returncode": rc_a,
                                "detail": detail,
                                "archived_in_registry": False,
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 1
            else:
                codex_archived = True
                codex_archived_by_this_run = True
                _update_close_run(codex_archived=True)

        # Phase 3: Remove worktree if requested.
        # - For normal (non-force) removal, eliminate the check-to-remove TOCTOU window for
        #   writers targeting the original `<wt_p>` path by atomically moving via
        #   `git worktree move <wt_p> <staged_wt_p>` on the same filesystem: once moved,
        #   `<wt_p>` no longer exists at its original path so external processes writing along
        #   `<wt_p>` cannot inject new ignored/dirty files into the quarantined directory.
        #   (Note: `git worktree list` still lists `<staged_wt_p>` and ACLs are unchanged.)
        #   We then run `_is_snapshot_clean(staged_wt_p)` on the quarantined directory;
        #   if ANY dirty/untracked/ignored file snuck in before the move, we move it right back
        #   to `<wt_p>`, re-lock, roll back `codex archive`, and abort (exit 4) with ZERO loss.
        # - Only after the quarantined directory passes `_is_snapshot_clean` do we invoke
        #   `git worktree remove <staged_wt_p>`.
        # - Never clear `staged_worktree_path` while ANY tracked child (including `git worktree move`)
        #   is still alive or unknown!
        staged_wt_p = None
        worktree_quarantined = False
        worktree_quarantined_via_os_rename = False

        if want_remove_wt and workspace_mode == "worktree" and wt_p is not None and primary_repo_p is not None:
            def _is_snapshot_clean(snap: dict[str, Any]) -> bool:
                return (
                    bool(snap.get("ok"))
                    and not snap.get("status_entries")
                    and not snap.get("others_meta")
                    and not snap.get("deleted_files")
                    and not snap.get("modified_tracked_meta")
                )

            def _restore_quarantined_worktree() -> tuple[bool, str | None]:
                nonlocal worktree_quarantined_via_os_rename
                if staged_wt_p is None or not staged_wt_p.exists():
                    return (True, None)
                if wt_p.exists():
                    return (False, f"original_worktree_path_recreated:{wt_p}")
                if worktree_quarantined_via_os_rename:
                    # Renamed atomically on same filesystem without modifying Git metadata;
                    # rename straight back preserving any lock, dirty files, or submodules untouched.
                    try:
                        os.rename(staged_wt_p, wt_p)
                        ok_rn = wt_p.is_dir() and not staged_wt_p.exists()
                        if ok_rn:
                            worktree_quarantined_via_os_rename = False
                            _update_close_run(staged_worktree_path=None)
                            return (True, None)
                        return (False, "os_rename_restore_incomplete")
                    except OSError as exc:
                        return (False, f"os_rename_restore_failed: {exc}")
                try:
                    # Use `-f -f` so locked worktrees (including any swapped foreign worktree!)
                    # move back cleanly with their exact original Git lock preserved untouched.
                    rc_rs, out_rs, err_rs = _run_tracked_close_subproc(
                        ["git", "worktree", "move", "-f", "-f", str(staged_wt_p), str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="rollback_worktree_restore",
                    )
                    ok_rs = rc_rs == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if ok_rs:
                        _update_close_run(staged_worktree_path=None)
                        return (True, None)
                    rs_err_text = (err_rs or out_rs).strip()
                    rs_err_lower = rs_err_text.lower()
                    if (
                        ("submodule" in rs_err_lower or "子模块" in rs_err_lower)
                        and staged_wt_p.is_dir()
                        and not wt_p.exists()
                    ):
                        os.rename(staged_wt_p, wt_p)
                        rc_rp, out_rp, err_rp = _run_tracked_close_subproc(
                            ["git", "worktree", "repair", str(wt_p)],
                            cwd=primary_repo_p,
                            timeout_s=20,
                            phase="rollback_worktree_restore_repair",
                        )
                        if rc_rp == 0 and wt_p.is_dir() and not staged_wt_p.exists():
                            _update_close_run(staged_worktree_path=None)
                            return (True, None)
                        return (
                            False,
                            (err_rp or out_rp).strip() or f"git_worktree_restore_repair_failed({rc_rp})",
                        )
                    return (False, rs_err_text or f"git_worktree_move_restore_failed({rc_rs})")
                except Exception as exc:
                    return (False, f"{type(exc).__name__}: {exc}")

            def _relock_worktree_path(target_wt: Path) -> tuple[bool, str | None]:
                if not target_wt.exists():
                    return (False, "worktree_path_missing")
                own_ok, own_err = _verify_relock_target_ownership(
                    target_wt,
                    expected_wt_token,
                    expected_wt_git_dir,
                    expected_dir_id=expected_wt_dir_id,
                    repo_cwd=primary_repo_p,
                )
                if not own_ok:
                    return (False, own_err or "refused_relock_worktree_owner_mismatch")
                if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_RELOCK") == "1":
                    return (False, "simulated_worktree_relock_failure")
                if is_worktree_locked(primary_repo_p, target_wt) is True:
                    return (True, None)
                try:
                    rc_lk, out_lk, err_lk = _run_tracked_close_subproc(
                        [
                            "git",
                            "worktree",
                            "lock",
                            "--reason",
                            f"codex-subagent:{args.name}",
                            str(target_wt),
                        ],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="rollback_worktree_relock",
                    )
                    if rc_lk == 0 or (is_worktree_locked(primary_repo_p, target_wt) is True):
                        return (True, None)
                    return (False, (err_lk or out_lk).strip())
                except Exception as exc:
                    return (False, f"{type(exc).__name__}: {exc}")

            def _abort_dirty_before_remove(snap: dict[str, Any], phase_label: str) -> int:
                restored_d = True
                restore_err_d: str | None = None
                if worktree_quarantined:
                    restored_d, restore_err_d = _restore_quarantined_worktree()

                lock_target_d = (wt_p if restored_d else staged_wt_p) if worktree_quarantined else wt_p
                relocked_d = False
                relock_err_d: str | None = None
                if lock_target_d is not None and lock_target_d.exists():
                    if worktree_unlock_attempted:
                        relocked_d, relock_err_d = _relock_worktree_path(lock_target_d)
                    else:
                        relocked_d = is_worktree_locked(primary_repo_p, lock_target_d) is True

                rolled_back_d, rollback_err_d = _rollback_codex_archive()
                _, live_d, _ = _refresh_close_children_locked_view()
                staged_still_present = staged_wt_p is not None and staged_wt_p.exists()
                rb_complete_d = (
                    (not live_d)
                    and (not worktree_quarantined or restored_d)
                    and (not staged_still_present)
                    and (not codex_already_archived)
                    and (not codex_archived_by_this_run or rolled_back_d)
                    and (not worktree_unlock_attempted or relocked_d)
                )
                if live_d:
                    err_state_d = "termination_failed"
                elif rb_complete_d:
                    err_state_d = "failed"
                else:
                    err_state_d = "close_needs_recovery"

                st_entries = snap.get("status_entries") or []
                ignored_d = [line for line in st_entries if line.startswith("!! ")]
                dirty_d = [line for line in st_entries if not line.startswith("!! ")]
                others_d = [item[0] for item in (snap.get("others_meta") or [])]
                err_code_d = (
                    "worktree_status_check_failed"
                    if not snap.get("ok")
                    else "worktree_has_uncommitted_or_ignored_files"
                )
                _finalize_close_error(
                    err_state_d,
                    f"{err_code_d} ({phase_label})",
                    rollback_complete=rb_complete_d,
                    worktree_restored=restored_d,
                    worktree_restore_error=restore_err_d,
                    worktree_relocked=relocked_d,
                    worktree_relock_error=relock_err_d,
                    codex_archive_rolled_back=rolled_back_d,
                    codex_rollback_error=rollback_err_d,
                )
                print(
                    json.dumps(
                        {
                            "error": err_code_d,
                            "detected_at_phase": phase_label,
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "dirty_files": dirty_d,
                            "ignored_files": ignored_d,
                            "others_files": others_d,
                            "snapshot_error": snap.get("error"),
                            "unmerged_commits_on_branch": unmerged_commits,
                            "rollback_complete": close_run.get("rollback_complete", False),
                            "session_status": close_run["state"],
                            "worktree_restored": restored_d,
                            "worktree_restore_error": restore_err_d,
                            "worktree_relocked": relocked_d,
                            "worktree_relock_error": relock_err_d,
                            "codex_archive_rolled_back": rolled_back_d,
                            "codex_rollback_error": rollback_err_d,
                            "archived_in_registry": False,
                            "hint": (
                                "Refusing to remove worktree because uncommitted, untracked, "
                                "or gitignored files were detected immediately before removal "
                                "(or worktree state could not be verified). Inspect/copy outputs first, "
                                "run `close` without --remove-worktree to keep the directory, or "
                                "explicitly pass --force-remove-worktree to discard all files inside it."
                            ),
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 4

            def _abort_identity_mismatch_before_remove(
                owned_detail: dict[str, Any], phase_label: str
            ) -> int:
                # If a foreign replacement worktree was moved into `staged_wt_p`, move it right back
                # to `wt_p` so we never delete or strand someone else's worktree. Do NOT stamp our
                # session's lock onto a foreign worktree.
                restored_m = True
                restore_err_m: str | None = None
                if worktree_quarantined:
                    restored_m, restore_err_m = _restore_quarantined_worktree()

                rolled_back_m, rollback_err_m = _rollback_codex_archive()
                _, live_m, _ = _refresh_close_children_locked_view()
                err_state_m = "termination_failed" if live_m else "close_needs_recovery"
                keep_sp_m = (
                    str(staged_wt_p)
                    if (staged_wt_p is not None and (live_m or staged_wt_p.exists()))
                    else None
                )
                _finalize_close_error(
                    err_state_m,
                    f"worktree_identity_mismatch ({phase_label})",
                    rollback_complete=False,
                    staged_worktree_path=keep_sp_m,
                    worktree_restored=restored_m,
                    worktree_restore_error=restore_err_m,
                    worktree_identity_detail=owned_detail,
                    codex_archive_rolled_back=rolled_back_m,
                    codex_rollback_error=rollback_err_m,
                )
                print(
                    json.dumps(
                        {
                            "error": "worktree_identity_mismatch",
                            "detected_at_phase": phase_label,
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "detail": owned_detail,
                            "worktree_restored": restored_m,
                            "worktree_restore_error": restore_err_m,
                            "rollback_complete": False,
                            "session_status": close_run["state"],
                            "codex_archive_rolled_back": rolled_back_m,
                            "codex_rollback_error": rollback_err_m,
                            "archived_in_registry": False,
                            "hint": (
                                "Refusing to remove directory because post-unlock/post-quarantine "
                                "ownership re-verification failed (the worktree may have been swapped "
                                "after unlocking). Inspect manually or archive without --remove-worktree."
                            ),
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 4

            pre_owned_ok, pre_owned_detail = verify_worktree_ownership(
                primary_repo_p,
                wt_p,
                args.name,
                expected_wt_git_dir,
                expected_wt_branch,
                expected_token=expected_wt_token,
                allow_missing_gitfile=bool(has_prior_recovery_runs and force_remove_wt),
                expected_dir_id=expected_wt_dir_id,
                allow_unrepaired_from_path=unrepaired_origin_p if has_prior_recovery_runs else None,
            )
            if not pre_owned_ok:
                return _abort_identity_mismatch_before_remove(
                    pre_owned_detail, "pre_move_ownership_recheck"
                )
            recovering_missing_gitfile = bool(pre_owned_detail.get("missing_gitfile_partial_delete"))
            recovering_unrepaired_staged = bool(pre_owned_detail.get("unrepaired_staged_recovery"))

            pre_wt_snapshot = capture_worktree_integrity_snapshot(primary_repo_p, wt_p)
            if (
                not force_remove_wt
                and not recovering_unrepaired_staged
                and not _is_snapshot_clean(pre_wt_snapshot)
            ):
                return _abort_dirty_before_remove(pre_wt_snapshot, "pre_remove_recheck")

            _update_close_run(external_mutations_started=True, phase="removing_worktree")
            rm_ok = False
            rm_detail = ""
            try:
                if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_REMOVE") == "1":
                    rm_ok = False
                    rm_detail = "simulated_worktree_remove_failure"
                elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_AFTER_UNLOCK") == "1":
                    # Real unlock succeeds on disk, then timeout happens before normal return
                    worktree_unlock_attempted = True
                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                    _run_tracked_close_subproc(
                        ["git", "worktree", "unlock", str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="unlocking_worktree",
                    )
                    raise subprocess.TimeoutExpired(
                        cmd=["git", "worktree", "unlock", str(wt_p)],
                        timeout=20,
                    )
                elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_WORKTREE_REMOVE") == "1":
                    worktree_unlock_attempted = True
                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                    _run_tracked_close_subproc(
                        ["git", "worktree", "unlock", str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="unlocking_worktree",
                    )
                    worktree_remove_attempted = True
                    if os.environ.get("CODEX_AGENT_TEST_SIMULATE_LIVE_REMOVE_CHILD") == "1":
                        # Spawn a real lingering child via `_run_tracked_close_subproc` that times out in 1s
                        # while `CODEX_AGENT_DISABLE_JOB_OBJECT=1` + `CODEX_AGENT_TEST_SIMULATE_KILL_FAIL=1`
                        # keeps it alive in OS!
                        _run_tracked_close_subproc(
                            [sys.executable, "-c", "import time; time.sleep(20)"],
                            cwd=primary_repo_p,
                            timeout_s=1,
                            phase="removing_worktree",
                        )
                    raise subprocess.TimeoutExpired(
                        cmd=["git", "worktree", "remove", str(wt_p)],
                        timeout=20,
                    )
                else:
                    # Unified MOVE-FIRST quarantine pipeline for ALL removal paths (normal,
                    # `recovering_staged_wt`, AND `--force-remove-worktree`):
                    # 1) Move to a fresh `.codex-closing-<close_run_id>` via `git worktree move -f -f`
                    #    WITHOUT unlocking first — detaches from the previously known path while
                    #    preserving any lock (including any swapped foreign worktree's lock) untouched!
                    # 2) Re-verify cryptographic `worktree_token` ownership on the quarantined directory.
                    #    If mismatched, move back via `-f -f` (preserving foreign lock!) and abort (exit 4).
                    # 3) For non-force removal, re-verify cleanliness on the quarantined directory (still locked).
                    # 4) ONLY THEN unlock `staged_wt_p`, perform a final token check, and invoke `git worktree remove`.
                    staged_wt_p = wt_p.parent / f".codex-closing-{close_run_id}"
                    _update_close_run(
                        staged_worktree_path=str(staged_wt_p),
                        phase="quarantining_worktree",
                    )
                    if recovering_missing_gitfile and force_remove_wt and expected_wt_git_dir:
                        # Partially-deleted worktree missing `.git` (verified via `<expected_wt_git_dir>`
                        # token + exact `.git` backlink + NTFS directory identity): atomically
                        # quarantine via `os.rename`, verify identical directory object and no
                        # reparse point or foreign `.git`, exclusively create `<staged_wt_p>/.git`,
                        # run `git worktree repair`, re-verify ownership, and remove ONLY `<staged_wt_p>`.
                        try:
                            os.rename(wt_p, staged_wt_p)
                        except OSError as rn_exc:
                            rm_ok = False
                            rm_detail = f"partial_delete_quarantine_rename_failed: {rn_exc}"
                        else:
                            worktree_quarantined = True
                            worktree_quarantined_via_os_rename = True
                            gd_p = Path(expected_wt_git_dir)
                            marker_p = gd_p / WORKTREE_OWNER_TOKEN_FILENAME
                            try:
                                tok_match = (
                                    marker_p.is_file()
                                    and marker_p.read_text(encoding="utf-8", errors="replace").strip()
                                    == expected_wt_token
                                )
                            except OSError:
                                tok_match = False
                            dir_id_ok = (
                                expected_wt_dir_id is not None
                                and get_dir_identity(staged_wt_p) == expected_wt_dir_id
                            )
                            if (
                                is_reparse_point(staged_wt_p)
                                or not dir_id_ok
                                or (staged_wt_p / ".git").exists()
                                or not tok_match
                                or not _gitdir_file_points_to_worktree(gd_p, wt_p)
                            ):
                                return _abort_identity_mismatch_before_remove(
                                    {
                                        "reason": "partial_delete_quarantine_identity_mismatch",
                                        "staged_has_gitfile": (staged_wt_p / ".git").exists(),
                                        "dir_id_matched": dir_id_ok,
                                        "token_matched": tok_match,
                                        "worktree_path": str(staged_wt_p),
                                    },
                                    "post_partial_quarantine_ownership_recheck",
                                )
                            gitfile_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
                            fd_gf = os.open(str(staged_wt_p / ".git"), gitfile_flags, 0o600)
                            try:
                                os.write(
                                    fd_gf,
                                    f"gitdir: {gd_p.resolve().as_posix()}\n".encode("utf-8"),
                                )
                            finally:
                                os.close(fd_gf)
                            rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                ["git", "worktree", "repair", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="repairing_quarantined_worktree",
                            )
                            if _gitdir_file_points_to_worktree(gd_p, staged_wt_p):
                                worktree_quarantined_via_os_rename = False
                            if rc_rep != 0:
                                rm_ok = False
                                rm_detail = (
                                    (err_rep or out_rep).strip()
                                    or f"git_worktree_repair_failed({rc_rep})"
                                )
                            else:
                                final_p_ok, final_p_detail = verify_worktree_ownership(
                                    primary_repo_p,
                                    staged_wt_p,
                                    args.name,
                                    expected_wt_git_dir,
                                    expected_wt_branch,
                                    expected_token=expected_wt_token,
                                    expected_dir_id=expected_wt_dir_id,
                                )
                                if not final_p_ok:
                                    return _abort_identity_mismatch_before_remove(
                                        final_p_detail,
                                        "pre_partial_force_remove_final_ownership_recheck",
                                    )
                                worktree_remove_attempted = True
                                rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                    ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)],
                                    cwd=primary_repo_p,
                                    timeout_s=20,
                                    phase="removing_worktree",
                                )
                                rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                rm_detail = (
                                    "worktree_directory_still_exists_after_git_remove"
                                    if (rc_rm == 0 and staged_wt_p.exists())
                                    else (err_rm or out_rm).strip()
                                )
                    elif recovering_unrepaired_staged and unrepaired_origin_p is not None:
                        # Recovery after a crash between atomic `os.rename` and `git worktree repair`:
                        # atomically move to fresh `staged_wt_p`, verify token/dir_id/old-backlink,
                        # repair Git registration to `staged_wt_p`, re-verify ownership (and cleanliness
                        # for non-force), and remove ONLY `staged_wt_p`.
                        try:
                            os.rename(wt_p, staged_wt_p)
                        except OSError as rn_exc:
                            rm_ok = False
                            rm_detail = f"unrepaired_staged_quarantine_rename_failed: {rn_exc}"
                        else:
                            worktree_quarantined = True
                            worktree_quarantined_via_os_rename = True
                            ur_gd = resolve_worktree_git_dir(staged_wt_p) if (staged_wt_p / ".git").exists() else None
                            ur_tok = read_worktree_owner_token(staged_wt_p) if (staged_wt_p / ".git").exists() else None
                            ur_dir_ok = (
                                expected_wt_dir_id is None
                                or get_dir_identity(staged_wt_p) == expected_wt_dir_id
                            )
                            ur_gd_ok = bool(ur_gd) and (
                                not expected_wt_git_dir
                                or canonical_path_key(ur_gd) == canonical_path_key(expected_wt_git_dir)
                            )
                            ur_ptr_ok = bool(ur_gd) and _gitdir_file_points_to_worktree(
                                Path(ur_gd), unrepaired_origin_p
                            )
                            if (
                                is_reparse_point(staged_wt_p)
                                or not expected_wt_token
                                or ur_tok != expected_wt_token
                                or not ur_dir_ok
                                or not ur_gd_ok
                                or not ur_ptr_ok
                            ):
                                return _abort_identity_mismatch_before_remove(
                                    {
                                        "reason": "unrepaired_staged_post_quarantine_mismatch",
                                        "dir_id_matched": ur_dir_ok,
                                        "git_dir_matched": ur_gd_ok,
                                        "gitdir_pointer_matched": ur_ptr_ok,
                                        "worktree_path": str(staged_wt_p),
                                    },
                                    "post_unrepaired_quarantine_ownership_recheck",
                                )
                            rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                ["git", "worktree", "repair", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="repairing_quarantined_worktree",
                            )
                            if ur_gd and _gitdir_file_points_to_worktree(Path(ur_gd), staged_wt_p):
                                worktree_quarantined_via_os_rename = False
                            if rc_rep != 0:
                                rm_ok = False
                                rm_detail = (
                                    (err_rep or out_rep).strip()
                                    or f"git_worktree_repair_failed({rc_rep})"
                                )
                            else:
                                ur_owned_ok, ur_owned_detail = verify_worktree_ownership(
                                    primary_repo_p,
                                    staged_wt_p,
                                    args.name,
                                    expected_wt_git_dir,
                                    expected_wt_branch,
                                    expected_token=expected_wt_token,
                                    expected_dir_id=expected_wt_dir_id,
                                )
                                if not ur_owned_ok:
                                    return _abort_identity_mismatch_before_remove(
                                        ur_owned_detail,
                                        "pre_unrepaired_remove_ownership_recheck",
                                    )
                                quarantine_snap = capture_worktree_integrity_snapshot(
                                    primary_repo_p, staged_wt_p
                                )
                                if not force_remove_wt and not _is_snapshot_clean(quarantine_snap):
                                    return _abort_dirty_before_remove(
                                        quarantine_snap, "post_quarantine_recheck"
                                    )
                                pre_wt_snapshot = quarantine_snap
                                worktree_remove_attempted = True
                                if force_remove_wt:
                                    rm_args_ur = ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)]
                                else:
                                    worktree_unlock_attempted = True
                                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                                    _run_tracked_close_subproc(
                                        ["git", "worktree", "unlock", str(staged_wt_p)],
                                        cwd=primary_repo_p,
                                        timeout_s=20,
                                        phase="unlocking_worktree",
                                    )
                                    rm_args_ur = ["git", "worktree", "remove", str(staged_wt_p)]
                                rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                    rm_args_ur,
                                    cwd=primary_repo_p,
                                    timeout_s=20,
                                    phase="removing_worktree",
                                )
                                rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                rm_detail = (
                                    "worktree_directory_still_exists_after_git_remove"
                                    if (rc_rm == 0 and staged_wt_p.exists())
                                    else (err_rm or out_rm).strip()
                                )
                    else:
                        rc_mv, out_mv, err_mv = _run_tracked_close_subproc(
                            ["git", "worktree", "move", "-f", "-f", str(wt_p), str(staged_wt_p)],
                            cwd=primary_repo_p,
                            timeout_s=20,
                            phase="quarantining_worktree",
                        )
                        if rc_mv != 0 or not staged_wt_p.is_dir() or wt_p.exists():
                            mv_err_text = (err_mv or out_mv).strip()
                            mv_err_lower = mv_err_text.lower()
                            is_submodule_move_refusal = (
                                force_remove_wt
                                and rc_mv != 0
                                and not staged_wt_p.exists()
                                and wt_p.is_dir()
                                and (
                                    "submodule" in mv_err_lower
                                    or "子模块" in mv_err_lower
                                    or (rc_mv == 128 and _worktree_has_initialized_submodules(wt_p))
                                )
                            )
                            if is_submodule_move_refusal:
                                # Git forbids `git worktree move` on initialized-submodule worktrees.
                                # Quarantine FIRST via atomic same-filesystem `os.rename(wt_p, staged_wt_p)`,
                                # verify cryptographic token + dir_id + gitdir + exact `.git` backlink +
                                # single registration ON `staged_wt_p` BEFORE modifying any Git metadata,
                                # then `git worktree repair <staged_wt_p>` and `git worktree remove -f -f`.
                                try:
                                    os.rename(wt_p, staged_wt_p)
                                except OSError as rn_exc:
                                    rm_ok = False
                                    rm_detail = f"submodule_quarantine_rename_failed: {rn_exc}"
                                else:
                                    worktree_quarantined = True
                                    worktree_quarantined_via_os_rename = True
                                    sub_actual_gd = (
                                        resolve_worktree_git_dir(staged_wt_p)
                                        if (staged_wt_p / ".git").exists()
                                        else None
                                    )
                                    sub_actual_tok = (
                                        read_worktree_owner_token(staged_wt_p)
                                        if (staged_wt_p / ".git").exists()
                                        else None
                                    )
                                    sub_dir_ok = (
                                        expected_wt_dir_id is None
                                        or get_dir_identity(staged_wt_p) == expected_wt_dir_id
                                    )
                                    sub_gd_ok = bool(sub_actual_gd) and (
                                        not expected_wt_git_dir
                                        or canonical_path_key(sub_actual_gd)
                                        == canonical_path_key(expected_wt_git_dir)
                                    )
                                    sub_ptr_ok = bool(sub_actual_gd) and _gitdir_file_points_to_worktree(
                                        Path(sub_actual_gd), wt_p
                                    )
                                    all_sub_regs = _list_worktree_registrations(primary_repo_p)
                                    wt_k_sub = canonical_path_key(wt_p)
                                    sub_reg_matches = (
                                        [it for it in all_sub_regs if canonical_path_key(it["path"]) == wt_k_sub]
                                        if all_sub_regs is not None
                                        else []
                                    )
                                    sub_reg_ok = len(sub_reg_matches) == 1
                                    if (
                                        is_reparse_point(staged_wt_p)
                                        or not sub_dir_ok
                                        or not expected_wt_token
                                        or sub_actual_tok != expected_wt_token
                                        or not sub_gd_ok
                                        or not sub_ptr_ok
                                        or not sub_reg_ok
                                    ):
                                        return _abort_identity_mismatch_before_remove(
                                            {
                                                "reason": "submodule_post_quarantine_owner_mismatch",
                                                "expected_token_present": bool(expected_wt_token),
                                                "actual_token_present": sub_actual_tok is not None,
                                                "dir_id_matched": sub_dir_ok,
                                                "git_dir_matched": sub_gd_ok,
                                                "gitdir_pointer_matched": sub_ptr_ok,
                                                "registered_at_orig_path": sub_reg_ok,
                                                "worktree_path": str(staged_wt_p),
                                            },
                                            "post_submodule_quarantine_ownership_recheck",
                                        )
                                    rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                        ["git", "worktree", "repair", str(staged_wt_p)],
                                        cwd=primary_repo_p,
                                        timeout_s=20,
                                        phase="repairing_quarantined_submodule_worktree",
                                    )
                                    if sub_actual_gd and _gitdir_file_points_to_worktree(
                                        Path(sub_actual_gd), staged_wt_p
                                    ):
                                        worktree_quarantined_via_os_rename = False
                                    if rc_rep != 0:
                                        rm_ok = False
                                        rm_detail = (
                                            (err_rep or out_rep).strip()
                                            or f"git_worktree_repair_failed({rc_rep})"
                                        )
                                    else:
                                        sub_owned_ok, sub_owned_detail = verify_worktree_ownership(
                                            primary_repo_p,
                                            staged_wt_p,
                                            args.name,
                                            expected_wt_git_dir,
                                            expected_wt_branch,
                                            expected_token=expected_wt_token,
                                            expected_dir_id=expected_wt_dir_id,
                                        )
                                        if not sub_owned_ok:
                                            return _abort_identity_mismatch_before_remove(
                                                sub_owned_detail,
                                                "pre_submodule_force_remove_ownership_recheck",
                                            )
                                        worktree_remove_attempted = True
                                        rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                            ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)],
                                            cwd=primary_repo_p,
                                            timeout_s=20,
                                            phase="removing_submodule_worktree",
                                        )
                                        rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                        rm_detail = (
                                            "worktree_directory_still_exists_after_git_remove"
                                            if (rc_rm == 0 and staged_wt_p.exists())
                                            else (err_rm or out_rm).strip()
                                        )
                            else:
                                rm_ok = False
                                rm_detail = mv_err_text or f"git_worktree_move_failed({rc_mv})"
                        else:
                            worktree_quarantined = True
                            post_owned_ok, post_owned_detail = verify_worktree_ownership(
                                primary_repo_p,
                                staged_wt_p,
                                args.name,
                                expected_wt_git_dir,
                                expected_wt_branch,
                                expected_token=expected_wt_token,
                                expected_dir_id=expected_wt_dir_id,
                            )
                            if not post_owned_ok:
                                return _abort_identity_mismatch_before_remove(
                                    post_owned_detail, "post_quarantine_ownership_recheck"
                                )

                            quarantine_snap = capture_worktree_integrity_snapshot(
                                primary_repo_p, staged_wt_p
                            )
                            if not force_remove_wt and not _is_snapshot_clean(quarantine_snap):
                                return _abort_dirty_before_remove(
                                    quarantine_snap, "post_quarantine_recheck"
                                )
                            pre_wt_snapshot = quarantine_snap

                            worktree_unlock_attempted = True
                            _update_close_run(
                                worktree_unlock_attempted=True, phase="unlocking_worktree"
                            )
                            _run_tracked_close_subproc(
                                ["git", "worktree", "unlock", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="unlocking_worktree",
                            )

                            final_owned_ok, final_owned_detail = verify_worktree_ownership(
                                primary_repo_p,
                                staged_wt_p,
                                args.name,
                                expected_wt_git_dir,
                                expected_wt_branch,
                                expected_token=expected_wt_token,
                                expected_dir_id=expected_wt_dir_id,
                            )
                            if not final_owned_ok:
                                return _abort_identity_mismatch_before_remove(
                                    final_owned_detail, "pre_remove_final_ownership_recheck"
                                )

                            worktree_remove_attempted = True
                            rm_args = ["git", "worktree", "remove"]
                            if force_remove_wt:
                                rm_args.append("--force")
                            rm_args.append(str(staged_wt_p))
                            rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                rm_args,
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="removing_worktree",
                            )
                            rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                            rm_detail = (
                                "worktree_directory_still_exists_after_git_remove"
                                if (rc_rm == 0 and staged_wt_p.exists())
                                else (err_rm or out_rm).strip()
                            )
            except Exception as exc:
                rm_ok = False
                rm_detail = f"{type(exc).__name__}: {exc}"

            if not rm_ok:
                _, live_before_rb, _ = _refresh_close_children_locked_view()
                relocked = False
                relock_err: str | None = None
                wt_restored = not worktree_quarantined
                wt_restore_err: str | None = None
                rolled_back_codex = False
                rollback_err: str | None = None
                active_check_p: Path | None = (
                    staged_wt_p
                    if worktree_quarantined
                    else (
                        staged_wt_p
                        if (staged_wt_p is not None and staged_wt_p.exists())
                        else wt_p
                    )
                )
                wt_exists = bool(active_check_p is not None and active_check_p.exists())
                wt_intact = False
                wt_integrity_detail: dict[str, Any] = {"reason": "skipped_live_child"}
                lock_target_p: Path | None = active_check_p

                if live_before_rb:
                    # A close child process (unlock/move/remove) is STILL running or unknown!
                    # Refuse to claim rollback_complete; preserve all tracked_children and stay locked!
                    rollback_complete = False
                    final_err_state = "termination_failed"
                else:
                    # If we quarantined via atomic `os.rename` and failed BEFORE running
                    # `git worktree repair` or `remove`, rename straight back FIRST so Git
                    # registration at `wt_p` matches for `verify_worktree_integrity`!
                    if (
                        worktree_quarantined
                        and worktree_quarantined_via_os_rename
                        and not worktree_remove_attempted
                        and staged_wt_p is not None
                        and staged_wt_p.exists()
                        and not wt_p.exists()
                    ):
                        wt_restored, wt_restore_err = _restore_quarantined_worktree()
                        if wt_restored:
                            active_check_p = wt_p

                    if active_check_p is not None and active_check_p.exists():
                        wt_intact, wt_integrity_detail = verify_worktree_integrity(
                            primary_repo_p, active_check_p, pre_wt_snapshot
                        )
                    else:
                        wt_intact = False
                        wt_integrity_detail = {"ok": False, "error": "worktree_directory_missing"}

                    if (
                        worktree_quarantined
                        and not wt_restored
                        and staged_wt_p is not None
                        and staged_wt_p.exists()
                    ):
                        if wt_intact and not wt_p.exists():
                            wt_restored, wt_restore_err = _restore_quarantined_worktree()
                        else:
                            wt_restored = False
                            wt_restore_err = (
                                f"original_worktree_path_recreated:{wt_p}"
                                if (wt_intact and wt_p.exists())
                                else "skipped_restore_worktree_not_intact"
                            )

                    # NEVER fall back to `wt_p` when our worktree was quarantined and NOT restored:
                    # `wt_p` may now hold a foreign replacement worktree! Always target OUR worktree.
                    if worktree_quarantined:
                        lock_target_p = wt_p if wt_restored else staged_wt_p
                    elif staged_wt_p is not None and staged_wt_p.exists():
                        lock_target_p = staged_wt_p
                    else:
                        lock_target_p = wt_p
                    wt_exists = bool(lock_target_p is not None and lock_target_p.exists())

                    if worktree_unlock_attempted and lock_target_p is not None and lock_target_p.exists():
                        relocked, relock_err = _relock_worktree_path(lock_target_p)

                    rolled_back_codex, rollback_err = _rollback_codex_archive()

                    _, live_after_rb, _ = _refresh_close_children_locked_view()
                    need_codex_rb = codex_archived_by_this_run
                    need_wt_rb = worktree_unlock_attempted
                    staged_still_present = staged_wt_p is not None and staged_wt_p.exists()
                    rollback_complete = (
                        (not live_after_rb)
                        and wt_intact
                        and (not worktree_quarantined or wt_restored)
                        and (not staged_still_present)
                        and (not codex_already_archived)
                        and (not need_codex_rb or rolled_back_codex)
                        and (not need_wt_rb or relocked)
                    )
                    if live_after_rb:
                        final_err_state = "termination_failed"
                    elif rollback_complete:
                        final_err_state = "failed"
                    else:
                        final_err_state = "close_needs_recovery"

                # NEVER clear staged_worktree_path while ANY tracked child (e.g., `git worktree move`)
                # is still alive/unknown! Only clear it once all tracked children are confirmed dead,
                # `staged_wt_p` does not exist on disk, AND the worktree is confirmed at `wt_p`.
                _, live_for_staged, _ = _refresh_close_children_locked_view()
                if staged_wt_p is None:
                    keep_staged_path = close_run.get("staged_worktree_path")
                elif live_for_staged or staged_wt_p.exists() or not wt_p.is_dir():
                    keep_staged_path = str(staged_wt_p)
                else:
                    keep_staged_path = None

                relocked_path_str = (
                    str(lock_target_p) if (relocked and lock_target_p is not None) else None
                )
                _finalize_close_error(
                    final_err_state,
                    f"worktree_remove_failed: {rm_detail}",
                    rollback_complete=rollback_complete,
                    staged_worktree_path=keep_staged_path,
                    worktree_restored=wt_restored,
                    worktree_restore_error=wt_restore_err,
                    worktree_relocked=relocked,
                    worktree_relocked_path=relocked_path_str,
                    worktree_relock_error=relock_err,
                    worktree_exists=wt_exists,
                    worktree_intact=wt_intact,
                    worktree_integrity_detail=wt_integrity_detail,
                    worktree_remove_attempted=worktree_remove_attempted,
                    codex_archive_rolled_back=rolled_back_codex,
                    codex_rollback_error=rollback_err,
                )
                print(
                    json.dumps(
                        {
                            "error": "worktree_remove_failed",
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "staged_worktree_path": close_run.get("staged_worktree_path"),
                            "primary_repo_cwd": str(primary_repo_p),
                            "detail": rm_detail,
                            "rollback_complete": close_run.get("rollback_complete", False),
                            "session_status": close_run["state"],
                            "tracked_children": close_run.get("tracked_children", []),
                            "worktree_restored": wt_restored,
                            "worktree_restore_error": wt_restore_err,
                            "worktree_relocked": relocked,
                            "worktree_relocked_path": relocked_path_str,
                            "worktree_relock_error": relock_err,
                            "worktree_exists": wt_exists,
                            "worktree_intact": wt_intact,
                            "worktree_integrity_detail": wt_integrity_detail,
                            "codex_archive_rolled_back": rolled_back_codex,
                            "codex_rollback_error": rollback_err,
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1
            if staged_wt_p is not None and not staged_wt_p.exists():
                _update_close_run(staged_worktree_path=None)
            elif (
                staged_wt_p is None
                and close_run.get("staged_worktree_path")
                and not Path(close_run["staged_worktree_path"]).exists()
            ):
                _update_close_run(staged_worktree_path=None)
            worktree_removed = True

        # Phase 4: All external operations succeeded -> durably commit close_run=completed FIRST,
        # BEFORE superseding any prior `close_needs_recovery` runs or reconciling registry.json!
        # Once committed, `close_committed_completed=True` keeps this close record immutable even
        # if an interrupt hits during supersession/reconciliation.
        close_run["state"] = "completed"
        close_run["phase"] = "completed"
        close_run["finished_at"] = now_iso()
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            close_committed_completed = True
            if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_CLOSE_COMPLETE_WRITE") == "1":
                print(f"CLOSE_RUN_ID={close_run_id}", flush=True)
                os._exit(98)
            reconcile_state_locked(state_dir)
    except BaseException as exc:
        if close_committed_completed:
            # Close has already been durably committed as `completed`; NEVER overwrite it
            # with a failure/recovery state!
            raise
        _, live_ex, _ = _refresh_close_children_locked_view()
        if live_ex:
            _finalize_close_error(
                "termination_failed",
                f"unexpected_close_interrupt_with_live_child: {type(exc).__name__}: {exc}",
            )
            raise
        active_ex_p: Path | None = (
            staged_wt_p
            if worktree_quarantined
            else (
                staged_wt_p
                if (staged_wt_p is not None and staged_wt_p.exists())
                else wt_p
            )
        )
        restored_ex = not worktree_quarantined
        if (
            worktree_quarantined
            and worktree_quarantined_via_os_rename
            and not worktree_remove_attempted
            and staged_wt_p is not None
            and staged_wt_p.exists()
            and wt_p is not None
            and not wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                os.rename(staged_wt_p, wt_p)
                restored_ex = wt_p.is_dir() and not staged_wt_p.exists()
                if restored_ex:
                    worktree_quarantined_via_os_rename = False
                    close_run["staged_worktree_path"] = None
                    active_ex_p = wt_p

        if want_remove_wt and primary_repo_p is not None and pre_wt_snapshot is not None:
            if active_ex_p is not None and active_ex_p.exists():
                wt_intact_ex, wt_integrity_ex = verify_worktree_integrity(
                    primary_repo_p, active_ex_p, pre_wt_snapshot
                )
            else:
                wt_intact_ex = False
                wt_integrity_ex = {"ok": False, "error": "worktree_directory_missing"}
        else:
            wt_intact_ex = not worktree_remove_attempted
            wt_integrity_ex = None

        if (
            worktree_quarantined
            and not restored_ex
            and staged_wt_p is not None
            and staged_wt_p.exists()
            and wt_p is not None
            and primary_repo_p is not None
            and wt_intact_ex
            and not wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                if worktree_quarantined_via_os_rename:
                    os.rename(staged_wt_p, wt_p)
                    restored_ex = wt_p.is_dir() and not staged_wt_p.exists()
                    if restored_ex:
                        worktree_quarantined_via_os_rename = False
                        close_run["staged_worktree_path"] = None
                else:
                    mv_ex = _run_git(
                        primary_repo_p, ["worktree", "move", "-f", "-f", str(staged_wt_p), str(wt_p)]
                    )
                    restored_ex = mv_ex.returncode == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if not restored_ex:
                        mv_ex_low = (mv_ex.stderr or mv_ex.stdout or "").lower()
                        if (
                            ("submodule" in mv_ex_low or "子模块" in mv_ex_low)
                            and staged_wt_p.is_dir()
                            and not wt_p.exists()
                        ):
                            os.rename(staged_wt_p, wt_p)
                            rp_ex = _run_git(primary_repo_p, ["worktree", "repair", str(wt_p)])
                            restored_ex = rp_ex.returncode == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if restored_ex:
                        close_run["staged_worktree_path"] = None

        if worktree_quarantined:
            lock_ex_p = wt_p if restored_ex else staged_wt_p
        elif staged_wt_p is not None and staged_wt_p.exists():
            lock_ex_p = staged_wt_p
        else:
            lock_ex_p = wt_p
        relocked_ex = False
        if (
            worktree_unlock_attempted
            and lock_ex_p is not None
            and lock_ex_p.exists()
            and primary_repo_p is not None
        ):
            own_ex_ok, _ = _verify_relock_target_ownership(
                lock_ex_p,
                expected_wt_token,
                expected_wt_git_dir,
                expected_dir_id=expected_wt_dir_id,
                repo_cwd=primary_repo_p,
            )
            if own_ex_ok:
                if is_worktree_locked(primary_repo_p, lock_ex_p) is True:
                    relocked_ex = True
                else:
                    with contextlib.suppress(Exception):
                        lk = _run_git(
                            primary_repo_p,
                            ["worktree", "lock", "--reason", f"codex-subagent:{args.name}", str(lock_ex_p)],
                        )
                        relocked_ex = lk.returncode == 0
        rb_ok, _ = _rollback_codex_archive()
        _, live_after_ex, _ = _refresh_close_children_locked_view()
        staged_still_ex = staged_wt_p is not None and staged_wt_p.exists()
        rb_complete = (
            (not live_after_ex)
            and wt_intact_ex
            and (not worktree_quarantined or restored_ex)
            and (not staged_still_ex)
            and (not codex_already_archived)
            and (not codex_archived_by_this_run or rb_ok)
            and (not worktree_unlock_attempted or relocked_ex)
        )
        _finalize_close_error(
            "termination_failed"
            if live_after_ex
            else (
                "failed"
                if (not close_run.get("external_mutations_started") or rb_complete)
                else "close_needs_recovery"
            ),
            f"unexpected_close_interrupt: {type(exc).__name__}: {exc}",
            rollback_complete=rb_complete,
            worktree_restored=restored_ex,
            worktree_relocked=relocked_ex,
            worktree_relocked_path=(
                str(lock_ex_p) if (relocked_ex and lock_ex_p is not None) else None
            ),
            worktree_intact=wt_intact_ex,
            worktree_integrity_detail=wt_integrity_ex,
        )
        raise

    close_receipt: dict[str, Any] = {
        "agent_name": args.name,
        "close_run_id": close_run_id,
        "status": "archived",
        "session_id": session_id,
        "codex_archived": codex_archived,
        "worktree_removed": worktree_removed,
        "worktree_force_used": force_remove_wt,
        "primary_repo_cwd": str(primary_repo_p) if primary_repo_p else None,
        "unmerged_commits_on_branch": unmerged_commits,
    }
    if codex_archive_skipped_reason:
        close_receipt["codex_archive_skipped_reason"] = codex_archive_skipped_reason
    print(json.dumps(close_receipt, ensure_ascii=False, indent=2))
    return 0
