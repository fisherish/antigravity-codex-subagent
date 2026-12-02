"""Validate and reserve a session close under the registry lock."""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .close_journal import CloseJournal
from .guards import _check_session_idle_locked, _find_active_runs_on_path_locked
from .processes import get_process_identity
from .registry import reconcile_state_locked
from .settings import canonical_path_key, paths_overlap
from .storage import _new_run_id, atomic_write_json, now_iso, read_run_journal_strict, state_lock
from .worktrees import (
    _run_git,
    _verify_relock_target_ownership,
    find_registered_worktree_by_gitdir,
    get_dir_identity,
    is_reparse_point,
    read_worktree_owner_token,
    resolve_primary_repo_root,
    resolve_worktree_git_dir,
    verify_worktree_ownership,
)


@dataclass(frozen=True)
class CloseReservation:
    journal: CloseJournal
    session_id: str | None
    external_thread_mode: str | None
    workspace_mode: str | None
    wt_p: Path | None
    primary_repo_p: Path | None
    expected_wt_token: str | None
    expected_wt_git_dir: str | None
    expected_wt_dir_id: list[int] | None
    expected_wt_branch: str | None
    has_prior_recovery_runs: bool
    unrepaired_origin_p: Path | None
    unmerged_commits: list[str]
    want_remove_wt: bool
    force_remove_wt: bool


@dataclass(frozen=True)
class _WorktreeLocation:
    path: Path
    staged: bool
    has_recovery_runs: bool
    unrepaired_origin: Path | None


def _locate_worktree(
    state_dir: Path,
    agent_name: str,
    orig_wt_p: Path,
    source_repo_cwd: str | None,
    expected_wt_token: str | None,
    expected_wt_git_dir: str | None,
    expected_wt_dir_id: list[int] | None,
) -> _WorktreeLocation:
    """Locate the owned directory after an interrupted move or partial removal."""
    prior_recovery_runs: list[dict[str, Any]] = []
    for rp_prev in (state_dir / "runs").glob("*.json"):
        prev_r = read_run_journal_strict(rp_prev)
        if (
            isinstance(prev_r, dict)
            and prev_r.get("agent_name") == agent_name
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
        key = canonical_path_key(selected_wt_p)
        return _WorktreeLocation(
            selected_wt_p, key != canonical_path_key(orig_wt_p), has_prior_recovery_runs,
            prior_staged_origin_map.get(key),
        )
    if prior_staged_candidates:
        path = prior_staged_candidates[0]
        return _WorktreeLocation(
            path, True, has_prior_recovery_runs, prior_staged_origin_map.get(canonical_path_key(path)),
        )
    return _WorktreeLocation(orig_wt_p, False, has_prior_recovery_runs, None)


def _sharing_sessions(
    sessions: dict[str, Any], agent_name: str, wt_p: Path,
) -> list[dict[str, Any]]:
    sharing_peers = []
    for other_name, other_sess in sessions.items():
        if other_name == agent_name:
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
    return sharing_peers


def reserve_close(args: argparse.Namespace, state_dir: Path) -> CloseReservation | int:
    """Record the exclusive close reservation or emit the existing CLI rejection."""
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
        unrepaired_origin_p: Path | None = None

        if workspace_mode == "worktree" and orig_wt_p is not None:
            location = _locate_worktree(
                state_dir, args.name, orig_wt_p, source_repo_cwd,
                expected_wt_token, expected_wt_git_dir, expected_wt_dir_id,
            )
            wt_p = location.path
            recovering_staged_wt = location.staged
            has_prior_recovery_runs = location.has_recovery_runs
            unrepaired_origin_p = location.unrepaired_origin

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
                if not expected_wt_git_dir and owned_detail.get("actual_git_dir"):
                    expected_wt_git_dir = owned_detail["actual_git_dir"]

                sharing_peers = _sharing_sessions(reg["sessions"], args.name, wt_p)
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

    return CloseReservation(
        journal=CloseJournal(state_dir, close_run_path, close_run),
        session_id=session_id,
        external_thread_mode=external_thread_mode,
        workspace_mode=workspace_mode,
        wt_p=wt_p,
        primary_repo_p=primary_repo_p,
        expected_wt_token=expected_wt_token,
        expected_wt_git_dir=expected_wt_git_dir,
        expected_wt_dir_id=expected_wt_dir_id,
        expected_wt_branch=expected_wt_branch,
        has_prior_recovery_runs=has_prior_recovery_runs,
        unrepaired_origin_p=unrepaired_origin_p,
        unmerged_commits=unmerged_commits,
        want_remove_wt=want_remove_wt,
        force_remove_wt=force_remove_wt,
    )
