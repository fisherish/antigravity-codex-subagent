"""Check session availability and conflicting worktree operations."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from .processes import inspect_process_state, terminate_process_tree
from .registry import (
    BLOCKING_STATE_PRIORITY,
    _inspect_run_children,
    _sync_run_children_fields,
    reconcile_state_locked,
)
from .settings import paths_overlap
from .storage import atomic_write_json, now_iso, read_run_journal_strict


PENDING_WORKTREE_CLOSE_STATES: tuple[str, ...] = (
    "closing",
    "termination_failed",
    "close_needs_recovery",
)

ACTIVE_RUN_USE_STATES: tuple[str, ...] = ("running", "termination_failed", "closing")


def _find_active_runs_on_path_locked(
    state_dir: Path,
    target_path: Path,
    exclude_agent: str | None = None,
) -> list[dict[str, Any]]:
    """
    Scan ALL runs/*.json (including agent-less runs such as `review_standard` /
    `review_adversarial` where agent_name=None) for active or unterminated runs
    whose `effective_cwd` or `cwd` overlaps `target_path`.
    Caller MUST hold state_lock(state_dir) after reconcile_state_locked().
    """
    blocking: list[dict[str, Any]] = []
    for rp in sorted((state_dir / "runs").glob("*.json")):
        r = read_run_journal_strict(rp)
        if not isinstance(r, dict):
            continue
        rstate = r.get("state")
        if rstate not in ACTIVE_RUN_USE_STATES:
            continue
        r_agent = r.get("agent_name")
        if exclude_agent is not None and r_agent == exclude_agent:
            continue
        run_paths = [p for p in (r.get("effective_cwd"), r.get("cwd")) if p]
        for ad in r.get("add_dirs") or []:
            if ad:
                run_paths.append(ad)
        for wr in r.get("extra_writable_roots") or []:
            if wr:
                run_paths.append(wr)
        if any(paths_overlap(target_path, p) for p in run_paths):
            blocking.append(
                {
                    "run_id": r.get("run_id"),
                    "kind": r.get("kind"),
                    "state": rstate,
                    "agent_name": r_agent,
                    "effective_cwd": r.get("effective_cwd") or r.get("cwd"),
                    "add_dirs": list(r.get("add_dirs") or []),
                    "extra_writable_roots": list(r.get("extra_writable_roots") or []),
                    "controller_pid": r.get("controller_pid"),
                    "child_pid": r.get("child_pid"),
                    "orphan_child_alive": bool(r.get("orphan_child_alive")),
                }
            )
    return blocking


def _find_closing_worktree_conflict_locked(
    state_dir: Path, target_cwd: Path
) -> dict[str, Any] | None:
    """
    Return error dict if ANY `close` run targeting a worktree overlapping `target_cwd`
    is in a non-terminal/unresolved removal state (`closing`, `termination_failed`,
    or `close_needs_recovery`).
    """
    matches: list[dict[str, Any]] = []
    for rp in sorted((state_dir / "runs").glob("*.json")):
        r = read_run_journal_strict(rp)
        if not isinstance(r, dict):
            continue
        rstate = r.get("state")
        if (
            (r.get("kind") == "close" or rstate == "closing")
            and rstate in PENDING_WORKTREE_CLOSE_STATES
            and r.get("want_remove_worktree")
            and (r.get("worktree_path") or r.get("staged_worktree_path"))
        ):
            wt_candidates = [
                p for p in (r.get("worktree_path"), r.get("staged_worktree_path")) if p
            ]
            if any(paths_overlap(p, target_cwd) for p in wt_candidates):
                matches.append(r)

    if not matches:
        return None

    # Report highest-severity blocking state first (`closing` / `termination_failed` before `close_needs_recovery`)
    matches.sort(
        key=lambda r: (
            BLOCKING_STATE_PRIORITY.get(str(r.get("state") or ""), 0),
            str(r.get("started_at") or ""),
            str(r.get("run_id") or ""),
        ),
        reverse=True,
    )
    r = matches[0]
    rstate = str(r.get("state") or "")
    if rstate == "closing":
        err_code = "worktree_currently_closing"
        state_desc = "currently being removed"
    elif rstate == "termination_failed":
        err_code = "worktree_removal_termination_failed"
        state_desc = "locked in 'termination_failed' (a worktree removal subprocess may still be running)"
    else:
        err_code = "worktree_close_needs_recovery"
        state_desc = "locked in 'close_needs_recovery' after an incomplete or damaged worktree removal"

    return {
        "error": err_code,
        "close_state": rstate,
        "message": (
            f"Target directory '{target_cwd}' overlaps worktree '{r['worktree_path']}' "
            f"which is {state_desc} by close run {r['run_id']} for agent '{r.get('agent_name')}'."
        ),
        "closing_agent": r.get("agent_name"),
        "closing_run_id": r["run_id"],
        "worktree_path": r["worktree_path"],
        "tracked_children": r.get("tracked_children") or [],
    }


def _find_worktree_target_conflict_locked(
    state_dir: Path, reg: dict[str, Any], planned_wt_path: Path
) -> dict[str, Any] | None:
    """
    Reject creating a managed worktree inside a closing/pending-removal worktree,
    another active/unarchived session's worktree, or an active run (e.g. review).
    """
    closing_err = _find_closing_worktree_conflict_locked(state_dir, planned_wt_path)
    if closing_err:
        return closing_err
    for other_name, other_sess in reg.get("sessions", {}).items():
        other_cwd = other_sess.get("effective_cwd") or other_sess.get("cwd")
        if not other_cwd:
            continue
        if other_sess.get("workspace_mode") == "worktree" and (
            not other_sess.get("archived") or other_sess.get("active_run_id") is not None
        ):
            if paths_overlap(other_cwd, planned_wt_path):
                return {
                    "error": "worktree_target_overlaps_active_session",
                    "message": (
                        f"Planned worktree path '{planned_wt_path}' overlaps existing worktree "
                        f"'{other_cwd}' owned by agent '{other_name}' (status={other_sess.get('status')})."
                    ),
                    "conflicting_agent": other_name,
                    "conflicting_worktree": other_cwd,
                }
    active_runs = _find_active_runs_on_path_locked(state_dir, planned_wt_path)
    if active_runs:
        return {
            "error": "worktree_target_in_use_by_active_runs",
            "message": (
                f"Planned worktree path '{planned_wt_path}' overlaps active runs "
                f"({', '.join(str(r.get('run_id')) for r in active_runs)})."
            ),
            "active_runs": active_runs,
        }
    return None


def _check_single_blocking_run_locked(
    state_dir: Path,
    sess: dict[str, Any],
    run_path: Path,
    active_run: dict[str, Any],
    reclaim_orphan: bool = False,
    allow_close_recovery: bool = False,
) -> dict[str, Any] | None:
    active_run_id = active_run["run_id"]
    ctrl_pid = active_run.get("controller_pid")
    ctrl_ctime = active_run.get("controller_ctime")
    active_state = active_run.get("state")

    if active_state == "close_needs_recovery":
        if allow_close_recovery:
            return None
        return {
            "error": "session_close_needs_recovery",
            "message": (
                f"Agent '{sess['name']}' is in 'close_needs_recovery' state "
                f"(run_id={active_run_id}, reason={active_run.get('error_reason')}). "
                "Refusing send/fork until close state is inspected and recovered."
            ),
            "active_run_id": active_run_id,
            "error_reason": active_run.get("error_reason"),
        }

    if active_state in ("running", "closing"):
        ctrl_status, _, ctrl_err = inspect_process_state(ctrl_pid, ctrl_ctime)
    else:
        ctrl_status, ctrl_err = ("dead", None)

    child_status, live_children, child_err = _inspect_run_children(active_run)
    primary_child = live_children[0] if live_children else None
    child_pid = primary_child["pid"] if primary_child else active_run.get("child_pid")
    child_ctime = primary_child.get("ctime") if primary_child else active_run.get("child_ctime")

    if ctrl_status == "alive":
        if active_state == "closing":
            return {
                "error": "session_closing",
                "message": (
                    f"Agent '{sess['name']}' is currently being closed "
                    f"(run_id={active_run_id}, controller_pid={ctrl_pid}). "
                    "Wait for close to finish before operating on this session."
                ),
                "active_run_id": active_run_id,
                "controller_pid": ctrl_pid,
                "child_pid": child_pid,
                "orphan_child_alive": False,
            }
        return {
            "error": "session_busy",
            "message": (
                f"Agent '{sess['name']}' is currently running (run_id={active_run_id}, "
                f"controller_pid={ctrl_pid}, child_pid={child_pid}). "
                "Wait for the active turn to finish before calling send."
            ),
            "active_run_id": active_run_id,
            "controller_pid": ctrl_pid,
            "child_pid": child_pid,
            "orphan_child_alive": False,
        }

    if ctrl_status == "unknown":
        return {
            "error": "controller_liveness_unknown",
            "message": (
                f"Cannot verify whether controller (pid={ctrl_pid}) for agent '{sess['name']}' "
                f"has exited ({ctrl_err}). Refusing concurrent re-entry (fail-closed)."
            ),
            "active_run_id": active_run_id,
            "controller_pid": ctrl_pid,
            "child_pid": child_pid,
            "liveness_error": ctrl_err,
            "orphan_child_alive": child_status != "dead",
        }

    if child_status != "dead":
        if reclaim_orphan:
            for item in live_children:
                ip, ic = item["pid"], item.get("ctime")
                if os.name == "nt" and ic is None:
                    return {
                        "error": "orphan_reclaim_failed",
                        "reason": "missing_child_creation_time",
                        "message": (
                            f"Refusing to terminate PID {ip} for agent '{sess['name']}': "
                            "recorded child_ctime is null, so PID identity cannot be verified."
                        ),
                        "active_run_id": active_run_id,
                        "child_pid": ip,
                        "child_liveness_status": item.get("liveness"),
                        "orphan_child_alive": True,
                    }
                if not terminate_process_tree(ip, ic, group_token=item.get("group_token")):
                    post_status, _, post_err = inspect_process_state(ip, ic)
                    return {
                        "error": "orphan_reclaim_failed",
                        "message": (
                            f"Failed to confirm termination of orphaned process (pid={ip}, "
                            f"liveness={post_status}, detail={post_err}) for agent '{sess['name']}'."
                        ),
                        "active_run_id": active_run_id,
                        "child_pid": ip,
                        "child_liveness_status": post_status,
                        "child_liveness_error": post_err,
                        "orphan_child_alive": True,
                    }
            _sync_run_children_fields(active_run, "dead", [], None)
            if active_run.get("kind") == "close" and active_run.get("external_mutations_started"):
                active_run["state"] = "close_needs_recovery"
                active_run["finished_at"] = now_iso()
                active_run["orphan_child_alive"] = False
                active_run["error_reason"] = "orphaned_close_child_reclaimed_needs_recovery"
                atomic_write_json(run_path, active_run)
                reconcile_state_locked(state_dir)
                if allow_close_recovery:
                    return None
                return {
                    "error": "session_close_needs_recovery",
                    "message": (
                        f"Orphaned close subprocess for agent '{sess['name']}' was terminated, "
                        "but external mutations had already started; inspect and recover via close."
                    ),
                    "active_run_id": active_run_id,
                }
            active_run["state"] = "failed"
            active_run["finished_at"] = now_iso()
            active_run["orphan_child_alive"] = False
            active_run["error_reason"] = "orphaned_child_reclaimed_before_next_turn"
            atomic_write_json(run_path, active_run)
            reconcile_state_locked(state_dir)
            return None

        active_run["orphan_child_alive"] = True
        _sync_run_children_fields(active_run, child_status, live_children, child_err)
        atomic_write_json(run_path, active_run)
        if active_run.get("kind") == "close":
            err_code = (
                "orphan_close_child_liveness_unknown"
                if child_status == "unknown"
                else "orphan_close_child_still_running"
            )
        else:
            err_code = (
                "orphan_child_liveness_unknown"
                if child_status == "unknown"
                else "orphan_child_still_running"
            )
        return {
            "error": err_code,
            "message": (
                f"Previous controller (pid={ctrl_pid}) exited, but child process "
                f"(pid={child_pid}) for agent '{sess['name']}' is not confirmed dead "
                f"(liveness={child_status}, detail={child_err}). "
                "Refusing concurrent re-entry (fail-closed). Wait for it to exit or pass --reclaim-orphan."
            ),
            "active_run_id": active_run_id,
            "controller_pid": ctrl_pid,
            "child_pid": child_pid,
            "tracked_children": live_children,
            "child_liveness_status": child_status,
            "child_liveness_error": child_err,
            "orphan_child_alive": True,
        }

    # Both positively confirmed dead
    _sync_run_children_fields(active_run, "dead", [], None)
    if active_run.get("kind") == "close" and active_run.get("external_mutations_started"):
        active_run["state"] = "close_needs_recovery"
        active_run["finished_at"] = active_run.get("finished_at") or now_iso()
        active_run["orphan_child_alive"] = False
        if not active_run.get("error_reason"):
            active_run["error_reason"] = "close_crashed_during_external_mutation"
        atomic_write_json(run_path, active_run)
        reconcile_state_locked(state_dir)
        if allow_close_recovery:
            return None
        return {
            "error": "session_close_needs_recovery",
            "message": (
                f"Previous close for agent '{sess['name']}' crashed during external mutations. "
                "Refusing send/fork until recovered."
            ),
            "active_run_id": active_run_id,
        }

    active_run["state"] = "failed"
    active_run["finished_at"] = active_run.get("finished_at") or now_iso()
    active_run["orphan_child_alive"] = False
    if not active_run.get("error_reason"):
        active_run["error_reason"] = (
            "close_controller_terminated_before_mutation"
            if active_run.get("kind") == "close"
            else "controller_and_child_terminated_before_finalize"
        )
    atomic_write_json(run_path, active_run)
    reconcile_state_locked(state_dir)
    return None


def _check_session_idle_locked(
    state_dir: Path,
    sess: dict[str, Any],
    reclaim_orphan: bool = False,
    allow_close_recovery: bool = False,
) -> dict[str, Any] | None:
    """
    Scan ALL blocking runs for `sess` (never relying on just a single `active_run_id`),
    checking highest-priority live/process-holding states (`running`/`closing`/`termination_failed`)
    strictly before passive `close_needs_recovery`.
    """
    blocking: list[tuple[Path, dict[str, Any]]] = []
    for rp in sorted((state_dir / "runs").glob("*.json")):
        r = read_run_journal_strict(rp)
        if (
            isinstance(r, dict)
            and r.get("agent_name") == sess["name"]
            and r.get("state") in BLOCKING_STATE_PRIORITY
        ):
            blocking.append((rp, r))

    if not blocking:
        return None

    # Sort descending by priority so live `running`/`closing`/`termination_failed` are ALWAYS
    # evaluated BEFORE `close_needs_recovery` (eliminates same-second tie-break shadowing).
    blocking.sort(
        key=lambda item: (
            BLOCKING_STATE_PRIORITY.get(str(item[1].get("state") or ""), 0),
            str(item[1].get("started_at") or ""),
            str(item[1].get("run_id") or ""),
        ),
        reverse=True,
    )

    for rp, run in blocking:
        err = _check_single_blocking_run_locked(
            state_dir,
            sess,
            rp,
            run,
            reclaim_orphan=reclaim_orphan,
            allow_close_recovery=allow_close_recovery,
        )
        if err is not None:
            return err

    return None


def _check_thread_id_idle_locked(
    state_dir: Path,
    reg: dict[str, Any],
    thread_id: str,
    *,
    reclaim_orphan: bool = False,
) -> dict[str, Any] | None:
    """Enforce the same idle-parent guard as alias-based `fork` whenever `thread_id` belongs to a managed alias."""
    target = str(thread_id or "").strip().lower()
    if not target:
        return None
    for _, sess in reg.get("sessions", {}).items():
        if str(sess.get("session_id") or "").strip().lower() == target:
            busy_err = _check_session_idle_locked(
                state_dir, sess, reclaim_orphan=reclaim_orphan
            )
            if busy_err:
                return busy_err
    return None
