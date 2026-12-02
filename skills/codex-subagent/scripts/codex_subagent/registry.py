"""Reconcile the session registry with durable run journals."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .processes import _posix_group_state, inspect_process_state
from .settings import (
    DEFAULT_EFFORT,
    DEFAULT_MODEL,
    DEFAULT_WINDOWS_SANDBOX,
    canonical_path_key,
)
from .storage import atomic_write_json, now_iso, read_json_safe, read_run_journal_strict


def _empty_registry() -> dict[str, Any]:
    return {"version": 2, "updated_at": now_iso(), "sessions": {}}


BLOCKING_STATE_PRIORITY: dict[str, int] = {
    "close_needs_recovery": 1,
    "termination_failed": 2,
    "closing": 3,
    "running": 3,
}


def _inspect_run_children(
    run: dict[str, Any],
) -> tuple[str, list[dict[str, Any]], str | None]:
    """
    Inspect ALL tracked child processes for a run (supporting both multi-child
    `tracked_children` and scalar `child_pid`/`child_ctime`).
    Returns (overall_status, remaining_non_dead_children, first_error_detail).
    """
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[int, int | None]] = set()

    raw_list = run.get("tracked_children")
    if isinstance(raw_list, list):
        for entry in raw_list:
            if not isinstance(entry, dict):
                continue
            pid = entry.get("pid")
            ctime = entry.get("ctime")
            if isinstance(pid, int) and pid > 0:
                key = (pid, ctime)
                if key not in seen:
                    seen.add(key)
                    candidates.append(dict(entry))

    scalar_pid = run.get("child_pid")
    scalar_ctime = run.get("child_ctime")
    if isinstance(scalar_pid, int) and scalar_pid > 0:
        key = (scalar_pid, scalar_ctime)
        if key not in seen:
            seen.add(key)
            candidates.append(
                {
                    "pid": scalar_pid,
                    "ctime": scalar_ctime,
                    "group_token": run.get("child_group_token"),
                    "phase": run.get("phase") or run.get("kind"),
                }
            )

    live_children: list[dict[str, Any]] = []
    saw_alive = False
    saw_unknown = False
    first_err: str | None = None

    for item in candidates:
        st, _, err = inspect_process_state(item["pid"], item.get("ctime"))
        if os.name != "nt" and item.get("group_token") and st == "dead":
            st, _ = _posix_group_state(item["pid"])
            if st != "dead":
                err = f"posix_process_group_{st}"
        if st == "dead":
            continue
        item["liveness"] = st
        item["error"] = err
        live_children.append(item)
        if st == "alive":
            saw_alive = True
        else:
            saw_unknown = True
            if first_err is None:
                first_err = err

    if saw_alive:
        return ("alive", live_children, first_err)
    if saw_unknown:
        return ("unknown", live_children, first_err)
    return ("dead", [], None)


def _sync_run_children_fields(
    run: dict[str, Any],
    child_status: str,
    live_children: list[dict[str, Any]],
    child_err: str | None,
) -> bool:
    """Update run's child tracking fields in-place; return True if anything changed."""
    changed = False
    if "tracked_children" in run or len(live_children) > 1:
        if run.get("tracked_children") != live_children:
            run["tracked_children"] = live_children
            changed = True
    if live_children:
        primary = live_children[0]
        if run.get("child_group_token") != primary.get("group_token"):
            run["child_group_token"] = primary.get("group_token")
            changed = True
        if run.get("child_pid") != primary["pid"]:
            run["child_pid"] = primary["pid"]
            changed = True
        if run.get("child_ctime") != primary.get("ctime"):
            run["child_ctime"] = primary.get("ctime")
            changed = True
        if run.get("child_liveness_status") != child_status:
            run["child_liveness_status"] = child_status
            changed = True
        if run.get("child_liveness_error") != child_err:
            run["child_liveness_error"] = child_err
            changed = True
    else:
        if run.get("child_group_token") is not None:
            run["child_group_token"] = None
            changed = True
        if run.get("child_pid") is not None:
            run["child_pid"] = None
            changed = True
        if run.get("child_ctime") is not None:
            run["child_ctime"] = None
            changed = True
        if run.get("child_liveness_status") != "dead":
            run["child_liveness_status"] = "dead"
            changed = True
        if run.get("child_liveness_error") is not None:
            run["child_liveness_error"] = None
            changed = True
    return changed


def reconcile_state_locked(
    state_dir: Path, *, allow_unreadable_journals: bool = False
) -> dict[str, Any]:
    """
    Reconcile registry.json against runs/*.json + live OS PID checks.
    Must be called while holding state_lock(state_dir).
    Fail-closed by default (`allow_unreadable_journals=False`): raises
    `UnreadableRunJournalError` if any existing run journal cannot be read or parsed
    so concurrency locks can never be silently dropped.
    """
    reg_path = state_dir / "registry.json"
    reg = read_json_safe(reg_path)
    if not isinstance(reg, dict) or not isinstance(reg.get("sessions"), dict):
        reg = _empty_registry()

    runs_dir = state_dir / "runs"
    all_runs: list[tuple[Path, dict[str, Any]]] = []
    for rp in sorted(runs_dir.glob("*.json")):
        if allow_unreadable_journals:
            data = read_json_safe(rp)
        else:
            data = read_run_journal_strict(rp)
        if isinstance(data, dict) and data.get("run_id"):
            all_runs.append((rp, data))

    # Sort runs chronologically by (started_at, turn, run_id)
    all_runs.sort(
        key=lambda item: (
            str(item[1].get("started_at") or ""),
            int(item[1].get("turn") or 0),
            str(item[1].get("run_id") or ""),
        )
    )

    dirty_reg = False
    runs_by_agent: dict[str, list[dict[str, Any]]] = {}

    for rp, run in all_runs:
        rstate = run.get("state")
        if rstate in ("running", "termination_failed", "closing"):
            if rstate in ("running", "closing"):
                ctrl_status, _, ctrl_err = inspect_process_state(
                    run.get("controller_pid"), run.get("controller_ctime")
                )
            else:
                ctrl_status, ctrl_err = ("dead", None)

            child_status, live_children, child_err = _inspect_run_children(run)

            if ctrl_status == "dead" and child_status == "dead":
                is_close_mutated = (
                    run.get("kind") == "close" and run.get("external_mutations_started")
                )
                if is_close_mutated:
                    # Close crashed or timed out after starting external mutations (codex archive /
                    # worktree unlock/remove): DO NOT unlock back to `done`; require explicit recovery.
                    run["state"] = "close_needs_recovery"
                    run["finished_at"] = run.get("finished_at") or now_iso()
                    if not run.get("error_reason"):
                        run["error_reason"] = "close_crashed_during_external_mutation"
                else:
                    run["state"] = "failed"
                    run["finished_at"] = run.get("finished_at") or now_iso()
                    if not run.get("error_reason"):
                        run["error_reason"] = (
                            "close_controller_terminated_before_mutation"
                            if run.get("kind") == "close"
                            else "controller_and_child_terminated_before_finalize"
                        )
                run["orphan_child_alive"] = False
                _sync_run_children_fields(run, "dead", [], None)
                atomic_write_json(rp, run)
                dirty_reg = True
            elif ctrl_status == "dead" and child_status != "dead":
                changed = _sync_run_children_fields(run, child_status, live_children, child_err)
                if not run.get("orphan_child_alive"):
                    run["orphan_child_alive"] = True
                    changed = True
                if changed:
                    atomic_write_json(rp, run)
                    dirty_reg = True
            elif ctrl_status == "unknown":
                changed = _sync_run_children_fields(run, child_status, live_children, child_err)
                if run.get("controller_liveness_error") != ctrl_err:
                    run["controller_liveness_status"] = "unknown"
                    run["controller_liveness_error"] = ctrl_err
                    changed = True
                if changed:
                    atomic_write_json(rp, run)
                    dirty_reg = True

        agent_name = run.get("agent_name")
        if agent_name:
            runs_by_agent.setdefault(agent_name, []).append(run)

    sessions: dict[str, dict[str, Any]] = reg["sessions"]

    for agent_name, agent_runs in runs_by_agent.items():
        work_runs = [r for r in agent_runs if r.get("kind") != "close"]
        sess = sessions.get(agent_name)
        if not isinstance(sess, dict):
            first = work_runs[0] if work_runs else agent_runs[0]
            sess = {
                "name": agent_name,
                "role": first.get("role") or "worker",
                "session_id": None,
                "cwd": first.get("cwd"),
                "effective_cwd": first.get("effective_cwd") or first.get("cwd"),
                "add_dirs": list(first.get("add_dirs") or []),
                "workspace_mode": first.get("workspace_mode") or "shared",
                "worktree_branch": first.get("worktree_branch"),
                "worktree_git_dir": first.get("worktree_git_dir"),
                "worktree_token": first.get("worktree_token"),
                "source_repo_cwd": first.get("source_repo_cwd"),
                "sandbox": first.get("sandbox") or "workspace-write",
                "windows_sandbox": first.get("windows_sandbox") or DEFAULT_WINDOWS_SANDBOX,
                "model": first.get("model") or DEFAULT_MODEL,
                "effort": first.get("effort") or DEFAULT_EFFORT,
                "baseline": first.get("baseline") or {},
                "created_at": first.get("started_at") or now_iso(),
                "archived": False,
            }
            sessions[agent_name] = sess
            dirty_reg = True

        prev_snapshot = json.dumps(sess, sort_keys=True, ensure_ascii=False)

        max_turn = max((int(r.get("turn") or 0) for r in work_runs), default=0)
        total_tokens = sum(int(r.get("tokens_used") or 0) for r in work_runs)
        latest_work = work_runs[-1] if work_runs else agent_runs[-1]

        # Derive archived authoritatively from completed `close` runs (survives crash
        # right after writing close_run=completed and before registry.json update),
        # and automatically supersede any older `close_needs_recovery` runs once a
        # durable `completed` close run exists.
        completed_closes = [
            r for r in agent_runs if r.get("kind") == "close" and r.get("state") == "completed"
        ]
        if completed_closes:
            sess["archived"] = True
            sess["archived_at"] = sess.get("archived_at") or completed_closes[-1].get("finished_at")
            latest_done_close_id = completed_closes[-1].get("run_id")
            for rp_s, r_s in all_runs:
                if (
                    r_s.get("agent_name") == agent_name
                    and r_s.get("kind") == "close"
                    and r_s.get("state") == "close_needs_recovery"
                    and r_s.get("run_id") != latest_done_close_id
                ):
                    r_s["state"] = "failed"
                    r_s["superseded_by_close_run_id"] = latest_done_close_id
                    atomic_write_json(rp_s, r_s)
                    dirty_reg = True

        # Resolve latest known codex session_id, effective_cwd, worktree identity, and add_dirs.
        # Derive `worktree_git_dir`, `worktree_token`, and `worktree_dir_id` strictly from
        # creation/work runs (`spawn`/`fork`), NEVER from legacy `registry.json` or `close` runs.
        known_sid = sess.get("session_id")
        known_ecwd = sess.get("effective_cwd") or sess.get("cwd")
        known_wt_git_dir = None
        known_wt_token = None
        known_wt_dir_id = None
        known_ext_mode = sess.get("external_thread_mode")
        known_adopted_tid = sess.get("adopted_thread_id")
        known_source_orig = sess.get("source_originator")
        known_add_dirs: list[str] = []
        seen_add_keys: set[str] = set()
        known_extra_writable_roots: list[str] = []
        seen_ewr_keys: set[str] = set()
        for existing_ad in sess.get("add_dirs") or []:
            if existing_ad:
                k = canonical_path_key(existing_ad)
                if k not in seen_add_keys:
                    seen_add_keys.add(k)
                    known_add_dirs.append(str(existing_ad))
        for existing_wr in sess.get("extra_writable_roots") or []:
            if existing_wr:
                k = canonical_path_key(existing_wr)
                if k not in seen_ewr_keys:
                    seen_ewr_keys.add(k)
                    known_extra_writable_roots.append(str(existing_wr))
        for r in work_runs:
            if r.get("session_id"):
                known_sid = r["session_id"]
            if r.get("effective_cwd"):
                known_ecwd = r["effective_cwd"]
            if r.get("worktree_git_dir"):
                known_wt_git_dir = r["worktree_git_dir"]
            if r.get("worktree_token"):
                known_wt_token = r["worktree_token"]
            if r.get("worktree_dir_id"):
                known_wt_dir_id = r["worktree_dir_id"]
            if r.get("external_thread_mode"):
                known_ext_mode = r["external_thread_mode"]
            if r.get("adopted_thread_id"):
                known_adopted_tid = r["adopted_thread_id"]
            if r.get("source_originator"):
                known_source_orig = r["source_originator"]
            for ad in r.get("add_dirs") or []:
                if ad:
                    k = canonical_path_key(ad)
                    if k not in seen_add_keys:
                        seen_add_keys.add(k)
                        known_add_dirs.append(str(ad))
            for wr in r.get("extra_writable_roots") or []:
                if wr:
                    k = canonical_path_key(wr)
                    if k not in seen_ewr_keys:
                        seen_ewr_keys.add(k)
                        known_extra_writable_roots.append(str(wr))

        active_runs = [
            r
            for r in agent_runs
            if r.get("state") in BLOCKING_STATE_PRIORITY
        ]
        # Priority order ensures live `running`/`closing`/`termination_failed` ALWAYS outrank
        # passive `close_needs_recovery`, regardless of same-second timestamps or random run_id!
        active_runs.sort(
            key=lambda r: (
                BLOCKING_STATE_PRIORITY.get(str(r.get("state") or ""), 0),
                str(r.get("started_at") or ""),
                str(r.get("run_id") or ""),
            )
        )
        active_run_id = active_runs[-1]["run_id"] if active_runs else None

        sess["turns"] = max_turn
        sess["total_tokens"] = total_tokens
        sess["session_id"] = known_sid
        sess["effective_cwd"] = known_ecwd
        sess["worktree_git_dir"] = known_wt_git_dir
        sess["worktree_token"] = known_wt_token
        sess["worktree_dir_id"] = known_wt_dir_id
        if known_ext_mode:
            sess["external_thread_mode"] = known_ext_mode
        if known_adopted_tid:
            sess["adopted_thread_id"] = known_adopted_tid
        if known_source_orig:
            sess["source_originator"] = known_source_orig
        sess["add_dirs"] = known_add_dirs
        sess["extra_writable_roots"] = known_extra_writable_roots
        sess["last_run_id"] = latest_work["run_id"]
        sess["active_run_id"] = active_run_id
        sess["model"] = latest_work.get("model") or sess.get("model")
        sess["effort"] = latest_work.get("effort") or sess.get("effort")
        sess["updated_at"] = (
            (completed_closes[-1].get("finished_at") if completed_closes else None)
            or latest_work.get("finished_at")
            or latest_work.get("started_at")
            or now_iso()
        )

        if active_run_id:
            sess["status"] = active_runs[-1]["state"]
        elif sess.get("archived"):
            sess["status"] = "archived"
        elif latest_work.get("state") == "completed":
            report = latest_work.get("report") or {}
            sess["status"] = report.get("status") or "idle"
        else:
            sess["status"] = "failed"

        if json.dumps(sess, sort_keys=True, ensure_ascii=False) != prev_snapshot:
            dirty_reg = True

    if dirty_reg or not reg_path.exists():
        reg["updated_at"] = now_iso()
        atomic_write_json(reg_path, reg)

    return reg
