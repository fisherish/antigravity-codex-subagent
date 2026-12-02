"""Select and archive completed run journals and logs."""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import re
import time
from pathlib import Path
from typing import Any

from .registry import reconcile_state_locked
from .settings import DEFAULT_STATE_DIR, canonical_path_key, validate_agent_name
from .storage import (
    _parse_iso_utc_epoch,
    get_state_dir,
    read_json_safe,
    read_run_journal_strict,
    state_lock,
)


DEFAULT_GC_OLDER_THAN_DAYS = 14.0
_GC_NON_TERMINAL_STATES = frozenset(
    {"running", "closing", "termination_failed", "close_needs_recovery"}
)


def _resolve_state_dir_readonly(override: str | None = None) -> Path:
    raw = override or os.environ.get("CODEX_SUBAGENT_HOME")
    return Path(raw) if raw else DEFAULT_STATE_DIR


def _is_unlinked_within_root(path: Path, root: Path) -> bool:
    """Verify `path` lies inside `root` with no symlinks along components below `root`.

    Tolerates symlinks in ancestor directories above `root` (e.g. macOS `/var -> /private/var`
    or a symlinked `CODEX_SUBAGENT_HOME`), while still rejecting symlinks inside `root`.
    """
    try:
        root_resolved = root.resolve()
        try:
            rel = path.relative_to(root)
        except ValueError:
            rel = path.relative_to(root_resolved)
        cur = root_resolved
        for part in rel.parts:
            cur = cur / part
            if cur.is_symlink():
                return False
        return path.resolve() == root_resolved / rel
    except (OSError, RuntimeError, ValueError):
        return False


def _collect_gc_log_files(logs_dir: Path, run: dict[str, Any], run_id: str) -> list[tuple[Path, Path]]:
    """Collect (src_path, rel_path_under_logs_dir) for all log files owned by `run`.

    Uses recorded `run["paths"]` (covering `logs/<alias>/turn-*` and `logs/_reviews/<run_id>/*`)
    with safe fallback to `logs/_reviews/<run_id>/*` and legacy flat `logs/<run_id>.*`.
    Rebase relative journal paths using their known run layout.
    """
    if not logs_dir.is_dir():
        return []
    logs_root = logs_dir.resolve()
    candidates: list[Path] = []
    agent = str(run.get("agent_name") or "")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        return []

    recorded_paths = run.get("paths")
    if isinstance(recorded_paths, dict):
        for val in recorded_paths.values():
            if isinstance(val, str) and val.strip():
                path = Path(val)
                owner = Path("_reviews", run_id) if agent == "_reviews" else Path(agent)
                if agent != "_reviews" and validate_agent_name(agent):
                    continue
                expected_tail = Path("logs") / owner / path.name
                if path.parts[-len(expected_tail.parts):] != expected_tail.parts:
                    continue
                if path.is_absolute():
                    recorded_logs = path.parents[len(owner.parts)]
                    try:
                        if recorded_logs.resolve(strict=True) != logs_root:
                            continue
                    except (OSError, RuntimeError):
                        continue
                # Only normalize the prefix. Keep the owner and filename lexical so
                # the common collection guard can still detect links inside logs/.
                candidates.append(logs_root / owner / path.name)

    review_dir = logs_dir / "_reviews" / run_id
    if review_dir.is_dir():
        for p in sorted(review_dir.rglob("*")):
            if p.is_file():
                candidates.append(p)

    for p in sorted(logs_dir.glob(f"{run_id}.*")):
        if p.is_file():
            candidates.append(p)

    seen: set[str] = set()
    collected: list[tuple[Path, Path]] = []
    for cand in candidates:
        if not cand.is_file():
            continue
        try:
            resolved = cand.resolve()
            rel = resolved.relative_to(logs_root)
        except (OSError, ValueError):
            continue
        if not _is_unlinked_within_root(cand, logs_dir) or rel.parts[0] == "_archive":
            continue
        key = canonical_path_key(resolved)
        if key in seen:
            continue
        seen.add(key)
        collected.append((resolved, rel))
    return collected


def _prune_empty_log_parents(start_dir: Path, stop_root: Path) -> None:
    cur = start_dir.resolve()
    stop = stop_root.resolve()
    while cur != stop and stop in cur.parents:
        try:
            cur.rmdir()
        except OSError:
            break
        cur = cur.parent


def _gc_move(src: Path, dst: Path, root: Path) -> None:
    """Never replace existing archive contents; finish an interrupted link/unlink on retry."""
    if not _is_unlinked_within_root(src, root) or not _is_unlinked_within_root(dst, root):
        raise OSError("unexpected linked archive path")
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(src, dst)
    except FileExistsError:
        if not os.path.samefile(src, dst):
            raise
    src.unlink()


def cmd_gc(args: argparse.Namespace) -> int:
    """Safely archive old terminal run journals (and optionally logs) out of active state/runs.

    Preserves:
      - all runs belonging to active (non-archived) sessions
      - all non-terminal runs or runs with live/unknown orphan children
      - any terminal run newer than `--older-than-days`

    In `--dry-run` mode, performs strictly read-only inspection (never creates directories,
    locks, or registry.json, and never mutates any run journal).
    When `--include-logs` is set, moves each run's logs BEFORE moving its run journal so a
    partial I/O failure leaves the run journal in place and remains cleanly retryable.
    """
    try:
        older_than_days = float(args.older_than_days)
    except (TypeError, ValueError):
        older_than_days = float("nan")
    if not math.isfinite(older_than_days) or older_than_days < 0:
        print(
            json.dumps(
                {
                    "error": "invalid_older_than_days",
                    "detail": "--older-than-days must be a finite number >= 0",
                },
                ensure_ascii=False,
            )
        )
        return 2

    dry_run = bool(args.dry_run)
    include_logs = bool(args.include_logs)
    state_dir = _resolve_state_dir_readonly(args.state_dir)
    runs_dir = state_dir / "runs"
    logs_dir = state_dir / "logs"
    for directory in ((runs_dir, logs_dir) if include_logs else (runs_dir,)):
        if not _is_unlinked_within_root(directory, state_dir):
            print(json.dumps({"error": "linked_gc_directory", "path": str(directory)}, ensure_ascii=False))
            return 1
    if not dry_run:
        get_state_dir(args.state_dir)
    runs_archive_dir = runs_dir / "archive"
    logs_archive_dir = logs_dir / "_archive"
    now_epoch = time.time()
    cutoff_epoch = now_epoch - (older_than_days * 86400.0)

    archived_runs: list[str] = []
    archived_logs: list[str] = []
    failed_runs: list[dict[str, Any]] = []
    skipped_active_session = 0
    skipped_non_terminal = 0
    skipped_recent = 0

    def _run_gc_pass(reg: Any, all_run_items: list[tuple[Path, dict[str, Any]]]) -> None:
        nonlocal skipped_active_session, skipped_non_terminal, skipped_recent
        sessions = reg.get("sessions") if isinstance(reg, dict) else {}
        archived_by_close = {
            str(r.get("agent_name") or "")
            for _, r in all_run_items
            if r.get("kind") == "close" and r.get("state") == "completed" and r.get("agent_name")
        }
        active_agents: set[str] = set()
        if isinstance(sessions, dict):
            for name, sess in sessions.items():
                if isinstance(sess, dict) and not bool(sess.get("archived")) and name not in archived_by_close:
                    active_agents.add(name)
        # Any agent seen only in runs/ without an archived registry entry or completed close is active.
        for _, r in all_run_items:
            ag = str(r.get("agent_name") or "")
            if not ag or ag == "_reviews":
                continue
            if ag in archived_by_close:
                continue
            sess = sessions.get(ag) if isinstance(sessions, dict) else None
            if not (isinstance(sess, dict) and bool(sess.get("archived"))):
                active_agents.add(ag)

        candidates = list(all_run_items)
        if include_logs and runs_archive_dir.is_dir() and _is_unlinked_within_root(runs_archive_dir, runs_dir):
            for archived in sorted(runs_archive_dir.glob("*.json")):
                if (runs_dir / archived.name).exists():
                    continue
                archive_run = read_run_journal_strict(archived)
                if archive_run:
                    candidates.append((archived, archive_run))
        for rp, run in candidates:
            already_archived = rp.parent == runs_archive_dir
            run_id = str(run.get("run_id") or rp.stem)
            rstate = str(run.get("state") or "")
            if rstate in _GC_NON_TERMINAL_STATES or run.get("orphan_child_alive"):
                skipped_non_terminal += 1
                continue

            agent_name = str(run.get("agent_name") or "")
            if agent_name and agent_name != "_reviews" and agent_name in active_agents:
                skipped_active_session += 1
                continue

            ts_epoch = _parse_iso_utc_epoch(run.get("finished_at"))
            if ts_epoch is None:
                ts_epoch = _parse_iso_utc_epoch(run.get("started_at"))
            if ts_epoch is None:
                with contextlib.suppress(OSError):
                    ts_epoch = rp.stat().st_mtime
            if ts_epoch is None or ts_epoch > cutoff_epoch:
                skipped_recent += 1
                continue

            journal_target = runs_archive_dir / rp.name
            if not already_archived and os.path.lexists(journal_target):
                try:
                    if journal_target.is_symlink() or not os.path.samefile(rp, journal_target):
                        raise FileExistsError(str(journal_target))
                except OSError as exc:
                    failed_runs.append({"run_id": run_id, "error": f"archive_journal_conflict: {exc}"})
                    continue
            log_items = _collect_gc_log_files(logs_dir, run, run_id) if include_logs else []

            if dry_run:
                if not already_archived:
                    archived_runs.append(run_id)
                for _, rel in log_items:
                    archived_logs.append(rel.as_posix())
                continue

            # Move logs FIRST so any partial I/O failure leaves runs/<run_id>.json intact for retry.
            moved_logs_for_run: list[str] = []
            log_error: str | None = None
            for src_log, rel in log_items:
                dst_log = logs_archive_dir / rel
                try:
                    _gc_move(src_log, dst_log, logs_dir)
                    moved_logs_for_run.append(rel.as_posix())
                    _prune_empty_log_parents(src_log.parent, logs_dir)
                except OSError as exc:
                    log_error = f"failed_to_archive_log({rel.as_posix()}): {exc}"
                    break

            archived_logs.extend(moved_logs_for_run)
            if log_error is not None:
                failed_runs.append({"run_id": run_id, "error": log_error})
                continue

            if already_archived:
                continue
            try:
                _gc_move(rp, runs_archive_dir / rp.name, runs_dir)
                archived_runs.append(run_id)
            except OSError as exc:
                failed_runs.append({"run_id": run_id, "error": f"failed_to_archive_run: {exc}"})

    if dry_run:
        if runs_dir.is_dir():
            reg_ro = read_json_safe(state_dir / "registry.json")
            items_ro: list[tuple[Path, dict[str, Any]]] = []
            for rp in sorted(runs_dir.glob("*.json")):
                run_ro = read_run_journal_strict(rp)
                if isinstance(run_ro, dict):
                    items_ro.append((rp, run_ro))
            _run_gc_pass(reg_ro, items_ro)
    else:
        with state_lock(state_dir):
            reg = reconcile_state_locked(state_dir)
            items_rw: list[tuple[Path, dict[str, Any]]] = []
            for rp in sorted(runs_dir.glob("*.json")):
                run_rw = read_run_journal_strict(rp)
                if isinstance(run_rw, dict):
                    items_rw.append((rp, run_rw))
            _run_gc_pass(reg, items_rw)

    out: dict[str, Any] = {
        "command": "gc",
        "dry_run": dry_run,
        "older_than_days": older_than_days,
        "include_logs": include_logs,
        "archived_run_count": len(archived_runs),
        "archived_runs": archived_runs,
        "archived_log_count": len(archived_logs),
        "archived_logs": archived_logs,
        "skipped_active_session": skipped_active_session,
        "skipped_non_terminal": skipped_non_terminal,
        "skipped_recent": skipped_recent,
    }
    if failed_runs:
        out["failed_runs"] = failed_runs
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if not failed_runs else 1
