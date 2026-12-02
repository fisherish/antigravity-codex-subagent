"""Reserve and close a session, coordinating archival, worktree removal and recovery."""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import time
from typing import Any

from .close_archive import CodexArchive
from .close_reservation import reserve_close
from .close_worktree import WorktreeRemoval
from .registry import reconcile_state_locked
from .storage import atomic_write_json, get_state_dir, now_iso, state_lock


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
    reservation = reserve_close(args, state_dir)
    if isinstance(reservation, int):
        return reservation
    journal = reservation.journal
    archive = CodexArchive(reservation)
    worktree = WorktreeRemoval(reservation, archive, args.name)
    committed = False
    try:
        delay_ms = int(os.environ.get("CODEX_AGENT_TEST_CLOSE_DELAY_MS") or "0")
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)

        rc = archive.apply(args)
        if rc is not None:
            return rc
        rc = worktree.remove()
        if rc is not None:
            return rc

        # Persist completion before reconciliation; recovery must never undo this write.
        journal.record["state"] = "completed"
        journal.record["phase"] = "completed"
        journal.record["finished_at"] = now_iso()
        with state_lock(journal.state_dir):
            atomic_write_json(journal.path, journal.record)
            committed = True
            if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_CLOSE_COMPLETE_WRITE") == "1":
                print(f"CLOSE_RUN_ID={journal.path.stem}", flush=True)
                os._exit(98)
            reconcile_state_locked(journal.state_dir)
    except BaseException as exc:
        if not committed:
            worktree.recover_interrupted(exc)
        raise

    close_receipt: dict[str, Any] = {
        "agent_name": args.name,
        "close_run_id": journal.path.stem,
        "status": "archived",
        "session_id": reservation.session_id,
        "codex_archived": archive.archived,
        "worktree_removed": worktree.removed,
        "worktree_force_used": reservation.force_remove_wt,
        "primary_repo_cwd": str(reservation.primary_repo_p) if reservation.primary_repo_p else None,
        "unmerged_commits_on_branch": reservation.unmerged_commits,
    }
    if archive.skipped_reason:
        close_receipt["codex_archive_skipped_reason"] = archive.skipped_reason
    print(json.dumps(close_receipt, ensure_ascii=False, indent=2))
    return 0
