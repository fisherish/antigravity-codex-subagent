"""Persist a close operation and track its external commands."""

from __future__ import annotations

import contextlib
import os
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import processes
from .registry import _inspect_run_children, reconcile_state_locked
from .storage import atomic_write_json, now_iso, state_lock


@dataclass
class CloseJournal:
    state_dir: Path
    path: Path
    record: dict[str, Any]

    def update(self, **fields: Any) -> None:
        """Write the journal before reconciling the registry under the same lock."""
        self.record.update(fields)
        with state_lock(self.state_dir):
            atomic_write_json(self.path, self.record)
            reconcile_state_locked(self.state_dir)

    def refresh_children(self) -> tuple[str, list[dict[str, Any]], str | None]:
        """Refresh the in-memory child list using the same liveness checks as recovery."""
        status, live, error = _inspect_run_children(self.record)
        primary = live[0] if live else None
        self.record.update(
            tracked_children=live,
            child_pid=primary["pid"] if primary else None,
            child_ctime=primary.get("ctime") if primary else None,
            child_liveness_status=status if live else "dead",
            child_liveness_error=error if live else None,
            orphan_child_alive=bool(live),
        )
        return status, live, error

    def run_child(
        self, cmd: list[str], cwd: Path | None, timeout_s: int, phase: str
    ) -> tuple[int, str, str]:
        """Track a command alongside any surviving children from an earlier phase."""
        job = processes.WindowsKillOnCloseJob()
        child_pid: int | None = None
        child_ctime: int | None = None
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
                    subprocess.CREATE_NEW_PROCESS_GROUP | processes.CREATE_SUSPENDED
                )
            else:
                popen_kwargs["start_new_session"] = True
                group_token = uuid.uuid4().hex
                popen_kwargs["env"] = {**os.environ, "CODEX_SUBAGENT_GROUP_TOKEN": group_token}
            proc = subprocess.Popen(cmd, **popen_kwargs)
            resumed_ok = not launch_suspended
            try:
                job.assign(proc)
                child_pid = proc.pid
                child_ctime = processes.get_handle_creation_time(proc)
                if child_ctime is None:
                    _, child_ctime = processes.get_process_identity(child_pid)

                entry = {"pid": child_pid, "ctime": child_ctime, "phase": phase}
                if not launch_suspended:
                    entry["group_token"] = group_token
                tracked = list(self.record.get("tracked_children") or [])
                tracked.append(entry)
                self.update(
                    tracked_children=tracked,
                    phase=phase,
                    child_pid=tracked[0]["pid"],
                    child_ctime=tracked[0].get("ctime"),
                    job_object_assigned=job.assigned,
                )
                if launch_suspended:
                    resumed_ok = processes._resume_suspended_process(child_pid)
                    if not resumed_ok:
                        raise RuntimeError(f"failed to resume suspended close child pid={child_pid}")
            except BaseException:
                if launch_suspended and not resumed_ok:
                    with contextlib.suppress(Exception):
                        proc.kill()
                        proc.wait(timeout=3)
                raise

            try:
                stdout, stderr = proc.communicate(timeout=timeout_s)
                return proc.returncode, stdout, stderr
            except subprocess.TimeoutExpired:
                if os.environ.get("CODEX_AGENT_TEST_SIMULATE_KILL_FAIL") != "1":
                    processes.terminate_process_tree(child_pid, child_ctime, owned_group=os.name != "nt")
                    with contextlib.suppress(Exception):
                        proc.communicate(timeout=3)
                raise
        finally:
            job.close()
            self.refresh_children()
            self.update()

    def fail(self, state: str, reason: str, **extra: Any) -> None:
        """Keep the close reservation if a tracked child may still be running."""
        status, live, error = self.refresh_children()
        if live:
            state = "termination_failed"
            extra.update(
                rollback_complete=False,
                tracked_children=live,
                orphan_child_alive=True,
                child_liveness_status=status,
                child_liveness_error=error,
            )
        self.record.update(
            state=state, finished_at=None if live else now_iso(), error_reason=reason
        )
        self.update(**extra)
