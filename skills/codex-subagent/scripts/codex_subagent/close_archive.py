"""Archive a Codex session and compensate only changes made by this close."""

from __future__ import annotations

import argparse
import json
import os

from . import codex
from .close_reservation import CloseReservation


class CodexArchive:
    def __init__(self, reservation: CloseReservation):
        self.journal = reservation.journal
        self.session_id = reservation.session_id
        self.external_mode = reservation.external_thread_mode
        self.archived = False
        self.archived_here = False
        self.already_archived = False
        self.attempted = False
        self.previously_archived = False
        self.skipped_reason: str | None = None

    def apply(self, args: argparse.Namespace) -> int | None:
        if (
            args.archive_codex
            and self.session_id
            and self.external_mode == "resume"
            and not getattr(args, "force_archive_external", False)
        ):
            self.skipped_reason = "external_resume_thread_protected"
        elif args.archive_codex and self.session_id:
            self.previously_archived = codex._is_codex_session_already_archived(self.session_id)
            self.attempted = True
            self.journal.update(external_mutations_started=True, phase="archiving_codex")
            if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_ARCHIVE") == "1":
                self.journal.fail("failed", "simulated_codex_archive_failure")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": self.session_id,
                            "detail": "simulated_codex_archive_failure",
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            try:
                codex_exe = codex.resolve_codex_binary(self.journal.state_dir)
                rc_a, out_a, err_a = self.journal.run_child(
                    [str(codex_exe), "archive", self.session_id],
                    cwd=None,
                    timeout_s=20,
                    phase="archiving_codex",
                )
            except Exception as exc:
                detail = f"{type(exc).__name__}: {exc}"
                self.journal.fail("close_needs_recovery", f"codex_archive_exception: {detail}")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": self.session_id,
                            "detail": detail,
                            "session_status": self.journal.record["state"],
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            if rc_a != 0:
                if codex._is_codex_session_already_archived(self.session_id):
                    # Idempotent recovery: session is already confirmed in `<CODEX_HOME>/archived_sessions`
                    self.archived = True
                    self.already_archived = True
                    self.journal.update(codex_archived=True, codex_already_archived=True)
                else:
                    detail = (err_a or out_a).strip()
                    self.journal.fail("failed", f"codex_archive_failed({rc_a}): {detail}")
                    print(
                        json.dumps(
                            {
                                "error": "codex_archive_failed",
                                "agent_name": args.name,
                                "session_id": self.session_id,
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
                self.archived = True
                self.archived_here = True
                self.journal.update(codex_archived=True)
        return None

    def rollback(self) -> tuple[bool, str | None]:
        # If `codex archive` was attempted and interrupted (e.g. KeyboardInterrupt inside
        # child cleanup) before setting `codex_archived_by_this_run`, verify actual disk state
        # so we never skip unarchive and falsely claim `rollback_complete=True`!
        if (
            self.attempted
            and not self.previously_archived
            and not self.archived_here
            and self.session_id
            and codex._is_codex_session_already_archived(self.session_id)
        ):
            self.archived_here = True
        if not (self.archived_here and self.session_id):
            return (False, None)
        if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_UNARCHIVE") == "1":
            return (False, "simulated_codex_unarchive_failure")
        try:
            codex_exe_rb = codex.resolve_codex_binary(self.journal.state_dir)
            rc_u, out_u, err_u = self.journal.run_child(
                [str(codex_exe_rb), "unarchive", self.session_id],
                cwd=None,
                timeout_s=20,
                phase="rollback_codex_unarchive",
            )
            if rc_u == 0:
                self.journal.update(codex_archived=False)
                return (True, None)
            return (False, (err_u or out_u).strip())
        except Exception as exc:
            return (False, f"{type(exc).__name__}: {exc}")
