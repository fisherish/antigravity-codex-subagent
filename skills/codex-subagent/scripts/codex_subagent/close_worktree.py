"""Remove the reserved worktree and restore it after a failed or interrupted close."""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from .close_archive import CodexArchive
from .close_reservation import CloseReservation
from .settings import canonical_path_key
from .worktrees import (
    WORKTREE_OWNER_TOKEN_FILENAME,
    _gitdir_file_points_to_worktree,
    _list_worktree_registrations,
    _run_git,
    _verify_relock_target_ownership,
    _worktree_has_initialized_submodules,
    capture_worktree_integrity_snapshot,
    get_dir_identity,
    is_reparse_point,
    is_worktree_locked,
    read_worktree_owner_token,
    resolve_worktree_git_dir,
    verify_worktree_integrity,
    verify_worktree_ownership,
)


def _is_snapshot_clean(snap: dict[str, Any]) -> bool:
    return (
        bool(snap.get("ok"))
        and not snap.get("status_entries")
        and not snap.get("others_meta")
        and not snap.get("deleted_files")
        and not snap.get("modified_tracked_meta")
    )


class _RemovalFailed(Exception):
    """A Git operation failed with a diagnostic for the close journal."""


class WorktreeRemoval:
    def __init__(self, plan: CloseReservation, archive: CodexArchive, agent_name: str):
        self.plan = plan
        self.journal = plan.journal
        self.archive = archive
        self.agent_name = agent_name
        self.staged_path: Path | None = None
        self.snapshot: dict[str, Any] | None = None
        self.quarantined = False
        self.renamed_without_repair = False
        self.unlock_attempted = False
        self.remove_attempted = False
        self.removed = False


    def remove(self) -> int | None:
        if not self.plan.want_remove_wt or self.plan.workspace_mode != "worktree":
            return None
        if self.plan.wt_p is None or self.plan.primary_repo_p is None:
            return None
        pre_owned_ok, pre_owned_detail = verify_worktree_ownership(
            self.plan.primary_repo_p,
            self.plan.wt_p,
            self.agent_name,
            self.plan.expected_wt_git_dir,
            self.plan.expected_wt_branch,
            expected_token=self.plan.expected_wt_token,
            allow_missing_gitfile=bool(self.plan.has_prior_recovery_runs and self.plan.force_remove_wt),
            expected_dir_id=self.plan.expected_wt_dir_id,
            allow_unrepaired_from_path=self.plan.unrepaired_origin_p if self.plan.has_prior_recovery_runs else None,
        )
        if not pre_owned_ok:
            return self._abort_foreign(
                pre_owned_detail, "pre_move_ownership_recheck"
            )
        recovering_missing_gitfile = bool(pre_owned_detail.get("missing_gitfile_partial_delete"))
        recovering_unrepaired_staged = bool(pre_owned_detail.get("unrepaired_staged_recovery"))

        self.snapshot = capture_worktree_integrity_snapshot(self.plan.primary_repo_p, self.plan.wt_p)
        if (
            not self.plan.force_remove_wt
            and not recovering_unrepaired_staged
            and not _is_snapshot_clean(self.snapshot)
        ):
            return self._abort_dirty(self.snapshot, "pre_remove_recheck")

        self.journal.update(external_mutations_started=True, phase="removing_worktree")
        try:
            rc = self._move_and_remove(recovering_missing_gitfile, recovering_unrepaired_staged)
        except _RemovalFailed as exc:
            return self._recover_failed_remove(str(exc))
        except Exception as exc:
            return self._recover_failed_remove(f"{type(exc).__name__}: {exc}")
        if rc is not None:
            return rc
        if self.staged_path is not None and not self.staged_path.exists():
            self.journal.update(staged_worktree_path=None)
        elif (
            self.staged_path is None
            and self.journal.record.get("staged_worktree_path")
            and not Path(self.journal.record["staged_worktree_path"]).exists()
        ):
            self.journal.update(staged_worktree_path=None)
        self.removed = True
        return None

    def _move_and_remove(self, recovering_missing_gitfile: bool, recovering_unrepaired_staged: bool) -> int | None:
        if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_REMOVE") == "1":
            raise _RemovalFailed("simulated_worktree_remove_failure")
        elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_AFTER_UNLOCK") == "1":
            # Real unlock succeeds on disk, then timeout happens before normal return
            self.unlock_attempted = True
            self.journal.update(worktree_unlock_attempted=True, phase="unlocking_worktree")
            self.journal.run_child(
                ["git", "worktree", "unlock", str(self.plan.wt_p)],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="unlocking_worktree",
            )
            raise subprocess.TimeoutExpired(
                cmd=["git", "worktree", "unlock", str(self.plan.wt_p)],
                timeout=20,
            )
        elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_WORKTREE_REMOVE") == "1":
            self.unlock_attempted = True
            self.journal.update(worktree_unlock_attempted=True, phase="unlocking_worktree")
            self.journal.run_child(
                ["git", "worktree", "unlock", str(self.plan.wt_p)],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="unlocking_worktree",
            )
            self.remove_attempted = True
            if os.environ.get("CODEX_AGENT_TEST_SIMULATE_LIVE_REMOVE_CHILD") == "1":
                # Spawn a real lingering child via `_run_tracked_close_subproc` that times out in 1s
                # while `CODEX_AGENT_DISABLE_JOB_OBJECT=1` + `CODEX_AGENT_TEST_SIMULATE_KILL_FAIL=1`
                # keeps it alive in OS!
                self.journal.run_child(
                    [sys.executable, "-c", "import time; time.sleep(20)"],
                    cwd=self.plan.primary_repo_p,
                    timeout_s=1,
                    phase="removing_worktree",
                )
            raise subprocess.TimeoutExpired(
                cmd=["git", "worktree", "remove", str(self.plan.wt_p)],
                timeout=20,
            )
        self.staged_path = self.plan.wt_p.parent / f".codex-closing-{self.journal.path.stem}"
        self.journal.update(
            staged_worktree_path=str(self.staged_path),
            phase="quarantining_worktree",
        )
        if recovering_missing_gitfile and self.plan.force_remove_wt and self.plan.expected_wt_git_dir:
            return self._remove_with_missing_gitfile()
        if recovering_unrepaired_staged and self.plan.unrepaired_origin_p is not None:
            return self._remove_unrepaired_worktree()
        rc_mv, out_mv, err_mv = self.journal.run_child(
            ["git", "worktree", "move", "-f", "-f", str(self.plan.wt_p), str(self.staged_path)],
            cwd=self.plan.primary_repo_p,
            timeout_s=20,
            phase="quarantining_worktree",
        )
        if rc_mv != 0 or not self.staged_path.is_dir() or self.plan.wt_p.exists():
            mv_err_text = (err_mv or out_mv).strip()
            mv_err_lower = mv_err_text.lower()
            is_submodule_move_refusal = (
                self.plan.force_remove_wt
                and rc_mv != 0
                and not self.staged_path.exists()
                and self.plan.wt_p.is_dir()
                and (
                    "submodule" in mv_err_lower
                    or "子模块" in mv_err_lower
                    or (rc_mv == 128 and _worktree_has_initialized_submodules(self.plan.wt_p))
                )
            )
            if is_submodule_move_refusal:
                return self._remove_submodule_worktree()
            raise _RemovalFailed(mv_err_text or f"git_worktree_move_failed({rc_mv})")
        return self._remove_moved_worktree()

    def _verify_staged_ownership(self) -> tuple[bool, dict[str, Any]]:
        return verify_worktree_ownership(
            self.plan.primary_repo_p,
            self.staged_path,
            self.agent_name,
            self.plan.expected_wt_git_dir,
            self.plan.expected_wt_branch,
            expected_token=self.plan.expected_wt_token,
            expected_dir_id=self.plan.expected_wt_dir_id,
        )

    def _run_git_remove(self, command: list[str], *, phase: str = "removing_worktree") -> None:
        returncode, stdout, stderr = self.journal.run_child(
            command, cwd=self.plan.primary_repo_p, timeout_s=20, phase=phase,
        )
        if returncode != 0:
            raise _RemovalFailed((stderr or stdout).strip())
        if self.staged_path.exists():
            raise _RemovalFailed("worktree_directory_still_exists_after_git_remove")

    def _remove_moved_worktree(self) -> int | None:
        self.quarantined = True
        post_owned_ok, post_owned_detail = self._verify_staged_ownership()
        if not post_owned_ok:
            return self._abort_foreign(
                post_owned_detail, "post_quarantine_ownership_recheck"
            )

        quarantine_snap = capture_worktree_integrity_snapshot(
            self.plan.primary_repo_p, self.staged_path
        )
        if not self.plan.force_remove_wt and not _is_snapshot_clean(quarantine_snap):
            return self._abort_dirty(
                quarantine_snap, "post_quarantine_recheck"
            )
        self.snapshot = quarantine_snap

        self.unlock_attempted = True
        self.journal.update(
            worktree_unlock_attempted=True, phase="unlocking_worktree"
        )
        self.journal.run_child(
            ["git", "worktree", "unlock", str(self.staged_path)],
            cwd=self.plan.primary_repo_p,
            timeout_s=20,
            phase="unlocking_worktree",
        )

        final_owned_ok, final_owned_detail = self._verify_staged_ownership()
        if not final_owned_ok:
            return self._abort_foreign(
                final_owned_detail, "pre_remove_final_ownership_recheck"
            )

        self.remove_attempted = True
        rm_args = ["git", "worktree", "remove"]
        if self.plan.force_remove_wt:
            rm_args.append("--force")
        rm_args.append(str(self.staged_path))
        self._run_git_remove(rm_args)
        return None

    def _remove_with_missing_gitfile(self) -> int | None:
        # Partially-deleted worktree missing `.git` (verified via `<expected_wt_git_dir>`
        # token + exact `.git` backlink + NTFS directory identity): atomically
        # quarantine via `os.rename`, verify identical directory object and no
        # reparse point or foreign `.git`, exclusively create `<staged_wt_p>/.git`,
        # run `git worktree repair`, re-verify ownership, and remove ONLY `<staged_wt_p>`.
        try:
            os.rename(self.plan.wt_p, self.staged_path)
        except OSError as rn_exc:
            raise _RemovalFailed(f"partial_delete_quarantine_rename_failed: {rn_exc}")
        else:
            self.quarantined = True
            self.renamed_without_repair = True
            gd_p = Path(self.plan.expected_wt_git_dir)
            marker_p = gd_p / WORKTREE_OWNER_TOKEN_FILENAME
            try:
                tok_match = (
                    marker_p.is_file()
                    and marker_p.read_text(encoding="utf-8", errors="replace").strip()
                    == self.plan.expected_wt_token
                )
            except OSError:
                tok_match = False
            dir_id_ok = (
                self.plan.expected_wt_dir_id is not None
                and get_dir_identity(self.staged_path) == self.plan.expected_wt_dir_id
            )
            if (
                is_reparse_point(self.staged_path)
                or not dir_id_ok
                or (self.staged_path / ".git").exists()
                or not tok_match
                or not _gitdir_file_points_to_worktree(gd_p, self.plan.wt_p)
            ):
                return self._abort_foreign(
                    {
                        "reason": "partial_delete_quarantine_identity_mismatch",
                        "staged_has_gitfile": (self.staged_path / ".git").exists(),
                        "dir_id_matched": dir_id_ok,
                        "token_matched": tok_match,
                        "worktree_path": str(self.staged_path),
                    },
                    "post_partial_quarantine_ownership_recheck",
                )
            gitfile_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
            fd_gf = os.open(str(self.staged_path / ".git"), gitfile_flags, 0o600)
            try:
                os.write(
                    fd_gf,
                    f"gitdir: {gd_p.resolve().as_posix()}\n".encode("utf-8"),
                )
            finally:
                os.close(fd_gf)
            rc_rep, out_rep, err_rep = self.journal.run_child(
                ["git", "worktree", "repair", str(self.staged_path)],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="repairing_quarantined_worktree",
            )
            if _gitdir_file_points_to_worktree(gd_p, self.staged_path):
                self.renamed_without_repair = False
            if rc_rep != 0:
                raise _RemovalFailed(
                    (err_rep or out_rep).strip()
                    or f"git_worktree_repair_failed({rc_rep})"
                )
            else:
                final_p_ok, final_p_detail = self._verify_staged_ownership()
                if not final_p_ok:
                    return self._abort_foreign(
                        final_p_detail,
                        "pre_partial_force_remove_final_ownership_recheck",
                    )
                self.remove_attempted = True
                self._run_git_remove(["git", "worktree", "remove", "--force", "--force", str(self.staged_path)])
        return None

    def _remove_unrepaired_worktree(self) -> int | None:
        # Recovery after a crash between atomic `os.rename` and `git worktree repair`:
        # atomically move to fresh `staged_wt_p`, verify token/dir_id/old-backlink,
        # repair Git registration to `staged_wt_p`, re-verify ownership (and cleanliness
        # for non-force), and remove ONLY `staged_wt_p`.
        try:
            os.rename(self.plan.wt_p, self.staged_path)
        except OSError as rn_exc:
            raise _RemovalFailed(f"unrepaired_staged_quarantine_rename_failed: {rn_exc}")
        else:
            self.quarantined = True
            self.renamed_without_repair = True
            ur_gd = resolve_worktree_git_dir(self.staged_path) if (self.staged_path / ".git").exists() else None
            ur_tok = read_worktree_owner_token(self.staged_path) if (self.staged_path / ".git").exists() else None
            ur_dir_ok = (
                self.plan.expected_wt_dir_id is None
                or get_dir_identity(self.staged_path) == self.plan.expected_wt_dir_id
            )
            ur_gd_ok = bool(ur_gd) and (
                not self.plan.expected_wt_git_dir
                or canonical_path_key(ur_gd) == canonical_path_key(self.plan.expected_wt_git_dir)
            )
            ur_ptr_ok = bool(ur_gd) and _gitdir_file_points_to_worktree(
                Path(ur_gd), self.plan.unrepaired_origin_p
            )
            if (
                is_reparse_point(self.staged_path)
                or not self.plan.expected_wt_token
                or ur_tok != self.plan.expected_wt_token
                or not ur_dir_ok
                or not ur_gd_ok
                or not ur_ptr_ok
            ):
                return self._abort_foreign(
                    {
                        "reason": "unrepaired_staged_post_quarantine_mismatch",
                        "dir_id_matched": ur_dir_ok,
                        "git_dir_matched": ur_gd_ok,
                        "gitdir_pointer_matched": ur_ptr_ok,
                        "worktree_path": str(self.staged_path),
                    },
                    "post_unrepaired_quarantine_ownership_recheck",
                )
            rc_rep, out_rep, err_rep = self.journal.run_child(
                ["git", "worktree", "repair", str(self.staged_path)],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="repairing_quarantined_worktree",
            )
            if ur_gd and _gitdir_file_points_to_worktree(Path(ur_gd), self.staged_path):
                self.renamed_without_repair = False
            if rc_rep != 0:
                raise _RemovalFailed(
                    (err_rep or out_rep).strip()
                    or f"git_worktree_repair_failed({rc_rep})"
                )
            ur_owned_ok, ur_owned_detail = self._verify_staged_ownership()
            if not ur_owned_ok:
                return self._abort_foreign(
                    ur_owned_detail,
                    "pre_unrepaired_remove_ownership_recheck",
                )
            quarantine_snap = capture_worktree_integrity_snapshot(
                self.plan.primary_repo_p, self.staged_path
            )
            if not self.plan.force_remove_wt and not _is_snapshot_clean(quarantine_snap):
                return self._abort_dirty(
                    quarantine_snap, "post_quarantine_recheck"
                )
            self.snapshot = quarantine_snap
            self.remove_attempted = True
            if self.plan.force_remove_wt:
                rm_args_ur = ["git", "worktree", "remove", "--force", "--force", str(self.staged_path)]
            else:
                self.unlock_attempted = True
                self.journal.update(worktree_unlock_attempted=True, phase="unlocking_worktree")
                self.journal.run_child(
                    ["git", "worktree", "unlock", str(self.staged_path)],
                    cwd=self.plan.primary_repo_p,
                    timeout_s=20,
                    phase="unlocking_worktree",
                )
                rm_args_ur = ["git", "worktree", "remove", str(self.staged_path)]
            self._run_git_remove(rm_args_ur)
        return None

    def _remove_submodule_worktree(self) -> int | None:
        # Git forbids `git worktree move` on initialized-submodule worktrees.
        # Quarantine FIRST via atomic same-filesystem `os.rename(wt_p, staged_wt_p)`,
        # verify cryptographic token + dir_id + gitdir + exact `.git` backlink +
        # single registration ON `staged_wt_p` BEFORE modifying any Git metadata,
        # then `git worktree repair <staged_wt_p>` and `git worktree remove -f -f`.
        try:
            os.rename(self.plan.wt_p, self.staged_path)
        except OSError as rn_exc:
            raise _RemovalFailed(f"submodule_quarantine_rename_failed: {rn_exc}")
        self.quarantined = True
        self.renamed_without_repair = True
        sub_actual_gd = (
            resolve_worktree_git_dir(self.staged_path)
            if (self.staged_path / ".git").exists()
            else None
        )
        sub_actual_tok = (
            read_worktree_owner_token(self.staged_path)
            if (self.staged_path / ".git").exists()
            else None
        )
        sub_dir_ok = (
            self.plan.expected_wt_dir_id is None
            or get_dir_identity(self.staged_path) == self.plan.expected_wt_dir_id
        )
        sub_gd_ok = bool(sub_actual_gd) and (
            not self.plan.expected_wt_git_dir
            or canonical_path_key(sub_actual_gd)
            == canonical_path_key(self.plan.expected_wt_git_dir)
        )
        sub_ptr_ok = bool(sub_actual_gd) and _gitdir_file_points_to_worktree(
            Path(sub_actual_gd), self.plan.wt_p
        )
        all_sub_regs = _list_worktree_registrations(self.plan.primary_repo_p)
        wt_k_sub = canonical_path_key(self.plan.wt_p)
        sub_reg_matches = (
            [it for it in all_sub_regs if canonical_path_key(it["path"]) == wt_k_sub]
            if all_sub_regs is not None
            else []
        )
        sub_reg_ok = len(sub_reg_matches) == 1
        if (
            is_reparse_point(self.staged_path)
            or not sub_dir_ok
            or not self.plan.expected_wt_token
            or sub_actual_tok != self.plan.expected_wt_token
            or not sub_gd_ok
            or not sub_ptr_ok
            or not sub_reg_ok
        ):
            return self._abort_foreign(
                {
                    "reason": "submodule_post_quarantine_owner_mismatch",
                    "expected_token_present": bool(self.plan.expected_wt_token),
                    "actual_token_present": sub_actual_tok is not None,
                    "dir_id_matched": sub_dir_ok,
                    "git_dir_matched": sub_gd_ok,
                    "gitdir_pointer_matched": sub_ptr_ok,
                    "registered_at_orig_path": sub_reg_ok,
                    "worktree_path": str(self.staged_path),
                },
                "post_submodule_quarantine_ownership_recheck",
            )
        rc_rep, out_rep, err_rep = self.journal.run_child(
            ["git", "worktree", "repair", str(self.staged_path)],
            cwd=self.plan.primary_repo_p,
            timeout_s=20,
            phase="repairing_quarantined_submodule_worktree",
        )
        if sub_actual_gd and _gitdir_file_points_to_worktree(
            Path(sub_actual_gd), self.staged_path
        ):
            self.renamed_without_repair = False
        if rc_rep != 0:
            raise _RemovalFailed(
                (err_rep or out_rep).strip()
                or f"git_worktree_repair_failed({rc_rep})"
            )
        sub_owned_ok, sub_owned_detail = self._verify_staged_ownership()
        if not sub_owned_ok:
            return self._abort_foreign(
                sub_owned_detail,
                "pre_submodule_force_remove_ownership_recheck",
            )
        self.remove_attempted = True
        self._run_git_remove(["git", "worktree", "remove", "--force", "--force", str(self.staged_path)], phase="removing_submodule_worktree")
        return None

    def _restore(self) -> tuple[bool, str | None]:
        if self.staged_path is None or not self.staged_path.exists():
            return (True, None)
        if self.plan.wt_p.exists():
            return (False, f"original_worktree_path_recreated:{self.plan.wt_p}")
        if self.renamed_without_repair:
            # Renamed atomically on same filesystem without modifying Git metadata;
            # rename straight back preserving any lock, dirty files, or submodules untouched.
            try:
                os.rename(self.staged_path, self.plan.wt_p)
                ok_rn = self.plan.wt_p.is_dir() and not self.staged_path.exists()
                if ok_rn:
                    self.renamed_without_repair = False
                    self.journal.update(staged_worktree_path=None)
                    return (True, None)
                return (False, "os_rename_restore_incomplete")
            except OSError as exc:
                return (False, f"os_rename_restore_failed: {exc}")
        try:
            # Use `-f -f` so locked worktrees (including any swapped foreign worktree!)
            # move back cleanly with their exact original Git lock preserved untouched.
            rc_rs, out_rs, err_rs = self.journal.run_child(
                ["git", "worktree", "move", "-f", "-f", str(self.staged_path), str(self.plan.wt_p)],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="rollback_worktree_restore",
            )
            ok_rs = rc_rs == 0 and self.plan.wt_p.is_dir() and not self.staged_path.exists()
            if ok_rs:
                self.journal.update(staged_worktree_path=None)
                return (True, None)
            rs_err_text = (err_rs or out_rs).strip()
            rs_err_lower = rs_err_text.lower()
            if (
                ("submodule" in rs_err_lower or "子模块" in rs_err_lower)
                and self.staged_path.is_dir()
                and not self.plan.wt_p.exists()
            ):
                os.rename(self.staged_path, self.plan.wt_p)
                rc_rp, out_rp, err_rp = self.journal.run_child(
                    ["git", "worktree", "repair", str(self.plan.wt_p)],
                    cwd=self.plan.primary_repo_p,
                    timeout_s=20,
                    phase="rollback_worktree_restore_repair",
                )
                if rc_rp == 0 and self.plan.wt_p.is_dir() and not self.staged_path.exists():
                    self.journal.update(staged_worktree_path=None)
                    return (True, None)
                return (
                    False,
                    (err_rp or out_rp).strip() or f"git_worktree_restore_repair_failed({rc_rp})",
                )
            return (False, rs_err_text or f"git_worktree_move_restore_failed({rc_rs})")
        except Exception as exc:
            return (False, f"{type(exc).__name__}: {exc}")

    def _relock(self, target_wt: Path) -> tuple[bool, str | None]:
        if not target_wt.exists():
            return (False, "worktree_path_missing")
        own_ok, own_err = _verify_relock_target_ownership(
            target_wt,
            self.plan.expected_wt_token,
            self.plan.expected_wt_git_dir,
            expected_dir_id=self.plan.expected_wt_dir_id,
            repo_cwd=self.plan.primary_repo_p,
        )
        if not own_ok:
            return (False, own_err or "refused_relock_worktree_owner_mismatch")
        if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_RELOCK") == "1":
            return (False, "simulated_worktree_relock_failure")
        if is_worktree_locked(self.plan.primary_repo_p, target_wt) is True:
            return (True, None)
        try:
            rc_lk, out_lk, err_lk = self.journal.run_child(
                [
                    "git",
                    "worktree",
                    "lock",
                    "--reason",
                    f"codex-subagent:{self.agent_name}",
                    str(target_wt),
                ],
                cwd=self.plan.primary_repo_p,
                timeout_s=20,
                phase="rollback_worktree_relock",
            )
            if rc_lk == 0 or (is_worktree_locked(self.plan.primary_repo_p, target_wt) is True):
                return (True, None)
            return (False, (err_lk or out_lk).strip())
        except Exception as exc:
            return (False, f"{type(exc).__name__}: {exc}")

    def _abort_dirty(self, snap: dict[str, Any], phase_label: str) -> int:
        restored_d = True
        restore_err_d: str | None = None
        if self.quarantined:
            restored_d, restore_err_d = self._restore()

        lock_target_d = (self.plan.wt_p if restored_d else self.staged_path) if self.quarantined else self.plan.wt_p
        relocked_d = False
        relock_err_d: str | None = None
        if lock_target_d is not None and lock_target_d.exists():
            if self.unlock_attempted:
                relocked_d, relock_err_d = self._relock(lock_target_d)
            else:
                relocked_d = is_worktree_locked(self.plan.primary_repo_p, lock_target_d) is True

        rolled_back_d, rollback_err_d = self.archive.rollback()
        _, live_d, _ = self.journal.refresh_children()
        staged_still_present = self.staged_path is not None and self.staged_path.exists()
        rb_complete_d = (
            (not live_d)
            and (not self.quarantined or restored_d)
            and (not staged_still_present)
            and (not self.archive.already_archived)
            and (not self.archive.archived_here or rolled_back_d)
            and (not self.unlock_attempted or relocked_d)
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
        self.journal.fail(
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
                    "agent_name": self.agent_name,
                    "worktree_path": str(self.plan.wt_p),
                    "dirty_files": dirty_d,
                    "ignored_files": ignored_d,
                    "others_files": others_d,
                    "snapshot_error": snap.get("error"),
                    "unmerged_commits_on_branch": self.plan.unmerged_commits,
                    "rollback_complete": self.journal.record.get("rollback_complete", False),
                    "session_status": self.journal.record["state"],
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

    def _abort_foreign(self, owned_detail: dict[str, Any], phase_label: str) -> int:
        # If a foreign replacement worktree was moved into `staged_wt_p`, move it right back
        # to `wt_p` so we never delete or strand someone else's worktree. Do NOT stamp our
        # session's lock onto a foreign worktree.
        restored_m = True
        restore_err_m: str | None = None
        if self.quarantined:
            restored_m, restore_err_m = self._restore()

        rolled_back_m, rollback_err_m = self.archive.rollback()
        _, live_m, _ = self.journal.refresh_children()
        err_state_m = "termination_failed" if live_m else "close_needs_recovery"
        keep_sp_m = (
            str(self.staged_path)
            if (self.staged_path is not None and (live_m or self.staged_path.exists()))
            else None
        )
        self.journal.fail(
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
                    "agent_name": self.agent_name,
                    "worktree_path": str(self.plan.wt_p),
                    "detail": owned_detail,
                    "worktree_restored": restored_m,
                    "worktree_restore_error": restore_err_m,
                    "rollback_complete": False,
                    "session_status": self.journal.record["state"],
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

    def _recover_failed_remove(self, rm_detail: str) -> int:
        _, live_before_rb, _ = self.journal.refresh_children()
        relocked = False
        relock_err: str | None = None
        wt_restored = not self.quarantined
        wt_restore_err: str | None = None
        rolled_back_codex = False
        rollback_err: str | None = None
        active_check_p: Path | None = (
            self.staged_path
            if self.quarantined
            else (
                self.staged_path
                if (self.staged_path is not None and self.staged_path.exists())
                else self.plan.wt_p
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
                self.quarantined
                and self.renamed_without_repair
                and not self.remove_attempted
                and self.staged_path is not None
                and self.staged_path.exists()
                and not self.plan.wt_p.exists()
            ):
                wt_restored, wt_restore_err = self._restore()
                if wt_restored:
                    active_check_p = self.plan.wt_p

            if active_check_p is not None and active_check_p.exists():
                wt_intact, wt_integrity_detail = verify_worktree_integrity(
                    self.plan.primary_repo_p, active_check_p, self.snapshot
                )
            else:
                wt_intact = False
                wt_integrity_detail = {"ok": False, "error": "worktree_directory_missing"}

            if (
                self.quarantined
                and not wt_restored
                and self.staged_path is not None
                and self.staged_path.exists()
            ):
                if wt_intact and not self.plan.wt_p.exists():
                    wt_restored, wt_restore_err = self._restore()
                else:
                    wt_restored = False
                    wt_restore_err = (
                        f"original_worktree_path_recreated:{self.plan.wt_p}"
                        if (wt_intact and self.plan.wt_p.exists())
                        else "skipped_restore_worktree_not_intact"
                    )

            # NEVER fall back to `wt_p` when our worktree was quarantined and NOT restored:
            # `wt_p` may now hold a foreign replacement worktree! Always target OUR worktree.
            if self.quarantined:
                lock_target_p = self.plan.wt_p if wt_restored else self.staged_path
            elif self.staged_path is not None and self.staged_path.exists():
                lock_target_p = self.staged_path
            else:
                lock_target_p = self.plan.wt_p
            wt_exists = bool(lock_target_p is not None and lock_target_p.exists())

            if self.unlock_attempted and lock_target_p is not None and lock_target_p.exists():
                relocked, relock_err = self._relock(lock_target_p)

            rolled_back_codex, rollback_err = self.archive.rollback()

            _, live_after_rb, _ = self.journal.refresh_children()
            need_codex_rb = self.archive.archived_here
            need_wt_rb = self.unlock_attempted
            staged_still_present = self.staged_path is not None and self.staged_path.exists()
            rollback_complete = (
                (not live_after_rb)
                and wt_intact
                and (not self.quarantined or wt_restored)
                and (not staged_still_present)
                and (not self.archive.already_archived)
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
        _, live_for_staged, _ = self.journal.refresh_children()
        if self.staged_path is None:
            keep_staged_path = self.journal.record.get("staged_worktree_path")
        elif live_for_staged or self.staged_path.exists() or not self.plan.wt_p.is_dir():
            keep_staged_path = str(self.staged_path)
        else:
            keep_staged_path = None

        relocked_path_str = (
            str(lock_target_p) if (relocked and lock_target_p is not None) else None
        )
        self.journal.fail(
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
            worktree_remove_attempted=self.remove_attempted,
            codex_archive_rolled_back=rolled_back_codex,
            codex_rollback_error=rollback_err,
        )
        print(
            json.dumps(
                {
                    "error": "worktree_remove_failed",
                    "agent_name": self.agent_name,
                    "worktree_path": str(self.plan.wt_p),
                    "staged_worktree_path": self.journal.record.get("staged_worktree_path"),
                    "primary_repo_cwd": str(self.plan.primary_repo_p),
                    "detail": rm_detail,
                    "rollback_complete": self.journal.record.get("rollback_complete", False),
                    "session_status": self.journal.record["state"],
                    "tracked_children": self.journal.record.get("tracked_children", []),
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

    def recover_interrupted(self, exc: BaseException) -> None:
        _, live_ex, _ = self.journal.refresh_children()
        if live_ex:
            self.journal.fail(
                "termination_failed",
                f"unexpected_close_interrupt_with_live_child: {type(exc).__name__}: {exc}",
            )
            return
        active_ex_p: Path | None = (
            self.staged_path
            if self.quarantined
            else (
                self.staged_path
                if (self.staged_path is not None and self.staged_path.exists())
                else self.plan.wt_p
            )
        )
        restored_ex = not self.quarantined
        if (
            self.quarantined
            and self.renamed_without_repair
            and not self.remove_attempted
            and self.staged_path is not None
            and self.staged_path.exists()
            and self.plan.wt_p is not None
            and not self.plan.wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                os.rename(self.staged_path, self.plan.wt_p)
                restored_ex = self.plan.wt_p.is_dir() and not self.staged_path.exists()
                if restored_ex:
                    self.renamed_without_repair = False
                    self.journal.record["staged_worktree_path"] = None
                    active_ex_p = self.plan.wt_p

        if self.plan.want_remove_wt and self.plan.primary_repo_p is not None and self.snapshot is not None:
            if active_ex_p is not None and active_ex_p.exists():
                wt_intact_ex, wt_integrity_ex = verify_worktree_integrity(
                    self.plan.primary_repo_p, active_ex_p, self.snapshot
                )
            else:
                wt_intact_ex = False
                wt_integrity_ex = {"ok": False, "error": "worktree_directory_missing"}
        else:
            wt_intact_ex = not self.remove_attempted
            wt_integrity_ex = None

        if (
            self.quarantined
            and not restored_ex
            and self.staged_path is not None
            and self.staged_path.exists()
            and self.plan.wt_p is not None
            and self.plan.primary_repo_p is not None
            and wt_intact_ex
            and not self.plan.wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                if self.renamed_without_repair:
                    os.rename(self.staged_path, self.plan.wt_p)
                    restored_ex = self.plan.wt_p.is_dir() and not self.staged_path.exists()
                    if restored_ex:
                        self.renamed_without_repair = False
                        self.journal.record["staged_worktree_path"] = None
                else:
                    mv_ex = _run_git(
                        self.plan.primary_repo_p, ["worktree", "move", "-f", "-f", str(self.staged_path), str(self.plan.wt_p)]
                    )
                    restored_ex = mv_ex.returncode == 0 and self.plan.wt_p.is_dir() and not self.staged_path.exists()
                    if not restored_ex:
                        mv_ex_low = (mv_ex.stderr or mv_ex.stdout or "").lower()
                        if (
                            ("submodule" in mv_ex_low or "子模块" in mv_ex_low)
                            and self.staged_path.is_dir()
                            and not self.plan.wt_p.exists()
                        ):
                            os.rename(self.staged_path, self.plan.wt_p)
                            rp_ex = _run_git(self.plan.primary_repo_p, ["worktree", "repair", str(self.plan.wt_p)])
                            restored_ex = rp_ex.returncode == 0 and self.plan.wt_p.is_dir() and not self.staged_path.exists()
                    if restored_ex:
                        self.journal.record["staged_worktree_path"] = None

        if self.quarantined:
            lock_ex_p = self.plan.wt_p if restored_ex else self.staged_path
        elif self.staged_path is not None and self.staged_path.exists():
            lock_ex_p = self.staged_path
        else:
            lock_ex_p = self.plan.wt_p
        relocked_ex = False
        if (
            self.unlock_attempted
            and lock_ex_p is not None
            and lock_ex_p.exists()
            and self.plan.primary_repo_p is not None
        ):
            own_ex_ok, _ = _verify_relock_target_ownership(
                lock_ex_p,
                self.plan.expected_wt_token,
                self.plan.expected_wt_git_dir,
                expected_dir_id=self.plan.expected_wt_dir_id,
                repo_cwd=self.plan.primary_repo_p,
            )
            if own_ex_ok:
                if is_worktree_locked(self.plan.primary_repo_p, lock_ex_p) is True:
                    relocked_ex = True
                else:
                    with contextlib.suppress(Exception):
                        lk = _run_git(
                            self.plan.primary_repo_p,
                            ["worktree", "lock", "--reason", f"codex-subagent:{self.agent_name}", str(lock_ex_p)],
                        )
                        relocked_ex = lk.returncode == 0
        rb_ok, _ = self.archive.rollback()
        _, live_after_ex, _ = self.journal.refresh_children()
        staged_still_ex = self.staged_path is not None and self.staged_path.exists()
        rb_complete = (
            (not live_after_ex)
            and wt_intact_ex
            and (not self.quarantined or restored_ex)
            and (not staged_still_ex)
            and (not self.archive.already_archived)
            and (not self.archive.archived_here or rb_ok)
            and (not self.unlock_attempted or relocked_ex)
        )
        self.journal.fail(
            "termination_failed"
            if live_after_ex
            else (
                "failed"
                if (not self.journal.record.get("external_mutations_started") or rb_complete)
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
