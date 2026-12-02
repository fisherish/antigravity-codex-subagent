"""Git workspace snapshots, worktree registration and ownership checks."""

from __future__ import annotations

import hashlib
import os
import stat
import subprocess
import uuid
from pathlib import Path
from typing import Any

from .settings import canonical_path_key
from .storage import atomic_write_text


def _run_git(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=20,
    )


class GitCommandError(RuntimeError):
    def __init__(self, args: list[str], returncode: int, stderr: str) -> None:
        self.args_list = args
        self.returncode = returncode
        self.stderr = stderr.strip()
        super().__init__(f"git {' '.join(args)} failed (exit {returncode}): {self.stderr}")


def _run_git_checked(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    proc = _run_git(cwd, args)
    if proc.returncode != 0:
        raise GitCommandError(args, proc.returncode, proc.stderr or proc.stdout)
    return proc


def _capture_non_git_snapshot(cwd: Path, max_files: int = 2000) -> dict[str, dict[str, int]]:
    snap: dict[str, dict[str, int]] = {}
    skip_dirs = {".git", "node_modules", "__pycache__", ".venv", "venv"}
    count = 0
    for root, dirs, files in os.walk(cwd):
        dirs[:] = [d for d in dirs if d not in skip_dirs]
        for fn in files:
            p = Path(root) / fn
            try:
                st = p.stat()
                rel = p.relative_to(cwd).as_posix()
                snap[rel] = {"size": st.st_size, "mtime_ns": st.st_mtime_ns}
                count += 1
                if count >= max_files:
                    return snap
            except OSError:
                continue
    return snap


def capture_workspace_baseline(cwd: Path) -> dict[str, Any]:
    baseline: dict[str, Any] = {
        "is_git_repo": False,
        "git_root": None,
        "base_branch": None,
        "base_commit": None,
        "preexisting_status": [],
        "preexisting_untracked": [],
        "non_git_snapshot": None,
    }
    try:
        top = _run_git(cwd, ["rev-parse", "--is-inside-work-tree"])
    except FileNotFoundError:
        baseline["non_git_snapshot"] = _capture_non_git_snapshot(cwd)
        return baseline
    if top.returncode != 0 or top.stdout.strip().lower() != "true":
        baseline["non_git_snapshot"] = _capture_non_git_snapshot(cwd)
        return baseline

    baseline["is_git_repo"] = True
    root_p = _run_git(cwd, ["rev-parse", "--show-toplevel"])
    if root_p.returncode == 0:
        baseline["git_root"] = root_p.stdout.strip()

    br = _run_git(cwd, ["symbolic-ref", "--short", "HEAD"])
    baseline["base_branch"] = br.stdout.strip() if br.returncode == 0 else "DETACHED"

    head = _run_git(cwd, ["rev-parse", "--verify", "HEAD"])
    baseline["base_commit"] = head.stdout.strip() if head.returncode == 0 else "UNBORN_HEAD"

    st = _run_git(cwd, ["status", "--short"])
    if st.returncode == 0:
        baseline["preexisting_status"] = [
            line for line in st.stdout.splitlines() if line.strip()
        ]
    untr = _run_git(cwd, ["ls-files", "--others", "--exclude-standard"])
    if untr.returncode == 0:
        baseline["preexisting_untracked"] = [
            line for line in untr.stdout.splitlines() if line.strip()
        ]
    return baseline


def resolve_primary_repo_root(cwd: Path) -> Path:
    """
    Resolve the canonical primary (main) repository directory for a Git repo or linked
    worktree, so cleanup of derived/forked worktrees never depends on another worktree.
    """
    wt_list = _run_git(cwd, ["worktree", "list", "--porcelain"])
    if wt_list.returncode == 0:
        for line in wt_list.stdout.splitlines():
            if line.startswith("worktree "):
                candidate = Path(line[len("worktree ") :].strip()).resolve()
                if candidate.is_dir():
                    return candidate

    common = _run_git(cwd, ["rev-parse", "--git-common-dir"])
    if common.returncode == 0 and common.stdout.strip():
        cp = Path(common.stdout.strip())
        if not cp.is_absolute():
            cp = (cwd / cp).resolve()
        else:
            cp = cp.resolve()
        if cp.name.lower() == ".git" and cp.parent.is_dir():
            return cp.parent.resolve()

    top = _run_git(cwd, ["rev-parse", "--show-toplevel"])
    if top.returncode == 0 and top.stdout.strip():
        tp = Path(top.stdout.strip()).resolve()
        if tp.is_dir():
            return tp

    return cwd.resolve()


def compute_worktree_target_path(
    state_dir: Path, agent_name: str, custom_dir: str | None = None
) -> Path:
    safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in agent_name)
    return Path(custom_dir).resolve() if custom_dir else (state_dir / "worktrees" / safe_name).resolve()


def resolve_worktree_git_dir(wt_path: Path) -> str | None:
    """
    Resolve the canonical absolute Git admin dir for a worktree (e.g., `<repo>/.git/worktrees/<id>`).
    This identity is immutable across `git worktree move` and distinguishes this specific worktree
    from any foreign worktree later created at the same path.
    """
    if not wt_path.is_dir():
        return None
    p = _run_git(wt_path, ["rev-parse", "--git-dir"])
    if p.returncode != 0 or not p.stdout.strip():
        return None
    gd = Path(p.stdout.strip())
    if not gd.is_absolute():
        gd = (wt_path / gd).resolve()
    else:
        gd = gd.resolve()
    return str(gd)


def _list_worktree_registrations(repo_cwd: Path) -> list[dict[str, Any]] | None:
    """Parse all entries from `git worktree list --porcelain`."""
    wt_list = _run_git(repo_cwd, ["worktree", "list", "--porcelain"])
    if wt_list.returncode != 0:
        return None
    entries: list[dict[str, Any]] = []
    cur: dict[str, Any] | None = None
    for raw_line in wt_list.stdout.splitlines() + [""]:
        line = raw_line.strip()
        if not line:
            if cur is not None:
                entries.append(cur)
            cur = None
        elif line.startswith("worktree "):
            cur = {
                "path": line[len("worktree ") :].strip(),
                "head": None,
                "branch": None,
                "locked": False,
                "lock_reason": None,
                "prunable": False,
            }
        elif cur is not None:
            if line.startswith("HEAD "):
                cur["head"] = line[len("HEAD ") :].strip()
            elif line.startswith("branch "):
                raw_br = line[len("branch ") :].strip()
                cur["branch"] = (
                    raw_br[len("refs/heads/") :]
                    if raw_br.startswith("refs/heads/")
                    else raw_br
                )
            elif line == "locked":
                cur["locked"] = True
                cur["lock_reason"] = ""
            elif line.startswith("locked "):
                cur["locked"] = True
                cur["lock_reason"] = line[len("locked ") :].strip()
            elif line == "prunable" or line.startswith("prunable "):
                cur["prunable"] = True
    return entries


def inspect_worktree_registration(repo_cwd: Path, wt_path: Path) -> dict[str, Any] | None:
    """
    Parse `git worktree list --porcelain` for `wt_path`.
    Returns {"path", "head", "branch", "locked", "lock_reason", "prunable"} or None.
    """
    entries = _list_worktree_registrations(repo_cwd)
    if entries is None:
        return None
    target_key = canonical_path_key(wt_path)
    for item in entries:
        if canonical_path_key(item["path"]) == target_key:
            return item
    return None


WORKTREE_OWNER_TOKEN_FILENAME = "codex-subagent-owner"


def stamp_worktree_owner_token(wt_path: Path, agent_name: str) -> tuple[str | None, str | None]:
    """
    Write a unique ownership token inside `<worktree_git_dir>/codex-subagent-owner`
    (invisible to `git status`, preserved across `git worktree move`, wiped on
    `git worktree remove`). Returns (worktree_git_dir, token).
    """
    gd = resolve_worktree_git_dir(wt_path)
    if not gd:
        return (None, None)
    token = f"{agent_name}:{uuid.uuid4().hex}"
    atomic_write_text(Path(gd) / WORKTREE_OWNER_TOKEN_FILENAME, token)
    return (gd, token)


def read_worktree_owner_token(wt_path: Path) -> str | None:
    gd = resolve_worktree_git_dir(wt_path)
    if not gd:
        return None
    marker = Path(gd) / WORKTREE_OWNER_TOKEN_FILENAME
    try:
        if marker.is_file():
            return marker.read_text(encoding="utf-8", errors="replace").strip()
    except OSError:
        return None
    return None


def is_reparse_point(path: Path) -> bool:
    """Return True if `path` is a symlink or Windows NTFS directory junction."""
    try:
        if path.is_symlink():
            return True
        if hasattr(path, "is_junction") and path.is_junction():
            return True
    except OSError:
        return True
    return False


def get_dir_identity(path: Path) -> list[int] | None:
    """
    Return stable filesystem directory identity `[st_dev, st_ino]` via non-following `lstat`.
    On Windows NTFS (Python 3.12+), `(st_dev, st_ino)` is the Volume Serial Number + 64-bit
    File Index, preserved across same-volume `os.rename` / `git worktree move` and distinct
    for any recreated/replacement directory. Returns None for reparse points or non-dirs.
    """
    if is_reparse_point(path):
        return None
    try:
        st = os.lstat(path)
    except OSError:
        return None
    if not stat.S_ISDIR(st.st_mode):
        return None
    if not st.st_ino:
        return None
    return [int(st.st_dev), int(st.st_ino)]


def _gitdir_file_points_to_worktree(git_dir: Path, wt_path: Path) -> bool:
    """Return True ONLY if `<git_dir>/gitdir` resolves directly to `<wt_path>/.git`."""
    gitdir_file = git_dir / "gitdir"
    try:
        if not gitdir_file.is_file():
            return False
        gitfile_ref = gitdir_file.read_text(encoding="utf-8", errors="replace").strip()
        if not gitfile_ref:
            return False
        raw_ref = Path(gitfile_ref)
        resolved_gitfile = raw_ref if raw_ref.is_absolute() else (git_dir / raw_ref)
        if resolved_gitfile.name != ".git":
            return False
        return canonical_path_key(resolved_gitfile.parent) == canonical_path_key(wt_path)
    except OSError:
        return False


def _verify_relock_target_ownership(
    target_wt: Path,
    expected_token: str | None,
    expected_git_dir: str | None = None,
    expected_dir_id: list[int] | None = None,
    repo_cwd: Path | None = None,
) -> tuple[bool, str | None]:
    """
    Fail-closed ownership guard before rollback `git worktree lock` (or broken-worktree recovery):
    1) Reject reparse points (symlinks / Windows NTFS junctions) and directory-identity mismatches.
    2) If `target_wt/.git` exists, require cryptographic `codex-subagent-owner` token match,
       `expected_git_dir` match, exact bidirectional `<git_dir>/gitdir -> <target_wt>/.git`
       backlink, and single primary-repo registration (when `repo_cwd` is provided).
    3) If `target_wt/.git` was deleted by a partial `git worktree remove`, verify that
       `<expected_git_dir>/codex-subagent-owner` still holds `expected_token`,
       `<expected_git_dir>/gitdir` points directly to `<target_wt>/.git`, AND (when
       `expected_dir_id` is present) `get_dir_identity(target_wt) == expected_dir_id`.
    Never allows locking a foreign or reused worktree directory.
    """
    if not target_wt.exists():
        return (False, "worktree_path_missing")
    if is_reparse_point(target_wt):
        return (False, "refused_relock_worktree_reparse_point")
    if not expected_token:
        return (False, "refused_relock_worktree_owner_token_missing")
    if expected_dir_id is not None:
        actual_dir_id = get_dir_identity(target_wt)
        if actual_dir_id != expected_dir_id:
            return (False, "refused_relock_worktree_dir_identity_mismatch")
    if (target_wt / ".git").exists():
        actual_tok = read_worktree_owner_token(target_wt)
        if actual_tok != expected_token:
            return (False, "refused_relock_worktree_owner_token_mismatch")
        actual_gd = resolve_worktree_git_dir(target_wt)
        if not actual_gd:
            return (False, "refused_relock_worktree_git_dir_unreadable")
        if expected_git_dir and canonical_path_key(actual_gd) != canonical_path_key(expected_git_dir):
            return (False, "refused_relock_worktree_git_dir_mismatch")
        if not _gitdir_file_points_to_worktree(Path(actual_gd), target_wt):
            return (False, "refused_relock_worktree_backlink_mismatch")
        if repo_cwd is not None:
            all_regs = _list_worktree_registrations(repo_cwd)
            if all_regs is None:
                return (False, "refused_relock_worktree_registration_list_failed")
            tk = canonical_path_key(target_wt)
            matches = [it for it in all_regs if canonical_path_key(it["path"]) == tk]
            if len(matches) != 1:
                return (False, "refused_relock_worktree_registration_mismatch")
        return (True, None)
    if expected_git_dir:
        gd_p = Path(expected_git_dir)
        marker = gd_p / WORKTREE_OWNER_TOKEN_FILENAME
        try:
            if (
                marker.is_file()
                and marker.read_text(encoding="utf-8", errors="replace").strip() == expected_token
                and _gitdir_file_points_to_worktree(gd_p, target_wt)
            ):
                return (True, None)
        except OSError:
            pass
    return (False, "refused_relock_worktree_owner_unverifiable")


def _worktree_has_initialized_submodules(wt_path: Path) -> bool:
    """
    Return True if `wt_path` contains any initialized submodule (index gitlink mode 160000
    whose working directory has a `.git` file or directory, or a populated worktree
    `modules` directory). Mirrors Git's `validate_no_submodules` guard in `builtin/worktree.c`.
    """
    gd = resolve_worktree_git_dir(wt_path)
    if gd and (Path(gd) / "modules").is_dir():
        try:
            if any((Path(gd) / "modules").iterdir()):
                return True
        except OSError:
            pass
    ls = _run_git(wt_path, ["ls-files", "--stage", "-z"])
    if ls.returncode != 0 or not ls.stdout:
        return False
    for rec in ls.stdout.split("\x00"):
        if not rec or "\t" not in rec:
            continue
        meta, rel = rec.split("\t", 1)
        if meta.startswith("160000 ") and (wt_path / rel / ".git").exists():
            return True
    return False


def find_registered_worktree_by_gitdir(
    repo_cwd: Path, expected_git_dir: str | None, expected_token: str | None = None
) -> Path | None:
    """
    Find a currently registered worktree directory belonging to this session
    (matching immutable `expected_token` first if present, else `expected_git_dir`).
    """
    entries = _list_worktree_registrations(repo_cwd)
    if not entries:
        return None
    if expected_token:
        for item in entries:
            cand = Path(item["path"])
            if not cand.is_dir():
                continue
            if read_worktree_owner_token(cand) == expected_token:
                return cand.resolve()
        return None
    if not expected_git_dir:
        return None
    exp_key = canonical_path_key(expected_git_dir)
    for item in entries:
        cand = Path(item["path"])
        if not cand.is_dir():
            continue
        actual_gd = resolve_worktree_git_dir(cand)
        if actual_gd and canonical_path_key(actual_gd) == exp_key:
            return cand.resolve()
    return None


def verify_worktree_ownership(
    repo_cwd: Path,
    wt_path: Path,
    agent_name: str,
    expected_git_dir: str | None,
    expected_branch: str | None,
    expected_token: str | None = None,
    allow_missing_gitfile: bool = False,
    expected_dir_id: list[int] | None = None,
    allow_unrepaired_from_path: Path | None = None,
) -> tuple[bool, dict[str, Any]]:
    """
    Fail-closed ownership verification for managed worktree removal.
    Requires a pre-recorded cryptographic `worktree_token` inside
    `<worktree_git_dir>/codex-subagent-owner` (created at `spawn`/`fork` time),
    rejects symlinks/NTFS junctions and directory-identity mismatches, and verifies
    bidirectional `<git_dir>/gitdir -> <wt_path>/.git` + single primary-repo registration.
    When `allow_missing_gitfile=True` (recovery after a prior partial delete wiped
    `<wt_path>/.git`), requires `expected_dir_id` match + `<expected_git_dir>` token +
    exact `.git` backlink + single registration ONLY when `<wt_path>/.git` is absent.
    When `allow_unrepaired_from_path` is provided (recovery after a crash between
    atomic `os.rename` and `git worktree repair`), permits `<git_dir>/gitdir` to point
    to `<allow_unrepaired_from_path>/.git` ONLY when `allow_unrepaired_from_path` no
    longer exists and token + `git_dir` + `dir_id` all match.
    """
    if not expected_token:
        return (
            False,
            {
                "reason": "worktree_owner_token_missing_legacy_session",
                "worktree_path": str(wt_path),
            },
        )

    if is_reparse_point(wt_path):
        return (
            False,
            {
                "reason": "worktree_is_reparse_point",
                "worktree_path": str(wt_path),
            },
        )

    actual_dir_id = get_dir_identity(wt_path)
    if expected_dir_id is not None and actual_dir_id != expected_dir_id:
        return (
            False,
            {
                "reason": "worktree_dir_identity_mismatch",
                "expected_dir_id": expected_dir_id,
                "actual_dir_id": actual_dir_id,
                "worktree_path": str(wt_path),
            },
        )

    if not (wt_path / ".git").exists():
        if allow_missing_gitfile and expected_git_dir and wt_path.is_dir():
            if expected_dir_id is None or actual_dir_id != expected_dir_id:
                return (
                    False,
                    {
                        "reason": "worktree_dir_identity_unverifiable_missing_gitfile",
                        "expected_dir_id": expected_dir_id,
                        "actual_dir_id": actual_dir_id,
                        "worktree_path": str(wt_path),
                    },
                )
            ok_broken, broken_err = _verify_relock_target_ownership(
                wt_path, expected_token, expected_git_dir, expected_dir_id=expected_dir_id
            )
            if ok_broken:
                all_regs_b = _list_worktree_registrations(repo_cwd)
                if all_regs_b is not None:
                    wk = canonical_path_key(wt_path)
                    m_regs_b = [it for it in all_regs_b if canonical_path_key(it["path"]) == wk]
                    if len(m_regs_b) > 1:
                        return (
                            False,
                            {
                                "reason": "worktree_duplicate_git_registration",
                                "worktree_path": str(wt_path),
                                "matching_count": len(m_regs_b),
                            },
                        )
                    if (
                        len(m_regs_b) == 1
                        and not (wt_path / ".git").exists()
                        and get_dir_identity(wt_path) == expected_dir_id
                    ):
                        reg_b = m_regs_b[0]
                        return (
                            True,
                            {
                                "actual_git_dir": expected_git_dir,
                                "branch": reg_b.get("branch"),
                                "lock_reason": reg_b.get("lock_reason"),
                                "missing_gitfile_partial_delete": True,
                            },
                        )
            return (
                False,
                {
                    "reason": broken_err or "worktree_owner_token_mismatch",
                    "expected_token_present": True,
                    "actual_token_present": False,
                    "worktree_path": str(wt_path),
                },
            )
        return (
            False,
            {
                "reason": "worktree_owner_token_mismatch",
                "expected_token_present": True,
                "actual_token_present": False,
                "worktree_path": str(wt_path),
            },
        )

    actual_gd = resolve_worktree_git_dir(wt_path)
    actual_token = read_worktree_owner_token(wt_path)
    if actual_token != expected_token:
        return (
            False,
            {
                "reason": "worktree_owner_token_mismatch",
                "expected_token_present": True,
                "actual_token_present": actual_token is not None,
                "worktree_path": str(wt_path),
            },
        )
    if expected_git_dir:
        if not actual_gd:
            return (
                False,
                {
                    "reason": "worktree_git_dir_unreadable",
                    "expected_git_dir": expected_git_dir,
                    "worktree_path": str(wt_path),
                },
            )
        if canonical_path_key(actual_gd) != canonical_path_key(expected_git_dir):
            return (
                False,
                {
                    "reason": "worktree_git_dir_mismatch",
                    "expected_git_dir": expected_git_dir,
                    "actual_git_dir": actual_gd,
                    "worktree_path": str(wt_path),
                },
            )

    all_regs = _list_worktree_registrations(repo_cwd)
    if all_regs is None:
        return (
            False,
            {
                "reason": "worktree_registration_list_failed",
                "worktree_path": str(wt_path),
            },
        )
    wt_key = canonical_path_key(wt_path)
    matching_regs = [item for item in all_regs if canonical_path_key(item["path"]) == wt_key]
    unrepaired_staged = False
    reg_target_for_backlink = wt_path
    if not matching_regs:
        if (
            allow_unrepaired_from_path is not None
            and not allow_unrepaired_from_path.exists()
            and actual_gd
            and _gitdir_file_points_to_worktree(Path(actual_gd), allow_unrepaired_from_path)
        ):
            orig_k = canonical_path_key(allow_unrepaired_from_path)
            orig_regs = [it for it in all_regs if canonical_path_key(it["path"]) == orig_k]
            if len(orig_regs) == 1:
                matching_regs = orig_regs
                unrepaired_staged = True
                reg_target_for_backlink = allow_unrepaired_from_path
    if not matching_regs:
        return (
            False,
            {
                "reason": "worktree_not_registered_in_primary_repo",
                "worktree_path": str(wt_path),
            },
        )
    if len(matching_regs) > 1:
        return (
            False,
            {
                "reason": "worktree_duplicate_git_registration",
                "worktree_path": str(wt_path),
                "matching_count": len(matching_regs),
            },
        )
    reg_info = matching_regs[0]

    # Re-confirm token, dir_id, git_dir, and exact `.git` backlink AFTER registration lookup
    # so a swap between token read and Git registration lookup cannot pass verification.
    if is_reparse_point(wt_path):
        return (
            False,
            {
                "reason": "worktree_became_reparse_point_during_verification",
                "worktree_path": str(wt_path),
            },
        )
    if expected_dir_id is not None and get_dir_identity(wt_path) != expected_dir_id:
        return (
            False,
            {
                "reason": "worktree_dir_identity_changed_during_verification",
                "worktree_path": str(wt_path),
            },
        )
    post_gd = resolve_worktree_git_dir(wt_path)
    post_token = read_worktree_owner_token(wt_path)
    if post_token != expected_token or (
        expected_git_dir
        and (not post_gd or canonical_path_key(post_gd) != canonical_path_key(expected_git_dir))
    ):
        return (
            False,
            {
                "reason": "worktree_owner_token_changed_during_verification",
                "expected_token_present": True,
                "actual_token_present": post_token is not None,
                "worktree_path": str(wt_path),
            },
        )
    if post_gd and not _gitdir_file_points_to_worktree(Path(post_gd), reg_target_for_backlink):
        return (
            False,
            {
                "reason": "worktree_gitdir_pointer_mismatch",
                "actual_git_dir": post_gd,
                "worktree_path": str(wt_path),
            },
        )

    return (
        True,
        {
            "actual_git_dir": post_gd or actual_gd,
            "branch": reg_info.get("branch"),
            "lock_reason": reg_info.get("lock_reason"),
            "missing_gitfile_partial_delete": False,
            "unrepaired_staged_recovery": unrepaired_staged,
        },
    )


def is_worktree_locked(repo_cwd: Path, wt_path: Path) -> bool | None:
    """Inspect `git worktree list --porcelain` to check if `wt_path` is currently locked."""
    info = inspect_worktree_registration(repo_cwd, wt_path)
    if info is None:
        return None
    return bool(info["locked"])


def _hash_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while True:
            chunk = f.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _snapshot_single_path(
    wt_path: Path, rel: str, label: str
) -> tuple[tuple[str, str, int, str] | None, str | None]:
    """
    Capture fail-closed metadata + SHA-256 content hash (or symlink target) for a single
    relative path inside `wt_path`. Returns (entry_tuple, error_str).
    """
    fp = wt_path / rel
    try:
        st = fp.lstat()
    except OSError as exc:
        return (None, f"{label}_lstat_failed:{rel}: {exc}")
    mode = st.st_mode
    if stat.S_ISLNK(mode):
        try:
            link_target = os.readlink(fp)
        except OSError as exc:
            return (None, f"{label}_readlink_failed:{rel}: {exc}")
        return ((rel, "symlink", int(st.st_size), link_target), None)
    if stat.S_ISREG(mode):
        try:
            digest = _hash_file_sha256(fp)
        except OSError as exc:
            return (None, f"{label}_read_failed:{rel}: {exc}")
        return ((rel, "file", int(st.st_size), digest), None)
    if stat.S_ISDIR(mode):
        return (None, f"{label}_nested_dir_unverifiable:{rel}")
    return (None, f"{label}_unsupported_file_type:{rel}: mode={oct(mode)}")


def capture_worktree_integrity_snapshot(repo_cwd: Path, wt_path: Path) -> dict[str, Any]:
    """
    Capture a fail-closed Git + filesystem integrity snapshot of a managed worktree
    BEFORE `git worktree unlock`/`move`/`remove`, hashing BOTH modified tracked files
    AND untracked/ignored files so rollback can prove zero partial deletion or content
    change occurred before ever claiming `rollback_complete=True`.
    """
    if not wt_path.is_dir():
        return {"ok": False, "error": "worktree_directory_missing"}
    if not (wt_path / ".git").exists():
        return {"ok": False, "error": "worktree_gitfile_missing"}

    reg_info = inspect_worktree_registration(repo_cwd, wt_path)
    if reg_info is None:
        return {"ok": False, "error": "worktree_not_registered_in_git"}
    if reg_info.get("prunable"):
        return {"ok": False, "error": "worktree_marked_prunable"}

    top_p = _run_git(wt_path, ["rev-parse", "--show-toplevel"])
    if top_p.returncode != 0 or not top_p.stdout.strip():
        return {
            "ok": False,
            "error": f"rev_parse_toplevel_failed: {(top_p.stderr or top_p.stdout).strip()}",
        }
    toplevel_key = canonical_path_key(top_p.stdout.strip())
    if toplevel_key != canonical_path_key(wt_path):
        return {
            "ok": False,
            "error": f"worktree_toplevel_mismatch: got {top_p.stdout.strip()}",
        }

    head_p = _run_git(wt_path, ["rev-parse", "--verify", "HEAD"])
    if head_p.returncode != 0 or not head_p.stdout.strip():
        return {
            "ok": False,
            "error": f"rev_parse_head_failed: {(head_p.stderr or head_p.stdout).strip()}",
        }
    head_sha = head_p.stdout.strip()

    cached_p = _run_git(wt_path, ["ls-files", "--cached", "--stage", "-z"])
    if cached_p.returncode != 0:
        return {
            "ok": False,
            "error": f"ls_files_cached_failed: {(cached_p.stderr or cached_p.stdout).strip()}",
        }
    cached_hash = hashlib.sha256(
        cached_p.stdout.encode("utf-8", errors="surrogateescape")
    ).hexdigest()

    del_p = _run_git(wt_path, ["ls-files", "--deleted", "-z"])
    if del_p.returncode != 0:
        return {
            "ok": False,
            "error": f"ls_files_deleted_failed: {(del_p.stderr or del_p.stdout).strip()}",
        }
    deleted_files = sorted(x for x in del_p.stdout.split("\x00") if x)
    deleted_set = set(deleted_files)

    mod_p = _run_git(wt_path, ["ls-files", "--modified", "-z"])
    if mod_p.returncode != 0:
        return {
            "ok": False,
            "error": f"ls_files_modified_failed: {(mod_p.stderr or mod_p.stdout).strip()}",
        }
    modified_tracked_meta: list[tuple[str, str, int, str]] = []
    for rel in sorted(
        {x for x in mod_p.stdout.split("\x00") if x and x not in deleted_set}
    ):
        entry, err = _snapshot_single_path(wt_path, rel, "tracked_modified")
        if err is not None or entry is None:
            return {"ok": False, "error": err or f"tracked_modified_failed:{rel}"}
        modified_tracked_meta.append(entry)

    st_p = _run_git(wt_path, ["status", "--porcelain=v1", "--ignored=matching", "-uall", "-z"])
    if st_p.returncode != 0:
        return {
            "ok": False,
            "error": f"git_status_failed: {(st_p.stderr or st_p.stdout).strip()}",
        }
    status_entries = [x for x in st_p.stdout.split("\x00") if x]

    others_p = _run_git(wt_path, ["ls-files", "--others", "-z"])
    if others_p.returncode != 0:
        return {
            "ok": False,
            "error": f"ls_files_others_failed: {(others_p.stderr or others_p.stdout).strip()}",
        }
    others_meta: list[tuple[str, str, int, str]] = []
    for rel in sorted({x for x in others_p.stdout.split("\x00") if x}):
        entry, err = _snapshot_single_path(wt_path, rel, "others")
        if err is not None or entry is None:
            return {"ok": False, "error": err or f"others_failed:{rel}"}
        others_meta.append(entry)

    return {
        "ok": True,
        "toplevel_key": toplevel_key,
        "head": head_sha,
        "cached_hash": cached_hash,
        "deleted_files": deleted_files,
        "modified_tracked_meta": modified_tracked_meta,
        "status_entries": status_entries,
        "others_meta": others_meta,
    }


def verify_worktree_integrity(
    repo_cwd: Path, wt_path: Path, pre_snap: dict[str, Any] | None
) -> tuple[bool, dict[str, Any]]:
    """
    Verify after a failed/timed-out `git worktree unlock`/`move`/`remove` that the worktree
    directory, Git registration, HEAD, index, tracked files (including unstaged content
    hashes), and untracked/ignored files are completely unchanged compared to `pre_snap`.
    Fail-closed on any discrepancy or error.
    """
    if not isinstance(pre_snap, dict) or not pre_snap.get("ok"):
        return (
            False,
            {
                "reason": "pre_remove_snapshot_unavailable",
                "detail": (pre_snap or {}).get("error")
                if isinstance(pre_snap, dict)
                else "missing_snapshot",
            },
        )
    post_snap = capture_worktree_integrity_snapshot(repo_cwd, wt_path)
    if not post_snap.get("ok"):
        return (
            False,
            {
                "reason": "worktree_post_failure_check_failed",
                "detail": post_snap.get("error"),
            },
        )
    if post_snap["toplevel_key"] != pre_snap["toplevel_key"]:
        return (False, {"reason": "worktree_toplevel_mismatch"})
    if post_snap["head"] != pre_snap["head"]:
        return (
            False,
            {
                "reason": "worktree_head_changed",
                "before": pre_snap["head"],
                "after": post_snap["head"],
            },
        )
    if post_snap["cached_hash"] != pre_snap["cached_hash"]:
        return (False, {"reason": "worktree_index_changed"})
    if post_snap["deleted_files"] != pre_snap["deleted_files"]:
        newly_deleted = sorted(
            set(post_snap["deleted_files"]) - set(pre_snap["deleted_files"])
        )
        return (
            False,
            {
                "reason": "tracked_files_partially_deleted",
                "newly_deleted_files": newly_deleted,
                "deleted_files": post_snap["deleted_files"],
            },
        )
    if post_snap.get("modified_tracked_meta") != pre_snap.get("modified_tracked_meta"):
        pre_mod = {item[0]: item[1:] for item in (pre_snap.get("modified_tracked_meta") or [])}
        post_mod = {item[0]: item[1:] for item in (post_snap.get("modified_tracked_meta") or [])}
        changed_tracked = sorted(
            k for k in pre_mod if k in post_mod and pre_mod[k] != post_mod[k]
        )[:50]
        added_tracked = sorted(k for k in post_mod if k not in pre_mod)[:50]
        removed_tracked = sorted(k for k in pre_mod if k not in post_mod)[:50]
        return (
            False,
            {
                "reason": "tracked_files_content_changed",
                "changed_files": changed_tracked,
                "added_files": added_tracked,
                "removed_files": removed_tracked,
            },
        )
    if post_snap["status_entries"] != pre_snap["status_entries"]:
        pre_set = set(pre_snap["status_entries"])
        post_set = set(post_snap["status_entries"])
        return (
            False,
            {
                "reason": "worktree_status_changed",
                "added_status": sorted(post_set - pre_set)[:50],
                "removed_status": sorted(pre_set - post_set)[:50],
            },
        )
    if post_snap["others_meta"] != pre_snap["others_meta"]:
        pre_map = {item[0]: item[1:] for item in pre_snap["others_meta"]}
        post_map = {item[0]: item[1:] for item in post_snap["others_meta"]}
        missing_others = sorted(k for k in pre_map if k not in post_map)[:50]
        added_others = sorted(k for k in post_map if k not in pre_map)[:50]
        changed_others = sorted(
            k for k in pre_map if k in post_map and pre_map[k] != post_map[k]
        )[:50]
        return (
            False,
            {
                "reason": "untracked_or_ignored_files_changed",
                "missing_files": missing_others,
                "added_files": added_others,
                "changed_files": changed_others,
            },
        )
    return (True, {"reason": "verified_intact"})


def create_managed_worktree(
    state_dir: Path, repo_cwd: Path, agent_name: str, custom_dir: str | None = None
) -> tuple[Path, str]:
    """Create a clean, locked Git worktree branched from HEAD for strict change attribution."""
    head = _run_git(repo_cwd, ["rev-parse", "--verify", "HEAD"])
    if head.returncode != 0:
        raise RuntimeError(
            "Cannot create --worktree in a Git repository with no initial commit (UNBORN_HEAD)."
        )
    safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in agent_name)
    branch = f"codex/{safe_name}-{uuid.uuid4().hex[:6]}"
    wt_root = compute_worktree_target_path(state_dir, agent_name, custom_dir=custom_dir)
    if wt_root.exists():
        raise RuntimeError(f"Worktree target directory already exists: {wt_root}")
    wt_root.parent.mkdir(parents=True, exist_ok=True)

    add_proc = _run_git(repo_cwd, ["worktree", "add", "-b", branch, str(wt_root), "HEAD"])
    if add_proc.returncode != 0:
        raise RuntimeError(f"git worktree add failed: {add_proc.stderr.strip()}")
    # Lock worktree so nothing silently auto-prunes it
    _run_git(repo_cwd, ["worktree", "lock", "--reason", f"codex-subagent:{agent_name}", str(wt_root)])
    return (wt_root.resolve(), branch)


def _worktree_requested(worktree: Any, worktree_dir: Any) -> bool:
    """Return True if isolated worktree mode is requested via --worktree or --worktree-dir."""
    return bool(worktree) or bool(str(worktree_dir or "").strip())


def _normalize_worktree_dir(worktree_dir: Any) -> str | None:
    s = str(worktree_dir or "").strip()
    return s or None
