"""Check for plugin updates and fast-forward clean checkouts."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from .settings import DEFAULT_AUTO_UPDATE_MODE, DEFAULT_UPDATE_COOLDOWN_HOURS, PLUGIN_ROOT
from .storage import atomic_write_json, get_state_dir, now_iso


def _run_update_git(
    repo_dir: Path,
    git_args: list[str],
    *,
    timeout_s: float = 15.0,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["GCM_INTERACTIVE"] = "never"
    return subprocess.run(
        ["git", *git_args],
        cwd=str(repo_dir),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout_s,
        env=env,
    )


def _read_plugin_version(repo_dir: Path) -> str | None:
    pj = repo_dir / "plugin.json"
    if not pj.is_file():
        return None
    try:
        data = json.loads(pj.read_text(encoding="utf-8"))
        val = data.get("version")
        return str(val) if val else None
    except Exception:
        return None


@contextlib.contextmanager
def _update_lock(state_dir: Path, timeout_s: float = 5.0):
    lock_path = state_dir / "update.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    f = open(lock_path, "a+", encoding="utf-8")
    deadline = time.monotonic() + timeout_s
    acquired = False
    try:
        while True:
            try:
                if os.name == "nt":
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("update_lock_busy")
                time.sleep(0.05)
        yield
    finally:
        if acquired:
            with contextlib.suppress(OSError):
                if os.name == "nt":
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        with contextlib.suppress(Exception):
            f.close()


def _parse_auto_update_mode() -> str:
    raw = (os.environ.get("CODEX_SUBAGENT_AUTO_UPDATE") or DEFAULT_AUTO_UPDATE_MODE).strip().lower()
    if raw in ("auto", "1", "true", "on", "yes", "enabled", "enable"):
        return "auto"
    if raw in ("check", "check-only", "notify", "notify-only"):
        return "check"
    return "off"


def _resolve_cooldown_hours(explicit: float | None) -> float:
    if explicit is not None:
        return max(0.0, float(explicit))
    env_val = os.environ.get("CODEX_SUBAGENT_UPDATE_COOLDOWN_HOURS")
    if env_val:
        try:
            return max(0.0, float(env_val))
        except ValueError:
            pass
    return DEFAULT_UPDATE_COOLDOWN_HOURS


def run_plugin_git_update(
    *,
    repo_dir: Path,
    state_dir: Path,
    check_only: bool = False,
    force: bool = False,
    remote: str = "origin",
    branch: str | None = None,
    cooldown_hours: float = DEFAULT_UPDATE_COOLDOWN_HOURS,
    timeout_s: float = 15.0,
    hook_mode: bool = False,
) -> dict[str, Any]:
    cache_path = state_dir / "update_state.json"
    now_epoch = time.time()
    result: dict[str, Any] = {
        "repo_dir": str(repo_dir),
        "remote": remote,
        "branch": branch,
        "status": "unknown",
        "updated": False,
        "check_only": check_only,
        "checked_at": now_iso(),
    }

    if hook_mode:
        mode = _parse_auto_update_mode()
        result["auto_update_mode"] = mode
        if mode == "off":
            result["status"] = "disabled"
            return result
        if mode == "check":
            check_only = True
            result["check_only"] = True

    if not force and hook_mode and cooldown_hours > 0 and cache_path.is_file():
        try:
            prev = json.loads(cache_path.read_text(encoding="utf-8"))
            last_ts = float(prev.get("last_check_epoch") or 0.0)
            if (now_epoch - last_ts) < (cooldown_hours * 3600.0):
                result["status"] = "cooldown_skipped"
                result["next_check_in_seconds"] = int(
                    max(0.0, cooldown_hours * 3600.0 - (now_epoch - last_ts))
                )
                return result
        except Exception:
            pass

    def _save_cache(payload: dict[str, Any]) -> None:
        cache_obj = {
            "last_check_epoch": now_epoch,
            "checked_at": payload.get("checked_at"),
            "status": payload.get("status"),
            "local_sha": payload.get("local_sha"),
            "remote_sha": payload.get("remote_sha"),
            "version": payload.get("version_after") or payload.get("version_before"),
        }
        with contextlib.suppress(Exception):
            atomic_write_json(cache_path, cache_obj)

    if not repo_dir.is_dir():
        result["status"] = "repo_dir_missing"
        return result

    try:
        inside = _run_update_git(repo_dir, ["rev-parse", "--is-inside-work-tree"], timeout_s=5.0)
    except Exception as exc:
        result["status"] = "git_unavailable"
        result["error"] = str(exc)
        return result

    if inside.returncode != 0 or inside.stdout.strip().lower() != "true":
        result["status"] = "not_a_git_repo"
        return result

    # Verify target remote exists
    rem = _run_update_git(repo_dir, ["remote", "get-url", remote], timeout_s=5.0)
    if rem.returncode != 0:
        result["status"] = "remote_not_configured"
        result["error"] = (rem.stderr or rem.stdout).strip()
        _save_cache(result)
        return result
    result["remote_url"] = rem.stdout.strip()

    # Determine branch (detached HEAD is detected safely)
    cur_br = _run_update_git(repo_dir, ["symbolic-ref", "--quiet", "--short", "HEAD"], timeout_s=5.0)
    detached = cur_br.returncode != 0 or not cur_br.stdout.strip()
    active_branch = branch or (cur_br.stdout.strip() if not detached else None)
    result["branch"] = active_branch
    result["detached_head"] = detached
    result["version_before"] = _read_plugin_version(repo_dir)

    head_cp = _run_update_git(repo_dir, ["rev-parse", "--short", "HEAD"], timeout_s=5.0)
    if head_cp.returncode == 0:
        result["local_sha"] = head_cp.stdout.strip()

    if detached or not active_branch:
        result["status"] = "skipped_detached_head"
        _save_cache(result)
        return result

    try:
        with _update_lock(state_dir, timeout_s=3.0 if hook_mode else 10.0):
            try:
                fetch_cp = _run_update_git(
                    repo_dir, ["fetch", "--quiet", remote, active_branch], timeout_s=timeout_s
                )
            except subprocess.TimeoutExpired:
                result["status"] = "fetch_timeout"
                result["error"] = f"git fetch timed out after {timeout_s}s"
                _save_cache(result)
                return result

            if fetch_cp.returncode != 0:
                result["status"] = "fetch_failed"
                result["error"] = (fetch_cp.stderr or fetch_cp.stdout).strip()
                _save_cache(result)
                return result

            upstream_ref = f"{remote}/{active_branch}"
            rem_sha_cp = _run_update_git(
                repo_dir, ["rev-parse", "--short", upstream_ref], timeout_s=5.0
            )
            if rem_sha_cp.returncode != 0:
                result["status"] = "upstream_ref_missing"
                result["error"] = (rem_sha_cp.stderr or rem_sha_cp.stdout).strip()
                _save_cache(result)
                return result
            result["remote_sha"] = rem_sha_cp.stdout.strip()

            counts_cp = _run_update_git(
                repo_dir,
                ["rev-list", "--left-right", "--count", f"HEAD...{upstream_ref}"],
                timeout_s=5.0,
            )
            if counts_cp.returncode != 0:
                result["status"] = "rev_list_failed"
                result["error"] = (counts_cp.stderr or counts_cp.stdout).strip()
                _save_cache(result)
                return result

            parts = counts_cp.stdout.strip().split()
            ahead = int(parts[0]) if len(parts) >= 1 else 0
            behind = int(parts[1]) if len(parts) >= 2 else 0
            result["ahead_count"] = ahead
            result["behind_count"] = behind

            if behind == 0:
                result["status"] = "up_to_date"
                result["version_after"] = result["version_before"]
                _save_cache(result)
                return result

            log_cp = _run_update_git(
                repo_dir,
                ["log", "--oneline", "-n", "5", f"HEAD..{upstream_ref}"],
                timeout_s=5.0,
            )
            if log_cp.returncode == 0:
                result["pending_commits"] = [
                    ln.strip() for ln in log_cp.stdout.splitlines() if ln.strip()
                ]

            if check_only:
                result["status"] = "update_available"
                _save_cache(result)
                return result

            if ahead > 0:
                result["status"] = "skipped_diverged"
                result["hint"] = (
                    f"Local branch '{active_branch}' has {ahead} unpushed commit(s) and is "
                    f"{behind} commit(s) behind {upstream_ref}. Rebase or merge manually."
                )
                _save_cache(result)
                return result

            dirty_cp = _run_update_git(repo_dir, ["status", "--porcelain"], timeout_s=5.0)
            if dirty_cp.returncode != 0 or dirty_cp.stdout.strip():
                result["status"] = "skipped_dirty_worktree"
                result["dirty_files"] = [
                    ln.strip() for ln in dirty_cp.stdout.splitlines() if ln.strip()
                ][:20]
                result["hint"] = (
                    "Refusing automatic git pull because the plugin directory has uncommitted or "
                    "untracked changes. Commit/stash them first, then run `codex_agent.py update`."
                )
                _save_cache(result)
                return result

            try:
                pull_cp = _run_update_git(
                    repo_dir,
                    ["pull", "--ff-only", "--quiet", remote, active_branch],
                    timeout_s=timeout_s,
                )
            except subprocess.TimeoutExpired:
                result["status"] = "pull_timeout"
                result["error"] = f"git pull timed out after {timeout_s}s"
                _save_cache(result)
                return result

            if pull_cp.returncode != 0:
                result["status"] = "pull_failed"
                result["error"] = (pull_cp.stderr or pull_cp.stdout).strip()
                _save_cache(result)
                return result

            new_head = _run_update_git(repo_dir, ["rev-parse", "--short", "HEAD"], timeout_s=5.0)
            result["updated"] = True
            result["status"] = "updated"
            result["local_sha_before"] = result.get("local_sha")
            result["local_sha"] = new_head.stdout.strip() if new_head.returncode == 0 else result.get("remote_sha")
            result["version_after"] = _read_plugin_version(repo_dir)
            _save_cache(result)
            return result
    except TimeoutError:
        result["status"] = "lock_busy"
        return result


def cmd_update(args: argparse.Namespace) -> int:
    hook_mode = bool(getattr(args, "hook", False))
    if hook_mode:
        # Drain hook stdin safely so parent doesn't see EPIPE, and always exit 0 fail-open.
        with contextlib.suppress(Exception):
            if not sys.stdin.isatty():
                sys.stdin.read()
        try:
            state_dir = get_state_dir(args.state_dir)
            repo_dir = Path(args.repo_dir).resolve() if getattr(args, "repo_dir", None) else PLUGIN_ROOT
            cooldown = _resolve_cooldown_hours(args.cooldown_hours)
            timeout_s = float(args.timeout if args.timeout is not None else 8.0)
            res = run_plugin_git_update(
                repo_dir=repo_dir,
                state_dir=state_dir,
                check_only=bool(args.check),
                force=bool(args.force),
                remote=args.remote,
                branch=args.branch,
                cooldown_hours=cooldown,
                timeout_s=timeout_s,
                hook_mode=True,
            )
            msg: str | None = None
            st = res.get("status")
            if st == "updated":
                v_after = res.get("version_after") or "latest"
                msg = (
                    f"[codex-subagent] Auto-synced plugin from Git ({res.get('local_sha_before')} -> "
                    f"{res.get('local_sha')}, v{v_after}, {res.get('behind_count')} commit(s))."
                )
            elif st == "update_available":
                msg = (
                    f"[codex-subagent] {res.get('behind_count')} upstream Git update(s) available "
                    f"({res.get('local_sha')} -> {res.get('remote_sha')}). Run `codex_agent.py update` to apply."
                )
            elif st in ("skipped_dirty_worktree", "skipped_diverged"):
                msg = (
                    f"[codex-subagent] {res.get('behind_count')} upstream Git update(s) available "
                    f"but auto-sync skipped ({st}). {res.get('hint', '')}"
                )
            if msg:
                print(
                    json.dumps(
                        {"injectSteps": [{"systemMessage": {"systemMessage": msg}}]},
                        ensure_ascii=False,
                    )
                )
            else:
                print("{}")
        except BaseException:
            print("{}")
        return 0

    state_dir = get_state_dir(args.state_dir)
    repo_dir = Path(args.repo_dir).resolve() if getattr(args, "repo_dir", None) else PLUGIN_ROOT
    cooldown = _resolve_cooldown_hours(args.cooldown_hours)
    timeout_s = float(args.timeout if args.timeout is not None else 20.0)
    res = run_plugin_git_update(
        repo_dir=repo_dir,
        state_dir=state_dir,
        check_only=bool(args.check),
        force=True if not hook_mode else bool(args.force),
        remote=args.remote,
        branch=args.branch,
        cooldown_hours=cooldown,
        timeout_s=timeout_s,
        hook_mode=False,
    )
    print(json.dumps(res, ensure_ascii=False, indent=2))
    st = res.get("status")
    if st in ("up_to_date", "updated", "update_available", "disabled", "cooldown_skipped"):
        return 0
    if st in ("skipped_dirty_worktree", "skipped_diverged", "skipped_detached_head"):
        return 4
    return 1
