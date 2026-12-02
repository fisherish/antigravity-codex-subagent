"""Run a Codex turn and persist its outcome."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import uuid
from pathlib import Path
from typing import Any

try:
    import tomllib
except ImportError:  # Python 3.10 fallback
    tomllib = None

from . import processes
from .compact_gate import _record_compact_gate_completion, _record_compact_gate_inflight
from .processes import (
    CREATE_SUSPENDED,
    WindowsKillOnCloseJob,
    _posix_group_state,
    get_handle_creation_time,
    get_process_identity,
    inspect_process_state,
    terminate_process_tree,
)
from .registry import reconcile_state_locked
from .reports import parse_jsonl_metadata, validate_report_payload
from .settings import (
    DEFAULT_TURN_TIMEOUT_SECONDS,
    DEFAULT_WINDOWS_SANDBOX,
    VALID_WINDOWS_SANDBOXES,
    canonical_path_key,
)
from .storage import atomic_write_json, now_iso, state_lock


def _read_prompt_arg(args: argparse.Namespace) -> str:
    if getattr(args, "prompt_file", None):
        return Path(args.prompt_file).read_text(encoding="utf-8")
    if getattr(args, "prompt", None) is not None:
        if args.prompt == "-":
            return sys.stdin.read()
        return args.prompt
    if not sys.stdin.isatty():
        data = sys.stdin.read()
        if data.strip():
            return data
    raise ValueError("No prompt provided. Use --prompt, --prompt-file, or pipe stdin.")


def _parse_codex_config_override(cfg: str) -> tuple[tuple[str, ...] | None, Any]:
    """
    Parse a single Codex `-c <key=value>` override matching `codex-rs/config/src/overrides.rs`
    (`apply_toml_override`) and `codex-rs/utils/cli/src/config_override.rs`:
    - Literal `.`-split key segments on the left of the first `=` (no quote unwrapping).
    - TOML-parsed value on the right; on TOML parse failure, falls back to raw string
      trimming surrounding single/double quotes (matching Codex CLI fallback semantics).
    """
    if not isinstance(cfg, str) or "=" not in cfg:
        return (None, None)
    key_raw, val_raw = cfg.split("=", 1)
    key_raw = key_raw.strip()
    val_raw = val_raw.strip()
    if not key_raw:
        return (None, None)

    path = tuple(key_raw.split("."))
    if not path or any(seg == "" for seg in path):
        return (None, None)

    val: Any = val_raw
    if tomllib is not None:
        try:
            val = tomllib.loads(f"v = {val_raw}")["v"]
        except Exception:
            val = val_raw.strip('"').strip("'")
    else:
        val = val_raw.strip('"').strip("'")
    return (path, val)


def _extra_config_overrides_windows_sandbox(extra_configs: list[str] | None) -> bool:
    """Return True if any `--extra-config` entry sets `windows.sandbox` (or subkeys) or replaces `windows`."""
    for cfg in extra_configs or []:
        path, _ = _parse_codex_config_override(cfg)
        if path and (
            path == ("windows",)
            or (len(path) >= 2 and path[:2] == ("windows", "sandbox"))
        ):
            return True
    return False


def _extract_extra_config_writable_roots(
    extra_configs: list[str] | None, base_cwd: Path
) -> list[str]:
    """
    Extract any writable roots declared via `-c sandbox_workspace_write.writable_roots=[...]`
    or `-c sandbox_workspace_write={writable_roots=[...]}` so worktree occupancy and
    closing-conflict guards cannot be bypassed via `--extra-config`.
    """
    raw_roots: list[str] | None = None
    for cfg in extra_configs or []:
        path, val = _parse_codex_config_override(cfg)
        if path == ("sandbox_workspace_write", "writable_roots"):
            if isinstance(val, list):
                raw_roots = [str(x) for x in val if isinstance(x, str) and x.strip()]
            else:
                raw_roots = []
        elif path == ("sandbox_workspace_write",):
            if isinstance(val, dict):
                wr = val.get("writable_roots")
                if isinstance(wr, list):
                    raw_roots = [str(x) for x in wr if isinstance(x, str) and x.strip()]
                else:
                    raw_roots = []
            else:
                raw_roots = []
    resolved: list[str] = []
    seen: set[str] = set()
    for item in raw_roots or []:
        p = Path(item)
        full = p.resolve() if p.is_absolute() else (base_cwd / p).resolve()
        k = canonical_path_key(full)
        if k not in seen:
            seen.add(k)
            resolved.append(str(full))
    return resolved


def _resolve_windows_sandbox(
    use_user_config: bool,
    explicit_windows_sandbox: str | None = None,
    inherited_windows_sandbox: str | None = None,
    extra_configs: list[str] | None = None,
) -> str | None:
    """
    Determine the exact effective `windows.sandbox` value applied by Codex across its two
    config layers (`user` config.toml + `sessionFlags` CLI `-c` overrides):
    - Within `sessionFlags` (`apply_toml_override`), `-c windows.sandbox=...` sets
      `session_windows["sandbox"]`, deeper subkeys `windows.sandbox.<k>=...` replace scalar
      `sandbox` with a nested table, and `-c windows={...}` replaces `sessionFlags.windows`.
    - Across layers (`merge_toml_values`), when `use_user_config=True`, a `sessionFlags.windows`
      table that lacks `"sandbox"` (e.g. `windows={}` or `windows={other=1}`) merges onto
      `~/.codex/config.toml` and preserves `"user_config"` rather than clearing it to `None`.
    """
    if os.name != "nt":
        return None
    if explicit_windows_sandbox in VALID_WINDOWS_SANDBOXES:
        base_cli_wsb: str | None = explicit_windows_sandbox
    elif use_user_config:
        base_cli_wsb = None
    elif inherited_windows_sandbox in VALID_WINDOWS_SANDBOXES:
        base_cli_wsb = inherited_windows_sandbox
    else:
        base_cli_wsb = DEFAULT_WINDOWS_SANDBOX

    session_windows: Any = (
        {"sandbox": base_cli_wsb}
        if (base_cli_wsb is not None and not _extra_config_overrides_windows_sandbox(extra_configs))
        else {}
    )
    for cfg in extra_configs or []:
        path, val = _parse_codex_config_override(cfg)
        if path == ("windows", "sandbox"):
            if not isinstance(session_windows, dict):
                session_windows = {}
            session_windows["sandbox"] = val
        elif path and len(path) > 2 and path[:2] == ("windows", "sandbox"):
            if not isinstance(session_windows, dict):
                session_windows = {}
            cur = session_windows.get("sandbox")
            if not isinstance(cur, dict):
                cur = {}
                session_windows["sandbox"] = cur
            node = cur
            for seg in path[2:-1]:
                nxt = node.get(seg)
                if not isinstance(nxt, dict):
                    nxt = {}
                    node[seg] = nxt
                node = nxt
            node[path[-1]] = val
        elif path == ("windows",):
            if isinstance(val, dict):
                session_windows = dict(val)
            else:
                session_windows = val

    if isinstance(session_windows, dict):
        if "sandbox" in session_windows:
            sv = session_windows["sandbox"]
            return sv if isinstance(sv, str) else json.dumps(sv, ensure_ascii=False, default=str)
        return "user_config" if use_user_config else None
    return None


def _append_clean_config_flags(
    cmd: list[str],
    use_user_config: bool,
    windows_sandbox: str | None = DEFAULT_WINDOWS_SANDBOX,
    skip_windows_sandbox: bool = False,
) -> None:
    if not use_user_config:
        cmd.append("--ignore-user-config")
        if os.name == "nt" and not skip_windows_sandbox:
            # Default to Windows `elevated` sandbox for strongest offline network isolation
            # and deny-read path enforcement. Callers may explicitly opt into `unelevated`
            # via `--windows-sandbox unelevated` (weaker network isolation, no deny-read).
            wsb = (
                windows_sandbox
                if windows_sandbox in VALID_WINDOWS_SANDBOXES
                else DEFAULT_WINDOWS_SANDBOX
            )
            cmd.extend(["-c", f'windows.sandbox="{wsb}"'])
    elif os.name == "nt" and not skip_windows_sandbox and windows_sandbox in VALID_WINDOWS_SANDBOXES:
        # Honor explicit `--windows-sandbox` override even when loading `~/.codex/config.toml`
        # so recorded `windows_sandbox` and executed Codex flags never diverge.
        cmd.extend(["-c", f'windows.sandbox="{windows_sandbox}"'])


def _finalize_run(
    state_dir: Path,
    run_path: Path,
    run_record: dict[str, Any],
    exit_code: int,
    report_path: Path,
    events_path: Path,
    schema_kind: str,
    controller_error: str | None = None,
    child_still_alive: bool = False,
) -> dict[str, Any]:
    meta = parse_jsonl_metadata(events_path)
    if meta["session_id"]:
        run_record["session_id"] = meta["session_id"]
    run_record["tokens_used"] = meta["tokens_used"]
    run_record["token_breakdown"] = {
        "input_tokens": meta["input_tokens"],
        "output_tokens": meta["output_tokens"],
        "cached_input_tokens": meta["cached_input_tokens"],
    }
    run_record["exit_code"] = None if child_still_alive else exit_code
    run_record["finished_at"] = None if child_still_alive else now_iso()

    report_payload = None
    report_valid = False
    validation_err = None

    if not child_still_alive and report_path.exists():
        try:
            report_payload = json.loads(report_path.read_text(encoding="utf-8"))
            report_valid, validation_err = validate_report_payload(
                report_payload, kind=schema_kind
            )
        except Exception as exc:
            validation_err = f"failed to parse report JSON: {exc}"
    elif child_still_alive:
        validation_err = "child_process_still_alive"
    else:
        validation_err = "report file missing"

    run_record["report_exists"] = report_path.exists()
    run_record["report_valid"] = report_valid
    run_record["report"] = report_payload if report_valid else None

    if child_still_alive:
        run_record["state"] = "termination_failed"
        run_record["orphan_child_alive"] = True
        base_err = controller_error or "child_did_not_exit"
        run_record["error_reason"] = (
            f"{base_err}; child_process_still_alive(pid={run_record.get('child_pid')})"
        )
    elif controller_error:
        run_record["state"] = "failed"
        run_record["orphan_child_alive"] = False
        run_record["error_reason"] = controller_error
    elif exit_code == 0 and report_valid:
        run_record["state"] = "completed"
        run_record["orphan_child_alive"] = False
        run_record["error_reason"] = None
    else:
        run_record["state"] = "failed"
        run_record["orphan_child_alive"] = False
        reasons = []
        if exit_code != 0:
            reasons.append(f"non_zero_exit({exit_code})")
        if not report_valid:
            reasons.append(f"invalid_report({validation_err})")
        run_record["error_reason"] = "; ".join(reasons)

    with state_lock(state_dir):
        # Write order: 1) runs/<run_id>.json  2) registry.json via reconcile
        atomic_write_json(run_path, run_record)
        if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_FINAL_RUN_WRITE") == "1":
            os._exit(97)
        reconcile_state_locked(state_dir)

    return run_record


class _TurnCancelledBySignal(BaseException):
    def __init__(self, signum: int) -> None:
        self.signum = signum
        super().__init__(f"cancelled_by_signal_{signum}")


def _start_gated_posix_turn(cmd, popen_kwargs):
    """A controller crash before durable registration closes the pipe without releasing work."""
    read_fd, write_fd = os.pipe()
    launcher = (
        "import os, sys\n"
        "fd = int(sys.argv[1])\n"
        "release = os.read(fd, 1)\n"
        "os.close(fd)\n"
        "if release != b'1': sys.exit(125)\n"
        "os.execvp(sys.argv[2], sys.argv[2:])"
    )
    try:
        proc = subprocess.Popen(
            [sys.executable, "-I", "-S", "-c", launcher, str(read_fd), *cmd],
            pass_fds=(read_fd,), start_new_session=True, **popen_kwargs,
        )
    except BaseException:
        os.close(write_fd)
        raise
    finally:
        os.close(read_fd)
    return proc, write_fd


def execute_codex_turn(
    *,
    state_dir: Path,
    codex_exe: Path,
    run_id: str,
    run_path: Path,
    run_record: dict[str, Any],
    cmd: list[str],
    exec_cwd: Path,
    stdin_prompt: str | None,
    events_path: Path,
    stderr_path: Path,
    report_path: Path,
    schema_kind: str,
    timeout_s: int | None = DEFAULT_TURN_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    job = WindowsKillOnCloseJob()
    exit_code = -1
    controller_error: str | None = None
    child_pid: int | None = None
    child_ctime: int | None = None

    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    prev_sigterm = None
    installed_sigterm = False

    inflight_key = f"run:{run_id}"
    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_inflight(
                state_dir,
                inflight_key=inflight_key,
                runs=[
                    {
                        "run_id": run_id,
                        "agent_name": run_record.get("agent_name"),
                        "action": run_record.get("kind") or schema_kind,
                    }
                ],
            )

    try:
        with (
            open(events_path, "w", encoding="utf-8", newline="\n") as ev_f,
            open(stderr_path, "w", encoding="utf-8", newline="\n") as err_f,
        ):
            popen_kwargs: dict[str, Any] = {
                "cwd": str(exec_cwd),
                "stdin": subprocess.PIPE if stdin_prompt is not None else subprocess.DEVNULL,
                "stdout": ev_f,
                "stderr": err_f,
                "env": env,
            }
            launch_suspended = os.name == "nt"
            launch_gate = None
            if launch_suspended:
                popen_kwargs["creationflags"] = (
                    subprocess.CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED
                )
                proc = subprocess.Popen(cmd, **popen_kwargs)
            else:
                group_token = uuid.uuid4().hex
                env["CODEX_SUBAGENT_GROUP_TOKEN"] = group_token
                proc, launch_gate = _start_gated_posix_turn(cmd, popen_kwargs)
            resumed_ok = not launch_suspended
            try:
                job.assign(proc)
                child_pid = proc.pid
                child_ctime = get_handle_creation_time(proc)
                if child_ctime is None:
                    _, child_ctime = get_process_identity(proc.pid)

                # Persist child PID + creation time BEFORE resuming user-mode execution
                # so a controller crash right after Popen can never orphan an untracked child!
                with state_lock(state_dir):
                    run_record["child_pid"] = proc.pid
                    run_record["child_ctime"] = child_ctime
                    if launch_gate is not None:
                        run_record["child_group_token"] = group_token
                    run_record["job_object_assigned"] = job.assigned
                    atomic_write_json(run_path, run_record)
                    reconcile_state_locked(state_dir)

                if launch_suspended:
                    resumed_ok = processes._resume_suspended_process(proc.pid)
                    if not resumed_ok:
                        raise RuntimeError(f"failed to resume suspended child process pid={proc.pid}")
                elif launch_gate is not None:
                    if threading.current_thread() is threading.main_thread():
                        def _on_sigterm(signum: int, _frame: Any) -> None:
                            raise _TurnCancelledBySignal(signum)
                        prev_sigterm = signal.signal(signal.SIGTERM, _on_sigterm)
                        installed_sigterm = True
                    os.write(launch_gate, b"1")
            except BaseException:
                if launch_suspended and not resumed_ok:
                    with contextlib.suppress(Exception):
                        proc.kill()
                        proc.wait(timeout=3)
                raise
            finally:
                if launch_gate is not None:
                    os.close(launch_gate)

            if stdin_prompt is not None and proc.stdin is not None:
                try:
                    proc.stdin.write(stdin_prompt.encode("utf-8"))
                    proc.stdin.close()
                except BrokenPipeError:
                    pass

            try:
                exit_code = proc.wait(timeout=timeout_s if timeout_s and timeout_s > 0 else None)
            except subprocess.TimeoutExpired:
                if os.environ.get("CODEX_AGENT_TEST_SIMULATE_KILL_FAIL") != "1":
                    terminate_process_tree(proc.pid, child_ctime, owned_group=os.name != "nt")
                    with contextlib.suppress(Exception):
                        exit_code = proc.wait(timeout=5)
                controller_error = f"timeout_after_{timeout_s}s"
    except _TurnCancelledBySignal as exc:
        if os.environ.get("CODEX_AGENT_TEST_SIMULATE_KILL_FAIL") != "1":
            terminate_process_tree(
                proc.pid, child_ctime, owned_group=proc.returncode is None,
                group_token=run_record.get("child_group_token"),
            )
            with contextlib.suppress(Exception):
                exit_code = proc.wait(timeout=5)
        controller_error = f"cancelled_by_signal_{exc.signum}"
    except Exception as exc:
        controller_error = f"controller_exception: {exc}"
    finally:
        if installed_sigterm:
            signal.signal(signal.SIGTERM, prev_sigterm)
        job.close()

    # Re-verify actual OS liveness AFTER job close & termination attempt (fail-closed:
    # both "alive" and "unknown" keep the session locked as termination_failed).
    if child_pid is not None:
        child_status, _, child_liveness_err = inspect_process_state(child_pid, child_ctime)
        if child_status == "dead" and run_record.get("child_group_token"):
            child_status, _ = _posix_group_state(child_pid)
            if child_status != "dead":
                child_liveness_err = f"posix_process_group_{child_status}"
    else:
        child_status, child_liveness_err = ("dead", None)
    child_not_confirmed_dead = child_status != "dead"
    run_record["child_liveness_status"] = child_status
    run_record["child_liveness_error"] = child_liveness_err
    run_record["child_cleanup_verified"] = (
        child_pid is not None and not child_not_confirmed_dead and (os.name != "nt" or job.assigned)
    )

    final_record = _finalize_run(
        state_dir=state_dir,
        run_path=run_path,
        run_record=run_record,
        exit_code=exit_code,
        report_path=report_path,
        events_path=events_path,
        schema_kind=schema_kind,
        controller_error=controller_error,
        child_still_alive=child_not_confirmed_dead,
    )
    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_completion(
                state_dir,
                runs=[
                    {
                        "run_id": final_record.get("run_id"),
                        "agent_name": final_record.get("agent_name"),
                        "action": final_record.get("kind") or schema_kind,
                        "state": final_record.get("state"),
                    }
                ],
                clear_inflight_key=inflight_key,
            )
    return final_record
