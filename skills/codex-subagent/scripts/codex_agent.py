#!/usr/bin/env python3
"""
codex_agent.py - Zero-dependency control plane for orchestrating local OpenAI Codex CLI
as managed subagents under Antigravity.

Backend architecture:
- ExecBackend (v1): turn-based execution via `codex exec` / `resume` / `fork` / `review`
- Designed for future AppServerBackend extension without changing CLI or state schema.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import contextlib
import ctypes
from ctypes import wintypes
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
try:
    import tomllib
except ImportError:  # Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]
import uuid
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl

PLUGIN_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_STATE_DIR = Path.home() / ".codex-subagent" / "state"
SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"
REPORT_SCHEMA_PATH = SCHEMA_DIR / "report.schema.json"
REVIEW_SCHEMA_PATH = SCHEMA_DIR / "review_report.schema.json"
DEFAULT_UPDATE_COOLDOWN_HOURS = 12.0
DEFAULT_AUTO_UPDATE_MODE = "off"
DEFAULT_COMPACT_GATE_ENABLED = True
DEFAULT_COMPACT_GATE_SECONDS = 180.0
DEFAULT_COMPACT_GATE_TOKENS = 200_000
DEFAULT_COMPACT_GATE_MARKER_TTL_SECONDS = 60.0
DEFAULT_COMPACT_GATE_INFLIGHT_TTL_SECONDS = 3600.0
DEFAULT_BATCH_MAX_PARALLEL = 4
DEFAULT_TURN_TIMEOUT_SECONDS = 1800


def _default_turn_timeout_seconds() -> int:
    """Resolve default Codex turn hard timeout in seconds (0 = unlimited)."""
    raw = os.environ.get("CODEX_SUBAGENT_DEFAULT_TIMEOUT")
    if raw is not None and raw.strip() != "":
        try:
            val = int(raw.strip())
            if val >= 0:
                return val
        except ValueError:
            pass
    return DEFAULT_TURN_TIMEOUT_SECONDS

DEFAULT_MODEL = "gpt-6.2-sol"
DEFAULT_EFFORT = "medium"
DEFAULT_REVIEW_MODEL = "codex-auto-review"
VALID_EFFORTS = ("low", "medium", "high", "xhigh", "max", "ultra")
VALID_SANDBOXES = ("read-only", "workspace-write", "danger-full-access")
DEFAULT_WINDOWS_SANDBOX = "elevated"
VALID_WINDOWS_SANDBOXES = ("elevated", "unelevated")
DEFAULT_INLINE_DIFF_MAX_CHARS = 6000
# Strictly lowercase ASCII alphanumeric + '-'/'_' (no uppercase, no dots/trailing dots)
# so distinct agent names can never collide on Windows case-insensitive NTFS paths.
AGENT_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
RESERVED_AGENT_NAMES = {
    "_reviews",
    "con",
    "prn",
    "aux",
    "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
}


def canonical_agent_key(name: str) -> str:
    return name.casefold().rstrip(". ")


def canonical_path_key(path: str | Path) -> str:
    return os.path.normcase(str(Path(path).resolve()))


def paths_overlap(p1: str | Path, p2: str | Path) -> bool:
    """Return True if two paths refer to the same directory or one is nested inside the other."""
    k1 = Path(canonical_path_key(p1))
    k2 = Path(canonical_path_key(p2))
    return k1 == k2 or (k1 in k2.parents) or (k2 in k1.parents)


def validate_agent_name(name: str) -> str | None:
    if (
        not name
        or canonical_agent_key(name) in RESERVED_AGENT_NAMES
        or not AGENT_NAME_RE.match(name)
    ):
        return (
            f"invalid agent name {name!r}: must be lowercase Windows-safe "
            "^[a-z0-9][a-z0-9_-]{0,63}$ (no uppercase, dots, or reserved Windows device names)."
        )
    return None


# ---------------------------------------------------------------------------
# Time & Atomic File Utilities
# ---------------------------------------------------------------------------

def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="microseconds")


def get_state_dir(override: str | None = None) -> Path:
    raw = override or os.environ.get("CODEX_SUBAGENT_HOME")
    base = Path(raw) if raw else DEFAULT_STATE_DIR
    (base / "runs").mkdir(parents=True, exist_ok=True)
    (base / "logs").mkdir(parents=True, exist_ok=True)
    return base


def atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}")
    try:
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            with contextlib.suppress(OSError):
                tmp.unlink()


def atomic_write_json(path: Path, data: Any) -> None:
    atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2) + "\n")


class UnreadableRunJournalError(RuntimeError):
    """Raised when an existing runs/*.json journal cannot be read or parsed (fail-closed)."""


def read_json_safe(path: Path) -> Any | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def read_run_journal_strict(path: Path) -> dict[str, Any] | None:
    """
    Fail-closed reader for runs/*.json journals used by mutating concurrency guards:
    - Returns `None` ONLY if the file genuinely does not exist (`FileNotFoundError`).
    - Retries brief transient I/O errors (e.g., Windows AV/rename contention).
    - Raises `UnreadableRunJournalError` if an existing journal remains unreadable or
      malformed so live active-run locks can never be silently bypassed.
    """
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            raw = path.read_text(encoding="utf-8")
            data = json.loads(raw)
            if not isinstance(data, dict) or not data.get("run_id"):
                raise ValueError("journal JSON is not a run object with run_id")
            return data
        except FileNotFoundError:
            return None
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            last_err = exc
            if attempt < 2:
                time.sleep(0.02)
    raise UnreadableRunJournalError(
        f"Unreadable or malformed run journal '{path.name}': {last_err}"
    )


# ---------------------------------------------------------------------------
# Windows Process Liveness, Creation Time, Suspended Launch & Job Object
# ---------------------------------------------------------------------------

PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
PROCESS_TERMINATE = 0x0001
SYNCHRONIZE = 0x00100000
WAIT_OBJECT_0 = 0x00000000
WAIT_TIMEOUT = 0x00000102
CREATE_SUSPENDED = 0x00000004
TH32CS_SNAPTHREAD = 0x00000004
THREAD_SUSPEND_RESUME = 0x0002
STILL_ACTIVE = 259
ERROR_ACCESS_DENIED = 5
ERROR_INVALID_PARAMETER = 87
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS = 9
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000

_KERNEL32 = ctypes.WinDLL("kernel32", use_last_error=True) if os.name == "nt" else None


class _THREADENTRY32(ctypes.Structure):
    _fields_ = [
        ("dwSize", wintypes.DWORD),
        ("cntUsage", wintypes.DWORD),
        ("th32ThreadID", wintypes.DWORD),
        ("th32OwnerProcessID", wintypes.DWORD),
        ("tpBasePri", wintypes.LONG),
        ("tpDeltaPri", wintypes.LONG),
        ("dwFlags", wintypes.DWORD),
    ]


class _IO_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_uint64),
        ("WriteOperationCount", ctypes.c_uint64),
        ("OtherOperationCount", ctypes.c_uint64),
        ("ReadTransferCount", ctypes.c_uint64),
        ("WriteTransferCount", ctypes.c_uint64),
        ("OtherTransferCount", ctypes.c_uint64),
    ]


class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", _IO_COUNTERS),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


def inspect_process_state(
    pid: int | None, expected_ctime: int | None = None
) -> tuple[str, int | None, str | None]:
    """
    Fail-closed process liveness check returning (status, actual_ctime, error_detail):
      - "dead":    positively verified exited or PID reused by a different process
      - "alive":   positively verified running (and matching expected_ctime if supplied)
      - "unknown": query failed (e.g., ERROR_ACCESS_DENIED / EPERM) — callers MUST treat
                   as potentially still alive and MUST NOT unlock/re-enter the session.
    """
    if not pid or pid <= 0:
        return ("dead", None, None)

    sim_err = os.environ.get("CODEX_AGENT_TEST_SIMULATE_PROCESS_QUERY_ERROR")
    if sim_err:
        sim_pid = os.environ.get("CODEX_AGENT_TEST_SIMULATE_PROCESS_QUERY_PID")
        if not sim_pid or sim_pid == str(pid):
            return ("unknown", None, f"simulated_query_error({sim_err})")

    if os.name != "nt":
        try:
            os.kill(int(pid), 0)
            # On Linux, os.kill(pid, 0) succeeds for unreaped zombie processes; treat Z/X as dead.
            proc_stat = Path(f"/proc/{int(pid)}/stat")
            if proc_stat.is_file():
                with contextlib.suppress(OSError):
                    stat_txt = proc_stat.read_text(encoding="utf-8", errors="replace")
                    rparen = stat_txt.rfind(")")
                    if rparen != -1:
                        parts = stat_txt[rparen + 1 :].split()
                        if parts and parts[0] in ("Z", "X"):
                            return ("dead", None, None)
            return ("alive", None, None)
        except ProcessLookupError:
            return ("dead", None, None)
        except PermissionError as exc:
            return ("unknown", None, f"os_kill_permission_error({exc})")
        except OSError as exc:
            return ("unknown", None, f"os_kill_error({exc})")

    assert _KERNEL32 is not None
    ctypes.set_last_error(0)
    handle = _KERNEL32.OpenProcess(
        PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, False, int(pid)
    )
    if not handle:
        err = ctypes.get_last_error()
        if err == ERROR_INVALID_PARAMETER:
            return ("dead", None, None)
        return ("unknown", None, f"OpenProcess_failed(win32_error={err})")
    try:
        # Use WaitForSingleObject(handle, 0) instead of GetExitCodeProcess == STILL_ACTIVE (259)
        # so a process that legitimately exited with code 259 is positively recognized as dead.
        ctypes.set_last_error(0)
        wait_res = _KERNEL32.WaitForSingleObject(handle, 0)
        if wait_res == WAIT_OBJECT_0:
            return ("dead", None, None)
        if wait_res != WAIT_TIMEOUT:
            err = ctypes.get_last_error()
            return ("unknown", None, f"WaitForSingleObject_failed(res={wait_res}, win32_error={err})")
        c_time = wintypes.FILETIME()
        e_time = wintypes.FILETIME()
        k_time = wintypes.FILETIME()
        u_time = wintypes.FILETIME()
        ctypes.set_last_error(0)
        if not _KERNEL32.GetProcessTimes(
            handle,
            ctypes.byref(c_time),
            ctypes.byref(e_time),
            ctypes.byref(k_time),
            ctypes.byref(u_time),
        ):
            err = ctypes.get_last_error()
            return ("unknown", None, f"GetProcessTimes_failed(win32_error={err})")
        ctime_val = (int(c_time.dwHighDateTime) << 32) | int(c_time.dwLowDateTime)
        if expected_ctime is not None and ctime_val != expected_ctime:
            return ("dead", ctime_val, None)
        return ("alive", ctime_val, None)
    finally:
        _KERNEL32.CloseHandle(handle)


def _resume_suspended_process(pid: int) -> bool:
    """Resume all suspended threads of `pid` after Job Object binding & journaling on Windows."""
    if os.name != "nt" or _KERNEL32 is None or not pid or pid <= 0:
        return True
    snap = _KERNEL32.CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0)
    if not snap or snap == wintypes.HANDLE(-1).value:
        return False
    resumed = 0
    try:
        te = _THREADENTRY32()
        te.dwSize = ctypes.sizeof(_THREADENTRY32)
        if _KERNEL32.Thread32First(snap, ctypes.byref(te)):
            while True:
                if te.th32OwnerProcessID == int(pid):
                    ht = _KERNEL32.OpenThread(THREAD_SUSPEND_RESUME, False, te.th32ThreadID)
                    if ht:
                        try:
                            if _KERNEL32.ResumeThread(ht) != 0xFFFFFFFF:
                                resumed += 1
                        finally:
                            _KERNEL32.CloseHandle(ht)
                if not _KERNEL32.Thread32Next(snap, ctypes.byref(te)):
                    break
    finally:
        _KERNEL32.CloseHandle(snap)
    return resumed > 0


def get_handle_creation_time(proc: subprocess.Popen[Any]) -> int | None:
    """Read creation FILETIME directly from an open Popen process handle on Windows."""
    if os.name != "nt" or _KERNEL32 is None:
        return None
    proc_handle = getattr(proc, "_handle", None)
    if not proc_handle:
        return None
    c_time = wintypes.FILETIME()
    e_time = wintypes.FILETIME()
    k_time = wintypes.FILETIME()
    u_time = wintypes.FILETIME()
    if _KERNEL32.GetProcessTimes(
        int(proc_handle),
        ctypes.byref(c_time),
        ctypes.byref(e_time),
        ctypes.byref(k_time),
        ctypes.byref(u_time),
    ):
        return (int(c_time.dwHighDateTime) << 32) | int(c_time.dwLowDateTime)
    return None


def get_process_identity(pid: int | None) -> tuple[bool, int | None]:
    """Return (is_alive_or_unknown, creation_filetime_int) for a PID."""
    status, ctime_val, _ = inspect_process_state(pid, expected_ctime=None)
    return (status != "dead", ctime_val)


def is_process_alive(pid: int | None, expected_ctime: int | None = None) -> bool:
    """Fail-closed: returns True when process is alive OR liveness cannot be verified."""
    status, _, _ = inspect_process_state(pid, expected_ctime=expected_ctime)
    return status != "dead"


def is_process_confirmed_dead(pid: int | None, expected_ctime: int | None = None) -> bool:
    """Returns True ONLY when the process is positively confirmed dead or PID-reused."""
    status, _, _ = inspect_process_state(pid, expected_ctime=expected_ctime)
    return status == "dead"


def _posix_group_state(pgid: int, token: str | None = None) -> tuple[str, bool]:
    """Return liveness and whether a live group member carries this launch's token."""
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return "dead", False
    except OSError:
        return "unknown", False
    proc_root = Path("/proc")
    marker = f"CODEX_SUBAGENT_GROUP_TOKEN={token}".encode() if token else None
    uncertain = False
    saw_zombie = False
    saw_live = False
    try:
        for entry in proc_root.iterdir():
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_bytes()
                parts = stat[stat.rindex(b")") + 1:].split()
                if int(parts[2]) != pgid:
                    continue
                if parts[0] in (b"Z", b"X"):
                    saw_zombie = True
                    continue
                saw_live = True
                if marker is None:
                    return "alive", False
                if marker in (entry / "environ").read_bytes().split(b"\0"):
                    return "alive", True
            except (FileNotFoundError, ProcessLookupError):
                continue
            except (OSError, ValueError, IndexError):
                uncertain = True
    except OSError:
        return "unknown", False
    if saw_live:
        return "alive", False
    if saw_zombie and not uncertain:
        return "dead", False
    # The group might have disappeared during the scan. An unreadable /proc entry
    # or a still-existing group with no visible member is not evidence of exit.
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return "dead", False
    except OSError:
        pass
    return "unknown", False


def _is_posix_process_group_dead(pgid: int) -> bool:
    return _posix_group_state(pgid)[0] == "dead"


def terminate_process_tree(
    pid: int | None, expected_ctime: int | None = None, *,
    owned_group: bool = False, group_token: str | None = None,
) -> bool:
    """
    Terminate a process ONLY when its identity is positively verified as `alive` AND
    (on Windows) matches a non-null `expected_ctime` while holding the SAME open Win32
    process handle through `TerminateProcess` + `WaitForSingleObject` (eliminating any
    PID-reuse race between validation and termination).
    Never sends termination when `expected_ctime` is missing or liveness is `unknown`.
    Returns True ONLY when the process is positively confirmed `dead`.
    """
    if not pid or pid <= 0:
        return True
    if os.name == "nt" and expected_ctime is None:
        return False

    sim_err = os.environ.get("CODEX_AGENT_TEST_SIMULATE_PROCESS_QUERY_ERROR")
    if sim_err:
        sim_pid = os.environ.get("CODEX_AGENT_TEST_SIMULATE_PROCESS_QUERY_PID")
        if not sim_pid or sim_pid == str(pid):
            return False

    if os.name == "nt":
        assert _KERNEL32 is not None
        ctypes.set_last_error(0)
        handle = _KERNEL32.OpenProcess(
            PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE,
            False,
            int(pid),
        )
        if not handle:
            err = ctypes.get_last_error()
            if err == ERROR_INVALID_PARAMETER:
                return True
            return False
        try:
            wait_res = _KERNEL32.WaitForSingleObject(handle, 0)
            if wait_res == WAIT_OBJECT_0:
                return True
            if wait_res != WAIT_TIMEOUT:
                return False
            c_time = wintypes.FILETIME()
            e_time = wintypes.FILETIME()
            k_time = wintypes.FILETIME()
            u_time = wintypes.FILETIME()
            if not _KERNEL32.GetProcessTimes(
                handle,
                ctypes.byref(c_time),
                ctypes.byref(e_time),
                ctypes.byref(k_time),
                ctypes.byref(u_time),
            ):
                return False
            actual_ctime = (int(c_time.dwHighDateTime) << 32) | int(c_time.dwLowDateTime)
            if actual_ctime != expected_ctime:
                # PID has already been reused by another process; original is confirmed dead.
                return True
            # Terminate directly via the verified handle so a reused PID can NEVER be killed.
            _KERNEL32.TerminateProcess(handle, 1)
            wait_end = _KERNEL32.WaitForSingleObject(handle, 5000)
            return wait_end == WAIT_OBJECT_0
        finally:
            _KERNEL32.CloseHandle(handle)

    target_pid = int(pid)
    # Only a controller holding its unreaped child may rely on PID ownership.
    # Recovery from a journal must also prove that a group member belongs to this run.
    use_pgid = owned_group or group_token is not None

    def _target_confirmed_dead() -> bool:
        if use_pgid:
            return _is_posix_process_group_dead(target_pid)
        return is_process_confirmed_dead(pid, expected_ctime)

    if _target_confirmed_dead():
        return True
    status, _, _ = inspect_process_state(pid, expected_ctime)
    if not use_pgid and (status != "alive" or expected_ctime is None):
        return False

    # Terminate the whole POSIX process group when launched with start_new_session=True,
    # waiting for EVERY member of the group (not just the leader) to exit before skipping SIGKILL.
    for sig, grace_s in ((signal.SIGTERM, 1.0), (signal.SIGKILL, 4.0)):
        if use_pgid:
            if not owned_group and not _posix_group_state(target_pid, group_token)[1]:
                return _target_confirmed_dead()
            try:
                os.killpg(target_pid, sig)
            except ProcessLookupError:
                return True
            except OSError:
                return False
        else:
            with contextlib.suppress(OSError):
                os.kill(target_pid, sig)
        deadline = time.monotonic() + grace_s
        while time.monotonic() < deadline:
            if _target_confirmed_dead():
                return True
            time.sleep(0.05)
    return _target_confirmed_dead()


class WindowsKillOnCloseJob:
    """Binds a child process to a Windows Job Object with KILL_ON_JOB_CLOSE."""

    def __init__(self) -> None:
        self.handle: int | None = None
        self.assigned: bool = False
        if os.name != "nt":
            return
        if os.environ.get("CODEX_AGENT_DISABLE_JOB_OBJECT") == "1":
            return
        kernel32 = ctypes.windll.kernel32
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
        h = kernel32.CreateJobObjectW(None, None)
        if not h:
            return
        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        ok = kernel32.SetInformationJobObject(
            h,
            JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS,
            ctypes.byref(info),
            ctypes.sizeof(info),
        )
        if not ok:
            kernel32.CloseHandle(h)
            return
        self.handle = h

    def assign(self, proc: subprocess.Popen[Any]) -> bool:
        if os.name != "nt" or not self.handle:
            return False
        proc_handle = getattr(proc, "_handle", None)
        if not proc_handle:
            return False
        kernel32 = ctypes.windll.kernel32
        ok = kernel32.AssignProcessToJobObject(self.handle, int(proc_handle))
        self.assigned = bool(ok)
        return self.assigned

    def close(self) -> None:
        if os.name == "nt" and self.handle:
            with contextlib.suppress(Exception):
                ctypes.windll.kernel32.CloseHandle(self.handle)
            self.handle = None


# ---------------------------------------------------------------------------
# Cross-Process Registry Lock
# ---------------------------------------------------------------------------

@contextlib.contextmanager
def state_lock(state_dir: Path, timeout_s: float = 30.0):
    lock_path = state_dir / "registry.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    f = open(lock_path, "a+b")
    f.seek(0)
    if lock_path.stat().st_size == 0:
        f.write(b"0")
        f.flush()
    deadline = time.monotonic() + timeout_s
    acquired = False
    try:
        while True:
            try:
                f.seek(0)
                if os.name == "nt":
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Timed out acquiring state lock: {lock_path}")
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
        f.close()


# ---------------------------------------------------------------------------
# Strict Local JSON Schema Validation (Zero Third-Party Deps)
# ---------------------------------------------------------------------------

def validate_report_payload(payload: Any, kind: str = "exec") -> tuple[bool, str | None]:
    if not isinstance(payload, dict):
        return (False, "report payload is not a JSON object")

    if kind == "exec":
        required = {
            "status",
            "summary",
            "files_changed",
            "commands_run",
            "verification",
            "questions_for_coordinator",
            "suggested_next_step",
        }
        keys = set(payload.keys())
        if keys != required:
            missing = sorted(required - keys)
            extra = sorted(keys - required)
            return (False, f"key mismatch: missing={missing}, extra={extra}")
        if payload["status"] not in ("done", "needs_guidance", "blocked"):
            return (False, f"invalid status: {payload['status']!r}")
        for str_field in ("summary", "verification", "suggested_next_step"):
            if not isinstance(payload[str_field], str):
                return (False, f"field {str_field!r} must be string")
        for list_field in ("files_changed", "commands_run", "questions_for_coordinator"):
            val = payload[list_field]
            if not isinstance(val, list) or not all(isinstance(x, str) for x in val):
                return (False, f"field {list_field!r} must be array of strings")
        return (True, None)

    if kind == "review":
        required = {"verdict", "summary", "findings"}
        keys = set(payload.keys())
        if keys != required:
            missing = sorted(required - keys)
            extra = sorted(keys - required)
            return (False, f"key mismatch: missing={missing}, extra={extra}")
        if payload["verdict"] not in ("approve", "request_changes", "needs_discussion"):
            return (False, f"invalid verdict: {payload['verdict']!r}")
        if not isinstance(payload["summary"], str):
            return (False, "field 'summary' must be string")
        findings = payload["findings"]
        if not isinstance(findings, list):
            return (False, "field 'findings' must be array")
        finding_req = {"severity", "file", "line", "issue", "suggestion"}
        for idx, item in enumerate(findings):
            if not isinstance(item, dict) or set(item.keys()) != finding_req:
                return (False, f"finding[{idx}] key mismatch")
            if item["severity"] not in ("critical", "major", "minor", "nit"):
                return (False, f"finding[{idx}] invalid severity: {item['severity']!r}")
            for sf in ("file", "line", "issue", "suggestion"):
                if not isinstance(item[sf], str):
                    return (False, f"finding[{idx}].{sf} must be string")
        return (True, None)

    return (False, f"unknown schema kind: {kind}")


# ---------------------------------------------------------------------------
# Codex Binary Discovery & Model Catalog
# ---------------------------------------------------------------------------

def resolve_codex_binary(state_dir: Path) -> Path:
    env_bin = os.environ.get("CODEX_BIN")
    if env_bin:
        p = Path(env_bin)
        if p.is_file():
            return p
        raise FileNotFoundError(f"CODEX_BIN does not exist: {p}")

    # Prefer native codex.exe in PATH (avoid .cmd shims on Windows)
    which_exe = shutil.which("codex.exe") if os.name == "nt" else shutil.which("codex")
    if which_exe and Path(which_exe).suffix.lower() in (".exe", ""):
        return Path(which_exe)

    cache_path = state_dir / "bin_cache.json"
    cached = read_json_safe(cache_path)
    if isinstance(cached, dict) and cached.get("codex_exe"):
        cp = Path(cached["codex_exe"])
        if cp.is_file():
            return cp

    if os.name == "nt":
        ps_exe = (
            shutil.which("pwsh")
            or shutil.which("powershell.exe")
            or shutil.which("powershell")
        )
        if ps_exe:
            ps_cmd = (
                "Get-AppxPackage 'OpenAI.Codex' | "
                "Sort-Object Version -Descending | "
                "Select-Object -First 1 -ExpandProperty InstallLocation"
            )
            proc = subprocess.run(
                [ps_exe, "-NoProfile", "-Command", ps_cmd],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=20,
            )
            loc = proc.stdout.strip()
            if loc:
                candidate = Path(loc) / "app" / "resources" / "codex.exe"
                if candidate.is_file():
                    atomic_write_json(
                        cache_path,
                        {"codex_exe": str(candidate), "resolved_at": now_iso()},
                    )
                    return candidate

    raise FileNotFoundError(
        "Unable to locate native codex.exe. Set CODEX_BIN or install OpenAI.Codex."
    )


def load_codex_models() -> list[dict[str, Any]]:
    codex_home = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    candidates = [
        codex_home / "models_cache.codex_work_desktop.json",
        codex_home / "models_cache.json",
    ]
    for path in candidates:
        data = read_json_safe(path)
        if isinstance(data, dict) and isinstance(data.get("models"), list):
            result = []
            for m in data["models"]:
                efforts = [
                    lvl.get("effort")
                    for lvl in m.get("supported_reasoning_levels", [])
                    if isinstance(lvl, dict) and lvl.get("effort")
                ]
                result.append(
                    {
                        "slug": m.get("slug"),
                        "display_name": m.get("display_name"),
                        "default_effort": m.get("default_reasoning_level"),
                        "supported_efforts": efforts,
                        "source_cache": str(path),
                    }
                )
            return result
    return []


# ---------------------------------------------------------------------------
# Git Baseline Capture
# ---------------------------------------------------------------------------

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


def _codex_home_dir() -> Path:
    env_home = os.environ.get("CODEX_HOME")
    if env_home:
        return Path(env_home).expanduser().resolve()
    return (Path.home() / ".codex").resolve()


def _is_codex_session_already_archived(session_id: str) -> bool:
    """
    Positively confirm whether `session_id` is already archived in Codex's local
    store (`<CODEX_HOME>/archived_sessions/*<session_id>*.jsonl` exists and is no
    longer in `<CODEX_HOME>/sessions`). Enables idempotent recovery retries of
    `close --archive-codex` after an earlier close failed post-archive.
    """
    if not session_id or len(session_id) < 8:
        return False
    codex_home = _codex_home_dir()
    archived_dir = codex_home / "archived_sessions"
    sessions_dir = codex_home / "sessions"
    if not archived_dir.is_dir():
        return False
    archived_matches = list(archived_dir.glob(f"*{session_id}*.jsonl"))
    if not archived_matches:
        return False
    if sessions_dir.is_dir():
        active_matches = list(sessions_dir.rglob(f"*{session_id}*.jsonl"))
        if active_matches:
            return False
    return True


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


# ---------------------------------------------------------------------------
# State Reconciliation (Single Source of Truth: runs/<run_id>.json)
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# JSONL Event Extraction
# ---------------------------------------------------------------------------

def parse_jsonl_metadata(events_path: Path) -> dict[str, Any]:
    meta: dict[str, Any] = {
        "session_id": None,
        "tokens_used": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_input_tokens": 0,
        "event_count": 0,
    }
    if not events_path.exists():
        return meta

    with open(events_path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            if not isinstance(ev, dict):
                continue
            meta["event_count"] += 1

            # Capture thread/session id across codex-cli JSONL event shapes
            for key in ("thread_id", "session_id"):
                if isinstance(ev.get(key), str) and ev[key]:
                    meta["session_id"] = ev[key]
            thread_obj = ev.get("thread")
            if isinstance(thread_obj, dict) and isinstance(thread_obj.get("id"), str):
                meta["session_id"] = thread_obj["id"]

            # Capture usage stats
            usage = ev.get("usage")
            if isinstance(usage, dict):
                inp = int(usage.get("input_tokens") or 0)
                out = int(usage.get("output_tokens") or 0)
                cached = int(usage.get("cached_input_tokens") or 0)
                total = int(usage.get("total_tokens") or (inp + out))
                meta["input_tokens"] += inp
                meta["output_tokens"] += out
                meta["cached_input_tokens"] += cached
                meta["tokens_used"] += total

    return meta


# ---------------------------------------------------------------------------
# Prompt Contract Builder
# ---------------------------------------------------------------------------

def build_exec_contract_prompt(
    role: str,
    cwd: Path,
    workspace_mode: str,
    user_prompt: str,
    is_resume: bool = False,
) -> str:
    if os.name == "nt":
        toolchain_hint = (
            "Sandbox note: under `workspace-write`, `.git` is read-only (do not run git add/commit "
            "unless sandbox allows it). Use whichever Python/Node/Git binary is available on PATH."
        )
    else:
        toolchain_hint = (
            "Sandbox note: under `workspace-write`, `.git` is read-only (do not run git add/commit "
            "unless sandbox allows it)."
        )
    if is_resume:
        return (
            "[Antigravity Coordinator Follow-Up]\n"
            "Continue from our existing session context. Keep changes strictly inside "
            f"your assigned working root ({cwd}). {toolchain_hint} Do not weaken or delete existing "
            "acceptance assertions. If blocked after 2 failed attempts or facing ambiguity, "
            "stop and return status='needs_guidance' or 'blocked' with concrete questions.\n\n"
            f"{user_prompt.strip()}\n"
        )

    return (
        "[Antigravity Subagent Contract]\n"
        f"- Assigned Role: {role}\n"
        f"- Working Root ({workspace_mode}): {cwd}\n"
        f"- {toolchain_hint}\n"
        "- Rules:\n"
        "  1. Only read/modify files strictly inside the assigned working root unless explicitly instructed.\n"
        "  2. Never weaken, skip, or delete existing acceptance tests/assertions to fake a green run.\n"
        "  3. If requirements are ambiguous, require an architectural decision, or hit the same blocker twice, "
        "STOP immediately instead of guessing or looping; return status='needs_guidance' or 'blocked' and list concrete questions in questions_for_coordinator.\n"
        "  4. Your final message MUST strictly match the provided JSON schema.\n\n"
        "[Task Instructions]\n"
        f"{user_prompt.strip()}\n"
    )


# ---------------------------------------------------------------------------
# ExecBackend Core Runner
# ---------------------------------------------------------------------------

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


def _new_run_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"run-{ts}-{uuid.uuid4().hex[:8]}"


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
                    resumed_ok = _resume_suspended_process(proc.pid)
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


# ---------------------------------------------------------------------------
# Subcommand Handlers
# ---------------------------------------------------------------------------

def cmd_models(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    codex_exe = resolve_codex_binary(state_dir)
    models = load_codex_models()
    ver_proc = subprocess.run(
        [str(codex_exe), "--version"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
    )
    output = {
        "codex_exe": str(codex_exe),
        "codex_version": ver_proc.stdout.strip(),
        "model_count": len(models),
        "models": models,
    }
    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


def _worktree_requested(worktree: Any, worktree_dir: Any) -> bool:
    """Return True if isolated worktree mode is requested via --worktree or --worktree-dir."""
    return bool(worktree) or bool(str(worktree_dir or "").strip())


def _normalize_worktree_dir(worktree_dir: Any) -> str | None:
    s = str(worktree_dir or "").strip()
    return s or None


def cmd_spawn(args: argparse.Namespace) -> int:
    name_err = validate_agent_name(args.name)
    if name_err:
        print(json.dumps({"error": name_err}, ensure_ascii=False))
        return 2

    worktree_dir = _normalize_worktree_dir(args.worktree_dir)
    use_worktree = _worktree_requested(args.worktree, worktree_dir)

    if getattr(args, "oneshot", False) and use_worktree:
        print(
            json.dumps(
                {
                    "error": "oneshot_disallows_worktree",
                    "message": (
                        "--oneshot cannot be combined with --worktree/--worktree-dir. "
                        "Inspect and merge/commit worktree changes before closing."
                    ),
                },
                ensure_ascii=False,
            )
        )
        return 2

    diff_max_chars = getattr(args, "diff_max_chars", DEFAULT_INLINE_DIFF_MAX_CHARS)
    if diff_max_chars is not None and diff_max_chars < 0:
        print(json.dumps({"error": "--diff-max-chars must be >= 0"}, ensure_ascii=False))
        return 2

    state_dir = get_state_dir(args.state_dir)
    codex_exe = resolve_codex_binary(state_dir)
    cwd = Path(args.cwd).resolve()
    if not cwd.is_dir():
        print(json.dumps({"error": f"cwd does not exist: {cwd}"}, ensure_ascii=False))
        return 2

    raw_prompt = _read_prompt_arg(args)
    model = args.model or DEFAULT_MODEL
    effort = args.effort or DEFAULT_EFFORT
    sandbox = args.sandbox or "workspace-write"
    windows_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )
    workspace_mode = "worktree" if use_worktree else "shared"
    worktree_branch = None
    source_repo_cwd = str(resolve_primary_repo_root(cwd)) if use_worktree else None
    exec_cwd = cwd

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        target_canon = canonical_agent_key(args.name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            existing = reg["sessions"][colliding]
            print(
                json.dumps(
                    {
                        "error": f"agent '{args.name}' collides with existing agent '{colliding}' "
                        f"(status={existing.get('status')}). "
                        "Agent names are immutable and case-insensitively unique on Windows; "
                        "use 'send' to continue an active session or choose a new --name."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        agent_log_dir = state_dir / "logs" / args.name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for agent '{args.name}': {agent_log_dir}. "
                        "Refusing to overwrite existing logs; choose a new --name."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3

        resolved_add_dirs = [str(Path(ad).resolve()) for ad in (args.add_dir or [])]
        extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, cwd)
        for ad in [*resolved_add_dirs, *extra_writable_roots]:
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(ad))
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3

        if use_worktree:
            planned_wt = compute_worktree_target_path(
                state_dir, args.name, custom_dir=worktree_dir
            )
            wt_target_conflict = _find_worktree_target_conflict_locked(
                state_dir, reg, planned_wt
            )
            if wt_target_conflict:
                print(json.dumps(wt_target_conflict, ensure_ascii=False, indent=2))
                return 3
            try:
                exec_cwd, worktree_branch = create_managed_worktree(
                    state_dir, cwd, args.name, custom_dir=worktree_dir
                )
            except Exception as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 2
            worktree_git_dir, worktree_token = stamp_worktree_owner_token(exec_cwd, args.name)
            worktree_dir_id = get_dir_identity(exec_cwd)
        else:
            worktree_git_dir = None
            worktree_token = None
            worktree_dir_id = None

        baseline = capture_workspace_baseline(exec_cwd)

        turn = 1
        agent_log_dir.mkdir(parents=True, exist_ok=False)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=args.role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=False,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "spawn",
            "schema_kind": "exec",
            "agent_name": args.name,
            "role": args.role,
            "turn": turn,
            "state": "running",
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "cwd": str(cwd),
            "effective_cwd": str(exec_cwd),
            "add_dirs": resolved_add_dirs,
            "extra_writable_roots": extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd if use_worktree else None,
            "sandbox": sandbox,
            "windows_sandbox": windows_sandbox,
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": None,
            "exit_code": None,
            "tokens_used": 0,
            "token_breakdown": {},
            "report_exists": False,
            "report_valid": False,
            "report": None,
            "error_reason": None,
            "paths": {
                "prompt": str(prompt_path),
                "events": str(events_path),
                "stderr": str(stderr_path),
                "report": str(report_path),
            },
        }
        run_path = state_dir / "runs" / f"{run_id}.json"
        # Strict write order: 1) runs/<run_id>.json  2) registry.json
        atomic_write_json(run_path, run_record)
        if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_INIT_RUN_WRITE") == "1":
            print(f"RUN_ID={run_id}", flush=True)
            os._exit(96)
        reconcile_state_locked(state_dir)

    # Emit run_id immediately so caller can always recover via inspect --run-id
    print(f"RUN_ID={run_id}", flush=True)

    cmd = [
        str(codex_exe),
        "exec",
        "--json",
        "--color",
        "never",
        "-C",
        str(exec_cwd),
        "-s",
        sandbox,
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "--output-schema",
        str(REPORT_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    if args.search:
        cmd.append("--search")
    for ad in resolved_add_dirs:
        cmd.extend(["--add-dir", ad])
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.append("-")

    final_run = execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "turn": final_run["turn"],
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "workspace_mode": final_run["workspace_mode"],
        "effective_cwd": final_run["effective_cwd"],
        "worktree_branch": final_run.get("worktree_branch"),
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    if getattr(args, "oneshot", False):
        _apply_oneshot_close_if_eligible(args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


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


def cmd_send(args: argparse.Namespace) -> int:
    """Append a follow-up instruction to an existing session after its previous turn ended."""
    state_dir = get_state_dir(args.state_dir)
    codex_exe = resolve_codex_binary(state_dir)
    raw_prompt = _read_prompt_arg(args)

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"].get(args.name)
        if not sess:
            print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
            return 2
        if sess.get("archived"):
            print(
                json.dumps(
                    {"error": f"agent '{args.name}' is archived; spawn a fresh session instead."},
                    ensure_ascii=False,
                )
            )
            return 2

        busy_err = _check_session_idle_locked(
            state_dir, sess, reclaim_orphan=bool(args.reclaim_orphan)
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3

        # Re-read reconciled session after any stale lock cleanup
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"][args.name]

        session_id = sess.get("session_id")
        if not session_id:
            print(
                json.dumps(
                    {
                        "error": f"agent '{args.name}' has no recorded Codex session_id yet "
                        "(initial spawn failed before session started)."
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        exec_cwd = Path(sess.get("effective_cwd") or sess["cwd"]).resolve()
        if not exec_cwd.is_dir():
            print(
                json.dumps(
                    {"error": f"recorded effective_cwd no longer exists: {exec_cwd}"},
                    ensure_ascii=False,
                )
            )
            return 2

        wt_send_conflict = _find_closing_worktree_conflict_locked(state_dir, exec_cwd)
        if wt_send_conflict:
            print(json.dumps(wt_send_conflict, ensure_ascii=False, indent=2))
            return 3
        sess_add_dirs = [str(ad) for ad in (sess.get("add_dirs") or []) if ad]
        send_extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, exec_cwd)
        for wr in send_extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
                return 3
        for ad in sess_add_dirs:
            ad_path = Path(ad)
            if not ad_path.is_dir():
                print(
                    json.dumps(
                        {"error": f"recorded add_dir no longer exists: {ad_path}"},
                        ensure_ascii=False,
                    )
                )
                return 2
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, ad_path)
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3

        model = args.model or sess.get("model") or DEFAULT_MODEL
        effort = args.effort or sess.get("effort") or DEFAULT_EFFORT
        turn = int(sess.get("turns") or 0) + 1
        workspace_mode = sess.get("workspace_mode") or "shared"
        baseline = sess.get("baseline") or {}

        agent_log_dir = state_dir / "logs" / args.name
        agent_log_dir.mkdir(parents=True, exist_ok=True)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=sess.get("role") or "worker",
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "send",
            "schema_kind": "exec",
            "agent_name": args.name,
            "role": sess.get("role") or "worker",
            "turn": turn,
            "state": "running",
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "cwd": sess.get("cwd"),
            "effective_cwd": str(exec_cwd),
            "add_dirs": sess_add_dirs,
            "extra_writable_roots": send_extra_writable_roots,
            "workspace_mode": workspace_mode,
            "sandbox": sess.get("sandbox") or "workspace-write",
            "windows_sandbox": _resolve_windows_sandbox(
                args.use_user_config,
                explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
                inherited_windows_sandbox=sess.get("windows_sandbox"),
                extra_configs=args.extra_config,
            ),
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": session_id,
            "exit_code": None,
            "tokens_used": 0,
            "token_breakdown": {},
            "report_exists": False,
            "report_valid": False,
            "report": None,
            "error_reason": None,
            "paths": {
                "prompt": str(prompt_path),
                "events": str(events_path),
                "stderr": str(stderr_path),
                "report": str(report_path),
            },
        }
        run_path = state_dir / "runs" / f"{run_id}.json"
        # Strict write order: 1) runs/<run_id>.json  2) registry.json
        atomic_write_json(run_path, run_record)
        if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_INIT_RUN_WRITE") == "1":
            print(f"RUN_ID={run_id}", flush=True)
            os._exit(96)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    sandbox = sess.get("sandbox") or "workspace-write"
    cmd = [
        str(codex_exe),
        "exec",
    ]
    for ad in sess_add_dirs:
        cmd.extend(["--add-dir", ad])
    cmd.extend(
        [
            "resume",
            "--json",
            "-m",
            model,
            "-c",
            f'model_reasoning_effort="{effort}"',
            "-c",
            f'sandbox_mode="{sandbox}"',
            "--output-schema",
            str(REPORT_SCHEMA_PATH),
            "-o",
            str(report_path),
        ]
    )
    if args.skip_git_check or not baseline.get("is_git_repo"):
        cmd.append("--skip-git-repo-check")
    send_windows_sandbox = run_record["windows_sandbox"]
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=send_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([session_id, "-"])

    final_run = execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "turn": final_run["turn"],
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def build_standard_review_prompt(
    cwd: Path,
    scope_desc: str,
    focus: str | None = None,
) -> str:
    focus_block = f"\nAdditional focus requested by coordinator:\n{focus.strip()}\n" if focus else ""
    return (
        "[Antigravity Standard Code Review Contract]\n"
        f"- Repository Root (read-only): {cwd}\n"
        f"- Review Scope: {scope_desc}\n"
        "- Rules:\n"
        "  1. Operate strictly read-only. Do NOT modify any files.\n"
        "  2. Inspect the git diff and untracked files in scope using read-only git/file commands.\n"
        "  3. Check correctness, regressions, edge cases, error handling, and clarity.\n"
        "  4. Report concrete, evidence-backed findings with accurate file paths and line numbers; "
        "set verdict='request_changes' if any critical or major issue exists, 'approve' if clean.\n"
        "  5. Your final response MUST strictly match the provided review JSON schema.\n"
        f"{focus_block}"
    )


def build_adversarial_review_prompt(
    cwd: Path,
    scope_desc: str,
    focus: str | None = None,
) -> str:
    focus_block = f"\nAdditional focus areas requested by coordinator:\n{focus.strip()}\n" if focus else ""
    return (
        "[Antigravity Adversarial Code Review Contract]\n"
        f"- Repository Root (read-only): {cwd}\n"
        f"- Review Scope: {scope_desc}\n"
        "- Rules:\n"
        "  1. Operate strictly read-only. Do NOT modify any files.\n"
        "  2. Inspect the exact diff AND untracked files in scope using git commands (e.g., git status, git diff, git show, reading relevant source files).\n"
        "  3. Adopt an adversarial reviewer posture: actively try to break assumptions, catch off-by-one/boundary errors, "
        "race conditions, exception/error swallowing, security/injection issues, contract violations, and weakened tests.\n"
        "  4. Only report concrete, evidence-backed issues with accurate file paths and line numbers; set verdict='request_changes' "
        "if any critical or major issue exists, 'approve' if clean.\n"
        "  5. Your final response MUST strictly match the provided review JSON schema.\n"
        f"{focus_block}"
    )


_EXTERNAL_THREAD_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
VALID_ADOPT_MODES = ("fork", "resume")


def _parse_external_thread_ref(raw: str) -> str:
    """Parse a Codex thread URI (`codex://threads/<uuid>`) or raw UUID into a normalized lowercase UUID."""
    s = str(raw or "").strip()
    if s.lower().startswith("codex://threads/"):
        s = s[len("codex://threads/") :]
    s = s.strip().rstrip("/")
    if not _EXTERNAL_THREAD_UUID_RE.match(s):
        raise ValueError(
            f"Invalid Codex thread reference {raw!r}. Expected UUID or 'codex://threads/<uuid>'."
        )
    return s.lower()


def _find_local_codex_rollout(thread_id: str) -> tuple[Path | None, dict[str, Any], bool]:
    """Locate a local Codex rollout file under CODEX_HOME/sessions (or archived_sessions).

    Returns ``(rollout_path, session_meta_dict, is_archived)``.
    """
    codex_home = Path(os.environ.get("CODEX_HOME") or (Path.home() / ".codex"))
    tid_low = thread_id.lower()

    def _search(root: Path) -> Path | None:
        if not root.is_dir():
            return None
        matches: list[Path] = []
        for p in root.rglob(f"*{tid_low}.jsonl"):
            if p.is_file():
                matches.append(p)
        if not matches:
            # Case-insensitive fallback if filename had uppercase hex
            for p in root.rglob("*.jsonl"):
                if p.is_file() and p.name.lower().endswith(f"{tid_low}.jsonl"):
                    matches.append(p)
                    break
        if not matches:
            return None
        matches.sort(key=lambda x: x.stat().st_mtime, reverse=True)
        return matches[0]

    def _read_meta(p: Path) -> dict[str, Any]:
        meta: dict[str, Any] = {}
        try:
            with open(p, "r", encoding="utf-8", errors="replace") as f:
                first_line = f.readline().strip()
            if first_line:
                obj = json.loads(first_line)
                pl = obj.get("payload") if isinstance(obj, dict) else None
                if isinstance(pl, dict):
                    for k in ("id", "cwd", "originator", "source", "cli_version", "model_provider"):
                        if pl.get(k) is not None:
                            meta[k] = pl.get(k)
        except Exception:
            pass
        return meta

    active_match = _search(codex_home / "sessions")
    if active_match is not None:
        return active_match, _read_meta(active_match), False
    archived_match = _search(codex_home / "archived_sessions")
    if archived_match is not None:
        return archived_match, _read_meta(archived_match), True
    return None, {}, False


def _read_optional_prompt_arg(args: argparse.Namespace) -> str | None:
    if getattr(args, "prompt_file", None):
        return Path(args.prompt_file).read_text(encoding="utf-8")
    if getattr(args, "prompt", None) is not None:
        if args.prompt == "-":
            return sys.stdin.read()
        return str(args.prompt)
    return None


def _resolve_external_thread_source(
    raw_thread: str,
    *,
    skip_rollout_check: bool = False,
) -> tuple[str | None, dict[str, Any], dict[str, Any] | None]:
    """Parse and optionally verify an external Codex thread reference.

    Returns ``(thread_id, meta, error_payload)``.
    """
    try:
        thread_id = _parse_external_thread_ref(raw_thread)
    except ValueError as exc:
        return None, {}, {"error": "invalid_thread_ref", "detail": str(exc)}

    rollout_path, meta, is_archived = _find_local_codex_rollout(thread_id)
    if rollout_path is not None:
        meta["rollout_path"] = str(rollout_path)
    if not skip_rollout_check:
        if is_archived:
            return (
                None,
                meta,
                {
                    "error": "external_thread_archived",
                    "thread_id": thread_id,
                    "detail": (
                        f"Codex thread '{thread_id}' is currently archived under archived_sessions. "
                        "Run `codex unarchive <thread_id>` first or pass --skip-rollout-check."
                    ),
                },
            )
        if rollout_path is None:
            return (
                None,
                meta,
                {
                    "error": "external_thread_not_found",
                    "thread_id": thread_id,
                    "detail": (
                        f"Could not locate local rollout file for Codex thread '{thread_id}' under "
                        "CODEX_HOME/sessions. Verify the thread UUID or pass --skip-rollout-check."
                    ),
                },
            )
    return thread_id, meta, None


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


def _validate_adopt_options(
    *,
    name: str,
    mode: Any,
    worktree: Any,
    worktree_dir: Any,
    oneshot: Any,
    has_prompt: bool,
    thread_ref: str | None = None,
    diff_max_chars: Any = None,
) -> tuple[str, bool, str | None, dict[str, Any] | None]:
    """Validate adopt mode and option combinations shared by CLI (`cmd_adopt`) and `batch`.

    Returns ``(normalized_mode, use_worktree, normalized_worktree_dir, error_payload_or_none)``.
    """
    name_err = validate_agent_name(name)
    if name_err:
        return "fork", False, None, {"error": name_err}

    norm_mode = str(mode if mode is not None else "fork").strip().lower() or "fork"
    if norm_mode not in VALID_ADOPT_MODES:
        return norm_mode, False, None, {"error": f"invalid adopt mode: {norm_mode!r}"}

    norm_wt_dir = _normalize_worktree_dir(worktree_dir)
    use_worktree = _worktree_requested(worktree, norm_wt_dir)

    if bool(oneshot) and use_worktree:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "oneshot_disallows_worktree",
                "detail": "--oneshot cannot be combined with --worktree/--worktree-dir.",
            },
        )

    if norm_mode == "resume" and use_worktree:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "adopt_resume_disallows_worktree",
                "detail": (
                    "--mode resume attaches to the existing thread in place and cannot create a "
                    "new managed worktree. Use --mode fork (default) with --worktree instead."
                ),
            },
        )

    if norm_mode == "fork" and not has_prompt:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "adopt_fork_requires_prompt",
                "detail": (
                    "--mode fork requires --prompt or --prompt-file to create the forked turn. "
                    "To register an existing thread without sending a turn yet, use --mode resume."
                ),
            },
        )

    if bool(oneshot) and not has_prompt:
        return (
            norm_mode,
            use_worktree,
            norm_wt_dir,
            {
                "error": "oneshot_requires_prompt",
                "detail": "--oneshot requires --prompt or --prompt-file.",
            },
        )

    if diff_max_chars is not None:
        if isinstance(diff_max_chars, (bool, float)):
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be an integer >= 0"}
        try:
            dmc = int(diff_max_chars)
        except Exception:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be an integer >= 0"}
        if dmc < 0:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "--diff-max-chars must be >= 0"}

    if thread_ref is not None:
        try:
            _parse_external_thread_ref(thread_ref)
        except ValueError as exc:
            return norm_mode, use_worktree, norm_wt_dir, {"error": "invalid_thread_ref", "detail": str(exc)}

    return norm_mode, use_worktree, norm_wt_dir, None


def cmd_fork(args: argparse.Namespace) -> int:
    """Fork an idle managed session (or an external Codex thread via --from-thread) into a new named subagent."""
    name_err = validate_agent_name(args.new_name)
    if name_err:
        print(json.dumps({"error": name_err}, ensure_ascii=False))
        return 2

    from_thread_raw = getattr(args, "from_thread", None)
    if bool(args.source_name) == bool(from_thread_raw):
        print(
            json.dumps(
                {
                    "error": "invalid_fork_source",
                    "detail": "Specify exactly one of positional <source_name> or --from-thread <uuid|codex://threads/uuid>.",
                },
                ensure_ascii=False,
            )
        )
        return 2

    ext_thread_id: str | None = None
    ext_meta: dict[str, Any] = {}
    if from_thread_raw:
        ext_thread_id, ext_meta, ext_err = _resolve_external_thread_source(
            from_thread_raw,
            skip_rollout_check=bool(getattr(args, "skip_rollout_check", False)),
        )
        if ext_err:
            print(json.dumps(ext_err, ensure_ascii=False, indent=2))
            return 2

    state_dir = get_state_dir(args.state_dir)
    codex_exe = resolve_codex_binary(state_dir)
    raw_prompt = _read_prompt_arg(args)

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        src: dict[str, Any] | None = None
        if args.source_name:
            src = reg["sessions"].get(args.source_name)
            if not src:
                print(json.dumps({"error": f"source agent not found: {args.source_name}"}, ensure_ascii=False))
                return 2
        target_canon = canonical_agent_key(args.new_name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            print(
                json.dumps(
                    {
                        "error": f"target agent name '{args.new_name}' collides with existing agent '{colliding}'"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        agent_log_dir = state_dir / "logs" / args.new_name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for target agent '{args.new_name}': {agent_log_dir}"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        if src is not None:
            busy_err = _check_session_idle_locked(state_dir, src, reclaim_orphan=False)
            if busy_err:
                print(json.dumps(busy_err, ensure_ascii=False, indent=2))
                return 3

            reg = reconcile_state_locked(state_dir)
            src = reg["sessions"][args.source_name]
            source_sid = src.get("session_id")
            if not source_sid:
                print(json.dumps({"error": f"source agent '{args.source_name}' has no Codex session_id"}, ensure_ascii=False))
                return 2
            raw_base_cwd = args.cwd or src.get("effective_cwd") or src["cwd"]
        else:
            source_sid = str(ext_thread_id)
            busy_err = _check_thread_id_idle_locked(
                state_dir, reg, source_sid, reclaim_orphan=False
            )
            if busy_err:
                print(json.dumps(busy_err, ensure_ascii=False, indent=2))
                return 3
            reg = reconcile_state_locked(state_dir)
            raw_base_cwd = args.cwd or ext_meta.get("cwd")
            if not raw_base_cwd:
                print(
                    json.dumps(
                        {
                            "error": "missing_target_cwd",
                            "detail": "External thread has no recorded cwd; pass --cwd explicitly.",
                        },
                        ensure_ascii=False,
                    )
                )
                return 2

        base_cwd = Path(str(raw_base_cwd)).resolve()
        if not base_cwd.is_dir():
            print(json.dumps({"error": f"target cwd does not exist: {base_cwd}"}, ensure_ascii=False))
            return 2

        worktree_dir = _normalize_worktree_dir(args.worktree_dir)
        use_worktree = _worktree_requested(args.worktree, worktree_dir)
        workspace_mode = "worktree" if use_worktree else "shared"
        worktree_branch = None
        # Anchor worktree cleanup to the canonical primary repo root (NEVER another linked worktree)
        source_repo_cwd = str(resolve_primary_repo_root(base_cwd)) if use_worktree else None
        exec_cwd = base_cwd

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, base_cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3
        fork_extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, base_cwd)
        for wr in fork_extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
                return 3

        if use_worktree:
            planned_wt = compute_worktree_target_path(
                state_dir, args.new_name, custom_dir=worktree_dir
            )
            wt_target_conflict = _find_worktree_target_conflict_locked(
                state_dir, reg, planned_wt
            )
            if wt_target_conflict:
                print(json.dumps(wt_target_conflict, ensure_ascii=False, indent=2))
                return 3
            try:
                exec_cwd, worktree_branch = create_managed_worktree(
                    state_dir, base_cwd, args.new_name, custom_dir=worktree_dir
                )
            except Exception as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 2
            worktree_git_dir, worktree_token = stamp_worktree_owner_token(exec_cwd, args.new_name)
            worktree_dir_id = get_dir_identity(exec_cwd)
        else:
            worktree_git_dir = None
            worktree_token = None
            worktree_dir_id = None

        baseline = capture_workspace_baseline(exec_cwd)
        src_map = src or {}
        model = args.model or src_map.get("model") or DEFAULT_MODEL
        effort = args.effort or src_map.get("effort") or DEFAULT_EFFORT
        role = args.role or src_map.get("role") or "worker"
        turn = 1

        agent_log_dir.mkdir(parents=True, exist_ok=False)
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=raw_prompt,
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record: dict[str, Any] = {
            "run_id": run_id,
            "kind": "fork",
            "schema_kind": "exec",
            "agent_name": args.new_name,
            "forked_from": args.source_name or f"thread:{source_sid}",
            "source_session_id": source_sid,
            "adopted_thread_id": ext_thread_id,
            "external_thread_mode": "fork" if ext_thread_id else None,
            "source_originator": ext_meta.get("originator") if ext_thread_id else None,
            "role": role,
            "turn": turn,
            "state": "running",
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "cwd": str(base_cwd),
            "effective_cwd": str(exec_cwd),
            "extra_writable_roots": fork_extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd,
            "sandbox": args.sandbox or src_map.get("sandbox") or "workspace-write",
            "windows_sandbox": _resolve_windows_sandbox(
                args.use_user_config,
                explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
                inherited_windows_sandbox=src_map.get("windows_sandbox"),
                extra_configs=args.extra_config,
            ),
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": None,
            "exit_code": None,
            "tokens_used": 0,
            "token_breakdown": {},
            "report_exists": False,
            "report_valid": False,
            "report": None,
            "error_reason": None,
            "paths": {
                "prompt": str(prompt_path),
                "events": str(events_path),
                "stderr": str(stderr_path),
                "report": str(report_path),
            },
        }
        run_path = state_dir / "runs" / f"{run_id}.json"
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    fork_sandbox = args.sandbox or src_map.get("sandbox") or "workspace-write"
    cmd = [
        str(codex_exe),
        "exec",
        "fork",
        "--json",
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "-c",
        f'sandbox_mode="{fork_sandbox}"',
        "--output-schema",
        str(REPORT_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    fork_windows_sandbox = run_record["windows_sandbox"]
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=fork_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([source_sid, "-"])

    final_run = execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary: dict[str, Any] = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "forked_from": args.source_name or f"thread:{source_sid}",
        "source_session_id": source_sid,
        "session_id": final_run["session_id"],
        "session_id_distinct": bool(final_run["session_id"] and final_run["session_id"] != source_sid),
        "turn": final_run["turn"],
        "state": final_run["state"],
        "effective_cwd": final_run["effective_cwd"],
        "worktree_branch": final_run.get("worktree_branch"),
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    if ext_meta.get("originator"):
        summary["source_originator"] = ext_meta.get("originator")
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def cmd_adopt(args: argparse.Namespace) -> int:
    """Adopt an existing local Codex thread (e.g. from Codex Desktop) as a managed subagent.

    Modes:
      - ``fork`` (default, safe): branches the external thread into a new managed Codex session
        without mutating the original Desktop/CLI thread. Supports ``--worktree``, ``--with-diff``,
        and ``--oneshot``. Requires ``--prompt`` / ``--prompt-file``.
      - ``resume`` (in-place): binds the exact external thread UUID to a managed alias.
        Without ``--prompt``/``--prompt-file``, registers the alias immediately (0 LLM tokens) so
        subsequent ``send``/``fork``/``inspect``/``diff``/``close`` commands manage it directly.
        With a prompt, runs turn 1 immediately via ``codex exec resume``.
    """
    prompt_supplied = bool(getattr(args, "prompt_file", None)) or (
        getattr(args, "prompt", None) is not None
        and (args.prompt == "-" or str(args.prompt).strip() != "")
    )
    mode, use_worktree, worktree_dir, opt_err = _validate_adopt_options(
        name=args.name,
        mode=getattr(args, "mode", None),
        worktree=args.worktree,
        worktree_dir=args.worktree_dir,
        oneshot=getattr(args, "oneshot", False),
        has_prompt=prompt_supplied,
        thread_ref=args.thread,
        diff_max_chars=getattr(args, "diff_max_chars", None),
    )
    if opt_err is not None:
        print(json.dumps(opt_err, ensure_ascii=False))
        return 2

    thread_id, ext_meta, ext_err = _resolve_external_thread_source(
        args.thread,
        skip_rollout_check=bool(getattr(args, "skip_rollout_check", False)),
    )
    if ext_err or not thread_id:
        print(json.dumps(ext_err or {"error": "invalid_thread_ref"}, ensure_ascii=False, indent=2))
        return 2

    raw_prompt = _read_optional_prompt_arg(args)
    has_prompt = raw_prompt is not None and raw_prompt.strip() != ""
    mode, use_worktree, worktree_dir, opt_err = _validate_adopt_options(
        name=args.name,
        mode=mode,
        worktree=args.worktree,
        worktree_dir=worktree_dir,
        oneshot=getattr(args, "oneshot", False),
        has_prompt=has_prompt,
        thread_ref=thread_id,
        diff_max_chars=getattr(args, "diff_max_chars", None),
    )
    if opt_err is not None:
        print(json.dumps(opt_err, ensure_ascii=False))
        return 2

    raw_base_cwd = args.cwd or ext_meta.get("cwd")
    if not raw_base_cwd:
        print(
            json.dumps(
                {
                    "error": "missing_target_cwd",
                    "detail": "External thread has no recorded cwd; pass --cwd explicitly.",
                },
                ensure_ascii=False,
            )
        )
        return 2

    base_cwd = Path(str(raw_base_cwd)).resolve()
    if not base_cwd.is_dir():
        print(json.dumps({"error": f"target cwd does not exist: {base_cwd}"}, ensure_ascii=False))
        return 2

    state_dir = get_state_dir(args.state_dir)
    model = args.model or DEFAULT_MODEL
    effort = args.effort or DEFAULT_EFFORT
    sandbox = args.sandbox or "workspace-write"
    role = args.role or "worker"
    resolved_add_dirs = [str(Path(ad).resolve()) for ad in (args.add_dir or [])]
    extra_writable_roots = _extract_extra_config_writable_roots(args.extra_config, base_cwd)
    win_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())
    workspace_mode = "worktree" if use_worktree else "shared"
    worktree_branch = None
    source_repo_cwd = str(resolve_primary_repo_root(base_cwd)) if use_worktree else None
    exec_cwd = base_cwd

    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        target_canon = canonical_agent_key(args.name)
        colliding = next(
            (k for k in reg["sessions"] if canonical_agent_key(k) == target_canon),
            None,
        )
        if colliding is not None:
            print(
                json.dumps(
                    {
                        "error": f"target agent name '{args.name}' collides with existing agent '{colliding}'"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        if mode == "resume":
            dup_owner = next(
                (
                    k
                    for k, s in reg["sessions"].items()
                    if not s.get("archived") and str(s.get("session_id") or "").lower() == thread_id
                ),
                None,
            )
            if dup_owner is not None:
                print(
                    json.dumps(
                        {
                            "error": "external_thread_already_attached",
                            "thread_id": thread_id,
                            "existing_agent": dup_owner,
                            "detail": (
                                f"Codex thread '{thread_id}' is already managed by active agent '{dup_owner}'. "
                                "Use `send` on that agent, `close` it first, or use --mode fork."
                            ),
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 3

        busy_err = _check_thread_id_idle_locked(
            state_dir, reg, thread_id, reclaim_orphan=False
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3
        reg = reconcile_state_locked(state_dir)

        agent_log_dir = state_dir / "logs" / args.name
        if agent_log_dir.exists():
            print(
                json.dumps(
                    {
                        "error": f"log directory already exists for target agent '{args.name}': {agent_log_dir}"
                    },
                    ensure_ascii=False,
                )
            )
            return 2

        wt_base_conflict = _find_closing_worktree_conflict_locked(state_dir, base_cwd)
        if wt_base_conflict:
            print(json.dumps(wt_base_conflict, ensure_ascii=False, indent=2))
            return 3
        for ad in resolved_add_dirs:
            ad_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(ad))
            if ad_conflict:
                print(json.dumps(ad_conflict, ensure_ascii=False, indent=2))
                return 3
        for wr in extra_writable_roots:
            wr_conflict = _find_closing_worktree_conflict_locked(state_dir, Path(wr))
            if wr_conflict:
                print(json.dumps(wr_conflict, ensure_ascii=False, indent=2))
                return 3

        if use_worktree:
            planned_wt = compute_worktree_target_path(
                state_dir, args.name, custom_dir=worktree_dir
            )
            wt_target_conflict = _find_worktree_target_conflict_locked(
                state_dir, reg, planned_wt
            )
            if wt_target_conflict:
                print(json.dumps(wt_target_conflict, ensure_ascii=False, indent=2))
                return 3
            try:
                exec_cwd, worktree_branch = create_managed_worktree(
                    state_dir, base_cwd, args.name, custom_dir=worktree_dir
                )
            except Exception as exc:
                print(json.dumps({"error": str(exc)}, ensure_ascii=False))
                return 2
            worktree_git_dir, worktree_token = stamp_worktree_owner_token(exec_cwd, args.name)
            worktree_dir_id = get_dir_identity(exec_cwd)
        else:
            worktree_git_dir = None
            worktree_token = None
            worktree_dir_id = None

        baseline = capture_workspace_baseline(exec_cwd)
        agent_log_dir.mkdir(parents=True, exist_ok=False)

        # Registration-only resume adopt (no prompt -> 0 LLM calls, ready for send/fork/inspect/diff)
        if mode == "resume" and not has_prompt:
            ts_now_iso = now_iso()
            run_record: dict[str, Any] = {
                "run_id": run_id,
                "kind": "adopt",
                "schema_kind": "adopt",
                "agent_name": args.name,
                "adopted_thread_id": thread_id,
                "source_session_id": thread_id,
                "external_thread_mode": "resume",
                "source_originator": ext_meta.get("originator"),
                "role": role,
                "turn": 0,
                "state": "completed",
                "started_at": ts_now_iso,
                "finished_at": ts_now_iso,
                "controller_pid": os.getpid(),
                "controller_ctime": ctrl_ctime,
                "child_pid": None,
                "child_ctime": None,
                "job_object_assigned": False,
                "orphan_child_alive": False,
                "cwd": str(base_cwd),
                "effective_cwd": str(exec_cwd),
                "add_dirs": resolved_add_dirs,
                "extra_writable_roots": extra_writable_roots,
                "workspace_mode": workspace_mode,
                "worktree_branch": None,
                "worktree_git_dir": None,
                "worktree_token": None,
                "worktree_dir_id": None,
                "source_repo_cwd": None,
                "sandbox": sandbox,
                "windows_sandbox": win_sandbox,
                "model": model,
                "effort": effort,
                "baseline": baseline,
                "session_id": thread_id,
                "exit_code": 0,
                "tokens_used": 0,
                "token_breakdown": {},
                "report_exists": False,
                "report_valid": True,
                "report": None,
                "error_reason": None,
                "paths": {},
            }
            run_path = state_dir / "runs" / f"{run_id}.json"
            atomic_write_json(run_path, run_record)
            reconcile_state_locked(state_dir)

            print(
                json.dumps(
                    {
                        "run_id": run_id,
                        "agent_name": args.name,
                        "adopt_mode": "resume",
                        "registered_only": True,
                        "adopted_thread_id": thread_id,
                        "session_id": thread_id,
                        "source_originator": ext_meta.get("originator"),
                        "effective_cwd": str(exec_cwd),
                        "model": model,
                        "effort": effort,
                        "sandbox": sandbox,
                        "state": "completed",
                        "hint": (
                            f"External thread registered as '{args.name}'. Use `send {args.name}`, "
                            f"`fork {args.name} --new-name ...`, `inspect {args.name}`, `diff {args.name}`, "
                            f"or `close {args.name}`."
                        ),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        turn = 1
        prompt_path = agent_log_dir / f"turn-{turn:03d}.prompt.txt"
        events_path = agent_log_dir / f"turn-{turn:03d}.events.jsonl"
        stderr_path = agent_log_dir / f"turn-{turn:03d}.stderr.log"
        report_path = agent_log_dir / f"turn-{turn:03d}.report.json"

        full_prompt = build_exec_contract_prompt(
            role=role,
            cwd=exec_cwd,
            workspace_mode=workspace_mode,
            user_prompt=str(raw_prompt),
            is_resume=True,
        )
        atomic_write_text(prompt_path, full_prompt)

        run_record = {
            "run_id": run_id,
            "kind": f"adopt_{mode}",
            "schema_kind": "exec",
            "agent_name": args.name,
            "adopted_thread_id": thread_id,
            "source_session_id": thread_id,
            "external_thread_mode": mode,
            "source_originator": ext_meta.get("originator"),
            "role": role,
            "turn": turn,
            "state": "running",
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "cwd": str(base_cwd),
            "effective_cwd": str(exec_cwd),
            "add_dirs": resolved_add_dirs,
            "extra_writable_roots": extra_writable_roots,
            "workspace_mode": workspace_mode,
            "worktree_branch": worktree_branch,
            "worktree_git_dir": worktree_git_dir,
            "worktree_token": worktree_token,
            "worktree_dir_id": worktree_dir_id,
            "source_repo_cwd": source_repo_cwd,
            "sandbox": sandbox,
            "windows_sandbox": win_sandbox,
            "model": model,
            "effort": effort,
            "baseline": baseline,
            "session_id": thread_id if mode == "resume" else None,
            "exit_code": None,
            "tokens_used": 0,
            "token_breakdown": {},
            "report_exists": False,
            "report_valid": False,
            "report": None,
            "error_reason": None,
            "paths": {
                "prompt": str(prompt_path),
                "events": str(events_path),
                "stderr": str(stderr_path),
                "report": str(report_path),
            },
        }
        run_path = state_dir / "runs" / f"{run_id}.json"
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    codex_exe = resolve_codex_binary(state_dir)
    print(f"RUN_ID={run_id}", flush=True)

    cmd: list[str] = [str(codex_exe), "exec"]
    for ad in resolved_add_dirs:
        cmd.extend(["--add-dir", ad])
    cmd.extend(
        [
            "fork" if mode == "fork" else "resume",
            "--json",
            "-m",
            model,
            "-c",
            f'model_reasoning_effort="{effort}"',
            "-c",
            f'sandbox_mode="{sandbox}"',
            "--output-schema",
            str(REPORT_SCHEMA_PATH),
            "-o",
            str(report_path),
        ]
    )
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=win_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for img in args.image or []:
        cmd.extend(["-i", str(Path(img).resolve())])
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.extend([thread_id, "-"])

    final_run = execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=exec_cwd,
        stdin_prompt=full_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="exec",
        timeout_s=args.timeout,
    )

    summary = {
        "run_id": final_run["run_id"],
        "agent_name": final_run["agent_name"],
        "adopt_mode": mode,
        "adopted_thread_id": thread_id,
        "source_session_id": thread_id,
        "session_id": final_run["session_id"],
        "session_id_distinct": bool(final_run["session_id"] and final_run["session_id"] != thread_id),
        "source_originator": ext_meta.get("originator"),
        "turn": final_run["turn"],
        "state": final_run["state"],
        "effective_cwd": final_run["effective_cwd"],
        "worktree_branch": final_run.get("worktree_branch"),
        "model": final_run["model"],
        "effort": final_run["effort"],
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    _attach_inline_diff_if_requested(state_dir, args, final_run, summary)
    if getattr(args, "oneshot", False):
        _apply_oneshot_close_if_eligible(args, final_run, summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def cmd_review(args: argparse.Namespace) -> int:
    """Run read-only standard or adversarial code review with unified strict JSON schema output."""
    state_dir = get_state_dir(args.state_dir)
    codex_exe = resolve_codex_binary(state_dir)
    cwd = Path(args.cwd).resolve()
    if not cwd.is_dir():
        print(json.dumps({"error": f"cwd does not exist: {cwd}"}, ensure_ascii=False))
        return 2

    # Early fail-fast check before reading git or creating log dirs
    with state_lock(state_dir):
        reconcile_state_locked(state_dir)
        wt_review_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_review_conflict:
            print(json.dumps(wt_review_conflict, ensure_ascii=False, indent=2))
            return 3

    scope_flags = sum(bool(x) for x in (args.uncommitted, args.base, args.commit))
    if scope_flags > 1:
        print(
            json.dumps(
                {"error": "Specify at most one of --uncommitted, --base, or --commit."},
                ensure_ascii=False,
            )
        )
        return 2

    mode = args.mode
    if mode == "standard":
        model = args.model or DEFAULT_REVIEW_MODEL
        effort = args.effort or "medium"
    else:
        model = args.model or DEFAULT_MODEL
        effort = args.effort or "high"

    baseline = capture_workspace_baseline(cwd)
    resolved_base: str | None = None
    merge_base: str | None = None
    resolved_commit: str | None = None

    if args.commit:
        if not baseline["is_git_repo"]:
            print(json.dumps({"error": f"--commit requires a Git repository: {cwd}"}, ensure_ascii=False))
            return 2
        cp = _run_git(cwd, ["rev-parse", "--verify", f"{args.commit}^{{commit}}"])
        if cp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_commit_ref",
                        "ref": args.commit,
                        "detail": (cp.stderr or cp.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        resolved_commit = cp.stdout.strip()
        scope_desc = f"Commit {resolved_commit} (inspect strictly with `git show {resolved_commit}`)"
    elif args.base:
        if not baseline["is_git_repo"]:
            print(json.dumps({"error": f"--base requires a Git repository: {cwd}"}, ensure_ascii=False))
            return 2
        bp = _run_git(cwd, ["rev-parse", "--verify", f"{args.base}^{{commit}}"])
        if bp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_base_ref",
                        "ref": args.base,
                        "detail": (bp.stderr or bp.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        resolved_base = bp.stdout.strip()
        hp = _run_git(cwd, ["rev-parse", "--verify", "HEAD^{commit}"])
        if hp.returncode != 0:
            print(
                json.dumps(
                    {
                        "error": "invalid_head_for_merge_base",
                        "detail": "HEAD has no commit; cannot compute merge-base with --base.",
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        mb = _run_git(cwd, ["merge-base", resolved_base, "HEAD"])
        if mb.returncode != 0 or not mb.stdout.strip():
            print(
                json.dumps(
                    {
                        "error": "merge_base_not_found",
                        "base": args.base,
                        "detail": (mb.stderr or mb.stdout).strip(),
                    },
                    ensure_ascii=False,
                )
            )
            return 2
        merge_base = mb.stdout.strip()
        scope_desc = (
            f"Changes introduced on the current branch since merge-base {merge_base} with base ref '{args.base}' "
            f"(resolved base tip {resolved_base}). Inspect ONLY changes relative to merge-base {merge_base}: "
            f"committed branch changes via `git diff {merge_base}..HEAD` (same as `git diff {args.base}...HEAD`), "
            f"staged/unstaged working-tree changes via `git diff --cached {merge_base}`, `git diff {merge_base}`, "
            f"`git status --short`, and untracked files via `git ls-files --others --exclude-standard`. "
            f"Do NOT diff directly against the tip of '{args.base}' and do NOT review commits that exist only on '{args.base}'."
        )
    else:
        scope_desc = (
            "All uncommitted changes (staged, unstaged, and untracked files via `git status --short`, "
            "`git diff --cached`, `git diff`, and reading untracked files from `git ls-files --others --exclude-standard`)"
        )

    run_id = _new_run_id()
    _, ctrl_ctime = get_process_identity(os.getpid())

    log_dir = state_dir / "logs" / "_reviews" / run_id
    log_dir.mkdir(parents=True, exist_ok=True)
    prompt_path = log_dir / "prompt.txt"
    events_path = log_dir / "events.jsonl"
    stderr_path = log_dir / "stderr.log"
    report_path = log_dir / "report.json"

    # Note: Empirically on codex-cli 0.171.0-alpha.13.2, `codex exec review --uncommitted`
    # silently ignores `--output-schema` and outputs hardcoded markdown (and reports 0 tokens).
    # Both standard and adversarial review therefore use read-only `codex exec --output-schema`
    # to guarantee strict JSON schema compliance, accurate token tracking, and inspect readback.
    if mode == "standard":
        stdin_prompt = build_standard_review_prompt(cwd=cwd, scope_desc=scope_desc, focus=args.focus)
    else:
        stdin_prompt = build_adversarial_review_prompt(cwd=cwd, scope_desc=scope_desc, focus=args.focus)
    atomic_write_text(prompt_path, stdin_prompt)

    cmd = [
        str(codex_exe),
        "exec",
        "--json",
        "--color",
        "never",
        "-C",
        str(cwd),
        "-s",
        "read-only",
        "-m",
        model,
        "-c",
        f'model_reasoning_effort="{effort}"',
        "--output-schema",
        str(REVIEW_SCHEMA_PATH),
        "-o",
        str(report_path),
    ]
    if args.skip_git_check or not baseline["is_git_repo"]:
        cmd.append("--skip-git-repo-check")
    review_windows_sandbox = _resolve_windows_sandbox(
        args.use_user_config,
        explicit_windows_sandbox=getattr(args, "windows_sandbox", None),
        extra_configs=args.extra_config,
    )
    _append_clean_config_flags(
        cmd,
        args.use_user_config,
        windows_sandbox=review_windows_sandbox,
        skip_windows_sandbox=_extra_config_overrides_windows_sandbox(args.extra_config),
    )
    for cfg in args.extra_config or []:
        cmd.extend(["-c", cfg])
    cmd.append("-")

    run_record: dict[str, Any] = {
        "run_id": run_id,
        "kind": f"review_{mode}",
        "schema_kind": "review",
        "agent_name": None,
        "role": f"reviewer-{mode}",
        "turn": 1,
        "state": "running",
        "started_at": now_iso(),
        "finished_at": None,
        "controller_pid": os.getpid(),
        "controller_ctime": ctrl_ctime,
        "child_pid": None,
        "child_ctime": None,
        "job_object_assigned": False,
        "orphan_child_alive": False,
        "cwd": str(cwd),
        "effective_cwd": str(cwd),
        "workspace_mode": "read-only",
        "sandbox": "read-only",
        "windows_sandbox": review_windows_sandbox,
        "model": model,
        "effort": effort,
        "review_mode": mode,
        "review_scope": scope_desc,
        "review_resolved_base": resolved_base,
        "review_merge_base": merge_base,
        "review_resolved_commit": resolved_commit,
        "baseline": baseline,
        "session_id": None,
        "exit_code": None,
        "tokens_used": 0,
        "token_breakdown": {},
        "report_exists": False,
        "report_valid": False,
        "report": None,
        "error_reason": None,
        "paths": {
            "prompt": str(prompt_path),
            "events": str(events_path),
            "stderr": str(stderr_path),
            "report": str(report_path),
        },
    }
    run_path = state_dir / "runs" / f"{run_id}.json"
    with state_lock(state_dir):
        reconcile_state_locked(state_dir)
        wt_review_conflict = _find_closing_worktree_conflict_locked(state_dir, cwd)
        if wt_review_conflict:
            print(json.dumps(wt_review_conflict, ensure_ascii=False, indent=2))
            return 3
        atomic_write_json(run_path, run_record)
        reconcile_state_locked(state_dir)

    print(f"RUN_ID={run_id}", flush=True)

    final_run = execute_codex_turn(
        state_dir=state_dir,
        codex_exe=codex_exe,
        run_id=run_id,
        run_path=run_path,
        run_record=run_record,
        cmd=cmd,
        exec_cwd=cwd,
        stdin_prompt=stdin_prompt,
        events_path=events_path,
        stderr_path=stderr_path,
        report_path=report_path,
        schema_kind="review",
        timeout_s=args.timeout,
    )

    rep = final_run.get("report") or {}
    summary = {
        "run_id": final_run["run_id"],
        "mode": mode,
        "state": final_run["state"],
        "session_id": final_run["session_id"],
        "model": final_run["model"],
        "effort": final_run["effort"],
        "resolved_base": final_run.get("review_resolved_base"),
        "merge_base": final_run.get("review_merge_base"),
        "resolved_commit": final_run.get("review_resolved_commit"),
        "exit_code": final_run["exit_code"],
        "tokens_used": final_run["tokens_used"],
        "report_valid": final_run["report_valid"],
        "error_reason": final_run["error_reason"],
        "verdict": rep.get("verdict") if isinstance(rep, dict) else None,
        "finding_count": len(rep.get("findings", [])) if isinstance(rep, dict) else 0,
        "report": final_run["report"],
        "events_log": final_run["paths"]["events"],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if final_run["state"] == "completed" else 1


def cmd_list(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    rows = []
    for name, sess in sorted(reg["sessions"].items()):
        if not args.all and sess.get("archived"):
            continue
        rows.append(
            {
                "name": name,
                "role": sess.get("role"),
                "status": sess.get("status"),
                "active_run_id": sess.get("active_run_id"),
                "last_run_id": sess.get("last_run_id"),
                "turns": sess.get("turns"),
                "model": sess.get("model"),
                "effort": sess.get("effort"),
                "tokens": sess.get("total_tokens"),
                "session_id": sess.get("session_id"),
                "effective_cwd": sess.get("effective_cwd"),
                "updated_at": sess.get("updated_at"),
            }
        )
    print(json.dumps({"count": len(rows), "agents": rows}, ensure_ascii=False, indent=2))
    return 0


def cmd_inspect(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    if args.run_id:
        run_path = state_dir / "runs" / f"{args.run_id}.json"
        run = read_json_safe(run_path)
        if not run:
            print(json.dumps({"error": f"run_id not found: {args.run_id}"}, ensure_ascii=False))
            return 2
        if args.stderr_tail and run.get("paths", {}).get("stderr"):
            sp = Path(run["paths"]["stderr"])
            if sp.exists():
                lines = sp.read_text(encoding="utf-8", errors="replace").splitlines()
                run["stderr_tail"] = lines[-args.stderr_tail :]
        print(json.dumps(run, ensure_ascii=False, indent=2))
        return 0

    if not args.name:
        print(json.dumps({"error": "provide agent name or --run-id"}, ensure_ascii=False))
        return 2

    sess = reg["sessions"].get(args.name)
    if not sess:
        print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
        return 2

    agent_runs = []
    for rp in sorted((state_dir / "runs").glob("*.json")):
        r = read_json_safe(rp)
        if isinstance(r, dict) and r.get("agent_name") == args.name:
            agent_runs.append(r)
    agent_runs.sort(key=lambda r: (int(r.get("turn") or 0), str(r.get("started_at") or "")))

    if args.turn is not None:
        matched = [r for r in agent_runs if int(r.get("turn") or 0) == args.turn]
        if not matched:
            print(json.dumps({"error": f"turn {args.turn} not found for {args.name}"}, ensure_ascii=False))
            return 2
        print(json.dumps(matched[-1], ensure_ascii=False, indent=2))
        return 0

    out = {
        "session": sess,
        "runs": [
            {
                "run_id": r["run_id"],
                "kind": r.get("kind"),
                "turn": r.get("turn"),
                "state": r.get("state"),
                "exit_code": r.get("exit_code"),
                "report_valid": r.get("report_valid"),
                "tokens_used": r.get("tokens_used"),
                "error_reason": r.get("error_reason"),
                "started_at": r.get("started_at"),
                "finished_at": r.get("finished_at"),
            }
            for r in agent_runs
        ],
        "latest_run": agent_runs[-1] if agent_runs else None,
    }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


EMPTY_TREE_SHA = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"


def _truncate_text(text: str, limit: int | None) -> tuple[str, bool]:
    if limit is None or len(text) <= limit:
        return (text, False)
    return (text[:limit] + f"\n... [truncated {len(text) - limit} chars; pass --full for complete output]", True)


def _non_negative_int(value: str) -> int:
    try:
        iv = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid integer value: {value!r}") from exc
    if iv < 0:
        raise argparse.ArgumentTypeError("value must be >= 0")
    return iv


def _collect_agent_diff(
    state_dir: Path,
    agent_name: str,
    *,
    full: bool = False,
    include_untracked_content: bool = False,
    max_chars_override: int | None = None,
) -> tuple[int, dict[str, Any]]:
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)

    sess = reg["sessions"].get(agent_name)
    if not sess:
        return 2, {"error": f"agent not found: {agent_name}"}

    exec_cwd = Path(sess.get("effective_cwd") or sess["cwd"]).resolve()
    if not exec_cwd.is_dir():
        return 2, {"error": f"effective_cwd does not exist: {exec_cwd}"}

    baseline = sess.get("baseline") or {}
    workspace_mode = sess.get("workspace_mode") or "shared"
    if full:
        max_chars: int | None = None
    elif max_chars_override is not None:
        max_chars = max_chars_override
    else:
        max_chars = 20000

    result: dict[str, Any] = {
        "agent_name": agent_name,
        "workspace_mode": workspace_mode,
        "effective_cwd": str(exec_cwd),
        "worktree_branch": sess.get("worktree_branch"),
        "is_git_repo": bool(baseline.get("is_git_repo")),
        "base_branch": baseline.get("base_branch"),
        "base_commit": baseline.get("base_commit"),
    }

    if not baseline.get("is_git_repo"):
        result["attribution_scope"] = "NON_GIT_WORKSPACE_SNAPSHOT_DIFF"
        result["attribution_note"] = (
            "Non-Git directory; changes computed relative to file snapshot at spawn time."
        )
        old_snap = baseline.get("non_git_snapshot") or {}
        cur_snap = _capture_non_git_snapshot(exec_cwd)
        result["added_files"] = sorted(set(cur_snap) - set(old_snap))
        result["deleted_files"] = sorted(set(old_snap) - set(cur_snap))
        result["modified_files"] = sorted(
            k for k in (set(cur_snap) & set(old_snap)) if cur_snap[k] != old_snap[k]
        )
        return 0, result

    if workspace_mode == "worktree":
        result["attribution_scope"] = "ISOLATED_WORKTREE_AGENT_DIFF"
        result["attribution_note"] = (
            "Isolated clean worktree branched from HEAD; all changes below belong to this subagent."
        )
    else:
        result["attribution_scope"] = "SHARED_WORKSPACE_TOTAL_DIFF"
        result["attribution_note"] = (
            "Shared workspace total diff (includes any pre-existing user modifications/untracked files "
            "present before spawn). Compare against preexisting_status / preexisting_untracked."
        )
        result["preexisting_status"] = baseline.get("preexisting_status") or []
        result["preexisting_untracked"] = baseline.get("preexisting_untracked") or []

    try:
        status_p = _run_git_checked(exec_cwd, ["status", "--short"])
        result["status_short"] = [
            line for line in status_p.stdout.splitlines() if line.strip()
        ]
        untr_p = _run_git_checked(exec_cwd, ["ls-files", "--others", "--exclude-standard"])
        untracked = [line for line in untr_p.stdout.splitlines() if line.strip()]
        result["untracked_files"] = untracked

        if include_untracked_content:
            untracked_contents = {}
            for rel in untracked:
                fp = exec_cwd / rel
                if fp.is_file():
                    try:
                        raw = fp.read_text(encoding="utf-8", errors="replace")
                        txt, _ = _truncate_text(raw, 4000 if not full else None)
                        untracked_contents[rel] = txt
                    except OSError as exc:
                        untracked_contents[rel] = f"<unreadable: {exc}>"
            result["untracked_contents"] = untracked_contents

        base_commit = baseline.get("base_commit")
        cur_head_p = _run_git(exec_cwd, ["rev-parse", "--verify", "HEAD"])
        has_current_head = cur_head_p.returncode == 0
        result["current_head"] = cur_head_p.stdout.strip() if has_current_head else "UNBORN_HEAD"

        if base_commit and base_commit != "UNBORN_HEAD":
            # Verify base_commit still resolves cleanly in this repo
            _run_git_checked(exec_cwd, ["rev-parse", "--verify", f"{base_commit}^{{commit}}"])
            log_p = _run_git_checked(exec_cwd, ["log", "--oneline", f"{base_commit}..HEAD"])
            result["commits_since_base"] = [
                line for line in log_p.stdout.splitlines() if line.strip()
            ]
            # Layer 1: Baseline -> Working Tree
            stat_p = _run_git_checked(exec_cwd, ["diff", "--stat", base_commit])
            patch_p = _run_git_checked(exec_cwd, ["diff", base_commit])
            patch_txt, patch_trunc = _truncate_text(patch_p.stdout, max_chars)

            # Layer 2: Baseline -> Index AND HEAD -> Index (exact contents of next commit!)
            svb_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat", base_commit])
            svb_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached", base_commit])
            svb_txt, svb_trunc = _truncate_text(svb_patch_p.stdout, max_chars)

            svh_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"])
            svh_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached"])
            svh_txt, svh_trunc = _truncate_text(svh_patch_p.stdout, max_chars)

            # Layer 3: Index -> Working Tree (unstaged edits, including staged-then-reverted!)
            uns_stat_p = _run_git_checked(exec_cwd, ["diff", "--stat"])
            uns_patch_p = _run_git_checked(exec_cwd, ["diff"])
            uns_txt, uns_trunc = _truncate_text(uns_patch_p.stdout, max_chars)

            result["diff_stat"] = stat_p.stdout.strip()
            result["diff_patch"] = patch_txt
            result["staged_vs_base_stat"] = svb_stat_p.stdout.strip()
            result["staged_vs_base_patch"] = svb_txt
            result["staged_vs_head_stat"] = svh_stat_p.stdout.strip()
            result["staged_vs_head_patch"] = svh_txt
            result["unstaged_diff_stat"] = uns_stat_p.stdout.strip()
            result["unstaged_diff_patch"] = uns_txt
            result["diff_truncated"] = patch_trunc or svb_trunc or svh_trunc or uns_trunc
        elif not has_current_head:
            # True UNBORN_HEAD: capture BOTH staged (git diff --cached) AND post-stage unstaged (git diff)!
            result["commits_since_base"] = []
            staged_stat = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"]).stdout.strip()
            staged_patch, staged_trunc = _truncate_text(
                _run_git_checked(exec_cwd, ["diff", "--cached"]).stdout, max_chars
            )
            unstaged_stat = _run_git_checked(exec_cwd, ["diff", "--stat"]).stdout.strip()
            unstaged_patch, unstaged_trunc = _truncate_text(
                _run_git_checked(exec_cwd, ["diff"]).stdout, max_chars
            )
            result["staged_diff_stat"] = staged_stat
            result["staged_diff_patch"] = staged_patch
            result["unstaged_diff_stat"] = unstaged_stat
            result["unstaged_diff_patch"] = unstaged_patch
            result["diff_truncated"] = staged_trunc or unstaged_trunc
        else:
            # Started at UNBORN_HEAD, then subagent created initial commit(s)
            log_p = _run_git_checked(exec_cwd, ["log", "--oneline", "HEAD"])
            result["commits_since_base"] = [
                line for line in log_p.stdout.splitlines() if line.strip()
            ]
            stat_p = _run_git_checked(exec_cwd, ["diff", "--stat", EMPTY_TREE_SHA])
            patch_p = _run_git_checked(exec_cwd, ["diff", EMPTY_TREE_SHA])
            patch_txt, patch_trunc = _truncate_text(patch_p.stdout, max_chars)

            svb_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat", EMPTY_TREE_SHA])
            svb_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached", EMPTY_TREE_SHA])
            svb_txt, svb_trunc = _truncate_text(svb_patch_p.stdout, max_chars)

            svh_stat_p = _run_git_checked(exec_cwd, ["diff", "--cached", "--stat"])
            svh_patch_p = _run_git_checked(exec_cwd, ["diff", "--cached"])
            svh_txt, svh_trunc = _truncate_text(svh_patch_p.stdout, max_chars)

            uns_stat_p = _run_git_checked(exec_cwd, ["diff", "--stat"])
            uns_patch_p = _run_git_checked(exec_cwd, ["diff"])
            uns_txt, uns_trunc = _truncate_text(uns_patch_p.stdout, max_chars)

            result["diff_stat"] = stat_p.stdout.strip()
            result["diff_patch"] = patch_txt
            result["staged_vs_base_stat"] = svb_stat_p.stdout.strip()
            result["staged_vs_base_patch"] = svb_txt
            result["staged_vs_head_stat"] = svh_stat_p.stdout.strip()
            result["staged_vs_head_patch"] = svh_txt
            result["unstaged_diff_stat"] = uns_stat_p.stdout.strip()
            result["unstaged_diff_patch"] = uns_txt
            result["diff_truncated"] = patch_trunc or svb_trunc or svh_trunc or uns_trunc
    except GitCommandError as exc:
        return 1, {
            "error": "git_command_failed",
            "agent_name": agent_name,
            "effective_cwd": str(exec_cwd),
            "command": ["git", *exc.args_list],
            "returncode": exc.returncode,
            "stderr": exc.stderr,
        }

    return 0, result


def _attach_inline_diff_if_requested(
    state_dir: Path,
    args: argparse.Namespace,
    final_run: dict[str, Any],
    summary: dict[str, Any],
) -> None:
    if not getattr(args, "with_diff", False):
        return
    if final_run.get("state") in ("running", "termination_failed"):
        summary["diff_summary"] = {
            "skipped": True,
            "reason": f"run_state_{final_run.get('state')}",
        }
        return
    max_chars = getattr(args, "diff_max_chars", DEFAULT_INLINE_DIFF_MAX_CHARS)
    diff_rc, diff_payload = _collect_agent_diff(
        state_dir,
        final_run["agent_name"],
        full=False,
        include_untracked_content=False,
        max_chars_override=max_chars,
    )
    summary["diff_summary"] = diff_payload
    if diff_rc != 0:
        summary["diff_rc"] = diff_rc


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


def cmd_diff(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    rc, result = _collect_agent_diff(
        state_dir,
        args.name,
        full=bool(args.full),
        include_untracked_content=bool(args.include_untracked_content),
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return rc


def cmd_close(args: argparse.Namespace) -> int:
    state_dir = get_state_dir(args.state_dir)
    want_remove_wt = bool(args.remove_worktree or args.force_remove_worktree)
    force_remove_wt = bool(args.force_remove_worktree)
    _, ctrl_ctime = get_process_identity(os.getpid())

    close_run_id = _new_run_id()
    close_run_path = state_dir / "runs" / f"{close_run_id}.json"

    # Phase 1: Pre-flight validation + exclusive `closing` reservation under lock.
    # Prevents any concurrent `send`/`fork`/`close` from entering during Phases 2-3.
    with state_lock(state_dir):
        reg = reconcile_state_locked(state_dir)
        sess = reg["sessions"].get(args.name)
        if not sess:
            print(json.dumps({"error": f"agent not found: {args.name}"}, ensure_ascii=False))
            return 2

        busy_err = _check_session_idle_locked(
            state_dir, sess, reclaim_orphan=False, allow_close_recovery=True
        )
        if busy_err:
            print(json.dumps(busy_err, ensure_ascii=False, indent=2))
            return 3

        session_id = sess.get("session_id")
        external_thread_mode = sess.get("external_thread_mode")
        workspace_mode = sess.get("workspace_mode")
        effective_cwd = sess.get("effective_cwd")
        source_repo_cwd = sess.get("source_repo_cwd")
        expected_wt_branch = sess.get("worktree_branch")
        expected_wt_git_dir = sess.get("worktree_git_dir")
        expected_wt_token = sess.get("worktree_token")
        expected_wt_dir_id = sess.get("worktree_dir_id")
        baseline = sess.get("baseline") or {}

        # Pre-flight safety checks BEFORE claiming reservation or doing any external mutation:
        # 1) Unconditionally prioritize any existing `staged_worktree_path` from prior
        #    `close_needs_recovery` runs EVEN IF the original path was externally reused!
        # 2) Verify strict worktree ownership (`worktree_token` / `worktree_git_dir` / `worktree_dir_id`
        #    / exact bidirectional `.git` backlink) so we NEVER delete a foreign directory.
        # 3) Never remove a worktree shared with ANY other non-archived or active peer session/run.
        # 4) Check BOTH uncommitted/untracked AND .gitignore-matched files (`--ignored=matching`).
        unmerged_commits: list[str] = []
        primary_repo_p: Path | None = None
        orig_wt_p: Path | None = Path(effective_cwd) if effective_cwd else None
        wt_p: Path | None = orig_wt_p
        recovering_staged_wt = False
        has_prior_recovery_runs = False
        recovering_missing_gitfile = False
        recovering_unrepaired_staged = False
        unrepaired_origin_p: Path | None = None

        if workspace_mode == "worktree" and orig_wt_p is not None:
            prior_recovery_runs: list[dict[str, Any]] = []
            for rp_prev in (state_dir / "runs").glob("*.json"):
                prev_r = read_run_journal_strict(rp_prev)
                if (
                    isinstance(prev_r, dict)
                    and prev_r.get("agent_name") == args.name
                    and prev_r.get("kind") == "close"
                    and prev_r.get("state") == "close_needs_recovery"
                ):
                    prior_recovery_runs.append(prev_r)

            has_prior_recovery_runs = bool(prior_recovery_runs)

            # Sort newest-first by microsecond `started_at` (then `finished_at`, `run_id`),
            # never relying on 1-second filename + random hex suffix ordering!
            prior_recovery_runs.sort(
                key=lambda r: (
                    str(r.get("started_at") or ""),
                    str(r.get("finished_at") or ""),
                    str(r.get("run_id") or ""),
                ),
                reverse=True,
            )

            prior_staged_candidates: list[Path] = []
            prior_staged_origin_map: dict[str, Path] = {}
            seen_staged_keys: set[str] = set()
            for prev_r in prior_recovery_runs:
                # NEVER harvest `worktree_token`, `worktree_git_dir`, or `worktree_dir_id` from
                # prior `close` records: ownership identity MUST originate strictly from `spawn`/`fork`.
                if prev_r.get("staged_worktree_path"):
                    cand_sp = Path(prev_r["staged_worktree_path"])
                    if cand_sp.is_dir():
                        ck = canonical_path_key(cand_sp)
                        if ck not in seen_staged_keys:
                            seen_staged_keys.add(ck)
                            prior_staged_candidates.append(cand_sp)
                            if prev_r.get("worktree_path"):
                                prior_staged_origin_map[ck] = Path(prev_r["worktree_path"])

            def _matches_owned_worktree_dir(cand_p: Path) -> bool:
                if not expected_wt_token or not cand_p.is_dir() or is_reparse_point(cand_p):
                    return False
                if expected_wt_dir_id is not None and get_dir_identity(cand_p) != expected_wt_dir_id:
                    return False
                if read_worktree_owner_token(cand_p) != expected_wt_token:
                    return False
                if expected_wt_git_dir:
                    actual_gd = resolve_worktree_git_dir(cand_p)
                    if not actual_gd or canonical_path_key(actual_gd) != canonical_path_key(expected_wt_git_dir):
                        return False
                return True

            selected_wt_p: Path | None = None
            # 1) Prioritize any prior staged recovery directory that actually holds this
            #    session's cryptographic ownership token (skipping any reused old staged paths!).
            for cand_sp in prior_staged_candidates:
                if _matches_owned_worktree_dir(cand_sp):
                    selected_wt_p = cand_sp
                    break

            # 2) If none of the staged candidates hold the token, check if `orig_wt_p` itself
            #    still holds the token (so a stale reused staged path never shadows our real worktree).
            if selected_wt_p is None and _matches_owned_worktree_dir(orig_wt_p):
                selected_wt_p = orig_wt_p

            # 3) Next, scan Git's authoritative worktree registry by immutable token/gitdir
            #    (even when stale `prior_staged_candidates` exist!).
            if selected_wt_p is None and (expected_wt_token or expected_wt_git_dir):
                cand_primary: Path | None = None
                if source_repo_cwd and Path(source_repo_cwd).is_dir():
                    cand_primary = resolve_primary_repo_root(Path(source_repo_cwd))
                if cand_primary is None and orig_wt_p.is_dir():
                    cand_primary = resolve_primary_repo_root(orig_wt_p)
                if cand_primary is None:
                    for cand_sp in prior_staged_candidates:
                        cand_primary = resolve_primary_repo_root(cand_sp)
                        if cand_primary is not None:
                            break
                if cand_primary and cand_primary.is_dir():
                    found_wt = find_registered_worktree_by_gitdir(
                        cand_primary, expected_wt_git_dir, expected_token=expected_wt_token
                    )
                    if found_wt is not None:
                        selected_wt_p = found_wt

            # 4) Handle partially-deleted directory (`.git` removed during prior failed remove)
            #    still registered directly to `<expected_wt_git_dir>/gitdir` with matching token & dir_id.
            if selected_wt_p is None and expected_wt_token and has_prior_recovery_runs:
                for cand_sp in [*prior_staged_candidates, orig_wt_p]:
                    if cand_sp.is_dir():
                        ok_broken, _ = _verify_relock_target_ownership(
                            cand_sp,
                            expected_wt_token,
                            expected_wt_git_dir,
                            expected_dir_id=expected_wt_dir_id,
                        )
                        if ok_broken:
                            selected_wt_p = cand_sp
                            break

            # 5) Fallback: if no candidate matched our token, retain newest prior staged path
            #    (if any) or `orig_wt_p` so `verify_worktree_ownership` cleanly refuses (exit 4).
            if selected_wt_p is not None:
                wt_p = selected_wt_p
                recovering_staged_wt = canonical_path_key(wt_p) != canonical_path_key(orig_wt_p)
                unrepaired_origin_p = prior_staged_origin_map.get(canonical_path_key(wt_p))
            elif prior_staged_candidates:
                wt_p = prior_staged_candidates[0]
                recovering_staged_wt = True
                unrepaired_origin_p = prior_staged_origin_map.get(canonical_path_key(wt_p))

        if workspace_mode == "worktree" and wt_p is not None and wt_p.is_dir():
            base_commit = baseline.get("base_commit")
            if base_commit and base_commit != "UNBORN_HEAD" and (wt_p / ".git").exists():
                lp = _run_git(wt_p, ["log", "--oneline", f"{base_commit}..HEAD"])
                if lp.returncode == 0:
                    unmerged_commits = [line for line in lp.stdout.splitlines() if line.strip()]

            if want_remove_wt:
                # Resolve canonical primary repo root FIRST so ownership check and cleanup never depend on another worktree.
                if source_repo_cwd and Path(source_repo_cwd).is_dir():
                    primary_repo_p = resolve_primary_repo_root(Path(source_repo_cwd))
                else:
                    primary_repo_p = resolve_primary_repo_root(wt_p)
                if (
                    (not primary_repo_p or not primary_repo_p.is_dir())
                    and expected_wt_git_dir
                    and Path(expected_wt_git_dir).is_dir()
                    and Path(expected_wt_git_dir).parent.name == "worktrees"
                ):
                    primary_repo_p = resolve_primary_repo_root(Path(expected_wt_git_dir).parent.parent)

                if not primary_repo_p or not primary_repo_p.is_dir():
                    print(
                        json.dumps(
                            {
                                "error": "worktree_primary_repo_missing",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "source_repo_cwd": source_repo_cwd,
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4

                owned_ok, owned_detail = verify_worktree_ownership(
                    primary_repo_p,
                    wt_p,
                    args.name,
                    expected_wt_git_dir,
                    expected_wt_branch,
                    expected_token=expected_wt_token,
                    allow_missing_gitfile=has_prior_recovery_runs,
                    expected_dir_id=expected_wt_dir_id,
                    allow_unrepaired_from_path=unrepaired_origin_p if has_prior_recovery_runs else None,
                )
                if not owned_ok:
                    is_legacy_missing_tok = (
                        owned_detail.get("reason") == "worktree_owner_token_missing_legacy_session"
                    )
                    print(
                        json.dumps(
                            {
                                "error": (
                                    "worktree_identity_unverifiable_legacy_session"
                                    if is_legacy_missing_tok
                                    else "worktree_identity_mismatch"
                                ),
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "detail": owned_detail,
                                "hint": (
                                    "This legacy session predates cryptographic worktree_token "
                                    "ownership tracking. Refusing automatic worktree deletion to "
                                    "prevent deleting a replacement worktree; inspect/remove the "
                                    "directory manually and archive with `close` without --remove-worktree."
                                    if is_legacy_missing_tok
                                    else (
                                        "Refusing to remove directory because it does not match this "
                                        "session's registered Git worktree ownership token (path may "
                                        "have been reused by another worktree). Inspect manually or "
                                        "archive without --remove-worktree."
                                    )
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4
                recovering_missing_gitfile = bool(owned_detail.get("missing_gitfile_partial_delete"))
                recovering_unrepaired_staged = bool(owned_detail.get("unrepaired_staged_recovery"))
                if not expected_wt_git_dir and owned_detail.get("actual_git_dir"):
                    expected_wt_git_dir = owned_detail["actual_git_dir"]

                sharing_peers = []
                for other_name, other_sess in reg["sessions"].items():
                    if other_name == args.name:
                        continue
                    other_paths = [
                        p
                        for p in (other_sess.get("effective_cwd"), other_sess.get("cwd"))
                        if p
                    ]
                    for ad in other_sess.get("add_dirs") or []:
                        if ad:
                            other_paths.append(ad)
                    for wr in other_sess.get("extra_writable_roots") or []:
                        if wr:
                            other_paths.append(wr)
                    if not other_paths:
                        continue
                    if any(paths_overlap(wt_p, p) for p in other_paths) and (
                        not other_sess.get("archived") or other_sess.get("active_run_id") is not None
                    ):
                        sharing_peers.append(
                            {
                                "name": other_name,
                                "status": other_sess.get("status"),
                                "active_run_id": other_sess.get("active_run_id"),
                                "effective_cwd": other_sess.get("effective_cwd") or other_sess.get("cwd"),
                                "add_dirs": list(other_sess.get("add_dirs") or []),
                                "extra_writable_roots": list(other_sess.get("extra_writable_roots") or []),
                            }
                        )
                if sharing_peers:
                    print(
                        json.dumps(
                            {
                                "error": "worktree_shared_by_other_sessions",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "sharing_sessions": sharing_peers,
                                "hint": (
                                    "Refusing to remove worktree still referenced by other active or "
                                    "unarchived sessions. Close those sessions first, or archive this "
                                    "session without --remove-worktree."
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 4

                active_runs_on_wt = _find_active_runs_on_path_locked(
                    state_dir, wt_p, exclude_agent=args.name
                )
                if active_runs_on_wt:
                    print(
                        json.dumps(
                            {
                                "error": "worktree_in_use_by_active_runs",
                                "agent_name": args.name,
                                "worktree_path": str(wt_p),
                                "active_runs": active_runs_on_wt,
                                "hint": (
                                    "Refusing to remove worktree while active runs (such as code reviews) "
                                    "are still using it. Wait for those runs to finish or archive this "
                                    "session without --remove-worktree."
                                ),
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 3

                if recovering_missing_gitfile:
                    if not force_remove_wt:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_partially_deleted_gitfile_missing",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "worktree_git_dir": expected_wt_git_dir,
                                    "hint": (
                                        "Worktree ownership is verified via its Git admin record, "
                                        "but `.git` inside the directory was removed by an earlier "
                                        "partial deletion so cleanliness cannot be verified. Inspect "
                                        "any leftover files first, then re-run with "
                                        "--force-remove-worktree to finish cleanup or run `close` "
                                        "without --remove-worktree."
                                    ),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4
                else:
                    st_p = _run_git(wt_p, ["status", "--porcelain", "--ignored=matching"])
                    if st_p.returncode != 0:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_status_check_failed",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "stderr": (st_p.stderr or st_p.stdout).strip(),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4
                    all_lines = [line for line in st_p.stdout.splitlines() if line.strip()]
                    ignored_lines = [line for line in all_lines if line.startswith("!! ")]
                    dirty_lines = [line for line in all_lines if not line.startswith("!! ")]
                    if (dirty_lines or ignored_lines) and not force_remove_wt:
                        print(
                            json.dumps(
                                {
                                    "error": "worktree_has_uncommitted_or_ignored_files",
                                    "agent_name": args.name,
                                    "worktree_path": str(wt_p),
                                    "dirty_files": dirty_lines,
                                    "ignored_files": ignored_lines,
                                    "unmerged_commits_on_branch": unmerged_commits,
                                    "hint": (
                                        "Refusing to remove worktree containing uncommitted, untracked, "
                                        "or gitignored files. Inspect/copy outputs first, run `close` "
                                        "without --remove-worktree to keep the directory, or explicitly "
                                        "pass --force-remove-worktree to discard all files inside it."
                                    ),
                                },
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                        return 4

        close_run: dict[str, Any] = {
            "run_id": close_run_id,
            "kind": "close",
            "schema_kind": "close",
            "agent_name": args.name,
            "turn": 0,
            "state": "closing",
            "phase": "reserved",
            "external_mutations_started": False,
            "want_remove_worktree": want_remove_wt,
            "worktree_path": str(wt_p) if (workspace_mode == "worktree" and wt_p is not None) else None,
            "staged_worktree_path": str(wt_p) if recovering_staged_wt and wt_p is not None else None,
            "worktree_git_dir": expected_wt_git_dir,
            "worktree_token": expected_wt_token,
            "worktree_unlock_attempted": False,
            "started_at": now_iso(),
            "finished_at": None,
            "controller_pid": os.getpid(),
            "controller_ctime": ctrl_ctime,
            "child_pid": None,
            "child_ctime": None,
            "tracked_children": [],
            "job_object_assigned": False,
            "orphan_child_alive": False,
            "error_reason": None,
        }
        atomic_write_json(close_run_path, close_run)
        reconcile_state_locked(state_dir)

    def _update_close_run(**updates: Any) -> None:
        close_run.update(updates)
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            reconcile_state_locked(state_dir)

    def _refresh_close_children_locked_view() -> tuple[str, list[dict[str, Any]], str | None]:
        st, live, err = _inspect_run_children(close_run)
        close_run["tracked_children"] = live
        if live:
            close_run["child_pid"] = live[0]["pid"]
            close_run["child_ctime"] = live[0].get("ctime")
            close_run["child_liveness_status"] = st
            close_run["child_liveness_error"] = err
            close_run["orphan_child_alive"] = True
        else:
            close_run["child_pid"] = None
            close_run["child_ctime"] = None
            close_run["child_liveness_status"] = "dead"
            close_run["child_liveness_error"] = None
            close_run["orphan_child_alive"] = False
        return (st, live, err)

    def _run_tracked_close_subproc(
        cmd: list[str], cwd: Path | None, timeout_s: int, phase: str
    ) -> tuple[int, str, str]:
        """
        Run a close external command inside a Job Object while appending its PID/ctime
        to `tracked_children` (never overwriting any prior unkilled child).
        """
        job = WindowsKillOnCloseJob()
        c_pid: int | None = None
        c_ctime: int | None = None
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
                    subprocess.CREATE_NEW_PROCESS_GROUP | CREATE_SUSPENDED
                )
            else:
                popen_kwargs["start_new_session"] = True
                group_token = uuid.uuid4().hex
                popen_kwargs["env"] = {**os.environ, "CODEX_SUBAGENT_GROUP_TOKEN": group_token}
            proc = subprocess.Popen(cmd, **popen_kwargs)
            resumed_ok = not launch_suspended
            try:
                job.assign(proc)
                c_pid = proc.pid
                c_ctime = get_handle_creation_time(proc)
                if c_ctime is None:
                    _, c_ctime = get_process_identity(proc.pid)

                entry = {"pid": c_pid, "ctime": c_ctime, "phase": phase}
                if not launch_suspended:
                    entry["group_token"] = group_token
                existing = list(close_run.get("tracked_children") or [])
                existing.append(entry)
                close_run["tracked_children"] = existing
                close_run["phase"] = phase
                close_run["child_pid"] = existing[0]["pid"]
                close_run["child_ctime"] = existing[0].get("ctime")
                close_run["job_object_assigned"] = job.assigned
                with state_lock(state_dir):
                    atomic_write_json(close_run_path, close_run)
                    reconcile_state_locked(state_dir)

                if launch_suspended:
                    resumed_ok = _resume_suspended_process(proc.pid)
                    if not resumed_ok:
                        raise RuntimeError(f"failed to resume suspended close child pid={proc.pid}")
            except BaseException:
                if launch_suspended and not resumed_ok:
                    with contextlib.suppress(Exception):
                        proc.kill()
                        proc.wait(timeout=3)
                raise

            try:
                stdout_s, stderr_s = proc.communicate(timeout=timeout_s)
                return (proc.returncode, stdout_s, stderr_s)
            except subprocess.TimeoutExpired:
                if os.environ.get("CODEX_AGENT_TEST_SIMULATE_KILL_FAIL") != "1":
                    terminate_process_tree(c_pid, c_ctime, owned_group=os.name != "nt")
                    with contextlib.suppress(Exception):
                        proc.communicate(timeout=3)
                raise
        finally:
            job.close()
            _refresh_close_children_locked_view()
            with state_lock(state_dir):
                atomic_write_json(close_run_path, close_run)
                reconcile_state_locked(state_dir)

    def _finalize_close_error(state: str, reason: str, **extra: Any) -> None:
        # Never release lock or claim `failed`/`done` if ANY tracked child subprocess is not dead!
        st, live, err = _refresh_close_children_locked_view()
        if live:
            state = "termination_failed"
            extra["rollback_complete"] = False
            extra["tracked_children"] = live
            extra["orphan_child_alive"] = True
            extra["child_liveness_status"] = st
            extra["child_liveness_error"] = err
        close_run["state"] = state
        close_run["finished_at"] = None if live else now_iso()
        close_run["error_reason"] = reason
        close_run.update(extra)
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            reconcile_state_locked(state_dir)

    def _rollback_codex_archive() -> tuple[bool, str | None]:
        nonlocal codex_archived_by_this_run
        # If `codex archive` was attempted and interrupted (e.g. KeyboardInterrupt inside
        # child cleanup) before setting `codex_archived_by_this_run`, verify actual disk state
        # so we never skip unarchive and falsely claim `rollback_complete=True`!
        if (
            codex_archive_attempted
            and not codex_pre_archived
            and not codex_archived_by_this_run
            and session_id
            and _is_codex_session_already_archived(session_id)
        ):
            codex_archived_by_this_run = True
        if not (codex_archived_by_this_run and session_id):
            return (False, None)
        if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_UNARCHIVE") == "1":
            return (False, "simulated_codex_unarchive_failure")
        try:
            codex_exe_rb = resolve_codex_binary(state_dir)
            rc_u, out_u, err_u = _run_tracked_close_subproc(
                [str(codex_exe_rb), "unarchive", session_id],
                cwd=None,
                timeout_s=20,
                phase="rollback_codex_unarchive",
            )
            if rc_u == 0:
                _update_close_run(codex_archived=False)
                return (True, None)
            return (False, (err_u or out_u).strip())
        except Exception as exc:
            return (False, f"{type(exc).__name__}: {exc}")

    codex_archived = False
    codex_archived_by_this_run = False
    codex_already_archived = False
    codex_archive_attempted = False
    codex_archive_skipped_reason: str | None = None
    codex_pre_archived = False
    worktree_removed = False
    worktree_unlock_attempted = False
    worktree_remove_attempted = False
    pre_wt_snapshot: dict[str, Any] | None = None
    staged_wt_p: Path | None = None
    worktree_quarantined = False
    worktree_quarantined_via_os_rename = False
    close_committed_completed = False

    try:
        delay_ms = int(os.environ.get("CODEX_AGENT_TEST_CLOSE_DELAY_MS") or "0")
        if delay_ms > 0:
            time.sleep(delay_ms / 1000.0)

        # Phase 2: Reversible external op (`codex archive`) BEFORE irreversible worktree removal.
        # Protect external threads attached in-place (`external_thread_mode == "resume"`) from
        # accidental archival unless --force-archive-external is explicitly passed.
        if (
            args.archive_codex
            and session_id
            and external_thread_mode == "resume"
            and not getattr(args, "force_archive_external", False)
        ):
            codex_archive_skipped_reason = "external_resume_thread_protected"
        elif args.archive_codex and session_id:
            codex_pre_archived = _is_codex_session_already_archived(session_id)
            codex_archive_attempted = True
            _update_close_run(external_mutations_started=True, phase="archiving_codex")
            if os.environ.get("CODEX_AGENT_TEST_FAIL_CODEX_ARCHIVE") == "1":
                _finalize_close_error("failed", "simulated_codex_archive_failure")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": session_id,
                            "detail": "simulated_codex_archive_failure",
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            try:
                codex_exe = resolve_codex_binary(state_dir)
                rc_a, out_a, err_a = _run_tracked_close_subproc(
                    [str(codex_exe), "archive", session_id],
                    cwd=None,
                    timeout_s=20,
                    phase="archiving_codex",
                )
            except Exception as exc:
                detail = f"{type(exc).__name__}: {exc}"
                _finalize_close_error("close_needs_recovery", f"codex_archive_exception: {detail}")
                print(
                    json.dumps(
                        {
                            "error": "codex_archive_failed",
                            "agent_name": args.name,
                            "session_id": session_id,
                            "detail": detail,
                            "session_status": close_run["state"],
                            "archived_in_registry": False,
                        },
                        ensure_ascii=False,
                        indent=2,
                    )
                )
                return 1

            if rc_a != 0:
                if _is_codex_session_already_archived(session_id):
                    # Idempotent recovery: session is already confirmed in `<CODEX_HOME>/archived_sessions`
                    codex_archived = True
                    codex_already_archived = True
                    _update_close_run(codex_archived=True, codex_already_archived=True)
                else:
                    detail = (err_a or out_a).strip()
                    _finalize_close_error("failed", f"codex_archive_failed({rc_a}): {detail}")
                    print(
                        json.dumps(
                            {
                                "error": "codex_archive_failed",
                                "agent_name": args.name,
                                "session_id": session_id,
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
                codex_archived = True
                codex_archived_by_this_run = True
                _update_close_run(codex_archived=True)

        # Phase 3: Remove worktree if requested.
        # - For normal (non-force) removal, eliminate the check-to-remove TOCTOU window for
        #   writers targeting the original `<wt_p>` path by atomically moving via
        #   `git worktree move <wt_p> <staged_wt_p>` on the same filesystem: once moved,
        #   `<wt_p>` no longer exists at its original path so external processes writing along
        #   `<wt_p>` cannot inject new ignored/dirty files into the quarantined directory.
        #   (Note: `git worktree list` still lists `<staged_wt_p>` and ACLs are unchanged.)
        #   We then run `_is_snapshot_clean(staged_wt_p)` on the quarantined directory;
        #   if ANY dirty/untracked/ignored file snuck in before the move, we move it right back
        #   to `<wt_p>`, re-lock, roll back `codex archive`, and abort (exit 4) with ZERO loss.
        # - Only after the quarantined directory passes `_is_snapshot_clean` do we invoke
        #   `git worktree remove <staged_wt_p>`.
        # - Never clear `staged_worktree_path` while ANY tracked child (including `git worktree move`)
        #   is still alive or unknown!
        staged_wt_p = None
        worktree_quarantined = False
        worktree_quarantined_via_os_rename = False

        if want_remove_wt and workspace_mode == "worktree" and wt_p is not None and primary_repo_p is not None:
            def _is_snapshot_clean(snap: dict[str, Any]) -> bool:
                return (
                    bool(snap.get("ok"))
                    and not snap.get("status_entries")
                    and not snap.get("others_meta")
                    and not snap.get("deleted_files")
                    and not snap.get("modified_tracked_meta")
                )

            def _restore_quarantined_worktree() -> tuple[bool, str | None]:
                nonlocal worktree_quarantined_via_os_rename
                if staged_wt_p is None or not staged_wt_p.exists():
                    return (True, None)
                if wt_p.exists():
                    return (False, f"original_worktree_path_recreated:{wt_p}")
                if worktree_quarantined_via_os_rename:
                    # Renamed atomically on same filesystem without modifying Git metadata;
                    # rename straight back preserving any lock, dirty files, or submodules untouched.
                    try:
                        os.rename(staged_wt_p, wt_p)
                        ok_rn = wt_p.is_dir() and not staged_wt_p.exists()
                        if ok_rn:
                            worktree_quarantined_via_os_rename = False
                            _update_close_run(staged_worktree_path=None)
                            return (True, None)
                        return (False, "os_rename_restore_incomplete")
                    except OSError as exc:
                        return (False, f"os_rename_restore_failed: {exc}")
                try:
                    # Use `-f -f` so locked worktrees (including any swapped foreign worktree!)
                    # move back cleanly with their exact original Git lock preserved untouched.
                    rc_rs, out_rs, err_rs = _run_tracked_close_subproc(
                        ["git", "worktree", "move", "-f", "-f", str(staged_wt_p), str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="rollback_worktree_restore",
                    )
                    ok_rs = rc_rs == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if ok_rs:
                        _update_close_run(staged_worktree_path=None)
                        return (True, None)
                    rs_err_text = (err_rs or out_rs).strip()
                    rs_err_lower = rs_err_text.lower()
                    if (
                        ("submodule" in rs_err_lower or "子模块" in rs_err_lower)
                        and staged_wt_p.is_dir()
                        and not wt_p.exists()
                    ):
                        os.rename(staged_wt_p, wt_p)
                        rc_rp, out_rp, err_rp = _run_tracked_close_subproc(
                            ["git", "worktree", "repair", str(wt_p)],
                            cwd=primary_repo_p,
                            timeout_s=20,
                            phase="rollback_worktree_restore_repair",
                        )
                        if rc_rp == 0 and wt_p.is_dir() and not staged_wt_p.exists():
                            _update_close_run(staged_worktree_path=None)
                            return (True, None)
                        return (
                            False,
                            (err_rp or out_rp).strip() or f"git_worktree_restore_repair_failed({rc_rp})",
                        )
                    return (False, rs_err_text or f"git_worktree_move_restore_failed({rc_rs})")
                except Exception as exc:
                    return (False, f"{type(exc).__name__}: {exc}")

            def _relock_worktree_path(target_wt: Path) -> tuple[bool, str | None]:
                if not target_wt.exists():
                    return (False, "worktree_path_missing")
                own_ok, own_err = _verify_relock_target_ownership(
                    target_wt,
                    expected_wt_token,
                    expected_wt_git_dir,
                    expected_dir_id=expected_wt_dir_id,
                    repo_cwd=primary_repo_p,
                )
                if not own_ok:
                    return (False, own_err or "refused_relock_worktree_owner_mismatch")
                if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_RELOCK") == "1":
                    return (False, "simulated_worktree_relock_failure")
                if is_worktree_locked(primary_repo_p, target_wt) is True:
                    return (True, None)
                try:
                    rc_lk, out_lk, err_lk = _run_tracked_close_subproc(
                        [
                            "git",
                            "worktree",
                            "lock",
                            "--reason",
                            f"codex-subagent:{args.name}",
                            str(target_wt),
                        ],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="rollback_worktree_relock",
                    )
                    if rc_lk == 0 or (is_worktree_locked(primary_repo_p, target_wt) is True):
                        return (True, None)
                    return (False, (err_lk or out_lk).strip())
                except Exception as exc:
                    return (False, f"{type(exc).__name__}: {exc}")

            def _abort_dirty_before_remove(snap: dict[str, Any], phase_label: str) -> int:
                restored_d = True
                restore_err_d: str | None = None
                if worktree_quarantined:
                    restored_d, restore_err_d = _restore_quarantined_worktree()

                lock_target_d = (wt_p if restored_d else staged_wt_p) if worktree_quarantined else wt_p
                relocked_d = False
                relock_err_d: str | None = None
                if lock_target_d is not None and lock_target_d.exists():
                    if worktree_unlock_attempted:
                        relocked_d, relock_err_d = _relock_worktree_path(lock_target_d)
                    else:
                        relocked_d = is_worktree_locked(primary_repo_p, lock_target_d) is True

                rolled_back_d, rollback_err_d = _rollback_codex_archive()
                _, live_d, _ = _refresh_close_children_locked_view()
                staged_still_present = staged_wt_p is not None and staged_wt_p.exists()
                rb_complete_d = (
                    (not live_d)
                    and (not worktree_quarantined or restored_d)
                    and (not staged_still_present)
                    and (not codex_already_archived)
                    and (not codex_archived_by_this_run or rolled_back_d)
                    and (not worktree_unlock_attempted or relocked_d)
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
                _finalize_close_error(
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
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "dirty_files": dirty_d,
                            "ignored_files": ignored_d,
                            "others_files": others_d,
                            "snapshot_error": snap.get("error"),
                            "unmerged_commits_on_branch": unmerged_commits,
                            "rollback_complete": close_run.get("rollback_complete", False),
                            "session_status": close_run["state"],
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

            def _abort_identity_mismatch_before_remove(
                owned_detail: dict[str, Any], phase_label: str
            ) -> int:
                # If a foreign replacement worktree was moved into `staged_wt_p`, move it right back
                # to `wt_p` so we never delete or strand someone else's worktree. Do NOT stamp our
                # session's lock onto a foreign worktree.
                restored_m = True
                restore_err_m: str | None = None
                if worktree_quarantined:
                    restored_m, restore_err_m = _restore_quarantined_worktree()

                rolled_back_m, rollback_err_m = _rollback_codex_archive()
                _, live_m, _ = _refresh_close_children_locked_view()
                err_state_m = "termination_failed" if live_m else "close_needs_recovery"
                keep_sp_m = (
                    str(staged_wt_p)
                    if (staged_wt_p is not None and (live_m or staged_wt_p.exists()))
                    else None
                )
                _finalize_close_error(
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
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "detail": owned_detail,
                            "worktree_restored": restored_m,
                            "worktree_restore_error": restore_err_m,
                            "rollback_complete": False,
                            "session_status": close_run["state"],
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

            pre_owned_ok, pre_owned_detail = verify_worktree_ownership(
                primary_repo_p,
                wt_p,
                args.name,
                expected_wt_git_dir,
                expected_wt_branch,
                expected_token=expected_wt_token,
                allow_missing_gitfile=bool(has_prior_recovery_runs and force_remove_wt),
                expected_dir_id=expected_wt_dir_id,
                allow_unrepaired_from_path=unrepaired_origin_p if has_prior_recovery_runs else None,
            )
            if not pre_owned_ok:
                return _abort_identity_mismatch_before_remove(
                    pre_owned_detail, "pre_move_ownership_recheck"
                )
            recovering_missing_gitfile = bool(pre_owned_detail.get("missing_gitfile_partial_delete"))
            recovering_unrepaired_staged = bool(pre_owned_detail.get("unrepaired_staged_recovery"))

            pre_wt_snapshot = capture_worktree_integrity_snapshot(primary_repo_p, wt_p)
            if (
                not force_remove_wt
                and not recovering_unrepaired_staged
                and not _is_snapshot_clean(pre_wt_snapshot)
            ):
                return _abort_dirty_before_remove(pre_wt_snapshot, "pre_remove_recheck")

            _update_close_run(external_mutations_started=True, phase="removing_worktree")
            rm_ok = False
            rm_detail = ""
            try:
                if os.environ.get("CODEX_AGENT_TEST_FAIL_WORKTREE_REMOVE") == "1":
                    rm_ok = False
                    rm_detail = "simulated_worktree_remove_failure"
                elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_AFTER_UNLOCK") == "1":
                    # Real unlock succeeds on disk, then timeout happens before normal return
                    worktree_unlock_attempted = True
                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                    _run_tracked_close_subproc(
                        ["git", "worktree", "unlock", str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="unlocking_worktree",
                    )
                    raise subprocess.TimeoutExpired(
                        cmd=["git", "worktree", "unlock", str(wt_p)],
                        timeout=20,
                    )
                elif os.environ.get("CODEX_AGENT_TEST_TIMEOUT_WORKTREE_REMOVE") == "1":
                    worktree_unlock_attempted = True
                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                    _run_tracked_close_subproc(
                        ["git", "worktree", "unlock", str(wt_p)],
                        cwd=primary_repo_p,
                        timeout_s=20,
                        phase="unlocking_worktree",
                    )
                    worktree_remove_attempted = True
                    if os.environ.get("CODEX_AGENT_TEST_SIMULATE_LIVE_REMOVE_CHILD") == "1":
                        # Spawn a real lingering child via `_run_tracked_close_subproc` that times out in 1s
                        # while `CODEX_AGENT_DISABLE_JOB_OBJECT=1` + `CODEX_AGENT_TEST_SIMULATE_KILL_FAIL=1`
                        # keeps it alive in OS!
                        _run_tracked_close_subproc(
                            [sys.executable, "-c", "import time; time.sleep(20)"],
                            cwd=primary_repo_p,
                            timeout_s=1,
                            phase="removing_worktree",
                        )
                    raise subprocess.TimeoutExpired(
                        cmd=["git", "worktree", "remove", str(wt_p)],
                        timeout=20,
                    )
                else:
                    # Unified MOVE-FIRST quarantine pipeline for ALL removal paths (normal,
                    # `recovering_staged_wt`, AND `--force-remove-worktree`):
                    # 1) Move to a fresh `.codex-closing-<close_run_id>` via `git worktree move -f -f`
                    #    WITHOUT unlocking first — detaches from the previously known path while
                    #    preserving any lock (including any swapped foreign worktree's lock) untouched!
                    # 2) Re-verify cryptographic `worktree_token` ownership on the quarantined directory.
                    #    If mismatched, move back via `-f -f` (preserving foreign lock!) and abort (exit 4).
                    # 3) For non-force removal, re-verify cleanliness on the quarantined directory (still locked).
                    # 4) ONLY THEN unlock `staged_wt_p`, perform a final token check, and invoke `git worktree remove`.
                    staged_wt_p = wt_p.parent / f".codex-closing-{close_run_id}"
                    _update_close_run(
                        staged_worktree_path=str(staged_wt_p),
                        phase="quarantining_worktree",
                    )
                    if recovering_missing_gitfile and force_remove_wt and expected_wt_git_dir:
                        # Partially-deleted worktree missing `.git` (verified via `<expected_wt_git_dir>`
                        # token + exact `.git` backlink + NTFS directory identity): atomically
                        # quarantine via `os.rename`, verify identical directory object and no
                        # reparse point or foreign `.git`, exclusively create `<staged_wt_p>/.git`,
                        # run `git worktree repair`, re-verify ownership, and remove ONLY `<staged_wt_p>`.
                        try:
                            os.rename(wt_p, staged_wt_p)
                        except OSError as rn_exc:
                            rm_ok = False
                            rm_detail = f"partial_delete_quarantine_rename_failed: {rn_exc}"
                        else:
                            worktree_quarantined = True
                            worktree_quarantined_via_os_rename = True
                            gd_p = Path(expected_wt_git_dir)
                            marker_p = gd_p / WORKTREE_OWNER_TOKEN_FILENAME
                            try:
                                tok_match = (
                                    marker_p.is_file()
                                    and marker_p.read_text(encoding="utf-8", errors="replace").strip()
                                    == expected_wt_token
                                )
                            except OSError:
                                tok_match = False
                            dir_id_ok = (
                                expected_wt_dir_id is not None
                                and get_dir_identity(staged_wt_p) == expected_wt_dir_id
                            )
                            if (
                                is_reparse_point(staged_wt_p)
                                or not dir_id_ok
                                or (staged_wt_p / ".git").exists()
                                or not tok_match
                                or not _gitdir_file_points_to_worktree(gd_p, wt_p)
                            ):
                                return _abort_identity_mismatch_before_remove(
                                    {
                                        "reason": "partial_delete_quarantine_identity_mismatch",
                                        "staged_has_gitfile": (staged_wt_p / ".git").exists(),
                                        "dir_id_matched": dir_id_ok,
                                        "token_matched": tok_match,
                                        "worktree_path": str(staged_wt_p),
                                    },
                                    "post_partial_quarantine_ownership_recheck",
                                )
                            gitfile_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
                            fd_gf = os.open(str(staged_wt_p / ".git"), gitfile_flags, 0o600)
                            try:
                                os.write(
                                    fd_gf,
                                    f"gitdir: {gd_p.resolve().as_posix()}\n".encode("utf-8"),
                                )
                            finally:
                                os.close(fd_gf)
                            rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                ["git", "worktree", "repair", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="repairing_quarantined_worktree",
                            )
                            if _gitdir_file_points_to_worktree(gd_p, staged_wt_p):
                                worktree_quarantined_via_os_rename = False
                            if rc_rep != 0:
                                rm_ok = False
                                rm_detail = (
                                    (err_rep or out_rep).strip()
                                    or f"git_worktree_repair_failed({rc_rep})"
                                )
                            else:
                                final_p_ok, final_p_detail = verify_worktree_ownership(
                                    primary_repo_p,
                                    staged_wt_p,
                                    args.name,
                                    expected_wt_git_dir,
                                    expected_wt_branch,
                                    expected_token=expected_wt_token,
                                    expected_dir_id=expected_wt_dir_id,
                                )
                                if not final_p_ok:
                                    return _abort_identity_mismatch_before_remove(
                                        final_p_detail,
                                        "pre_partial_force_remove_final_ownership_recheck",
                                    )
                                worktree_remove_attempted = True
                                rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                    ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)],
                                    cwd=primary_repo_p,
                                    timeout_s=20,
                                    phase="removing_worktree",
                                )
                                rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                rm_detail = (
                                    "worktree_directory_still_exists_after_git_remove"
                                    if (rc_rm == 0 and staged_wt_p.exists())
                                    else (err_rm or out_rm).strip()
                                )
                    elif recovering_unrepaired_staged and unrepaired_origin_p is not None:
                        # Recovery after a crash between atomic `os.rename` and `git worktree repair`:
                        # atomically move to fresh `staged_wt_p`, verify token/dir_id/old-backlink,
                        # repair Git registration to `staged_wt_p`, re-verify ownership (and cleanliness
                        # for non-force), and remove ONLY `staged_wt_p`.
                        try:
                            os.rename(wt_p, staged_wt_p)
                        except OSError as rn_exc:
                            rm_ok = False
                            rm_detail = f"unrepaired_staged_quarantine_rename_failed: {rn_exc}"
                        else:
                            worktree_quarantined = True
                            worktree_quarantined_via_os_rename = True
                            ur_gd = resolve_worktree_git_dir(staged_wt_p) if (staged_wt_p / ".git").exists() else None
                            ur_tok = read_worktree_owner_token(staged_wt_p) if (staged_wt_p / ".git").exists() else None
                            ur_dir_ok = (
                                expected_wt_dir_id is None
                                or get_dir_identity(staged_wt_p) == expected_wt_dir_id
                            )
                            ur_gd_ok = bool(ur_gd) and (
                                not expected_wt_git_dir
                                or canonical_path_key(ur_gd) == canonical_path_key(expected_wt_git_dir)
                            )
                            ur_ptr_ok = bool(ur_gd) and _gitdir_file_points_to_worktree(
                                Path(ur_gd), unrepaired_origin_p
                            )
                            if (
                                is_reparse_point(staged_wt_p)
                                or not expected_wt_token
                                or ur_tok != expected_wt_token
                                or not ur_dir_ok
                                or not ur_gd_ok
                                or not ur_ptr_ok
                            ):
                                return _abort_identity_mismatch_before_remove(
                                    {
                                        "reason": "unrepaired_staged_post_quarantine_mismatch",
                                        "dir_id_matched": ur_dir_ok,
                                        "git_dir_matched": ur_gd_ok,
                                        "gitdir_pointer_matched": ur_ptr_ok,
                                        "worktree_path": str(staged_wt_p),
                                    },
                                    "post_unrepaired_quarantine_ownership_recheck",
                                )
                            rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                ["git", "worktree", "repair", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="repairing_quarantined_worktree",
                            )
                            if ur_gd and _gitdir_file_points_to_worktree(Path(ur_gd), staged_wt_p):
                                worktree_quarantined_via_os_rename = False
                            if rc_rep != 0:
                                rm_ok = False
                                rm_detail = (
                                    (err_rep or out_rep).strip()
                                    or f"git_worktree_repair_failed({rc_rep})"
                                )
                            else:
                                ur_owned_ok, ur_owned_detail = verify_worktree_ownership(
                                    primary_repo_p,
                                    staged_wt_p,
                                    args.name,
                                    expected_wt_git_dir,
                                    expected_wt_branch,
                                    expected_token=expected_wt_token,
                                    expected_dir_id=expected_wt_dir_id,
                                )
                                if not ur_owned_ok:
                                    return _abort_identity_mismatch_before_remove(
                                        ur_owned_detail,
                                        "pre_unrepaired_remove_ownership_recheck",
                                    )
                                quarantine_snap = capture_worktree_integrity_snapshot(
                                    primary_repo_p, staged_wt_p
                                )
                                if not force_remove_wt and not _is_snapshot_clean(quarantine_snap):
                                    return _abort_dirty_before_remove(
                                        quarantine_snap, "post_quarantine_recheck"
                                    )
                                pre_wt_snapshot = quarantine_snap
                                worktree_remove_attempted = True
                                if force_remove_wt:
                                    rm_args_ur = ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)]
                                else:
                                    worktree_unlock_attempted = True
                                    _update_close_run(worktree_unlock_attempted=True, phase="unlocking_worktree")
                                    _run_tracked_close_subproc(
                                        ["git", "worktree", "unlock", str(staged_wt_p)],
                                        cwd=primary_repo_p,
                                        timeout_s=20,
                                        phase="unlocking_worktree",
                                    )
                                    rm_args_ur = ["git", "worktree", "remove", str(staged_wt_p)]
                                rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                    rm_args_ur,
                                    cwd=primary_repo_p,
                                    timeout_s=20,
                                    phase="removing_worktree",
                                )
                                rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                rm_detail = (
                                    "worktree_directory_still_exists_after_git_remove"
                                    if (rc_rm == 0 and staged_wt_p.exists())
                                    else (err_rm or out_rm).strip()
                                )
                    else:
                        rc_mv, out_mv, err_mv = _run_tracked_close_subproc(
                            ["git", "worktree", "move", "-f", "-f", str(wt_p), str(staged_wt_p)],
                            cwd=primary_repo_p,
                            timeout_s=20,
                            phase="quarantining_worktree",
                        )
                        if rc_mv != 0 or not staged_wt_p.is_dir() or wt_p.exists():
                            mv_err_text = (err_mv or out_mv).strip()
                            mv_err_lower = mv_err_text.lower()
                            is_submodule_move_refusal = (
                                force_remove_wt
                                and rc_mv != 0
                                and not staged_wt_p.exists()
                                and wt_p.is_dir()
                                and (
                                    "submodule" in mv_err_lower
                                    or "子模块" in mv_err_lower
                                    or (rc_mv == 128 and _worktree_has_initialized_submodules(wt_p))
                                )
                            )
                            if is_submodule_move_refusal:
                                # Git forbids `git worktree move` on initialized-submodule worktrees.
                                # Quarantine FIRST via atomic same-filesystem `os.rename(wt_p, staged_wt_p)`,
                                # verify cryptographic token + dir_id + gitdir + exact `.git` backlink +
                                # single registration ON `staged_wt_p` BEFORE modifying any Git metadata,
                                # then `git worktree repair <staged_wt_p>` and `git worktree remove -f -f`.
                                try:
                                    os.rename(wt_p, staged_wt_p)
                                except OSError as rn_exc:
                                    rm_ok = False
                                    rm_detail = f"submodule_quarantine_rename_failed: {rn_exc}"
                                else:
                                    worktree_quarantined = True
                                    worktree_quarantined_via_os_rename = True
                                    sub_actual_gd = (
                                        resolve_worktree_git_dir(staged_wt_p)
                                        if (staged_wt_p / ".git").exists()
                                        else None
                                    )
                                    sub_actual_tok = (
                                        read_worktree_owner_token(staged_wt_p)
                                        if (staged_wt_p / ".git").exists()
                                        else None
                                    )
                                    sub_dir_ok = (
                                        expected_wt_dir_id is None
                                        or get_dir_identity(staged_wt_p) == expected_wt_dir_id
                                    )
                                    sub_gd_ok = bool(sub_actual_gd) and (
                                        not expected_wt_git_dir
                                        or canonical_path_key(sub_actual_gd)
                                        == canonical_path_key(expected_wt_git_dir)
                                    )
                                    sub_ptr_ok = bool(sub_actual_gd) and _gitdir_file_points_to_worktree(
                                        Path(sub_actual_gd), wt_p
                                    )
                                    all_sub_regs = _list_worktree_registrations(primary_repo_p)
                                    wt_k_sub = canonical_path_key(wt_p)
                                    sub_reg_matches = (
                                        [it for it in all_sub_regs if canonical_path_key(it["path"]) == wt_k_sub]
                                        if all_sub_regs is not None
                                        else []
                                    )
                                    sub_reg_ok = len(sub_reg_matches) == 1
                                    if (
                                        is_reparse_point(staged_wt_p)
                                        or not sub_dir_ok
                                        or not expected_wt_token
                                        or sub_actual_tok != expected_wt_token
                                        or not sub_gd_ok
                                        or not sub_ptr_ok
                                        or not sub_reg_ok
                                    ):
                                        return _abort_identity_mismatch_before_remove(
                                            {
                                                "reason": "submodule_post_quarantine_owner_mismatch",
                                                "expected_token_present": bool(expected_wt_token),
                                                "actual_token_present": sub_actual_tok is not None,
                                                "dir_id_matched": sub_dir_ok,
                                                "git_dir_matched": sub_gd_ok,
                                                "gitdir_pointer_matched": sub_ptr_ok,
                                                "registered_at_orig_path": sub_reg_ok,
                                                "worktree_path": str(staged_wt_p),
                                            },
                                            "post_submodule_quarantine_ownership_recheck",
                                        )
                                    rc_rep, out_rep, err_rep = _run_tracked_close_subproc(
                                        ["git", "worktree", "repair", str(staged_wt_p)],
                                        cwd=primary_repo_p,
                                        timeout_s=20,
                                        phase="repairing_quarantined_submodule_worktree",
                                    )
                                    if sub_actual_gd and _gitdir_file_points_to_worktree(
                                        Path(sub_actual_gd), staged_wt_p
                                    ):
                                        worktree_quarantined_via_os_rename = False
                                    if rc_rep != 0:
                                        rm_ok = False
                                        rm_detail = (
                                            (err_rep or out_rep).strip()
                                            or f"git_worktree_repair_failed({rc_rep})"
                                        )
                                    else:
                                        sub_owned_ok, sub_owned_detail = verify_worktree_ownership(
                                            primary_repo_p,
                                            staged_wt_p,
                                            args.name,
                                            expected_wt_git_dir,
                                            expected_wt_branch,
                                            expected_token=expected_wt_token,
                                            expected_dir_id=expected_wt_dir_id,
                                        )
                                        if not sub_owned_ok:
                                            return _abort_identity_mismatch_before_remove(
                                                sub_owned_detail,
                                                "pre_submodule_force_remove_ownership_recheck",
                                            )
                                        worktree_remove_attempted = True
                                        rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                            ["git", "worktree", "remove", "--force", "--force", str(staged_wt_p)],
                                            cwd=primary_repo_p,
                                            timeout_s=20,
                                            phase="removing_submodule_worktree",
                                        )
                                        rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                                        rm_detail = (
                                            "worktree_directory_still_exists_after_git_remove"
                                            if (rc_rm == 0 and staged_wt_p.exists())
                                            else (err_rm or out_rm).strip()
                                        )
                            else:
                                rm_ok = False
                                rm_detail = mv_err_text or f"git_worktree_move_failed({rc_mv})"
                        else:
                            worktree_quarantined = True
                            post_owned_ok, post_owned_detail = verify_worktree_ownership(
                                primary_repo_p,
                                staged_wt_p,
                                args.name,
                                expected_wt_git_dir,
                                expected_wt_branch,
                                expected_token=expected_wt_token,
                                expected_dir_id=expected_wt_dir_id,
                            )
                            if not post_owned_ok:
                                return _abort_identity_mismatch_before_remove(
                                    post_owned_detail, "post_quarantine_ownership_recheck"
                                )

                            quarantine_snap = capture_worktree_integrity_snapshot(
                                primary_repo_p, staged_wt_p
                            )
                            if not force_remove_wt and not _is_snapshot_clean(quarantine_snap):
                                return _abort_dirty_before_remove(
                                    quarantine_snap, "post_quarantine_recheck"
                                )
                            pre_wt_snapshot = quarantine_snap

                            worktree_unlock_attempted = True
                            _update_close_run(
                                worktree_unlock_attempted=True, phase="unlocking_worktree"
                            )
                            _run_tracked_close_subproc(
                                ["git", "worktree", "unlock", str(staged_wt_p)],
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="unlocking_worktree",
                            )

                            final_owned_ok, final_owned_detail = verify_worktree_ownership(
                                primary_repo_p,
                                staged_wt_p,
                                args.name,
                                expected_wt_git_dir,
                                expected_wt_branch,
                                expected_token=expected_wt_token,
                                expected_dir_id=expected_wt_dir_id,
                            )
                            if not final_owned_ok:
                                return _abort_identity_mismatch_before_remove(
                                    final_owned_detail, "pre_remove_final_ownership_recheck"
                                )

                            worktree_remove_attempted = True
                            rm_args = ["git", "worktree", "remove"]
                            if force_remove_wt:
                                rm_args.append("--force")
                            rm_args.append(str(staged_wt_p))
                            rc_rm, out_rm, err_rm = _run_tracked_close_subproc(
                                rm_args,
                                cwd=primary_repo_p,
                                timeout_s=20,
                                phase="removing_worktree",
                            )
                            rm_ok = rc_rm == 0 and not staged_wt_p.exists()
                            rm_detail = (
                                "worktree_directory_still_exists_after_git_remove"
                                if (rc_rm == 0 and staged_wt_p.exists())
                                else (err_rm or out_rm).strip()
                            )
            except Exception as exc:
                rm_ok = False
                rm_detail = f"{type(exc).__name__}: {exc}"

            if not rm_ok:
                _, live_before_rb, _ = _refresh_close_children_locked_view()
                relocked = False
                relock_err: str | None = None
                wt_restored = not worktree_quarantined
                wt_restore_err: str | None = None
                rolled_back_codex = False
                rollback_err: str | None = None
                active_check_p: Path | None = (
                    staged_wt_p
                    if worktree_quarantined
                    else (
                        staged_wt_p
                        if (staged_wt_p is not None and staged_wt_p.exists())
                        else wt_p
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
                        worktree_quarantined
                        and worktree_quarantined_via_os_rename
                        and not worktree_remove_attempted
                        and staged_wt_p is not None
                        and staged_wt_p.exists()
                        and not wt_p.exists()
                    ):
                        wt_restored, wt_restore_err = _restore_quarantined_worktree()
                        if wt_restored:
                            active_check_p = wt_p

                    if active_check_p is not None and active_check_p.exists():
                        wt_intact, wt_integrity_detail = verify_worktree_integrity(
                            primary_repo_p, active_check_p, pre_wt_snapshot
                        )
                    else:
                        wt_intact = False
                        wt_integrity_detail = {"ok": False, "error": "worktree_directory_missing"}

                    if (
                        worktree_quarantined
                        and not wt_restored
                        and staged_wt_p is not None
                        and staged_wt_p.exists()
                    ):
                        if wt_intact and not wt_p.exists():
                            wt_restored, wt_restore_err = _restore_quarantined_worktree()
                        else:
                            wt_restored = False
                            wt_restore_err = (
                                f"original_worktree_path_recreated:{wt_p}"
                                if (wt_intact and wt_p.exists())
                                else "skipped_restore_worktree_not_intact"
                            )

                    # NEVER fall back to `wt_p` when our worktree was quarantined and NOT restored:
                    # `wt_p` may now hold a foreign replacement worktree! Always target OUR worktree.
                    if worktree_quarantined:
                        lock_target_p = wt_p if wt_restored else staged_wt_p
                    elif staged_wt_p is not None and staged_wt_p.exists():
                        lock_target_p = staged_wt_p
                    else:
                        lock_target_p = wt_p
                    wt_exists = bool(lock_target_p is not None and lock_target_p.exists())

                    if worktree_unlock_attempted and lock_target_p is not None and lock_target_p.exists():
                        relocked, relock_err = _relock_worktree_path(lock_target_p)

                    rolled_back_codex, rollback_err = _rollback_codex_archive()

                    _, live_after_rb, _ = _refresh_close_children_locked_view()
                    need_codex_rb = codex_archived_by_this_run
                    need_wt_rb = worktree_unlock_attempted
                    staged_still_present = staged_wt_p is not None and staged_wt_p.exists()
                    rollback_complete = (
                        (not live_after_rb)
                        and wt_intact
                        and (not worktree_quarantined or wt_restored)
                        and (not staged_still_present)
                        and (not codex_already_archived)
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
                _, live_for_staged, _ = _refresh_close_children_locked_view()
                if staged_wt_p is None:
                    keep_staged_path = close_run.get("staged_worktree_path")
                elif live_for_staged or staged_wt_p.exists() or not wt_p.is_dir():
                    keep_staged_path = str(staged_wt_p)
                else:
                    keep_staged_path = None

                relocked_path_str = (
                    str(lock_target_p) if (relocked and lock_target_p is not None) else None
                )
                _finalize_close_error(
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
                    worktree_remove_attempted=worktree_remove_attempted,
                    codex_archive_rolled_back=rolled_back_codex,
                    codex_rollback_error=rollback_err,
                )
                print(
                    json.dumps(
                        {
                            "error": "worktree_remove_failed",
                            "agent_name": args.name,
                            "worktree_path": str(wt_p),
                            "staged_worktree_path": close_run.get("staged_worktree_path"),
                            "primary_repo_cwd": str(primary_repo_p),
                            "detail": rm_detail,
                            "rollback_complete": close_run.get("rollback_complete", False),
                            "session_status": close_run["state"],
                            "tracked_children": close_run.get("tracked_children", []),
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
            if staged_wt_p is not None and not staged_wt_p.exists():
                _update_close_run(staged_worktree_path=None)
            elif (
                staged_wt_p is None
                and close_run.get("staged_worktree_path")
                and not Path(close_run["staged_worktree_path"]).exists()
            ):
                _update_close_run(staged_worktree_path=None)
            worktree_removed = True

        # Phase 4: All external operations succeeded -> durably commit close_run=completed FIRST,
        # BEFORE superseding any prior `close_needs_recovery` runs or reconciling registry.json!
        # Once committed, `close_committed_completed=True` keeps this close record immutable even
        # if an interrupt hits during supersession/reconciliation.
        close_run["state"] = "completed"
        close_run["phase"] = "completed"
        close_run["finished_at"] = now_iso()
        with state_lock(state_dir):
            atomic_write_json(close_run_path, close_run)
            close_committed_completed = True
            if os.environ.get("CODEX_AGENT_TEST_CRASH_AFTER_CLOSE_COMPLETE_WRITE") == "1":
                print(f"CLOSE_RUN_ID={close_run_id}", flush=True)
                os._exit(98)
            reconcile_state_locked(state_dir)
    except BaseException as exc:
        if close_committed_completed:
            # Close has already been durably committed as `completed`; NEVER overwrite it
            # with a failure/recovery state!
            raise
        _, live_ex, _ = _refresh_close_children_locked_view()
        if live_ex:
            _finalize_close_error(
                "termination_failed",
                f"unexpected_close_interrupt_with_live_child: {type(exc).__name__}: {exc}",
            )
            raise
        active_ex_p: Path | None = (
            staged_wt_p
            if worktree_quarantined
            else (
                staged_wt_p
                if (staged_wt_p is not None and staged_wt_p.exists())
                else wt_p
            )
        )
        restored_ex = not worktree_quarantined
        if (
            worktree_quarantined
            and worktree_quarantined_via_os_rename
            and not worktree_remove_attempted
            and staged_wt_p is not None
            and staged_wt_p.exists()
            and wt_p is not None
            and not wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                os.rename(staged_wt_p, wt_p)
                restored_ex = wt_p.is_dir() and not staged_wt_p.exists()
                if restored_ex:
                    worktree_quarantined_via_os_rename = False
                    close_run["staged_worktree_path"] = None
                    active_ex_p = wt_p

        if want_remove_wt and primary_repo_p is not None and pre_wt_snapshot is not None:
            if active_ex_p is not None and active_ex_p.exists():
                wt_intact_ex, wt_integrity_ex = verify_worktree_integrity(
                    primary_repo_p, active_ex_p, pre_wt_snapshot
                )
            else:
                wt_intact_ex = False
                wt_integrity_ex = {"ok": False, "error": "worktree_directory_missing"}
        else:
            wt_intact_ex = not worktree_remove_attempted
            wt_integrity_ex = None

        if (
            worktree_quarantined
            and not restored_ex
            and staged_wt_p is not None
            and staged_wt_p.exists()
            and wt_p is not None
            and primary_repo_p is not None
            and wt_intact_ex
            and not wt_p.exists()
        ):
            with contextlib.suppress(Exception):
                if worktree_quarantined_via_os_rename:
                    os.rename(staged_wt_p, wt_p)
                    restored_ex = wt_p.is_dir() and not staged_wt_p.exists()
                    if restored_ex:
                        worktree_quarantined_via_os_rename = False
                        close_run["staged_worktree_path"] = None
                else:
                    mv_ex = _run_git(
                        primary_repo_p, ["worktree", "move", "-f", "-f", str(staged_wt_p), str(wt_p)]
                    )
                    restored_ex = mv_ex.returncode == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if not restored_ex:
                        mv_ex_low = (mv_ex.stderr or mv_ex.stdout or "").lower()
                        if (
                            ("submodule" in mv_ex_low or "子模块" in mv_ex_low)
                            and staged_wt_p.is_dir()
                            and not wt_p.exists()
                        ):
                            os.rename(staged_wt_p, wt_p)
                            rp_ex = _run_git(primary_repo_p, ["worktree", "repair", str(wt_p)])
                            restored_ex = rp_ex.returncode == 0 and wt_p.is_dir() and not staged_wt_p.exists()
                    if restored_ex:
                        close_run["staged_worktree_path"] = None

        if worktree_quarantined:
            lock_ex_p = wt_p if restored_ex else staged_wt_p
        elif staged_wt_p is not None and staged_wt_p.exists():
            lock_ex_p = staged_wt_p
        else:
            lock_ex_p = wt_p
        relocked_ex = False
        if (
            worktree_unlock_attempted
            and lock_ex_p is not None
            and lock_ex_p.exists()
            and primary_repo_p is not None
        ):
            own_ex_ok, _ = _verify_relock_target_ownership(
                lock_ex_p,
                expected_wt_token,
                expected_wt_git_dir,
                expected_dir_id=expected_wt_dir_id,
                repo_cwd=primary_repo_p,
            )
            if own_ex_ok:
                if is_worktree_locked(primary_repo_p, lock_ex_p) is True:
                    relocked_ex = True
                else:
                    with contextlib.suppress(Exception):
                        lk = _run_git(
                            primary_repo_p,
                            ["worktree", "lock", "--reason", f"codex-subagent:{args.name}", str(lock_ex_p)],
                        )
                        relocked_ex = lk.returncode == 0
        rb_ok, _ = _rollback_codex_archive()
        _, live_after_ex, _ = _refresh_close_children_locked_view()
        staged_still_ex = staged_wt_p is not None and staged_wt_p.exists()
        rb_complete = (
            (not live_after_ex)
            and wt_intact_ex
            and (not worktree_quarantined or restored_ex)
            and (not staged_still_ex)
            and (not codex_already_archived)
            and (not codex_archived_by_this_run or rb_ok)
            and (not worktree_unlock_attempted or relocked_ex)
        )
        _finalize_close_error(
            "termination_failed"
            if live_after_ex
            else (
                "failed"
                if (not close_run.get("external_mutations_started") or rb_complete)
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
        raise

    close_receipt: dict[str, Any] = {
        "agent_name": args.name,
        "close_run_id": close_run_id,
        "status": "archived",
        "session_id": session_id,
        "codex_archived": codex_archived,
        "worktree_removed": worktree_removed,
        "worktree_force_used": force_remove_wt,
        "primary_repo_cwd": str(primary_repo_p) if primary_repo_p else None,
        "unmerged_commits_on_branch": unmerged_commits,
    }
    if codex_archive_skipped_reason:
        close_receipt["codex_archive_skipped_reason"] = codex_archive_skipped_reason
    print(json.dumps(close_receipt, ensure_ascii=False, indent=2))
    return 0


# ---------------------------------------------------------------------------
# Plugin Git Auto-Sync / Update Module
# ---------------------------------------------------------------------------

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
                    import fcntl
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
                    import fcntl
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


# ---------------------------------------------------------------------------
# Multi-Subagent Unified Batch Orchestrator (`batch`)
# ---------------------------------------------------------------------------

VALID_BATCH_ACTIONS = ("spawn", "send", "fork", "adopt", "review")


def _parse_batch_non_negative_int(
    value: Any,
    *,
    field_name: str,
    job_desc: str,
) -> int:
    """Validate integer >= 0 options (such as timeout and diff_max_chars) during batch precheck."""
    if isinstance(value, (bool, float)):
        raise ValueError(f"{job_desc}: {field_name} must be an integer >= 0 (got {value!r})")
    try:
        ival = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{job_desc}: {field_name} must be an integer >= 0 (got {value!r})") from exc
    if ival < 0:
        raise ValueError(f"{job_desc}: {field_name} must be >= 0 (got {ival})")
    return ival


def _validate_batch_prompt_file(
    prompt_file: str,
    *,
    job_desc: str,
    require_non_empty: bool,
) -> str:
    """Read and validate a batch job's prompt_file once during precheck so execution uses an immutable snapshot."""
    pf_path = Path(prompt_file)
    if not pf_path.is_file():
        raise ValueError(f"{job_desc}: prompt_file not found or not a file: {prompt_file}")
    try:
        content = pf_path.read_text(encoding="utf-8")
    except Exception as exc:
        raise ValueError(f"{job_desc}: unable to read prompt_file {prompt_file!r}: {exc}") from exc
    if require_non_empty and not content.strip():
        raise ValueError(f"{job_desc}: prompt_file is empty or whitespace-only: {prompt_file}")
    return content


def _build_batch_child_cmd(
    job: dict[str, Any],
    *,
    state_dir_override: str | None,
    default_diff_max_chars: int | None = None,
) -> tuple[list[str], str | None, str]:
    action = str(job.get("action") or "spawn").strip().lower()
    if action not in VALID_BATCH_ACTIONS:
        raise ValueError(f"unsupported batch job action: {action!r}")

    cmd: list[str] = [sys.executable, str(Path(__file__).resolve())]
    if state_dir_override:
        cmd.extend(["--state-dir", state_dir_override])
    cmd.append(action)

    prompt_text: str | None = None
    label = ""

    if action == "spawn":
        name = str(job.get("name") or "").strip()
        cwd = str(job.get("cwd") or "").strip()
        if not name or not cwd:
            raise ValueError("batch spawn job requires 'name' and 'cwd'")
        label = name
        cmd.extend(["--name", name, "--cwd", cwd])
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        wt_dir = _normalize_worktree_dir(job.get("worktree_dir"))
        use_wt = _worktree_requested(job.get("worktree"), wt_dir)
        if job.get("oneshot") and use_wt:
            raise ValueError(
                f"batch spawn job {name!r}: oneshot_disallows_worktree (--oneshot cannot be combined with worktree/worktree_dir)"
            )
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        if job.get("search"):
            cmd.append("--search")
        for ad in job.get("add_dirs") or []:
            cmd.extend(["--add-dir", str(ad)])
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch spawn job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch spawn job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("oneshot"):
            cmd.append("--oneshot")
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch spawn job {name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch spawn job {name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "send":
        name = str(job.get("name") or "").strip()
        if not name:
            raise ValueError("batch send job requires 'name'")
        label = name
        cmd.append(name)
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch send job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch send job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("reclaim_orphan"):
            cmd.append("--reclaim-orphan")
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch send job {name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch send job {name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "fork":
        source_name = str(job.get("source_name") or job.get("name") or "").strip()
        from_thread = str(job.get("from_thread") or "").strip()
        new_name = str(job.get("new_name") or "").strip()
        if not new_name or (bool(source_name) == bool(from_thread)):
            raise ValueError(
                "batch fork job requires 'new_name' and exactly one of 'source_name' (or 'name') or 'from_thread'"
            )
        label = new_name
        if source_name:
            cmd.append(source_name)
        else:
            _parse_external_thread_ref(from_thread)
            cmd.extend(["--from-thread", from_thread])
        cmd.extend(["--new-name", new_name])
        if job.get("skip_rollout_check"):
            cmd.append("--skip-rollout-check")
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("cwd"):
            cmd.extend(["--cwd", str(job["cwd"])])
        wt_dir = _normalize_worktree_dir(job.get("worktree_dir"))
        use_wt = _worktree_requested(job.get("worktree"), wt_dir)
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch fork job {new_name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch fork job {new_name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        prompt_file = str(job.get("prompt_file") or "").strip()
        if prompt_file:
            prompt_text = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch fork job {new_name!r}",
                require_non_empty=True,
            )
            cmd.extend(["--prompt", "-"])
        else:
            prompt_text = str(job.get("prompt") or "")
            if not prompt_text.strip():
                raise ValueError(f"batch fork job {new_name!r} requires 'prompt' or 'prompt_file'")
            cmd.extend(["--prompt", "-"])

    elif action == "adopt":
        thread_ref = str(job.get("thread") or job.get("from_thread") or "").strip()
        name = str(job.get("name") or "").strip()
        if not thread_ref or not name:
            raise ValueError("batch adopt job requires 'thread' and 'name'")
        prompt_file = str(job.get("prompt_file") or "").strip()
        inline_prompt = str(job.get("prompt")) if job.get("prompt") is not None else ""
        if prompt_file:
            resolved_prompt = _validate_batch_prompt_file(
                prompt_file,
                job_desc=f"batch adopt job {name!r}",
                require_non_empty=False,
            )
        else:
            resolved_prompt = inline_prompt
        has_prompt = bool(resolved_prompt.strip())
        mode_val, use_wt, wt_dir, opt_err = _validate_adopt_options(
            name=name,
            mode=job.get("mode"),
            worktree=job.get("worktree"),
            worktree_dir=job.get("worktree_dir"),
            oneshot=job.get("oneshot"),
            has_prompt=has_prompt,
            thread_ref=thread_ref,
            diff_max_chars=job.get("diff_max_chars"),
        )
        if opt_err is not None:
            err_code = opt_err.get("error") or "invalid_adopt_options"
            detail = opt_err.get("detail")
            msg = f"{err_code}: {detail}" if detail else str(err_code)
            raise ValueError(f"batch adopt job {name!r}: {msg}")
        label = name
        cmd.extend(["--thread", thread_ref, "--name", name])
        cmd.extend(["--mode", mode_val])
        if job.get("role"):
            cmd.extend(["--role", str(job["role"])])
        if job.get("cwd"):
            cmd.extend(["--cwd", str(job["cwd"])])
        if use_wt:
            cmd.append("--worktree")
        if wt_dir:
            cmd.extend(["--worktree-dir", wt_dir])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("sandbox"):
            cmd.extend(["--sandbox", str(job["sandbox"])])
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        for ad in job.get("add_dirs") or []:
            cmd.extend(["--add-dir", str(ad)])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        if job.get("skip_rollout_check"):
            cmd.append("--skip-rollout-check")
        for img in job.get("images") or []:
            cmd.extend(["--image", str(img)])
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch adopt job {name!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])
        if job.get("with_diff"):
            cmd.append("--with-diff")
        if job.get("diff_max_chars") is not None:
            dmc_val = _parse_batch_non_negative_int(
                job["diff_max_chars"], field_name="diff_max_chars", job_desc=f"batch adopt job {name!r}"
            )
            cmd.extend(["--diff-max-chars", str(dmc_val)])
        elif job.get("with_diff") and default_diff_max_chars is not None:
            cmd.extend(["--diff-max-chars", str(default_diff_max_chars)])
        if job.get("oneshot"):
            cmd.append("--oneshot")
        if has_prompt:
            prompt_text = resolved_prompt
            cmd.extend(["--prompt", "-"])

    elif action == "review":
        cwd = str(job.get("cwd") or "").strip()
        if not cwd:
            raise ValueError("batch review job requires 'cwd'")
        label = str(job.get("name") or f"review:{Path(cwd).name}")
        cmd.extend(["--cwd", cwd])
        if job.get("mode"):
            cmd.extend(["--mode", str(job["mode"])])
        if job.get("uncommitted"):
            cmd.append("--uncommitted")
        if job.get("base"):
            cmd.extend(["--base", str(job["base"])])
        if job.get("commit"):
            cmd.extend(["--commit", str(job["commit"])])
        if job.get("focus"):
            cmd.extend(["--focus", str(job["focus"])])
        if job.get("model"):
            cmd.extend(["--model", str(job["model"])])
        if job.get("effort"):
            cmd.extend(["--effort", str(job["effort"])])
        if job.get("skip_git_check"):
            cmd.append("--skip-git-check")
        for cfg in job.get("extra_config") or []:
            cmd.extend(["--extra-config", str(cfg)])
        if job.get("use_user_config"):
            cmd.append("--use-user-config")
        if job.get("windows_sandbox"):
            cmd.extend(["--windows-sandbox", str(job["windows_sandbox"])])
        if job.get("timeout") is not None:
            timeout_val = _parse_batch_non_negative_int(
                job["timeout"], field_name="timeout", job_desc=f"batch review job {label!r}"
            )
            cmd.extend(["--timeout", str(timeout_val)])

    return cmd, prompt_text, label


def _parse_child_cli_output(stdout_text: str) -> tuple[str | None, Any]:
    run_id: str | None = None
    body_lines: list[str] = []
    for ln in stdout_text.splitlines():
        if run_id is None and ln.startswith("RUN_ID="):
            run_id = ln.split("=", 1)[1].strip() or None
            continue
        body_lines.append(ln)
    body = "\n".join(body_lines).strip()
    if not body:
        return run_id, None
    try:
        parsed = json.loads(body)
        if run_id is None and isinstance(parsed, dict) and parsed.get("run_id"):
            run_id = str(parsed["run_id"])
        return run_id, parsed
    except Exception:
        return run_id, body


def _run_batch_job(
    index: int,
    job: dict[str, Any],
    *,
    state_dir_override: str | None,
    prepared: tuple[list[str], str | None, str] | None = None,
    deadline_monotonic: float | None = None,
) -> dict[str, Any]:
    action = str(job.get("action") or "spawn").strip().lower()
    t0 = time.monotonic()
    if prepared is not None:
        cmd, prompt_text, label = prepared
    else:
        cmd, prompt_text, label = _build_batch_child_cmd(job, state_dir_override=state_dir_override)
    env = dict(os.environ)
    env["CODEX_SUBAGENT_IN_BATCH"] = "1"
    env.setdefault("PYTHONUTF8", "1")
    if deadline_monotonic is None:
        cp = subprocess.run(
            cmd,
            input=prompt_text,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            env=env,
        )
        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(cp.stdout or "")
        entry: dict[str, Any] = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": int(cp.returncode),
            "ok": cp.returncode == 0,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
        }
        if cp.returncode != 0 and (cp.stderr or "").strip():
            entry["stderr"] = (cp.stderr or "").strip()[-1000:]
        return entry

    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        return {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": 124,
            "ok": False,
            "run_id": None,
            "elapsed_seconds": 0.0,
            "result": None,
            "cleanup_verified": True,
            "error": "batch_timeout_exceeded_before_start",
        }

    # Use Popen so on timeout we can ask the child controller to cancel cooperatively
    # (stopping its managed Codex process group and finalizing state) and then verify cleanup.
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE if prompt_text is not None else subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
    )
    try:
        stdout_text, stderr_text = proc.communicate(input=prompt_text, timeout=remaining)
        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(stdout_text or "")
        entry = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": int(proc.returncode or 0),
            "ok": proc.returncode == 0,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
        }
        if proc.returncode != 0 and (stderr_text or "").strip():
            entry["stderr"] = (stderr_text or "").strip()[-1000:]
        return entry
    except subprocess.TimeoutExpired as timeout_exc:
        # 1) Ask child controller to cancel gracefully so it tears down its managed Codex process.
        with contextlib.suppress(OSError):
            proc.terminate()
        # communicate() retries return cumulative output. Keep the newest nonempty
        # snapshot of each stream, including partial bytes from a timeout.
        stdout_snapshot = timeout_exc.output
        stderr_snapshot = timeout_exc.stderr
        try:
            tail_out, tail_err = proc.communicate(timeout=6.0)
        except subprocess.TimeoutExpired as kill_exc:
            stdout_snapshot = kill_exc.output or stdout_snapshot
            stderr_snapshot = kill_exc.stderr or stderr_snapshot
            with contextlib.suppress(OSError):
                proc.kill()
            try:
                tail_out, tail_err = proc.communicate(timeout=3.0)
            except subprocess.TimeoutExpired as final_exc:
                tail_out, tail_err = final_exc.output, final_exc.stderr
            except OSError:
                tail_out, tail_err = None, None
        stdout_snapshot = tail_out or stdout_snapshot or ""
        stderr_snapshot = tail_err or stderr_snapshot or ""
        stdout_text = stdout_snapshot.decode("utf-8", "replace") if isinstance(stdout_snapshot, bytes) else stdout_snapshot
        stderr_text = stderr_snapshot.decode("utf-8", "replace") if isinstance(stderr_snapshot, bytes) else stderr_snapshot

        elapsed = round(time.monotonic() - t0, 3)
        run_id, parsed = _parse_child_cli_output(stdout_text or "")

        # 2) Verify managed Codex process cleanup via run journal; terminate directly if still alive.
        cleanup_verified = False
        cleanup_error: str | None = None
        state_dir = get_state_dir(state_dir_override)
        run_data: dict[str, Any] | None = None
        if run_id:
            run_data = read_json_safe(state_dir / "runs" / f"{run_id}.json")
        if proc.poll() is None:
            cleanup_error = "controller_exit_not_verified"
        elif isinstance(run_data, dict) and run_data.get("controller_pid") == proc.pid:
            c_pid = run_data.get("child_pid")
            if run_data.get("child_cleanup_verified") is True:
                cleanup_verified = True
            elif not c_pid:
                cleanup_error = "controller_exited_without_recorded_child"
            else:
                token = run_data.get("child_group_token")
                c_ctime = run_data.get("child_ctime")
                if os.name != "nt" and not token:
                    cleanup_error = "managed_group_identity_unavailable"
                elif os.name == "nt" and not run_data.get("job_object_assigned"):
                    cleanup_error = "child_was_not_assigned_to_job_object"
                else:
                    cleanup_verified = terminate_process_tree(c_pid, c_ctime, group_token=token)
                    if not cleanup_verified:
                        cleanup_error = f"managed_child_exit_not_verified(pid={c_pid})"
        else:
            cleanup_error = "controller_exited_without_verifiable_run"

        entry = {
            "index": index,
            "action": action,
            "name": label,
            "exit_code": 124,
            "ok": False,
            "run_id": run_id,
            "elapsed_seconds": elapsed,
            "result": parsed,
            "cleanup_verified": cleanup_verified,
            "error": f"batch_timeout_after_{elapsed}s",
        }
        if cleanup_error:
            entry["cleanup_error"] = cleanup_error
        if (stderr_text or "").strip():
            entry["stderr"] = (stderr_text or "").strip()[-1000:]
        return entry


def cmd_batch(args: argparse.Namespace) -> int:
    spec_arg = args.spec
    if spec_arg == "-":
        raw_spec = sys.stdin.read()
    else:
        spec_path = Path(spec_arg)
        if not spec_path.is_file():
            print(json.dumps({"error": "batch_spec_not_found", "path": str(spec_path)}, ensure_ascii=False))
            return 2
        raw_spec = spec_path.read_text(encoding="utf-8")

    try:
        loaded = json.loads(raw_spec)
    except Exception as exc:
        print(json.dumps({"error": "invalid_batch_spec_json", "detail": str(exc)}, ensure_ascii=False))
        return 2

    if isinstance(loaded, dict):
        jobs = loaded.get("jobs")
    elif isinstance(loaded, list):
        jobs = loaded
    else:
        jobs = None

    if not isinstance(jobs, list) or not jobs or not all(isinstance(j, dict) for j in jobs):
        print(
            json.dumps(
                {"error": "invalid_batch_jobs", "detail": "Batch spec must be a non-empty JSON list or {'jobs': [...]}"},
                ensure_ascii=False,
            )
        )
        return 2

    max_parallel = int(args.max_parallel)
    if max_parallel < 1:
        print(json.dumps({"error": "invalid_max_parallel", "detail": "--max-parallel must be >= 1"}, ensure_ascii=False))
        return 2

    diff_budget = getattr(args, "diff_budget_chars", None)
    per_job_diff_max: int | None = None
    if diff_budget is not None:
        auto_diff_jobs = sum(
            1
            for j in jobs
            if str(j.get("action") or "spawn").strip().lower() in ("spawn", "send", "fork", "adopt")
            and bool(j.get("with_diff"))
            and j.get("diff_max_chars") is None
        )
        if auto_diff_jobs > 0:
            per_job_diff_max = diff_budget // auto_diff_jobs

    # Validate every job upfront and capture immutable command/prompt snapshots before launching any subprocess.
    seen_targets: set[str] = set()
    child_parser = build_parser(_BatchPreflightParser)
    prepared_jobs: list[tuple[list[str], str | None, str]] = []
    for idx, job in enumerate(jobs):
        try:
            prepared_entry = _build_batch_child_cmd(
                job,
                state_dir_override=args.state_dir,
                default_diff_max_chars=per_job_diff_max,
            )
            child_cmd, _, label = prepared_entry
            child_parser.parse_args(child_cmd[2:])  # Skip Python executable and script path.
        except ValueError as exc:
            print(
                json.dumps(
                    {"error": "invalid_batch_job", "index": idx, "detail": str(exc)},
                    ensure_ascii=False,
                )
            )
            return 2
        prepared_jobs.append(prepared_entry)
        action = str(job.get("action") or "spawn").strip().lower()
        if action in ("spawn", "send", "fork", "adopt"):
            key = canonical_agent_key(label)
            if key in seen_targets:
                print(
                    json.dumps(
                        {
                            "error": "duplicate_batch_agent_name",
                            "index": idx,
                            "name": label,
                            "detail": "Multiple jobs in the same batch cannot target the same agent alias.",
                        },
                        ensure_ascii=False,
                    )
                )
                return 2
            seen_targets.add(key)

    state_dir = get_state_dir(args.state_dir)
    batch_inflight_key = f"batch:{uuid.uuid4().hex[:12]}"
    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_inflight(
                state_dir,
                inflight_key=batch_inflight_key,
                runs=[
                    {
                        "agent_name": str(j.get("name") or j.get("new_name") or f"job-{i}"),
                        "action": str(j.get("action") or "spawn").strip().lower(),
                    }
                    for i, j in enumerate(jobs)
                ],
            )
    t_batch = time.monotonic()
    batch_timeout = getattr(args, "timeout", None)
    deadline_monotonic = (
        t_batch + float(batch_timeout)
        if batch_timeout is not None and int(batch_timeout) > 0
        else None
    )
    results_by_index: dict[int, dict[str, Any]] = {}
    workers = min(max_parallel, len(jobs))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {
            pool.submit(
                _run_batch_job,
                idx,
                job,
                state_dir_override=args.state_dir,
                prepared=prepared_jobs[idx],
                deadline_monotonic=deadline_monotonic,
            ): idx
            for idx, job in enumerate(jobs)
        }
        for fut in as_completed(futs):
            idx = futs[fut]
            try:
                results_by_index[idx] = fut.result()
            except Exception as exc:
                results_by_index[idx] = {
                    "index": idx,
                    "action": str(jobs[idx].get("action") or "spawn"),
                    "name": str(jobs[idx].get("name") or jobs[idx].get("new_name") or f"job-{idx}"),
                    "exit_code": 1,
                    "ok": False,
                    "run_id": None,
                    "elapsed_seconds": 0.0,
                    "result": None,
                    "error": str(exc),
                }

    ordered = [results_by_index[i] for i in range(len(jobs))]
    succeeded = sum(1 for r in ordered if r.get("ok"))
    failed = len(ordered) - succeeded
    batch_elapsed = round(time.monotonic() - t_batch, 3)

    if os.environ.get("CODEX_SUBAGENT_IN_BATCH") != "1":
        with contextlib.suppress(Exception):
            _record_compact_gate_completion(
                state_dir,
                runs=[
                    {
                        "run_id": r.get("run_id"),
                        "agent_name": r.get("name"),
                        "action": r.get("action"),
                        "state": "completed" if r.get("ok") else "failed",
                    }
                    for r in ordered
                ],
                clear_inflight_key=batch_inflight_key,
            )

    summary: dict[str, Any] = {
        "command": "batch",
        "total_jobs": len(ordered),
        "succeeded": succeeded,
        "failed": failed,
        "elapsed_seconds": batch_elapsed,
        "results": ordered,
    }
    if diff_budget is not None:
        summary["diff_budget_chars"] = diff_budget
        summary["per_job_diff_max_chars"] = per_job_diff_max
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if failed == 0 else 1


# ---------------------------------------------------------------------------
# Single-Layer PreInvocation Compact Gate Hook
# ---------------------------------------------------------------------------

def _parse_compact_gate_config() -> tuple[bool, float, int]:
    raw_en = (os.environ.get("CODEX_SUBAGENT_COMPACT_GATE") or "on").strip().lower()
    enabled = raw_en not in ("0", "false", "off", "no", "disabled", "disable")

    secs = DEFAULT_COMPACT_GATE_SECONDS
    raw_s = os.environ.get("CODEX_SUBAGENT_COMPACT_GATE_SECONDS")
    if raw_s:
        try:
            secs = max(0.0, float(raw_s))
        except ValueError:
            pass

    toks = DEFAULT_COMPACT_GATE_TOKENS
    raw_t = os.environ.get("CODEX_SUBAGENT_COMPACT_GATE_TOKENS")
    if raw_t:
        try:
            toks = max(0, int(raw_t))
        except ValueError:
            pass

    return enabled, secs, toks


def _safe_conv_key(conv_id: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_-]", "_", conv_id.strip())
    return cleaned[:80] or "default"


def _compact_gate_marker_path(state_dir: Path, conv_id: str) -> Path:
    hook_dir = state_dir / "hook_state"
    hook_dir.mkdir(parents=True, exist_ok=True)
    return hook_dir / f"compact_gate_{_safe_conv_key(conv_id)}.json"


class _HookStateLockBusy(TimeoutError):
    pass


@contextlib.contextmanager
def _hook_state_lock(state_dir: Path, conv_id: str | None = None, timeout_s: float = 2.0):
    hook_dir = state_dir / "hook_state"
    hook_dir.mkdir(parents=True, exist_ok=True)
    lock_name = "hook_state.lock" if conv_id is None else f"compact_gate_{_safe_conv_key(conv_id)}.lock"
    lock_path = hook_dir / lock_name
    f = open(lock_path, "a+b")
    acquired = False
    deadline = time.monotonic() + timeout_s
    try:
        while True:
            try:
                if os.name == "nt":
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise _HookStateLockBusy("hook_state_lock_busy")
                time.sleep(0.02)
        yield
    finally:
        if acquired:
            with contextlib.suppress(OSError):
                if os.name == "nt":
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        with contextlib.suppress(Exception):
            f.close()


def _prune_inflight(inflight: Any, ts_now: float) -> dict[str, dict[str, Any]]:
    if not isinstance(inflight, dict):
        return {}
    kept: dict[str, dict[str, Any]] = {}
    for k, v in inflight.items():
        if not isinstance(v, dict):
            continue
        started = float(v.get("started_epoch") or 0.0)
        if 0.0 <= (ts_now - started) <= DEFAULT_COMPACT_GATE_INFLIGHT_TTL_SECONDS:
            kept[str(k)] = v
    return kept


def _record_compact_gate_inflight(
    state_dir: Path,
    *,
    inflight_key: str,
    runs: list[dict[str, Any]],
    conversation_id: str | None = None,
    now_epoch: float | None = None,
) -> bool:
    conv_id = (conversation_id if conversation_id is not None else os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    if not conv_id:
        return False
    ts = float(now_epoch if now_epoch is not None else time.time())
    marker_path = _compact_gate_marker_path(state_dir, conv_id)
    with _hook_state_lock(state_dir, conv_id):
        existing: dict[str, Any] = {}
        if marker_path.is_file():
            with contextlib.suppress(Exception):
                loaded = json.loads(marker_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    existing = loaded
        inflight = _prune_inflight(existing.get("inflight"), ts)
        inflight[inflight_key] = {
            "started_epoch": ts,
            "started_at": now_iso(),
            "runs": list(runs)[:8],
        }
        # Preserve all gate-owned fields (e.g. paused_last_user_input_id,
        # user_released_planner_step) by patching existing state in place.
        marker = dict(existing)
        marker["conversation_id"] = conv_id
        marker["pending"] = bool(existing.get("pending"))
        marker.setdefault("completed_epoch", None)
        marker.setdefault("completed_at", None)
        marker["runs"] = list(existing.get("runs") or []) if marker["pending"] else []
        marker["inflight"] = inflight
        marker.setdefault("last_gated_planner_step", None)
        marker.setdefault("last_gated_epoch", None)
        marker.setdefault("paused_planner_step", None)
        marker.setdefault("paused_last_user_input", None)
        marker.setdefault("paused_last_user_input_id", None)
        marker.setdefault("paused_runs", [])
        marker.setdefault("user_released_planner_step", None)
        atomic_write_json(marker_path, marker)
    return True


def _record_compact_gate_completion(
    state_dir: Path,
    *,
    runs: list[dict[str, Any]],
    conversation_id: str | None = None,
    now_epoch: float | None = None,
    clear_inflight_key: str | None = None,
) -> bool:
    conv_id = (conversation_id if conversation_id is not None else os.environ.get("ANTIGRAVITY_CONVERSATION_ID") or "").strip()
    if not conv_id:
        return False
    ts = float(now_epoch if now_epoch is not None else time.time())
    marker_path = _compact_gate_marker_path(state_dir, conv_id)
    with _hook_state_lock(state_dir, conv_id):
        existing: dict[str, Any] = {}
        if marker_path.is_file():
            with contextlib.suppress(Exception):
                loaded = json.loads(marker_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    existing = loaded
        inflight = _prune_inflight(existing.get("inflight"), ts)
        if clear_inflight_key:
            inflight.pop(clear_inflight_key, None)
        prev_runs = list(existing.get("runs") or []) if existing.get("pending") else []
        merged_runs = (prev_runs + list(runs))[-8:]
        paused_step = existing.get("paused_planner_step")
        paused_runs = (list(existing.get("paused_runs") or []) + list(runs))[-8:] if paused_step is not None else []
        # Preserve all gate-owned fields (e.g. paused_last_user_input_id,
        # user_released_planner_step) by patching existing state in place.
        marker = dict(existing)
        marker["conversation_id"] = conv_id
        marker["pending"] = True
        marker["completed_epoch"] = ts
        marker["completed_at"] = now_iso()
        marker["runs"] = merged_runs
        marker["inflight"] = inflight
        marker.setdefault("last_gated_planner_step", None)
        marker.setdefault("last_gated_epoch", None)
        marker.setdefault("paused_planner_step", paused_step)
        marker.setdefault("paused_last_user_input", None)
        marker.setdefault("paused_last_user_input_id", None)
        marker["paused_runs"] = paused_runs
        marker.setdefault("user_released_planner_step", None)
        atomic_write_json(marker_path, marker)
    return True


def _parse_iso_utc_epoch(raw: Any) -> float | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        dt = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return None


def _extract_payload_last_user_input(payload: dict[str, Any]) -> tuple[bool, str | None]:
    """Return (present, text) for payload['lastUserInput'] without coercing absence to ''."""
    if "lastUserInput" in payload and payload.get("lastUserInput") is not None:
        return True, str(payload.get("lastUserInput"))
    return False, None


def _extract_payload_user_input_id(payload: dict[str, Any]) -> str | None:
    """Return optional host-provided user message ID / event sequence if present."""
    for key in ("lastUserInputId", "userMessageId", "lastUserMessageId", "lastUserEventSeq"):
        if key in payload and payload.get(key) is not None:
            val = str(payload.get(key)).strip()
            if val:
                return val
    return None


def _build_still_paused_response(runs: list[dict[str, Any]]) -> dict[str, Any]:
    run_refs = [
        f"{r.get('agent_name') or 'agent'}({r.get('run_id')})"
        for r in runs[-4:]
        if isinstance(r, dict) and r.get("run_id")
    ]
    ref_suffix = f" [runs: {', '.join(run_refs)}]" if run_refs else ""
    short_msg = (
        "[codex-subagent] Still paused before cold read (waiting for /compact or '继续')."
        f"{ref_suffix}"
    )
    return {
        "injectSteps": [{"errorMessage": {"userMessage": short_msg}}],
        "terminationBehavior": "terminate",
    }


def _empty_compact_gate_transcript() -> dict[str, Any]:
    return {
        "scanned_bytes": 0,
        "status": "insufficient_evidence",
        "found": False,
        "compacted_since_planner": False,
        "user_input_after_planner": False,
        "planner_step": None,
        "planner_epoch": None,
        "context_tokens": 0,
    }


def _inspect_transcript_for_compact_gate(transcript_path: Path) -> dict[str, Any]:
    """Scan transcript.jsonl backwards in chunks to classify state since last PLANNER_RESPONSE.

    Classifies outcome into three explicit statuses:
      - ``observed_user_action``: saw CHECKPOINT or USER_INPUT/USER_EXPLICIT after last planner step
      - ``planner_found``: located the latest PLANNER_RESPONSE with timestamp and token usage
      - ``insufficient_evidence``: missing/unreadable transcript or no anchor within scan budget
    """
    info = _empty_compact_gate_transcript()
    try:
        if not transcript_path.is_file():
            return info
        size = transcript_path.stat().st_size
    except Exception:
        return info

    if size <= 0:
        return info

    # Fast path reads only the last 512 KiB (<5 ms); if large tool outputs push PLANNER_RESPONSE
    # further back, progressively scan backwards in 512 KiB chunks up to 32 MiB.
    chunk_size = 512 * 1024
    max_scan_bytes = 32 * 1024 * 1024
    try:
        with open(transcript_path, "rb") as f:
            end_pos = size
            scanned = 0
            trailing_partial = b""
            while end_pos > 0 and scanned < max_scan_bytes:
                read_len = min(chunk_size, end_pos, max_scan_bytes - scanned)
                start_pos = end_pos - read_len
                f.seek(start_pos)
                chunk = f.read(read_len)
                info["scanned_bytes"] += len(chunk)
                buf = chunk + trailing_partial
                scanned += read_len
                end_pos = start_pos

                if start_pos > 0:
                    nl = buf.find(b"\n")
                    if nl == -1:
                        trailing_partial = buf
                        continue
                    trailing_partial = buf[:nl]
                    complete_bytes = buf[nl + 1 :]
                else:
                    trailing_partial = b""
                    complete_bytes = buf

                lines = complete_bytes.decode("utf-8", errors="replace").splitlines()
                for line in reversed(lines):
                    line_s = line.strip()
                    if not line_s:
                        continue
                    try:
                        obj = json.loads(line_s)
                    except Exception:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    stype = obj.get("type")
                    source = obj.get("source")
                    if stype == "CHECKPOINT":
                        info["compacted_since_planner"] = True
                        info["status"] = "observed_user_action"
                        return info
                    if stype == "USER_INPUT" or source == "USER_EXPLICIT":
                        info["user_input_after_planner"] = True
                        info["status"] = "observed_user_action"
                        return info
                    if stype == "PLANNER_RESPONSE":
                        inp = obj.get("input_tokens")
                        cr = obj.get("cache_read_tokens")
                        ts_ep = _parse_iso_utc_epoch(obj.get("created_at"))
                        if ts_ep is not None and (inp is not None or cr is not None):
                            info["found"] = True
                            info["status"] = "planner_found"
                            info["planner_step"] = obj.get("step_index")
                            info["planner_epoch"] = ts_ep
                            info["context_tokens"] = int(inp or 0) + int(cr or 0)
                            return info
    except Exception:
        return info

    return info


def _decide_compact_gate_transition(
    marker: dict[str, Any],
    payload: dict[str, Any],
    tr_info: dict[str, Any],
    ts_now: float,
    threshold_seconds: float,
    threshold_tokens: int,
) -> tuple[dict[str, Any], dict[str, Any], bool, str]:
    original = marker
    marker = dict(original)

    def finish(response: dict[str, Any], reason: str):
        return marker, response, marker != original, reason

    inflight = _prune_inflight(marker.get("inflight"), ts_now)
    has_pending = bool(marker.get("pending"))
    has_inflight = bool(inflight)
    paused_step = marker.get("paused_planner_step")
    paused_last_input = marker.get("paused_last_user_input")
    paused_last_input_id = marker.get("paused_last_user_input_id")
    has_cur_last_input, cur_last_input = _extract_payload_last_user_input(payload)
    cur_last_input_id = _extract_payload_user_input_id(payload)
    has_paused_latch = paused_step is not None

    if not has_pending and not has_inflight and not has_paused_latch:
        return finish({}, "no_active_state")

    completed_epoch = float(marker.get("completed_epoch") or 0.0)
    pending_fresh = has_pending and (ts_now - completed_epoch) <= DEFAULT_COMPACT_GATE_MARKER_TTL_SECONDS
    runs = list(marker.get("runs") or [])
    last_gated_step = marker.get("last_gated_planner_step")
    released_step = marker.get("user_released_planner_step")

    marker["inflight"] = inflight

    # Gather active run references from completed, paused, or still-inflight runs.
    if not runs and marker.get("paused_runs"):
        runs = list(marker.get("paused_runs") or [])
    if not runs and has_inflight:
        for item in inflight.values():
            runs.extend(list(item.get("runs") or []))

    tr_status = tr_info["status"]

    # Compare user input signals ONLY when both calls actually provided the signal.
    # Prefer explicit host user message ID/seq when present on both calls (handles repeated
    # identical replies like "继续" -> "继续" even if transcript flush lags).
    if paused_last_input_id is not None and cur_last_input_id is not None:
        user_changed_prompt = cur_last_input_id != str(paused_last_input_id)
    else:
        user_changed_prompt = (
            paused_last_input is not None
            and has_cur_last_input
            and cur_last_input is not None
            and cur_last_input != str(paused_last_input)
            and not (str(paused_last_input) != "" and cur_last_input == "")
        )

    # Evaluate active pause latch using explicit 3-way evidence classification:
    #   1) observed_user_action -> release latch and allow immediately
    #   2) confirmed planner_step advanced -> release old latch and evaluate new step normally
    #   3) still on paused_step OR insufficient_evidence -> keep pause active and block wakeup
    if has_paused_latch:
        observed_user_action = (
            tr_status == "observed_user_action"
            or tr_info["compacted_since_planner"]
            or tr_info["user_input_after_planner"]
            or user_changed_prompt
        )
        confirmed_planner_advanced = (
            tr_status == "planner_found"
            and tr_info["found"]
            and tr_info["planner_step"] is not None
            and tr_info["planner_step"] != paused_step
        )
        if observed_user_action or confirmed_planner_advanced:
            marker["paused_planner_step"] = None
            marker["paused_last_user_input"] = None
            marker["paused_last_user_input_id"] = None
            marker["paused_runs"] = []
            if observed_user_action:
                marker["pending"] = False
                marker["last_gated_planner_step"] = None
                marker["user_released_planner_step"] = paused_step
                return finish({}, "observed_user_action")
            marker["user_released_planner_step"] = None
        else:
            # Only consume `pending` when we positively confirmed we are still on paused_step;
            # on insufficient_evidence, keep `pending` intact as well as the pause latch.
            if tr_status == "planner_found" and has_pending:
                marker["pending"] = False
            return finish(_build_still_paused_response(runs), "paused_latch")

    if not pending_fresh and not has_inflight:
        if has_pending and not pending_fresh:
            marker["pending"] = False
        return finish({}, "pending_expired")

    # Do NOT consume `pending` when transcript context is missing/unreadable; preserve it
    # (bounded by TTL) so a subsequent PreInvocation with valid transcript still evaluates it.
    if tr_status == "insufficient_evidence":
        return finish({}, "insufficient_evidence")

    # Sufficient transcript context is now available: consume one-shot completion notification.
    if has_pending:
        marker["pending"] = False

    if (
        tr_status == "observed_user_action"
        or tr_info["compacted_since_planner"]
        or tr_info["user_input_after_planner"]
        or not tr_info["found"]
    ):
        return finish({}, "observed_user_action")

    planner_step = tr_info["planner_step"]
    planner_epoch = float(tr_info["planner_epoch"])
    context_tokens = int(tr_info["context_tokens"])
    elapsed_s = ts_now - planner_epoch
    if elapsed_s < 0:
        return finish({}, "future_planner_timestamp")

    if planner_step is not None and released_step is not None and planner_step == released_step:
        return finish({}, "already_released")

    # Deduplicate across multiple parallel subagents (or legacy state without paused_planner_step)
    # before user responds: pause subsequent wakeups for the exact same planner step.
    # NOTE: Antigravity requires `terminationBehavior: "terminate"` to be paired with an
    # `errorMessage` step in `injectSteps` to actually halt the invocation.
    if planner_step is not None and last_gated_step is not None and planner_step == last_gated_step:
        marker["paused_planner_step"] = planner_step
        marker["paused_last_user_input"] = cur_last_input if has_cur_last_input else None
        marker["paused_last_user_input_id"] = cur_last_input_id
        marker["paused_runs"] = runs[-8:]
        return finish(_build_still_paused_response(runs), "paused_latch")

    if elapsed_s > threshold_seconds and context_tokens >= threshold_tokens:
        marker["last_gated_planner_step"] = planner_step
        marker["last_gated_epoch"] = ts_now
        marker["user_released_planner_step"] = None
        marker["paused_planner_step"] = planner_step
        marker["paused_last_user_input"] = cur_last_input if has_cur_last_input else None
        marker["paused_last_user_input_id"] = cur_last_input_id
        marker["paused_runs"] = runs[-8:]

        mins = elapsed_s / 60.0
        ctx_k = context_tokens / 1000.0
        run_refs = [
            f"{r.get('agent_name') or 'agent'}({r.get('run_id')})"
            for r in runs[-4:]
            if isinstance(r, dict) and r.get("run_id")
        ]
        ref_suffix = f" [runs: {', '.join(run_refs)}]" if run_refs else ""
        trigger_label = "returned" if pending_fresh else "still running (timeout wakeup)"
        msg = (
            f"[codex-subagent] Codex subagent {trigger_label} after {mins:.1f} min while context is "
            f"~{ctx_k:.0f}k tokens (gate: >{int(threshold_seconds)}s & >={threshold_tokens // 1000}k). "
            "Paused before main-model cold read. Recommended: switch to Flash -> run /compact -> "
            "switch back -> reply '继续'. Or reply '继续' directly to proceed without compacting."
            f"{ref_suffix}"
        )
        response = {
            "injectSteps": [{"errorMessage": {"userMessage": msg}}],
            "terminationBehavior": "terminate",
        }

        return finish(response, "threshold_exceeded")

    return finish({}, "below_threshold")


_COMPACT_GATE_DIAG_MAX_BYTES = 256 * 1024


def _record_compact_gate_diagnostic(
    state_dir: Path,
    conv_id: str,
    outcome: str,
    reason: str,
    started: float,
    tr_info: dict[str, Any],
    error_type: str | None = None,
) -> None:
    with contextlib.suppress(Exception):
        debug = os.environ.get("CODEX_SUBAGENT_COMPACT_GATE_DEBUG", "").strip().lower()
        if outcome == "allow" and debug not in {"1", "true", "on"}:
            return
        entry = {
            "ts": now_iso(),
            "conv_key": _safe_conv_key(conv_id),
            "outcome": outcome,
            "reason": reason,
            "elapsed_ms": round((time.monotonic() - started) * 1000, 3),
            "scanned_bytes": tr_info["scanned_bytes"],
            "tr_status": tr_info["status"],
        }
        if error_type is not None:
            entry["error_type"] = error_type
        line = (json.dumps(entry) + "\n").encode("ascii")
        limit = _COMPACT_GATE_DIAG_MAX_BYTES
        if len(line) > limit:
            return
        path = state_dir / "hook_state" / "compact_gate_diag.jsonl"

        # The shared log has its own lock and skips writes on contention.
        with _hook_state_lock(state_dir, timeout_s=0):
            size = path.stat().st_size if path.exists() else 0
            if size + len(line) <= limit:
                with path.open("ab") as log:
                    log.write(line)
                return
            with path.open("rb") as log:
                log.seek(max(0, size - (limit - len(line)) - 1))
                tail = log.read(limit).partition(b"\n")[2]
            atomic_write_text(path, (tail + line).decode("ascii"))


def evaluate_compact_gate(
    payload: dict[str, Any],
    *,
    state_dir: Path,
    now_epoch: float | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    conv_id = ""
    tr_info = _empty_compact_gate_transcript()
    outcome, reason, error_type = "allow", "disabled", None
    try:
        enabled, threshold_seconds, threshold_tokens = _parse_compact_gate_config()
        conv_id = str(payload.get("conversationId") or "").strip()
        if not enabled:
            return {}
        if not conv_id:
            reason = "missing_conversation"
            return {}

        ts_now = float(now_epoch if now_epoch is not None else time.time())
        marker_path = _compact_gate_marker_path(state_dir, conv_id)
        if not marker_path.is_file():
            reason = "missing_marker"
            return {}

        with _hook_state_lock(state_dir, conv_id):
            try:
                marker = json.loads(marker_path.read_text(encoding="utf-8"))
                if not isinstance(marker, dict):
                    raise ValueError("Expected a marker object")
            except (ValueError, RecursionError) as exc:
                outcome, reason, error_type = "fail_open_error", "corrupt_marker", type(exc).__name__
                return {}

            tr_raw = payload.get("transcriptPath")
            if tr_raw and (
                marker.get("pending")
                or marker.get("inflight")
                or marker.get("paused_planner_step") is not None
            ):
                tr_info = _inspect_transcript_for_compact_gate(Path(str(tr_raw)))
            next_marker, response, mutated, reason = _decide_compact_gate_transition(
                marker, payload, tr_info, ts_now, threshold_seconds, threshold_tokens
            )
            if mutated:
                atomic_write_json(marker_path, next_marker)
            if response:
                outcome = "gate_pause" if reason == "threshold_exceeded" else "still_paused"
            return response
    except _HookStateLockBusy as exc:
        outcome, reason, error_type = "fail_open_error", "lock_busy", type(exc).__name__
        return {}
    except Exception as exc:
        outcome, reason, error_type = "fail_open_error", "unhandled_error", type(exc).__name__
        return {}
    finally:
        _record_compact_gate_diagnostic(state_dir, conv_id, outcome, reason, started, tr_info, error_type)


def cmd_hook_pre_invocation(args: argparse.Namespace) -> int:
    # Strictly fail-open exit 0 so a hook error can never break Antigravity turns.
    started = time.monotonic()
    state_dir = None
    try:
        state_dir = get_state_dir(args.state_dir)
        raw = sys.stdin.read() if not sys.stdin.isatty() else ""
        payload = json.loads(raw) if raw.strip() else {}
        if not isinstance(payload, dict):
            payload = {}
        out = evaluate_compact_gate(payload, state_dir=state_dir)
        print(json.dumps(out, ensure_ascii=False))
    except BaseException as exc:
        if state_dir is not None:
            _record_compact_gate_diagnostic(
                state_dir, "", "fail_open_error", "unhandled_error",
                started, _empty_compact_gate_transcript(), type(exc).__name__,
            )
        print("{}")
    return 0



# ---------------------------------------------------------------------------
# Historical Run & Log Garbage Collection (`gc`)
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# CLI Argument Parser
# ---------------------------------------------------------------------------

class _BatchPreflightParser(argparse.ArgumentParser):
    def __init__(self, *args, **kwargs):
        # Batch job data cannot request interactive CLI help.
        super().__init__(*args, **{**kwargs, "add_help": False})

    def error(self, message: str) -> None:
        raise ValueError(message)


def build_parser(parser_class: type[argparse.ArgumentParser] = argparse.ArgumentParser) -> argparse.ArgumentParser:
    p = parser_class(
        prog="codex_agent.py",
        description="Antigravity control plane for OpenAI Codex subagents (ExecBackend).",
    )
    p.add_argument("--state-dir", default=None, help="Override state directory")
    sub = p.add_subparsers(dest="command", required=True)

    # models
    p_models = sub.add_parser("models", help="List available local Codex models")
    p_models.set_defaults(func=cmd_models)

    # spawn
    p_spawn = sub.add_parser("spawn", help="Start a new named Codex subagent")
    p_spawn.add_argument("--name", required=True, help="Unique agent alias")
    p_spawn.add_argument("--role", default="worker", help="Role label")
    p_spawn.add_argument("--cwd", required=True, help="Working directory")
    p_spawn.add_argument("--model", default=None, help=f"Model slug (default: {DEFAULT_MODEL})")
    p_spawn.add_argument("--effort", choices=VALID_EFFORTS, default=None, help=f"Reasoning effort (default: {DEFAULT_EFFORT})")
    p_spawn.add_argument("--sandbox", choices=VALID_SANDBOXES, default="workspace-write")
    p_spawn.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode when ignoring user config (default: {DEFAULT_WINDOWS_SANDBOX}; "
        "unelevated has weaker network isolation and no deny-read paths)",
    )
    p_spawn.add_argument("--worktree", action="store_true", help="Create a clean locked git worktree for strict attribution")
    p_spawn.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_spawn.add_argument("--skip-git-check", action="store_true")
    p_spawn.add_argument("--search", action="store_true", help="Enable web search")
    p_spawn.add_argument("--add-dir", action="append", default=[])
    p_spawn.add_argument("--image", action="append", default=[])
    p_spawn.add_argument("--extra-config", action="append", default=[], help="Extra -c key=value")
    p_spawn.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml (default ignores desktop MCPs for speed/stability)")
    default_timeout = _default_turn_timeout_seconds()
    p_spawn.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_spawn.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in spawn JSON output to save a separate diff turn",
    )
    p_spawn.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_spawn.add_argument(
        "--oneshot",
        action="store_true",
        help="Auto-archive session (--archive-codex, never removing worktrees) when status=='done' and report is valid; disallowed with --worktree",
    )
    p_spawn.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_spawn.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_spawn.set_defaults(func=cmd_spawn)

    # send (append instruction after previous turn ends)
    p_send = sub.add_parser(
        "send",
        help="Append a follow-up instruction to an existing session after its previous turn ends",
    )
    p_send.add_argument("name", help="Target agent alias")
    p_send.add_argument("--model", default=None, help="Optional model override for this turn")
    p_send.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Optional effort override")
    p_send.add_argument("--skip-git-check", action="store_true")
    p_send.add_argument("--image", action="append", default=[])
    p_send.add_argument("--extra-config", action="append", default=[])
    p_send.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml")
    p_send.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help="Optional Windows sandbox mode override (default: inherit from session or elevated)",
    )
    p_send.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_send.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in send JSON output",
    )
    p_send.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_send.add_argument(
        "--reclaim-orphan",
        action="store_true",
        help="If a previous controller crashed leaving an orphaned codex.exe alive, terminate it first",
    )
    p_send.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_send.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_send.set_defaults(func=cmd_send)

    # fork
    p_fork = sub.add_parser("fork", help="Fork an idle session or external Codex thread into a new named subagent")
    p_fork.add_argument("source_name", nargs="?", default=None, help="Source managed agent alias (omit when using --from-thread)")
    p_fork.add_argument(
        "--from-thread",
        default=None,
        help="External Codex thread UUID or 'codex://threads/<uuid>' to fork directly",
    )
    p_fork.add_argument("--new-name", required=True, help="New unique agent alias for the fork")
    p_fork.add_argument("--role", default=None, help="Optional role override")
    p_fork.add_argument("--cwd", default=None, help="Optional explicit target working directory")
    p_fork.add_argument("--worktree", action="store_true", help="Create a fresh locked git worktree for the fork")
    p_fork.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_fork.add_argument("--model", default=None, help="Optional model override")
    p_fork.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Optional effort override")
    p_fork.add_argument("--sandbox", choices=VALID_SANDBOXES, default=None, help="Optional sandbox override")
    p_fork.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help="Optional Windows sandbox mode override (default: inherit from source or elevated)",
    )
    p_fork.add_argument("--skip-git-check", action="store_true")
    p_fork.add_argument(
        "--skip-rollout-check",
        action="store_true",
        help="Skip verifying that --from-thread exists under CODEX_HOME/sessions",
    )
    p_fork.add_argument("--image", action="append", default=[])
    p_fork.add_argument("--extra-config", action="append", default=[])
    p_fork.add_argument("--use-user-config", action="store_true")
    p_fork.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_fork.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in fork JSON output",
    )
    p_fork.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_fork.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin")
    p_fork.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_fork.set_defaults(func=cmd_fork)

    # adopt (attach or fork an existing external Codex thread as a managed subagent)
    p_adopt = sub.add_parser(
        "adopt",
        help="Attach or fork an existing local Codex thread (UUID or codex://threads/<uuid>) as a managed subagent",
    )
    p_adopt.add_argument(
        "--thread",
        required=True,
        help="Existing Codex thread UUID or 'codex://threads/<uuid>' URI",
    )
    p_adopt.add_argument("--name", required=True, help="Unique managed agent alias")
    p_adopt.add_argument(
        "--mode",
        choices=VALID_ADOPT_MODES,
        default="fork",
        help="fork (default, safe: branches without mutating original thread) or resume (attach in place)",
    )
    p_adopt.add_argument("--role", default="worker", help="Role label")
    p_adopt.add_argument(
        "--cwd",
        default=None,
        help="Target working directory (defaults to the thread's recorded rollout cwd if available)",
    )
    p_adopt.add_argument("--worktree", action="store_true", help="Create a locked git worktree (--mode fork only)")
    p_adopt.add_argument("--worktree-dir", default=None, help="Optional explicit directory for --worktree")
    p_adopt.add_argument("--model", default=None, help=f"Model slug (default: {DEFAULT_MODEL})")
    p_adopt.add_argument("--effort", choices=VALID_EFFORTS, default=None, help=f"Reasoning effort (default: {DEFAULT_EFFORT})")
    p_adopt.add_argument("--sandbox", choices=VALID_SANDBOXES, default="workspace-write")
    p_adopt.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode when ignoring user config (default: {DEFAULT_WINDOWS_SANDBOX})",
    )
    p_adopt.add_argument("--add-dir", action="append", default=[])
    p_adopt.add_argument("--skip-git-check", action="store_true")
    p_adopt.add_argument(
        "--skip-rollout-check",
        action="store_true",
        help="Skip verifying that --thread exists under CODEX_HOME/sessions",
    )
    p_adopt.add_argument("--image", action="append", default=[])
    p_adopt.add_argument("--extra-config", action="append", default=[], help="Extra -c key=value")
    p_adopt.add_argument("--use-user-config", action="store_true", help="Load ~/.codex/config.toml")
    p_adopt.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_adopt.add_argument(
        "--with-diff",
        action="store_true",
        help="Attach bounded baseline diff_summary inline in adopt JSON output",
    )
    p_adopt.add_argument(
        "--diff-max-chars",
        type=_non_negative_int,
        default=DEFAULT_INLINE_DIFF_MAX_CHARS,
        help=f"Max chars per patch section when --with-diff is set (default: {DEFAULT_INLINE_DIFF_MAX_CHARS})",
    )
    p_adopt.add_argument(
        "--oneshot",
        action="store_true",
        help="Auto-archive managed session when status=='done' and report is valid (protects original thread in --mode resume)",
    )
    p_adopt.add_argument("--prompt", default=None, help="Prompt string or '-' for stdin (optional in --mode resume)")
    p_adopt.add_argument("--prompt-file", default=None, help="Read prompt from UTF-8 file")
    p_adopt.set_defaults(func=cmd_adopt)

    # review
    p_rev = sub.add_parser("review", help="Run read-only standard or adversarial code review")
    p_rev.add_argument("--cwd", required=True, help="Target repository directory")
    p_rev.add_argument("--mode", choices=("standard", "adversarial"), default="standard")
    p_rev.add_argument("--uncommitted", action="store_true", help="Review uncommitted changes (default)")
    p_rev.add_argument("--base", default=None, help="Review changes against base branch")
    p_rev.add_argument("--commit", default=None, help="Review changes in a specific commit")
    p_rev.add_argument("--focus", default=None, help="Custom adversarial focus prompt (requires --mode adversarial)")
    p_rev.add_argument("--model", default=None, help="Model override")
    p_rev.add_argument("--effort", choices=VALID_EFFORTS, default=None, help="Effort override")
    p_rev.add_argument("--skip-git-check", action="store_true")
    p_rev.add_argument("--extra-config", action="append", default=[])
    p_rev.add_argument("--use-user-config", action="store_true")
    p_rev.add_argument(
        "--windows-sandbox",
        choices=VALID_WINDOWS_SANDBOXES,
        default=None,
        help=f"Windows sandbox mode override (default: {DEFAULT_WINDOWS_SANDBOX})",
    )
    p_rev.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=default_timeout,
        help=f"Hard timeout in seconds (default: {default_timeout}, 0=unlimited; env CODEX_SUBAGENT_DEFAULT_TIMEOUT)",
    )
    p_rev.set_defaults(func=cmd_review)

    # list
    p_list = sub.add_parser("list", help="List managed Codex subagents")
    p_list.add_argument("--all", action="store_true", help="Include archived agents")
    p_list.set_defaults(func=cmd_list)

    # inspect
    p_insp = sub.add_parser("inspect", help="Inspect agent or specific run_id")
    p_insp.add_argument("name", nargs="?", default=None, help="Agent alias")
    p_insp.add_argument("--run-id", default=None, help="Inspect specific run_id directly")
    p_insp.add_argument("--turn", type=int, default=None, help="Inspect specific turn number")
    p_insp.add_argument("--stderr-tail", type=int, default=20, help="Include last N stderr lines")
    p_insp.set_defaults(func=cmd_inspect)

    # diff
    p_diff = sub.add_parser("diff", help="Inspect full baseline-to-working-tree changes for an agent")
    p_diff.add_argument("name", help="Target agent alias")
    p_diff.add_argument("--full", action="store_true", help="Do not truncate large patches")
    p_diff.add_argument(
        "--include-untracked-content",
        action="store_true",
        help="Include file content preview for untracked files",
    )
    p_diff.set_defaults(func=cmd_diff)

    # close
    p_close = sub.add_parser("close", help="Archive a completed/idle agent session")
    p_close.add_argument("name", help="Target agent alias")
    p_close.add_argument(
        "--archive-codex",
        action="store_true",
        help="Also archive the underlying Codex CLI session via `codex archive` (skips external --mode resume threads unless --force-archive-external)",
    )
    p_close.add_argument(
        "--force-archive-external",
        action="store_true",
        help="Allow --archive-codex to archive an external Codex thread adopted in --mode resume",
    )
    p_close.add_argument(
        "--remove-worktree",
        action="store_true",
        help="Safely unlock and remove a CLEAN managed worktree (refuses if uncommitted/untracked files exist)",
    )
    p_close.add_argument(
        "--force-remove-worktree",
        action="store_true",
        help="Explicitly discard uncommitted/untracked files and force-remove the managed worktree",
    )
    p_close.set_defaults(func=cmd_close)

    # batch (parallel multi-subagent unified barrier return)
    p_batch = sub.add_parser(
        "batch",
        help="Run multiple independent Codex subagents in parallel and return one unified JSON result",
    )
    p_batch.add_argument(
        "--spec",
        required=True,
        help="Path to JSON batch spec file (list or {'jobs': [...]}) or '-' for stdin",
    )
    p_batch.add_argument(
        "--max-parallel",
        type=int,
        default=DEFAULT_BATCH_MAX_PARALLEL,
        help=f"Maximum concurrent subagents (default: {DEFAULT_BATCH_MAX_PARALLEL})",
    )
    p_batch.add_argument(
        "--diff-budget-chars",
        type=_non_negative_int,
        default=None,
        help="Optional total inline diff char budget split evenly across with_diff jobs lacking explicit diff_max_chars",
    )
    p_batch.add_argument(
        "--timeout",
        type=_non_negative_int,
        default=None,
        help="Optional batch-level wall-clock timeout in seconds (0 or omitted = unlimited)",
    )
    p_batch.set_defaults(func=cmd_batch)

    # gc (safe archival of old terminal runs/logs)
    p_gc = sub.add_parser(
        "gc",
        help="Safely archive old terminal run journals (and optionally logs) out of active runs/ to keep reconciliation fast",
    )
    p_gc.add_argument(
        "--older-than-days",
        type=float,
        default=DEFAULT_GC_OLDER_THAN_DAYS,
        help=f"Archive terminal runs older than N days (default: {DEFAULT_GC_OLDER_THAN_DAYS})",
    )
    p_gc.add_argument(
        "--dry-run",
        action="store_true",
        help="Report eligible runs/logs without moving files",
    )
    p_gc.add_argument(
        "--include-logs",
        action="store_true",
        help="Also move matching logs/<run_id>.* files into logs/archive/",
    )
    p_gc.set_defaults(func=cmd_gc)

    # hook (Antigravity lifecycle hook handlers)
    p_hook = sub.add_parser("hook", help="Internal Antigravity lifecycle hook handlers")
    hook_sub = p_hook.add_subparsers(dest="hook_command", required=True)
    p_hook_pre = hook_sub.add_parser(
        "pre-invocation",
        help="Fail-open PreInvocation compact-gate hook for Codex subagent returns",
    )
    p_hook_pre.set_defaults(func=cmd_hook_pre_invocation)

    # update (Git auto-sync / self-update module)
    p_upd = sub.add_parser("update", help="Check or fast-forward sync this plugin from its Git remote")
    p_upd.add_argument("--check", action="store_true", help="Fetch and report available updates without pulling")
    p_upd.add_argument("--force", action="store_true", help="Ignore cooldown cache when running in --hook mode")
    p_upd.add_argument("--hook", action="store_true", help="Run in fail-open Antigravity SessionStart hook mode")
    p_upd.add_argument("--remote", default="origin", help="Git remote name (default: origin)")
    p_upd.add_argument("--branch", default=None, help="Override target branch (default: current branch)")
    p_upd.add_argument("--repo-dir", default=None, help="Override plugin Git repository path (default: auto-detected plugin root)")
    p_upd.add_argument("--cooldown-hours", type=float, default=None, help=f"Minimum hours between automatic hook checks (default: {DEFAULT_UPDATE_COOLDOWN_HOURS})")
    p_upd.add_argument("--timeout", type=float, default=None, help="Git network timeout in seconds (default: 8s hook / 20s CLI)")
    p_upd.set_defaults(func=cmd_update)

    return p


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except UnreadableRunJournalError as exc:
        print(
            json.dumps(
                {
                    "error": "run_journal_unreadable",
                    "detail": str(exc),
                    "hint": (
                        "Refusing operation because an existing runs/*.json journal could not "
                        "be read or parsed (fail-closed concurrency guard). Inspect state/runs "
                        "to resolve the corrupted or locked journal file."
                    ),
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
