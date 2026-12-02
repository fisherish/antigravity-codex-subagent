"""Process identity, tree termination and Windows job containment."""

from __future__ import annotations

import contextlib
import ctypes
import os
import signal
import stat
import subprocess
import time
from ctypes import wintypes
from pathlib import Path
from typing import Any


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
