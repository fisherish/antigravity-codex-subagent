"""State directories, atomic journals, timestamps and registry locking."""

from __future__ import annotations

import contextlib
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from .settings import DEFAULT_STATE_DIR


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


def _new_run_id() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"run-{ts}-{uuid.uuid4().hex[:8]}"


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
