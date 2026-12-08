"""Controller paths, defaults and agent name validation."""

from __future__ import annotations

import os
import re
from pathlib import Path


LAUNCHER_PATH = Path(__file__).resolve().parents[1] / "codex_agent.py"
PLUGIN_ROOT = LAUNCHER_PATH.parents[3]
DEFAULT_STATE_DIR = Path.home() / ".codex-subagent" / "state"
SCHEMA_DIR = LAUNCHER_PATH.parent.parent / "schemas"
REPORT_SCHEMA_PATH = SCHEMA_DIR / "report.schema.json"
REVIEW_SCHEMA_PATH = SCHEMA_DIR / "review_report.schema.json"
DEFAULT_UPDATE_COOLDOWN_HOURS = 12.0
DEFAULT_AUTO_UPDATE_MODE = "off"
DEFAULT_COMPACT_GATE_SECONDS = 180.0
DEFAULT_COMPACT_GATE_TOKENS = 200_000
DEFAULT_COMPACT_GATE_RAPID_RETRY_SECONDS = 5.0
DEFAULT_COMPACT_GATE_MAX_CONSECUTIVE_BLOCKS = 3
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
