"""Local Codex discovery, model catalog and session archive lookup."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

from .storage import atomic_write_json, get_state_dir, now_iso, read_json_safe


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
