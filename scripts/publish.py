#!/usr/bin/env python3
"""
Maintainer release helper for antigravity-codex-subagent.

Safety workflow:
1. Privacy/secret scan across tracked & candidate repo files (fail-closed).
2. Run portable regression test suite (`tests/test_codex_agent.py`).
3. Optional semantic version bump in `plugin.json`.
4. Optional git commit & push to remote.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

FORBIDDEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("Windows personal path (C:\\Users\\<name>)", re.compile(r"C:\\Users\\[A-Za-z0-9._-]+", re.IGNORECASE)),
    ("Personal D-drive outputs path", re.compile(r"D:\\Antigravity_Outputs", re.IGNORECASE)),
    ("Personal project identifier", re.compile(r"\b(oac-ads|oac-ngs|s602025300028)\b", re.IGNORECASE)),
    ("GitHub personal access token", re.compile(r"\b(ghp_|gho_|github_pat_)[A-Za-z0-9_]{10,}\b")),
    ("OpenAI / Anthropic API key", re.compile(r"\bsk-(proj-|ant-)?[A-Za-z0-9_-]{20,}\b")),
]

TEXT_EXTENSIONS = {".py", ".md", ".json", ".ps1", ".sh", ".yml", ".yaml", ".toml", ".txt"}


def _iter_repo_files() -> list[Path]:
    files: list[Path] = []
    for p in REPO_ROOT.rglob("*"):
        if not p.is_file():
            continue
        rel_parts = p.relative_to(REPO_ROOT).parts
        if any(part in {".git", "__pycache__", "state", "logs", ".pytest_cache"} for part in rel_parts):
            continue
        if p.resolve() == Path(__file__).resolve():
            continue  # Skip pattern definitions in publish.py itself
        if p.suffix.lower() in TEXT_EXTENSIONS or p.name in {"LICENSE", ".gitignore"}:
            files.append(p)
    return sorted(files)


def run_privacy_scan() -> list[str]:
    findings: list[str] = []
    for path in _iter_repo_files():
        rel = path.relative_to(REPO_ROOT).as_posix()
        text = path.read_text(encoding="utf-8", errors="replace")
        for idx, line in enumerate(text.splitlines(), start=1):
            for label, pat in FORBIDDEN_PATTERNS:
                if pat.search(line):
                    findings.append(f"{rel}:{idx} [{label}] -> {line.strip()[:120]}")
    return findings


def bump_version(bump: str | None, explicit_version: str | None) -> tuple[str, str]:
    pj_path = REPO_ROOT / "plugin.json"
    data = json.loads(pj_path.read_text(encoding="utf-8"))
    old_ver = str(data.get("version") or "0.0.0")
    if explicit_version:
        new_ver = explicit_version.strip()
    elif bump:
        m = re.match(r"^(\d+)\.(\d+)\.(\d+)$", old_ver)
        if not m:
            raise ValueError(f"Current version {old_ver!r} is not semver X.Y.Z")
        major, minor, patch = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        if bump == "major":
            major, minor, patch = major + 1, 0, 0
        elif bump == "minor":
            minor, patch = minor + 1, 0
        elif bump == "patch":
            patch += 1
        new_ver = f"{major}.{minor}.{patch}"
    else:
        return old_ver, old_ver

    data["version"] = new_ver
    pj_path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return old_ver, new_ver


def run_cmd(cmd: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        text=True,
        encoding="utf-8",
        errors="replace",
        check=check,
    )


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Audit, test, commit, and push plugin updates to GitHub.")
    ap.add_argument("--bump", choices=("patch", "minor", "major"), default=None, help="Bump plugin.json semver")
    ap.add_argument("--version", default=None, help="Set explicit plugin.json version")
    ap.add_argument("--message", "-m", default=None, help="Commit message (triggers git add & commit)")
    ap.add_argument("--push", action="store_true", help="Push current branch to remote after commit")
    ap.add_argument("--remote", default="origin", help="Git remote (default: origin)")
    ap.add_argument("--dry-run", action="store_true", help="Run privacy scan & tests without mutating Git")
    ap.add_argument("--skip-tests", action="store_true", help="Skip test suite (not recommended)")
    args = ap.parse_args(argv)

    print("[1/4] Running privacy & secret scan...")
    findings = run_privacy_scan()
    if findings:
        print("ABORT: Potential sensitive data found:")
        for item in findings:
            print(f"  - {item}")
        return 2
    print("  OK: Zero sensitive paths or tokens found.")

    if not args.skip_tests:
        print("[2/4] Running portable test suite...")
        test_file = REPO_ROOT / "tests" / "test_codex_agent.py"
        cp = run_cmd([sys.executable, str(test_file)], check=False)
        if cp.returncode != 0:
            print(f"ABORT: Tests failed with exit code {cp.returncode}.")
            return cp.returncode
        print("  OK: All tests passed.")
    else:
        print("[2/4] Tests skipped by flag.")

    if args.dry_run:
        print("[3/4] Dry-run mode: skipping version bump, commit, and push.")
        run_cmd(["git", "status", "--short"], check=False)
        return 0

    if args.bump or args.version:
        old_v, new_v = bump_version(args.bump, args.version)
        print(f"[3/4] Bumped plugin.json version: {old_v} -> {new_v}")
    else:
        print("[3/4] Version unchanged.")

    if args.message:
        print("[4/4] Staging and committing...")
        run_cmd(["git", "add", "-A"])
        status = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
        ).stdout.strip()
        if not status:
            print("  Working tree clean; nothing to commit.")
        else:
            run_cmd(["git", "commit", "-m", args.message])
    else:
        print("[4/4] No --message provided; skipping commit.")

    if args.push:
        branch = subprocess.run(
            ["git", "symbolic-ref", "--short", "HEAD"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=True,
        ).stdout.strip()
        print(f"Pushing {branch} -> {args.remote}...")
        run_cmd(["git", "push", args.remote, branch])
        print("Done!")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
