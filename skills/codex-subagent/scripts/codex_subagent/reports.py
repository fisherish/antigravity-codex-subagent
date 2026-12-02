"""Structured result validation, event metadata and prompt contracts."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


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
