"""Track conversation markers and evaluate the PreInvocation hook."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

if os.name == "nt":
    import msvcrt
else:
    import fcntl

from .settings import (
    DEFAULT_COMPACT_GATE_INFLIGHT_TTL_SECONDS,
    DEFAULT_COMPACT_GATE_MARKER_TTL_SECONDS,
    DEFAULT_COMPACT_GATE_MAX_CONSECUTIVE_BLOCKS,
    DEFAULT_COMPACT_GATE_RAPID_RETRY_SECONDS,
    DEFAULT_COMPACT_GATE_SECONDS,
    DEFAULT_COMPACT_GATE_TOKENS,
)
from .storage import (
    _parse_iso_utc_epoch,
    atomic_write_json,
    atomic_write_text,
    get_state_dir,
    now_iso,
)


def _parse_compact_gate_config() -> tuple[bool, float, int]:
    raw_en = (os.environ.get("CODEX_SUBAGENT_COMPACT_GATE") or "off").strip().lower()
    enabled = raw_en in ("1", "true", "on", "yes", "enabled", "enable")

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
        marker.setdefault("paused_block_count", 0)
        marker.setdefault("paused_last_block_epoch", None)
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
        marker.setdefault("paused_block_count", 0)
        marker.setdefault("paused_last_block_epoch", None)
        marker["paused_runs"] = paused_runs
        marker.setdefault("user_released_planner_step", None)
        atomic_write_json(marker_path, marker)
    return True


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

    # Honor user action and planner advance before applying the retry limits.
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
        block_count = int(marker.get("paused_block_count") or 0)
        last_block_epoch = marker.get("paused_last_block_epoch")
        breaker_release = not (observed_user_action or confirmed_planner_advanced) and (
            block_count >= DEFAULT_COMPACT_GATE_MAX_CONSECUTIVE_BLOCKS
            or (
                last_block_epoch is not None
                and 0.0 <= ts_now - float(last_block_epoch) <= DEFAULT_COMPACT_GATE_RAPID_RETRY_SECONDS
            )
        )
        if observed_user_action or confirmed_planner_advanced or breaker_release:
            marker["paused_planner_step"] = None
            marker["paused_last_user_input"] = None
            marker["paused_last_user_input_id"] = None
            marker["paused_runs"] = []
            marker["paused_block_count"] = 0
            marker["paused_last_block_epoch"] = None
            if observed_user_action or breaker_release:
                marker["pending"] = False
                marker["last_gated_planner_step"] = None
                marker["user_released_planner_step"] = paused_step
                return finish({}, "spin_loop_breaker" if breaker_release else "observed_user_action")
            marker["user_released_planner_step"] = None
        else:
            # Only consume `pending` when we positively confirmed we are still on paused_step;
            # on insufficient_evidence, keep `pending` intact as well as the pause latch.
            if tr_status == "planner_found" and has_pending:
                marker["pending"] = False
            marker["paused_block_count"] = block_count + 1
            marker["paused_last_block_epoch"] = ts_now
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
        marker["paused_block_count"] = 1
        marker["paused_last_block_epoch"] = ts_now
        return finish(_build_still_paused_response(runs), "paused_latch")

    if elapsed_s > threshold_seconds and context_tokens >= threshold_tokens:
        marker["last_gated_planner_step"] = planner_step
        marker["last_gated_epoch"] = ts_now
        marker["user_released_planner_step"] = None
        marker["paused_planner_step"] = planner_step
        marker["paused_last_user_input"] = cur_last_input if has_cur_last_input else None
        marker["paused_last_user_input_id"] = cur_last_input_id
        marker["paused_runs"] = runs[-8:]
        marker["paused_block_count"] = 1
        marker["paused_last_block_epoch"] = ts_now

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
            if reason == "spin_loop_breaker":
                outcome = "breaker_release"
            elif response:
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
